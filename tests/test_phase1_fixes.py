"""Regression tests for Phase 1 fixes on bfinance-datalake:
1. PeriodEnd chronological date sorting in engine.py (pandas + DuckDB SQL).
2. Year-boundary (Dec 31 -> Jan 1-2) price-jump continuity in doctor.py.
3. --strict blocking quality gate in sync.py / cli.py.
4. Upstox V3 migration (10y windows, 2000 floor, UDAPI100011 handling) in equity_eod.py.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from datalake.config import LakeConfig
from datalake.doctor import LakeDoctor
from datalake.engine import UnifiedLakeEngine
from datalake.scrapers.equity_eod import EquityEODScraper
from datalake.state import StateStore
from datalake.sync import prepare_release_staging


def _write_pq(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


def test_engine_fundamentals_sorts_period_end_chronologically(tmp_path: Path) -> None:
    # DD-MM-YYYY strings sort wrong lexicographically ("30-06-2024" > "31-03-2025" is False,
    # whereas "31-03-2024" > "30-06-2024" is True in string order!).
    _write_pq(
        tmp_path / "fundamentals" / "xbrl_financials.parquet",
        pd.DataFrame(
            [
                {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "31-03-2024", "FilingDate": "2024-04-15", "Sales_Cr": 100.0},
                {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "30-06-2024", "FilingDate": "2024-07-15", "Sales_Cr": 110.0},
                {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "30-09-2024", "FilingDate": "2024-10-15", "Sales_Cr": 120.0},
                {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "31-12-2024", "FilingDate": "2025-01-15", "Sales_Cr": 130.0},
            ]
        ),
    )
    eng = UnifiedLakeEngine(tmp_path)
    df = eng.fundamentals("TCS", period_type="Quarterly")
    assert list(df["PeriodEnd"]) == ["31-03-2024", "30-06-2024", "30-09-2024", "31-12-2024"]
    assert list(df["Sales_Cr"]) == [100.0, 110.0, 120.0, 130.0]


def test_doctor_audit_catches_year_boundary_price_jump(tmp_path: Path) -> None:
    # Normal prices throughout Dec 2024, then an unexplained 50% drop on Jan 1, 2025
    # with exchange PrevClose stepped down (indicating a missing split/bonus action).
    _write_pq(
        tmp_path / "equities" / "nse_cm_2024.parquet",
        pd.DataFrame(
            [
                {"Date": "2024-12-30", "Symbol": "FOO", "Open": 1000.0, "High": 1010.0, "Low": 990.0, "Close": 1000.0, "PrevClose": 1000.0, "Volume": 1000, "TurnoverValue": 1000000.0},
                {"Date": "2024-12-31", "Symbol": "FOO", "Open": 1000.0, "High": 1010.0, "Low": 990.0, "Close": 1000.0, "PrevClose": 1000.0, "Volume": 1000, "TurnoverValue": 1000000.0},
            ]
        ),
    )
    _write_pq(
        tmp_path / "equities" / "nse_cm_2025.parquet",
        pd.DataFrame(
            [
                {"Date": "2025-01-01", "Symbol": "FOO", "Open": 500.0, "High": 510.0, "Low": 495.0, "Close": 500.0, "PrevClose": 500.0, "Volume": 2000, "TurnoverValue": 1000000.0},
                {"Date": "2025-01-02", "Symbol": "FOO", "Open": 505.0, "High": 512.0, "Low": 500.0, "Close": 508.0, "PrevClose": 500.0, "Volume": 2000, "TurnoverValue": 1016000.0},
            ]
        ),
    )
    doc = LakeDoctor(LakeConfig(root_dir=tmp_path))
    rep = doc.audit_data_quality()
    assert rep["equity_files_checked"] == 2
    assert rep["unexplained_price_jumps"] == 1
    assert rep["likely_missing_actions"] == 1
    assert pd.Timestamp(rep["jump_examples"][0]["Date"]) == pd.Timestamp("2025-01-01")


def test_prepare_release_staging_strict_blocks_on_quality_failure(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    staging_dir = tmp_path / "staging"
    # Corrupted VWAP turnover unit (TurnoverValue in Lakhs instead of Rupees)
    _write_pq(
        data_dir / "equities" / "nse_cm_2025.parquet",
        pd.DataFrame(
            [
                {"Date": "2025-01-02", "Symbol": "FOO", "Open": 500.0, "High": 510.0, "Low": 495.0, "Close": 500.0, "PrevClose": 500.0, "Volume": 2000, "TurnoverValue": 10.0},
                {"Date": "2025-01-03", "Symbol": "FOO", "Open": 505.0, "High": 515.0, "Low": 500.0, "Close": 508.0, "PrevClose": 500.0, "Volume": 2000, "TurnoverValue": 10.16},
            ]
        ),
    )
    with pytest.raises(RuntimeError, match="blocked by --strict quality gate"):
        prepare_release_staging(data_dir, staging_dir, strict=True)


def test_seed_cloud_uses_upstox_v3_ten_year_windows_and_handles_udapi100011(tmp_path: Path) -> None:
    _write_pq(
        tmp_path / "universe" / "nse_equity_master.parquet",
        pd.DataFrame(
            [
                {"SYMBOL": "TCS", "SERIES": "EQ", "ISIN NUMBER": "INE467B01029", "DATE OF LISTING": "2004-08-25"},
                {"SYMBOL": "BAD", "SERIES": "EQ", "ISIN NUMBER": "INE000000000", "DATE OF LISTING": "2004-01-01"},
            ]
        ),
    )

    seen_urls: list[str] = []

    class FakeResp:
        def __init__(self, status_code: int, payload: dict):
            self.status_code = status_code
            self._payload = payload
            self.headers = {"content-type": "application/json"}
            self.text = str(payload)

        def json(self) -> dict:
            return self._payload

    class FakeHTTP:
        async def get(self, url: str, headers=None):
            seen_urls.append(url)
            if "INE000000000" in url:
                return FakeResp(
                    400,
                    {"status": "error", "errors": [{"errorCode": "UDAPI100011", "message": "Invalid Instrument key"}]},
                )
            return FakeResp(
                200,
                {"status": "success", "data": {"candles": [["2005-01-03T00:00:00+05:30", 100, 110, 95, 105, 1000, 0]]}},
            )

    cfg = LakeConfig(root_dir=tmp_path)
    state = StateStore(cfg.root_dir / "state.db")
    scraper = EquityEODScraper(http=FakeHTTP(), state=state, cfg=cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.seed_pre2016_via_upstox_cdn(start_year=2000, end_year=2015))

    # 2000-2009 and 2010-2015 = two 10-year V3 windows x 2 symbols = 4 requests
    assert len(seen_urls) == 4
    assert all("/v3/historical-candle/NSE_EQ%7C" in u and "/days/1/" in u for u in seen_urls)
    assert any("/days/1/2009-12-31/2000-01-01" in u for u in seen_urls)
    assert any("/days/1/2015-12-31/2010-01-01" in u for u in seen_urls)
    # UDAPI100011 recorded cleanly in state
    assert state.is_completed("upstox_cloud_seed", "upstox_nse:BAD:2000_2009")
    assert state.is_completed("upstox_cloud_seed", "upstox_nse:TCS:2000_2009")
