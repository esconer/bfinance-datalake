from __future__ import annotations

import asyncio
import json
import logging
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from datalake.config import LakeConfig, is_unofficial_fallback_enabled
from datalake.http_client import SimpleHTTPResponse
from datalake.scrapers.equity_eod import EquityEODScraper
from datalake.scrapers.funds_flows import FundsAndFlowsScraper
from datalake.scrapers.macro import (
    FRED_STALENESS_DAYS,
    RBI_CURRENT_RATES_URL,
    MacroScraper,
    check_fred_series_staleness,
    parse_rbi_policy_rate,
)
from datalake.state import StateStore
from datalake.storage import SCHEMA_VERSION, read_schema_version, read_table_safe, write_parquet_atomic

REPO_ROOT = Path(__file__).resolve().parents[1]


class _RouteHTTP:
    def __init__(self, routes: dict[str, SimpleHTTPResponse]):
        self.routes = routes
        self.requested_urls: list[str] = []
        self.client = None

    async def get(self, url: str, **kwargs) -> SimpleHTTPResponse:
        self.requested_urls.append(url)
        for pattern, resp in self.routes.items():
            if pattern in url:
                return resp
        return SimpleHTTPResponse(404, b"Not Found", {})


def test_parquet_schema_version_roundtrip_and_preserves_pandas_metadata(tmp_path: Path) -> None:
    df = pd.DataFrame({
        "Date": pd.to_datetime(["2026-10-01", "2026-10-02"]),
        "Symbol": ["TCS", "INFY"],
        "Close": [4100.5, 1850.25],
    })
    out_path = tmp_path / "sample.parquet"
    write_parquet_atomic(df, out_path)

    assert read_schema_version(out_path) == SCHEMA_VERSION
    assert read_schema_version(tmp_path / "missing.parquet") is None

    import pyarrow.parquet as pq

    schema = pq.read_schema(out_path)
    assert schema.metadata is not None
    assert b"pandas" in schema.metadata
    assert schema.metadata[b"bfinance_schema_version"] == SCHEMA_VERSION.encode("utf-8")

    roundtrip = read_table_safe(out_path)
    assert len(roundtrip) == 2
    assert list(roundtrip["Symbol"]) == ["TCS", "INFY"]


def test_py_typed_and_changelog_exist() -> None:
    py_typed = REPO_ROOT / "src" / "datalake" / "py.typed"
    changelog = REPO_ROOT / "CHANGELOG.md"
    assert py_typed.is_file()
    assert changelog.is_file()
    assert "CHANGELOG" in changelog.read_text(encoding="utf-8").upper()


def test_ci_workflow_valid_and_covers_matrix_and_checks() -> None:
    ci_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    assert ci_path.is_file()
    raw = ci_path.read_text(encoding="utf-8")
    assert "pytest -q" in raw
    assert "ruff check --select E9,F,B023 src tests" in raw
    assert "3.11" in raw and "3.12" in raw
    assert "pull_request:" in raw and "push:" in raw
    try:
        import yaml  # type: ignore[import-untyped]

        parsed = yaml.safe_load(raw)
        assert isinstance(parsed, dict)
        assert "jobs" in parsed and parsed["jobs"]
    except ImportError:
        pass


def test_macro_staleness_helper_warns_above_180_days_and_passes_when_fresh(caplog: pytest.LogCaptureFixture) -> None:
    ref = date(2026, 12, 5)
    stale_df = pd.DataFrame({
        "Date": pd.to_datetime(["2022-07-01"]),
        "RBIRepo_Pct": [5.15],
    })
    with caplog.at_level(logging.WARNING, logger="datalake.macro"):
        is_stale = check_fred_series_staleness(
            stale_df, series_id="INTDSRINM193N", max_age_days=FRED_STALENESS_DAYS, as_of=ref
        )
    assert is_stale is True
    assert any("INTDSRINM193N" in rec.message and "days old" in rec.message for rec in caplog.records)

    caplog.clear()
    fresh_df = pd.DataFrame({
        "Date": pd.to_datetime(["2026-11-01"]),
        "RBIRepo_Pct": [6.50],
    })
    with caplog.at_level(logging.WARNING, logger="datalake.macro"):
        is_fresh_stale = check_fred_series_staleness(
            fresh_df, series_id="INTDSRINM193N", max_age_days=FRED_STALENESS_DAYS, as_of=ref
        )
    assert is_fresh_stale is False
    assert not caplog.records


def test_parse_rbi_policy_rate_html_json_and_graceful_fallback() -> None:
    ref = date(2026, 12, 5)
    html_sample = "<table><tr><td>Policy Repo Rate</td><td>: 6.50%</td></tr></table>"
    assert parse_rbi_policy_rate(html_sample, as_of=ref) == (ref, 6.50)

    json_sample = json.dumps({"PolicyRepoRate": "6.25%", "Date": "2026-10-09"})
    assert parse_rbi_policy_rate(json_sample, as_of=ref) == (date(2026, 10, 9), 6.25)

    assert parse_rbi_policy_rate("<html><body>No rates here</body></html>", as_of=ref) is None
    assert parse_rbi_policy_rate({"PolicyRepoRate": -5.0}, as_of=ref) is None
    assert parse_rbi_policy_rate(None, as_of=ref) is None


def test_macro_sync_uses_rbi_fallback_when_fred_repo_is_stale(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    http = _RouteHTTP({
        "id=INDIRLTLT01STM": SimpleHTTPResponse(200, b"observation_date,INDIRLTLT01STM\n2026-10-01,7.10\n", {}),
        "id=IRSTCI01INM156N": SimpleHTTPResponse(200, b"observation_date,IRSTCI01INM156N\n2026-10-01,6.40\n", {}),
        "id=INTDSRINM193N": SimpleHTTPResponse(200, b"observation_date,INTDSRINM193N\n2022-07-01,5.15\n", {}),
        "id=INDCPIALLMINMEI": SimpleHTTPResponse(200, b"observation_date,INDCPIALLMINMEI\n2026-10-01,160.2\n", {}),
        RBI_CURRENT_RATES_URL: SimpleHTTPResponse(
            200, b"<tr><td>Policy Repo Rate</td><td>: 6.50%</td></tr>", {}
        ),
    })
    scraper = MacroScraper(http, state, cfg)  # type: ignore[arg-type]
    df = asyncio.run(scraper.sync_india_macro_rates(start_year=2020))

    assert any(RBI_CURRENT_RATES_URL in u for u in http.requested_urls)
    assert df["RBIRepo_Pct"].dropna().iloc[-1] == pytest.approx(6.50)


def test_unofficial_fallback_gating_env_and_automatic_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("BFINANCE_ALLOW_UNOFFICIAL_FALLBACK", raising=False)
    assert is_unofficial_fallback_enabled() is False

    monkeypatch.setenv("BFINANCE_ALLOW_UNOFFICIAL_FALLBACK", "0")
    assert is_unofficial_fallback_enabled() is False

    monkeypatch.setenv("BFINANCE_ALLOW_UNOFFICIAL_FALLBACK", "1")
    assert is_unofficial_fallback_enabled() is True

    # 1. FundsAndFlowsScraper.sync_amfi_daily automatic failover is blocked when disabled
    monkeypatch.delenv("BFINANCE_ALLOW_UNOFFICIAL_FALLBACK", raising=False)
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    mf_payload = {
        "meta": {"scheme_code": 119062, "scheme_name": "HDFC Large and Mid Cap Fund"},
        "data": [{"date": "01-10-2026", "nav": "250.50"}],
    }
    http_disabled = _RouteHTTP({
        "api.mfapi.in/mf/119062": SimpleHTTPResponse(200, json.dumps(mf_payload).encode(), {}),
    })
    ff = FundsAndFlowsScraper(http_disabled, state, cfg)  # type: ignore[arg-type]
    asyncio.run(ff.sync_amfi_daily())
    assert not any("api.mfapi.in" in u for u in http_disabled.requested_urls)

    # 2. When explicitly opted in, automatic failover invokes api.mfapi.in
    monkeypatch.setenv("BFINANCE_ALLOW_UNOFFICIAL_FALLBACK", "1")
    http_enabled = _RouteHTTP({
        "api.mfapi.in/mf/119062": SimpleHTTPResponse(200, json.dumps(mf_payload).encode(), {}),
    })
    ff_enabled = FundsAndFlowsScraper(http_enabled, state, cfg)  # type: ignore[arg-type]
    asyncio.run(ff_enabled.sync_amfi_daily())
    assert any("api.mfapi.in" in u for u in http_enabled.requested_urls)

    # 3. EquityEODScraper.seed_pre2016_via_upstox_cdn automatic fallback gated when disabled
    monkeypatch.delenv("BFINANCE_ALLOW_UNOFFICIAL_FALLBACK", raising=False)
    master = pd.DataFrame({"SYMBOL": ["TCS"], "SERIES": ["EQ"], "ISIN NUMBER": ["INE467B01029"]})
    write_parquet_atomic(master, cfg.root_dir / "universe" / "nse_equity_master.parquet")

    http_eq = _RouteHTTP({})
    eq = EquityEODScraper(http_eq, state, cfg)  # type: ignore[arg-type]
    asyncio.run(eq.seed_pre2016_via_upstox_cdn(start_year=2015, end_year=2015, auto_fallback=True))
    assert not any("api.upstox.com" in u for u in http_eq.requested_urls)
