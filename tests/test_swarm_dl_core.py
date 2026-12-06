"""Unit tests for DL-CORE:
1. LakeDoctor macro_fx/macro_rates split, amfi_monthly_aum/fpi_monthly_flows/fo_ban_list audit specs,
   and amfi_monthly_aum YYYY-MM watermark rebuild/reset.
2. UniverseAndActionsScraper state.record() for upcoming_board_meetings and fo_ban_list.
3. UnifiedLakeEngine & RemoteLakeClient fpi_monthly_flows parity (+ DuckDB view).
4. RemoteLakeClient.financials() period_type=None fix + consolidated/as_of dedup parity with engine.py.
5. Date ASC sort parity on fii_dii_flows, participant_oi, participant_vol and mixed-date parsing in engine.py.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from datalake.config import LakeConfig, today_ist
from datalake.doctor import LakeDoctor
from datalake.engine import UnifiedLakeEngine
from datalake.remote import RemoteLakeClient
from datalake.scrapers.universe_actions import UniverseAndActionsScraper
from datalake.state import StateStore
from datalake.storage import write_parquet_atomic


class _StubResp:
    def __init__(self, status_code: int, text: str) -> None:
        self.status_code = status_code
        self.text = text
        self.content = text.encode("utf-8")

    def json(self):
        return json.loads(self.text)


class _StubHTTP:
    def __init__(self, responses: dict[str, _StubResp]) -> None:
        self._responses = responses

    async def get(self, url: str, **kwargs) -> _StubResp:  # noqa: ANN003
        for needle, resp in self._responses.items():
            if needle in url:
                return resp
        return _StubResp(404, "")


# =============================================================================
# 1. LakeDoctor macro split, new audit specs, and amfi_monthly_aum watermarks
# =============================================================================


def test_doctor_splits_macro_fx_and_macro_rates_without_masking(tmp_path: Path) -> None:
    today = today_ist()
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()

    # Only fx_rates_inr.parquet is present and fresh; india_macro_rates.parquet is missing.
    write_parquet_atomic(
        pd.DataFrame({"Date": [pd.Timestamp(today - timedelta(days=2))], "USDINR": [84.5]}),
        tmp_path / "macro" / "fx_rates_inr.parquet",
    )

    rep = LakeDoctor(cfg).audit_completeness(start_year=today.year, end_year=today.year, stale_days=30)
    assert rep["datasets"]["macro_fx"]["status"] == "healthy"
    assert rep["datasets"]["macro_rates"]["status"] == "missing"
    assert any("macro_rates:" in issue for issue in rep["p0_issues"])

    # Now write india_macro_rates.parquet 50 days old (healthy under max(30, 75)=75)
    # and make fx_rates_inr.parquet 45 days old (stale under 30).
    write_parquet_atomic(
        pd.DataFrame({"Date": [pd.Timestamp(today - timedelta(days=45))], "USDINR": [84.1]}),
        tmp_path / "macro" / "fx_rates_inr.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [pd.Timestamp(today - timedelta(days=50))], "RBIRepo_Pct": [6.5]}),
        tmp_path / "macro" / "india_macro_rates.parquet",
    )

    rep2 = LakeDoctor(cfg).audit_completeness(start_year=today.year, end_year=today.year, stale_days=30)
    assert rep2["datasets"]["macro_fx"]["status"] == "degraded"
    assert rep2["datasets"]["macro_rates"]["status"] == "healthy"


def test_doctor_audits_amfi_aum_fpi_monthly_and_fo_ban_staleness(tmp_path: Path) -> None:
    today = today_ist()
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()

    # 50 days old: healthy for amfi_monthly_aum & fpi_monthly_flows (limit 65d), stale for fo_ban_list (limit 30d)
    dt_50 = pd.Timestamp(today - timedelta(days=50))
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_50], "Category": ["Equity"], "NetAUM_Cr": [2500000.0]}),
        tmp_path / "mutual_funds" / "amfi_monthly_aum.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_50], "Equity_Cr": [1200.0], "Total_Cr": [1500.0]}),
        tmp_path / "flows" / "fpi_monthly_flows.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_50], "Symbol": ["SAIL"]}),
        tmp_path / "derivatives" / "fo_ban_list.parquet",
    )

    rep = LakeDoctor(cfg).audit_completeness(start_year=today.year, end_year=today.year, stale_days=30)
    assert rep["datasets"]["amfi_monthly_aum"]["status"] == "healthy"
    assert rep["datasets"]["fpi_monthly_flows"]["status"] == "healthy"
    assert rep["datasets"]["fo_ban_list"]["status"] == "degraded"

    # 70 days old: stale for both monthly datasets (> 65d)
    dt_70 = pd.Timestamp(today - timedelta(days=70))
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_70], "Category": ["Equity"], "NetAUM_Cr": [2400000.0]}),
        tmp_path / "mutual_funds" / "amfi_monthly_aum.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_70], "Equity_Cr": [-500.0], "Total_Cr": [-500.0]}),
        tmp_path / "flows" / "fpi_monthly_flows.parquet",
    )
    rep2 = LakeDoctor(cfg).audit_completeness(start_year=today.year, end_year=today.year, stale_days=30)
    assert rep2["datasets"]["amfi_monthly_aum"]["status"] == "degraded"
    assert rep2["datasets"]["fpi_monthly_flows"]["status"] == "degraded"


def test_doctor_rebuilds_and_resets_amfi_monthly_aum_watermarks(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    # Seed a stale watermark that is NOT on disk
    state.record("amfi_monthly_aum", "2024-01", "OK", 40)

    # Write 2 months on disk
    write_parquet_atomic(
        pd.DataFrame([
            {"Date": pd.Timestamp("2025-01-31"), "Category": "Equity", "NetAUM_Cr": 100.0},
            {"Date": pd.Timestamp("2025-01-31"), "Category": "Debt", "NetAUM_Cr": 200.0},
            {"Date": pd.Timestamp("2025-02-28"), "Category": "Equity", "NetAUM_Cr": 110.0},
        ]),
        tmp_path / "mutual_funds" / "amfi_monthly_aum.parquet",
    )

    stats = LakeDoctor(cfg).run_full_check_and_repair()
    assert stats["stale_watermarks_reset"] >= 1
    assert stats["watermarks_rebuilt_from_disk"] >= 2
    assert state.completed_keys("amfi_monthly_aum") == {"2025-01", "2025-02"}


# =============================================================================
# 2. UniverseAndActionsScraper state.record() for board meetings & fo_ban_list
# =============================================================================


def test_universe_actions_records_state_for_board_meetings_and_fo_ban(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    bm_json = (
        '[{"bm_symbol": "TCS", "bm_date": "15-Dec-2026", "bm_purpose": "Quarterly Results", '
        '"bm_desc": "Q3 FY27", "sm_name": "Tata Consultancy Services"}]'
    )
    ban_csv = "Securities in Ban For Trade Date 04-DEC-2026:\n1,SAIL\n2,PNB\n"

    http = _StubHTTP({
        "corporate-board-meetings": _StubResp(200, bm_json),
        "fo_secban.csv": _StubResp(200, ban_csv),
    })
    scraper = UniverseAndActionsScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.sync_upcoming_calendar_and_fo_ban())

    summary_by_ds = {row["dataset"]: row for row in state.summary()}
    assert "upcoming_board_meetings" in summary_by_ds
    assert summary_by_ds["upcoming_board_meetings"]["total_rows"] == 1
    assert "fo_ban_list" in summary_by_ds
    assert summary_by_ds["fo_ban_list"]["total_rows"] == 2
    assert "2026-12-04" in state.completed_keys("fo_ban_list")


def test_universe_actions_skips_fo_ban_state_record_when_nil(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    ban_csv = "Securities in Ban For Trade Date 04-DEC-2026:\nNIL\n"
    http = _StubHTTP({
        "corporate-board-meetings": _StubResp(200, "[]"),
        "fo_secban.csv": _StubResp(200, ban_csv),
    })
    scraper = UniverseAndActionsScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.sync_upcoming_calendar_and_fo_ban())

    assert state.completed_keys("fo_ban_list") == set()
    assert state.completed_keys("upcoming_board_meetings") == set()


# =============================================================================
# 3. fpi_monthly_flows parity (engine.py + DuckDB view + remote.py)
# =============================================================================


def test_engine_and_remote_fpi_monthly_flows_parity(tmp_path: Path) -> None:
    (tmp_path / "flows").mkdir(parents=True)
    raw_df = pd.DataFrame([
        {"Date": "2025-03-31", "Equity_Cr": 5000.0, "Debt_Cr": 1000.0, "Total_Cr": 6000.0},
        {"Date": "2025-01-31", "Equity_Cr": -2000.0, "Debt_Cr": 500.0, "Total_Cr": -1500.0},
        {"Date": "2025-02-28", "Equity_Cr": 1200.0, "Debt_Cr": -200.0, "Total_Cr": 1000.0},
    ])
    write_parquet_atomic(raw_df, tmp_path / "flows" / "fpi_monthly_flows.parquet")

    with UnifiedLakeEngine(tmp_path) as eng:
        full = eng.fpi_monthly_flows()
        assert list(full["Date"].dt.strftime("%Y-%m-%d")) == ["2025-01-31", "2025-02-28", "2025-03-31"]

        window = eng.fpi_monthly_flows(start="2025-02-01", end="2025-03-15")
        assert len(window) == 1
        assert float(window.iloc[0]["Total_Cr"]) == pytest.approx(1000.0)
        assert eng.fpi_monthly_flows(start="2025-03-31", end="2025-01-01").empty

        sql_df = eng.sql("SELECT COUNT(*) AS n FROM fpi_monthly_flows")
        assert int(sql_df.iloc[0]["n"]) == 3

    client = RemoteLakeClient("owner/repo", load_httpfs=False)
    try:
        with patch.object(client, "_resolve_cdn_url", return_value="https://cdn.example/fpi_monthly.parquet"), \
             patch.object(client, "_safe_query", return_value=raw_df.copy()):
            rem_full = client.fpi_monthly_flows()
            assert list(rem_full["Date"].dt.strftime("%Y-%m-%d")) == ["2025-01-31", "2025-02-28", "2025-03-31"]

            rem_win = client.fpi_monthly_flows(start="2025-02-01", end="2025-03-15")
            assert len(rem_win) == 1
            assert float(rem_win.iloc[0]["Total_Cr"]) == pytest.approx(1000.0)
            assert client.fpi_monthly_flows(start="2025-03-31", end="2025-01-01").empty
    finally:
        client.close()


# =============================================================================
# 4. RemoteLakeClient.financials() period_type=None + consolidated/as_of parity
# =============================================================================


def _sample_financials_df() -> pd.DataFrame:
    return pd.DataFrame([
        {
            "Symbol": "TCS",
            "PeriodType": "Quarterly",
            "PeriodEnd": "2025-03-31",
            "FilingDate": "2025-04-15",
            "NatureOfReport": "Standalone",
            "Sales_Cr": 50000.0,
        },
        {
            "Symbol": "TCS",
            "PeriodType": "Quarterly",
            "PeriodEnd": "2025-03-31",
            "FilingDate": "2025-04-16",
            "NatureOfReport": "Consolidated",
            "Sales_Cr": 64000.0,
        },
        {
            "Symbol": "TCS",
            "PeriodType": "Annual",
            "PeriodEnd": "2025-03-31",
            "FilingDate": "2025-05-10",
            "NatureOfReport": "Consolidated",
            "Sales_Cr": 255000.0,
        },
        {
            "Symbol": "TCS",
            "PeriodType": "Quarterly",
            "PeriodEnd": "2025-06-30",
            "FilingDate": "2025-07-14",
            "NatureOfReport": "Consolidated",
            "Sales_Cr": 66000.0,
        },
    ])


def test_remote_financials_period_type_none_and_engine_parity(tmp_path: Path) -> None:
    (tmp_path / "fundamentals").mkdir(parents=True)
    fin_df = _sample_financials_df()
    write_parquet_atomic(fin_df, tmp_path / "fundamentals" / "xbrl_financials.parquet")

    with UnifiedLakeEngine(tmp_path) as eng:
        eng_all = eng.fundamentals("TCS", period_type=None, consolidated=True)
        eng_sa = eng.fundamentals("TCS", period_type="Quarterly", consolidated=False)
        eng_pit = eng.fundamentals("TCS", period_type=None, consolidated=True, as_of="2025-05-01")

    client = RemoteLakeClient("owner/repo", load_httpfs=False, use_pack=True)
    try:
        # Pack / dossier path
        with patch.object(client, "dossier", return_value={"financials": fin_df.copy()}):
            rem_all = client.financials("TCS", period_type=None, consolidated=True)
            assert len(rem_all) == len(eng_all) == 3
            assert list(rem_all["Sales_Cr"]) == list(eng_all["Sales_Cr"])

            rem_sa = client.financials("TCS", period_type="Quarterly", consolidated=False)
            assert len(rem_sa) == len(eng_sa) == 2
            assert float(rem_sa.iloc[0]["Sales_Cr"]) == pytest.approx(50000.0)

            rem_pit = client.financials("TCS", period_type=None, consolidated=True, as_of="2025-05-01")
            assert len(rem_pit) == len(eng_pit) == 1
            assert float(rem_pit.iloc[0]["Sales_Cr"]) == pytest.approx(64000.0)

        # httpfs fallback path with period_type=None
        with patch.object(client, "_resolve_cdn_url", return_value="https://cdn.example/xbrl.parquet"), \
             patch.object(client, "_safe_query", return_value=fin_df.copy()):
            rem_httpfs = client.financials("TCS", period_type=None, use_pack=False, consolidated=True)
            assert len(rem_httpfs) == 3
            assert list(rem_httpfs["Sales_Cr"]) == list(eng_all["Sales_Cr"])
    finally:
        client.close()


def test_remote_financials_as_of_null_filing_date_falls_back_to_period_end_plus_45d(tmp_path: Path) -> None:
    """When FilingDate is null/None, RemoteLakeClient.financials(as_of=...) matches engine.fundamentals() (PeriodEnd + 45d)."""
    (tmp_path / "fundamentals").mkdir(parents=True)
    fin_df = pd.DataFrame([
        {
            "Symbol": "TCS",
            "PeriodType": "Quarterly",
            "PeriodEnd": "2025-03-31",
            "FilingDate": None,
            "NatureOfReport": "Consolidated",
            "Sales_Cr": 64000.0,
        },
        {
            "Symbol": "TCS",
            "PeriodType": "Quarterly",
            "PeriodEnd": "2025-06-30",
            "FilingDate": "2025-07-14",
            "NatureOfReport": "Consolidated",
            "Sales_Cr": 66000.0,
        },
    ])
    write_parquet_atomic(fin_df, tmp_path / "fundamentals" / "xbrl_financials.parquet")

    with UnifiedLakeEngine(tmp_path) as eng:
        # PeriodEnd 2025-03-31 + 45 days = 2025-05-15
        eng_before = eng.fundamentals("TCS", period_type="Quarterly", as_of="2025-05-10")
        eng_after = eng.fundamentals("TCS", period_type="Quarterly", as_of="2025-05-15")

    client = RemoteLakeClient("owner/repo", load_httpfs=False, use_pack=True)
    try:
        with patch.object(client, "dossier", return_value={"financials": fin_df.copy()}):
            rem_before = client.financials("TCS", period_type="Quarterly", as_of="2025-05-10")
            rem_after = client.financials("TCS", period_type="Quarterly", as_of="2025-05-15")
            assert len(rem_before) == len(eng_before) == 0
            assert len(rem_after) == len(eng_after) == 1
            assert float(rem_after.iloc[0]["Sales_Cr"]) == pytest.approx(64000.0)
    finally:
        client.close()


def test_financials_as_of_includes_same_day_intraday_filing_and_tz_aware_as_of(tmp_path: Path) -> None:
    """Same-day intraday FilingDate timestamps and tz-aware as_of must match across engine and remote."""
    (tmp_path / "fundamentals").mkdir(parents=True)
    fin_df = pd.DataFrame([
        {
            "Symbol": "INFY",
            "PeriodType": "Quarterly",
            "PeriodEnd": "2025-06-30",
            "FilingDate": "2025-07-14T14:30:00",
            "NatureOfReport": "Consolidated",
            "Sales_Cr": 41000.0,
        },
    ])
    write_parquet_atomic(fin_df, tmp_path / "fundamentals" / "xbrl_financials.parquet")
    tz_as_of = pd.Timestamp("2025-07-14", tz="Asia/Kolkata")

    with UnifiedLakeEngine(tmp_path) as eng:
        eng_str = eng.fundamentals("INFY", period_type="Quarterly", as_of="2025-07-14")
        eng_tz = eng.fundamentals("INFY", period_type="Quarterly", as_of=tz_as_of)
        eng_prev = eng.fundamentals("INFY", period_type="Quarterly", as_of="2025-07-13")

    client = RemoteLakeClient("owner/repo", load_httpfs=False, use_pack=True)
    try:
        with patch.object(client, "dossier", return_value={"financials": fin_df.copy()}):
            rem_str = client.financials("INFY", period_type="Quarterly", as_of="2025-07-14")
            rem_tz = client.financials("INFY", period_type="Quarterly", as_of=tz_as_of)
            rem_prev = client.financials("INFY", period_type="Quarterly", as_of="2025-07-13")
            assert len(eng_str) == len(rem_str) == 1
            assert len(eng_tz) == len(rem_tz) == 1
            assert len(eng_prev) == len(rem_prev) == 0
    finally:
        client.close()


# =============================================================================
# 5. Date ASC sort parity & mixed date parsing in engine.py
# =============================================================================


def test_engine_fii_dii_mixed_dates_and_remote_participant_sort_asc(tmp_path: Path) -> None:
    (tmp_path / "flows").mkdir(parents=True)
    write_parquet_atomic(
        pd.DataFrame([
            {"Date": "03-Dec-2026", "category": "FII", "netValue": 50.0},
            {"Date": "2026-10-30", "category": "DII", "netValue": -10.0},
            {"Date": "not-a-date", "category": "FII", "netValue": 0.0},
        ]),
        tmp_path / "flows" / "cash_fii_dii_flows.parquet",
    )

    with UnifiedLakeEngine(tmp_path) as eng:
        fii = eng.fii_dii_flows()
        assert list(fii["Date"].dt.strftime("%Y-%m-%d")) == ["2026-10-30", "2026-12-03"]

    client = RemoteLakeClient("owner/repo", load_httpfs=False)
    try:
        raw_part = pd.DataFrame([
            {"Date": pd.Timestamp("2026-12-03"), "Client Type": "FII", "Future Index Long": 200.0},
            {"Date": pd.Timestamp("2026-10-30"), "Client Type": "FII", "Future Index Long": 100.0},
        ])
        captured_sql: list[str] = []

        def _fake_query(sql: str, params=None):  # noqa: ANN001
            captured_sql.append(sql)
            return raw_part.copy()

        with patch.object(client, "_resolve_cdn_urls_parallel", return_value=["https://cdn.example/oi_2026.parquet"]), \
             patch.object(client, "_safe_query", side_effect=_fake_query):
            oi = client.participant_oi(year=2026)
            vol = client.participant_vol(year=2026)

        assert all("ORDER BY Date ASC" in q for q in captured_sql)
        assert list(oi["Date"].dt.strftime("%Y-%m-%d")) == ["2026-10-30", "2026-12-03"]
        assert list(vol["Date"].dt.strftime("%Y-%m-%d")) == ["2026-10-30", "2026-12-03"]
    finally:
        client.close()
