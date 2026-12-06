"""PASS 4C tests:
1. Verified Pre-2007 Corporate Actions Seed (`corporate_actions_seed.py`, `adjuster.py`, `remote.py`).
2. Macro & FX Query API (`engine.py`, `remote.py`, `doctor.py`) + `factor_returns()` RF fallback chain.
3. Standalone CLI upgrades (`cli.py`: `macro` backfill dataset + `datalake financials <SYMBOL> [--comprehensive]`).
"""

from __future__ import annotations

import asyncio
import json
import sys
import types
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

import numpy as np
import pandas as pd
import pytest

from datalake.adjuster import OHLCVAdjuster
from datalake.cli import BACKFILL_DATASETS, run_backfill
from datalake.cli import main as cli_main
from datalake.config import LakeConfig, today_ist
from datalake.corporate_actions_seed import get_seed_actions
from datalake.doctor import LakeDoctor
from datalake.engine import UnifiedLakeEngine
from datalake.remote import RemoteLakeClient
from datalake.storage import write_parquet_atomic

# =============================================================================
# 1. Verified Pre-2007 Corporate Actions Seed (seed + adjuster + remote)
# =============================================================================


class TestCorporateActionsSeed:
    def test_seed_entries_match_nse_bse_and_aliases(self) -> None:
        infy_nse = get_seed_actions("INFY", "NSE")
        assert len(infy_nse) == 2
        assert list(infy_nse["ExDate"].dt.strftime("%Y-%m-%d")) == ["2000-01-27", "2004-07-01"]
        assert list(infy_nse["ShareMultiplier"]) == [2.0, 4.0]

        # Old NSE alias INFOSYSTCH and BSE scrip 500209 must resolve to the same INFY seed rows
        assert len(get_seed_actions("INFOSYSTCH", "NSE")) == 2
        assert len(get_seed_actions("500209", "BSE")) == 2

        mm_nse = get_seed_actions("M&M", "NSE")
        assert len(mm_nse) == 1
        assert mm_nse.iloc[0]["ExDate"] == pd.Timestamp("2005-09-01")
        assert mm_nse.iloc[0]["ShareMultiplier"] == 2.0
        assert len(get_seed_actions("500520", "BSE")) == 1

        tcs_bse = get_seed_actions("532540", "BSE")
        assert len(tcs_bse) == 1
        assert tcs_bse.iloc[0]["ExDate"] == pd.Timestamp("2006-07-28")
        assert tcs_bse.iloc[0]["ShareMultiplier"] == 2.0

        assert get_seed_actions("RELIANCE", "NSE").empty
        assert get_seed_actions("500325", "BSE").empty

    def test_adjuster_merges_seed_and_never_double_counts_within_5_days(self, tmp_path: Path) -> None:
        (tmp_path / "actions").mkdir(parents=True)
        # Exchange Parquet already has TCS 2006-07-27 (1 day off from 2006-07-28 seed) -> must NOT double-count!
        write_parquet_atomic(
            pd.DataFrame(
                {
                    "symbol": ["TCS", "INFY"],
                    "ExDate": [pd.Timestamp("2006-07-27"), pd.Timestamp("2015-06-15")],
                    "ActionType": ["BONUS", "BONUS"],
                    "DividendPerShareRs": [0.0, 0.0],
                    "ShareMultiplier": [2.0, 2.0],
                }
            ),
            tmp_path / "actions" / "nse_corporate_actions.parquet",
        )

        adj = OHLCVAdjuster(tmp_path)
        tcs_act = adj.get_symbol_actions("TCS", exchange="NSE")
        assert len(tcs_act) == 1
        assert float(tcs_act.iloc[0]["ShareMultiplier"]) == 2.0

        # INFY Parquet only has 2015 bonus -> both pre-2007 seed actions must be merged in
        infy_act = adj.get_symbol_actions("INFY", exchange="NSE")
        assert list(infy_act["ExDate"].dt.strftime("%Y-%m-%d")) == ["2000-01-27", "2004-07-01", "2015-06-15"]
        assert list(infy_act["ShareMultiplier"]) == [2.0, 4.0, 2.0]

        # Apply adjustments to synthetic INFY series spanning 2004-06-30 -> 2004-07-01 (3:1 bonus -> 4x drop)
        raw_df = pd.DataFrame(
            {
                "Date": [pd.Timestamp("2004-06-30"), pd.Timestamp("2004-07-01")],
                "Open": [5520.0, 1400.0],
                "High": [5560.0, 1420.0],
                "Low": [5480.0, 1390.0],
                "Close": [5524.0, 1408.0],
                "PrevClose": [5500.0, 1381.0],
                "Volume": [100000.0, 400000.0],
                "TurnoverValue": [552400000.0, 563200000.0],
            }
        )
        out = adj.apply_adjustments(raw_df, "INFY", exchange="NSE", auto_adjust=False)
        # Pre-bonus close 5524 / 4 = 1381 vs post-bonus 1408 -> +1.95% return (no -74.5% jump!)
        pct = float(out["Adj Close"].pct_change().iloc[-1])
        assert abs(pct) < 0.05
        assert float(out.loc[1, "Stock Splits"]) == 4.0

    def test_remote_pack_and_httpfs_apply_seed_without_double_count(self) -> None:
        cli = RemoteLakeClient("user/bfinance-datalake", load_httpfs=False)
        try:
            # 1. Precomputed pack path (Adj Close already present, TCS 2006-07-28 missing)
            pack_df = pd.DataFrame(
                {
                    "Date": [pd.Timestamp("2006-07-27"), pd.Timestamp("2006-07-28")],
                    "Close": [1900.0, 950.0],
                    "PrevClose": [1890.0, 950.0],
                    "TurnoverValue": [1e9, 1e9],
                    "Adj Close": [300.0, 150.0],
                    "Stock Splits": [0.0, 0.0],
                }
            )
            fake_idx = {
                "current_year": 2026,
                "tickers": {"TCS": {"hist": [0, 100]}},
                "aliases": {},
                "bse_to_symbol": {},
                "isin_to_symbol": {},
            }
            with (
                patch.object(cli, "_load_ticker_index", return_value=fake_idx),
                patch.object(cli, "_fetch_pack_slice", return_value=pack_df),
            ):
                res = cli._try_pack_history("TCS", 2006, 2006, "NSE", None, auto_adjust=False)
            assert res is not None
            assert float(res.loc[0, "Adj Close"]) == pytest.approx(150.0, rel=1e-4)
            assert float(res.loc[1, "Adj Close"]) == pytest.approx(150.0, rel=1e-4)
            assert float(res.loc[1, "Stock Splits"]) == 2.0

            # 2. If Stock Splits ALREADY recorded on 2006-07-28, must NOT double-count!
            already_adj_df = pack_df.copy()
            already_adj_df["Adj Close"] = [150.0, 150.0]
            already_adj_df["Stock Splits"] = [0.0, 2.0]
            with (
                patch.object(cli, "_load_ticker_index", return_value=fake_idx),
                patch.object(cli, "_fetch_pack_slice", return_value=already_adj_df),
            ):
                res2 = cli._try_pack_history("TCS", 2006, 2006, "NSE", None, auto_adjust=False)
            assert res2 is not None
            assert float(res2.loc[0, "Adj Close"]) == pytest.approx(150.0, rel=1e-4)
            assert float(res2.loc[1, "Stock Splits"]) == 2.0

            # 3. _httpfs_history path for M&M (2005-09-01 1:1 bonus)
            mm_raw = pd.DataFrame(
                {
                    "Date": [pd.Timestamp("2005-08-31"), pd.Timestamp("2005-09-01")],
                    "Symbol": ["M&M", "M&M"],
                    "Series": ["EQ", "EQ"],
                    "Open": [720.0, 360.0],
                    "High": [725.0, 365.0],
                    "Low": [715.0, 355.0],
                    "Close": [720.0, 360.0],
                    "PrevClose": [710.0, 360.0],
                    "Volume": [10000.0, 20000.0],
                    "TurnoverValue": [7200000.0, 7200000.0],
                }
            )
            with (
                patch.object(cli, "_ensure_httpfs"),
                patch.object(cli, "_equity_urls_for_range", return_value=["https://cdn.example/nse_cm_2005.parquet"]),
                patch.object(cli, "_safe_query", return_value=mm_raw),
                patch.object(cli, "corporate_actions", return_value=pd.DataFrame()),
            ):
                mm_out = cli._httpfs_history("M&M", 2005, 2005, "NSE", None, auto_adjust=True)
            assert len(mm_out) == 2
            assert float(mm_out.loc[0, "Adj Close"]) == pytest.approx(360.0, rel=1e-4)
            assert float(mm_out.loc[1, "Adj Close"]) == pytest.approx(360.0, rel=1e-4)
            assert float(mm_out.loc[1, "Stock Splits"]) == 2.0
        finally:
            cli.close()


# =============================================================================
# 2. Macro & FX Query API (engine, remote, doctor) + factor_returns RF fallback
# =============================================================================


class TestMacroFxAndFactorReturns:
    def test_engine_fx_macro_views_and_factor_returns_rf_fallback(self, tmp_path: Path) -> None:
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()
        (tmp_path / "macro").mkdir(parents=True, exist_ok=True)

        fx_df = pd.DataFrame(
            {
                "Date": [pd.Timestamp("2005-01-03"), pd.Timestamp("2015-01-05"), pd.Timestamp("2025-01-06")],
                "USDINR": [43.5, 63.3, 85.8],
                "EURINR": [58.1, 75.5, 88.9],
            }
        )
        write_parquet_atomic(fx_df, tmp_path / "macro" / "fx_rates_inr.parquet")

        macro_df = pd.DataFrame(
            {
                "Date": [pd.Timestamp("2005-01-01"), pd.Timestamp("2008-01-01"), pd.Timestamp("2010-01-01")],
                "IndiaShortRate_Pct": [5.5, np.nan, 7.2],
                "RBIRepo_Pct": [6.0, 8.0, 6.25],
            }
        )
        write_parquet_atomic(macro_df, tmp_path / "macro" / "india_macro_rates.parquet")

        # Synthetic NIFTY 500 + NIFTY 1D RATE INDEX (only present from 2011-01-03 onward)
        dates = pd.to_datetime(["2005-01-03", "2005-01-04", "2008-01-02", "2011-01-03", "2011-01-04"])
        idx_rows = []
        for i, d in enumerate(dates):
            idx_rows.append({"Date": d, "IndexName": "NIFTY 500", "Close": 1000.0 + i * 10.0, "TRI": 1000.0 + i * 10.0})
        # NIFTY 1D RATE INDEX starts 2011-01-03 -> return available on 2011-01-04
        idx_rows.append({"Date": pd.Timestamp("2011-01-03"), "IndexName": "NIFTY 1D RATE INDEX", "Close": 1000.0, "TRI": 1000.0})
        idx_rows.append({"Date": pd.Timestamp("2011-01-04"), "IndexName": "NIFTY 1D RATE INDEX", "Close": 1000.5, "TRI": 1000.5})
        write_parquet_atomic(pd.DataFrame(idx_rows), tmp_path / "indices" / "nifty_30y_ohlc_tri_pe.parquet")

        with UnifiedLakeEngine(tmp_path) as eng:
            # 1. Direct query methods + date filtering
            fx_all = eng.fx_rates()
            assert len(fx_all) == 3
            fx_sub = eng.fx_rates(start="2010-01-01", end="2020-01-01")
            assert len(fx_sub) == 1
            assert float(fx_sub.iloc[0]["USDINR"]) == pytest.approx(63.3)
            assert eng.fx_rates(start="2025-01-01", end="2020-01-01").empty

            mac_sub = eng.macro_rates(start="2008-01-01")
            assert len(mac_sub) == 2

            # 2. DuckDB views `fx_rates` and `macro_rates`
            sql_fx = eng.sql("SELECT COUNT(*) AS n FROM fx_rates")
            sql_mac = eng.sql("SELECT MAX(RBIRepo_Pct) AS max_repo FROM macro_rates")
            assert int(sql_fx.iloc[0]["n"]) == 3
            assert float(sql_mac.iloc[0]["max_repo"]) == pytest.approx(8.0)

            # 3. factor_returns() RF fallback chain:
            #    2005-01-04 -> IndiaShortRate_Pct = 5.5%
            #    2008-01-02 -> IndiaShortRate_Pct is NaN -> RBIRepo_Pct = 8.0%
            #    2011-01-04 -> NIFTY 1D RATE INDEX return = 0.0005
            fr = eng.factor_returns(start="2005-01-01", end="2011-01-10")
            assert float(fr.loc[pd.Timestamp("2005-01-04"), "RF"]) == pytest.approx(
                round((1.0 + 0.055) ** (1.0 / 252.0) - 1.0, 6), abs=1e-6
            )
            assert float(fr.loc[pd.Timestamp("2008-01-02"), "RF"]) == pytest.approx(
                round((1.0 + 0.08) ** (1.0 / 252.0) - 1.0, 6), abs=1e-6
            )
            assert float(fr.loc[pd.Timestamp("2011-01-04"), "RF"]) == pytest.approx(0.0005, abs=1e-6)

            # 4. When macro file is absent, falls back to flat 6.6%
            (tmp_path / "macro" / "india_macro_rates.parquet").unlink()
            fr_flat = eng.factor_returns(start="2005-01-01", end="2008-12-31")
            expected_flat = round((1.0 + 0.066) ** (1.0 / 252.0) - 1.0, 6)
            assert float(fr_flat.loc[pd.Timestamp("2005-01-04"), "RF"]) == pytest.approx(expected_flat, abs=1e-6)

    def test_remote_fx_and_macro_rates(self, tmp_path: Path) -> None:
        fx_p = tmp_path / "fx_rates_inr.parquet"
        mac_p = tmp_path / "india_macro_rates.parquet"
        write_parquet_atomic(
            pd.DataFrame({"Date": [pd.Timestamp("2024-01-02"), pd.Timestamp("2025-01-02")], "USDINR": [83.2, 85.7]}),
            fx_p,
        )
        write_parquet_atomic(
            pd.DataFrame({"Date": [pd.Timestamp("2024-01-02"), pd.Timestamp("2025-01-02")], "RBIRepo_Pct": [6.5, 6.25]}),
            mac_p,
        )

        cli = RemoteLakeClient("user/bfinance-datalake", load_httpfs=False)
        try:
            with (
                patch.object(cli, "_ensure_httpfs"),
                patch.object(cli, "_resolve_cdn_url", side_effect=[fx_p.as_posix(), mac_p.as_posix()]),
            ):
                fx = cli.fx_rates(start="2025-01-01")
                mac = cli.macro_rates(end="2024-12-31")
            assert len(fx) == 1 and float(fx.iloc[0]["USDINR"]) == pytest.approx(85.7)
            assert len(mac) == 1 and float(mac.iloc[0]["RBIRepo_Pct"]) == pytest.approx(6.5)
        finally:
            cli.close()

    def test_doctor_audit_completeness_includes_macro_category(self, tmp_path: Path) -> None:
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()
        doc = LakeDoctor(cfg)

        rep_missing = doc.audit_completeness(start_year=2025, end_year=2026)
        assert "macro" in rep_missing["datasets"]
        assert rep_missing["datasets"]["macro"]["status"] == "missing"

        today = today_ist()
        recent_dt = today - timedelta(days=1)
        (tmp_path / "macro").mkdir(parents=True, exist_ok=True)
        write_parquet_atomic(
            pd.DataFrame({"Date": [pd.Timestamp(recent_dt)], "USDINR": [86.0]}),
            tmp_path / "macro" / "fx_rates_inr.parquet",
        )
        rep_ok = doc.audit_completeness(start_year=today.year, end_year=today.year)
        assert rep_ok["datasets"]["macro"]["status"] == "healthy"
        assert rep_ok["datasets"]["macro"]["files"] == 1
        assert rep_ok["datasets"]["macro"]["row_count"] == 1


# =============================================================================
# 3. Standalone CLI upgrades (`macro` backfill + `datalake financials`)
# =============================================================================


class TestPass4cCliUpgrades:
    def test_backfill_datasets_includes_macro_and_lazy_imports_macro_scraper(self, tmp_path: Path) -> None:
        assert "macro" in BACKFILL_DATASETS

        cfg = LakeConfig(root_dir=tmp_path)

        class _FakeHTTP:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return None

        # 1. When datalake.scrapers.macro is available, MacroScraper.sync_all is awaited
        sync_all_mock = AsyncMock()
        fake_mod = types.ModuleType("datalake.scrapers.macro")

        class _FakeMacroScraper:
            def __init__(self, http, state, c):
                self.http = http
                self.state = state
                self.cfg = c

            async def sync_all(self, start_date=None, end_date=None, force=False):
                await sync_all_mock(start_date=start_date, end_date=end_date, force=force)

        fake_mod.MacroScraper = _FakeMacroScraper  # type: ignore[attr-defined]

        with (
            patch.dict(sys.modules, {"datalake.scrapers.macro": fake_mod}),
            patch("datalake.cli.ResilientHTTPClient", return_value=_FakeHTTP()),
            patch("datalake.cli._resolve_published_eod_end", new_callable=AsyncMock, return_value=date(2025, 12, 31)),
        ):
            asyncio.run(
                run_backfill(
                    cfg,
                    start=date(2020, 1, 1),
                    end=date(2025, 12, 31),
                    include_fo=False,
                    include_amfi_history=False,
                    force=True,
                    datasets={"macro"},
                )
            )
        sync_all_mock.assert_awaited_once_with(start_date=date(2020, 1, 1), end_date=date(2025, 12, 31), force=True)

        # 2. CLI parser accepts `--datasets macro`
        with patch("datalake.cli.run_backfill", new_callable=AsyncMock) as mock_bf, patch("datalake.cli.print_status"):
            cli_main(["--data-dir", str(tmp_path), "backfill", "--datasets", "macro"])
            mock_bf.assert_awaited_once()
            assert mock_bf.call_args.kwargs["datasets"] == {"macro"}

    def test_cli_financials_subcommand_standard_and_comprehensive(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()
        write_parquet_atomic(
            pd.DataFrame(
                {
                    "Symbol": ["RELIANCE"],
                    "PeriodEnd": ["2025-03-31"],
                    "PeriodType": ["Annual"],
                    "NatureOfReport": ["Consolidated"],
                    "Sales_Cr": [950000.0],
                    "NetProfit_Cr": [75000.0],
                    "TotalAssets_Cr": [1750000.0],
                    "OperatingCashFlow_Cr": [155000.0],
                }
            ),
            tmp_path / "fundamentals" / "xbrl_financials.parquet",
        )

        class _FakeHTTP:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return None

        with (
            patch("datalake.cli.ResilientHTTPClient", return_value=_FakeHTTP()),
            patch("datalake.scrapers.xbrl.XBRLScraper") as mock_xbrl_cls,
        ):
            inst = mock_xbrl_cls.return_value
            inst.sync_symbol_financials_nse = AsyncMock()
            inst.sync_symbol_financials_bse = AsyncMock()
            inst._resolve_bse_scrip_for_symbol = lambda s: "500325"
            # Remove auto-mocked comprehensive hooks so fallback NSE+BSE path runs
            del inst.sync_symbol_financials_comprehensive
            del inst.sync_symbol_comprehensive

            cli_main(["--data-dir", str(tmp_path), "financials", "reliance", "--comprehensive", "--json"])
            inst.sync_symbol_financials_nse.assert_awaited_once_with("RELIANCE")
            inst.sync_symbol_financials_bse.assert_awaited_once_with("500325", "RELIANCE")

        out = capsys.readouterr().out
        rows = json.loads(out)
        assert len(rows) == 1
        assert rows[0]["Symbol"] == "RELIANCE"
        assert rows[0]["OperatingCashFlow_Cr"] == pytest.approx(155000.0)


def test_cli_financials_comprehensive_calls_sync_symbol_financials_comprehensive(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    from datalake.cli import run_financials

    class _FakeHTTP:
        async def __aenter__(self):
            return self
        async def __aexit__(self, *args):
            return None

    with (
        patch("datalake.cli.ResilientHTTPClient", return_value=_FakeHTTP()),
        patch("datalake.scrapers.xbrl.XBRLScraper") as mock_xbrl_cls,
    ):
        inst = mock_xbrl_cls.return_value
        inst.sync_symbol_financials_comprehensive = AsyncMock(return_value={"total_rows": 54})
        inst._resolve_bse_scrip_for_symbol = lambda sym: "500325"
        asyncio.run(run_financials(cfg, "RELIANCE", comprehensive=True))
        inst.sync_symbol_financials_comprehensive.assert_awaited_once_with("RELIANCE", scrip_code="500325")


def test_remote_financials_chronological_sort_and_dedup(tmp_path: Path) -> None:
    """RemoteLakeClient.financials() sorts DD-MM-YYYY / ISO PeriodEnd chronologically and deduplicates like UnifiedLakeEngine."""
    fin_p = tmp_path / "xbrl_financials.parquet"
    write_parquet_atomic(
        pd.DataFrame([
            {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "31-03-2024", "NatureOfReport": "Consolidated", "FilingDate": "2024-04-15", "Sales_Cr": 100.0},
            {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "30-06-2024", "NatureOfReport": "Standalone", "FilingDate": "2024-07-15", "Sales_Cr": 90.0},
            {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "30-06-2024", "NatureOfReport": "Consolidated", "FilingDate": "2024-07-15", "Sales_Cr": 110.0},
            {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "30-09-2024", "NatureOfReport": "Consolidated", "FilingDate": "2024-10-15", "Sales_Cr": 120.0},
            {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "31-12-2024", "NatureOfReport": "Consolidated", "FilingDate": "2025-01-15", "Sales_Cr": 130.0},
        ]),
        fin_p,
    )

    cli = RemoteLakeClient("user/bfinance-datalake", load_httpfs=False, use_pack=False)
    try:
        with patch.object(cli, "_ensure_httpfs"), patch.object(cli, "_resolve_cdn_url", return_value=fin_p.as_posix()):
            df = cli.financials("TCS", period_type="Quarterly", use_pack=False)
        assert list(df["PeriodEnd"]) == ["31-03-2024", "30-06-2024", "30-09-2024", "31-12-2024"]
        assert list(df["Sales_Cr"]) == [100.0, 110.0, 120.0, 130.0]

        # Also verify pack dossier path deduplicates & sorts chronologically
        cli.use_pack = True
        cli._dossier_cache["TCS"] = {
            "financials": pd.DataFrame([
                {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "31-12-2024", "NatureOfReport": "Consolidated", "Sales_Cr": 130.0},
                {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "30-06-2024", "NatureOfReport": "Consolidated", "Sales_Cr": 110.0},
                {"Symbol": "TCS", "PeriodType": "Quarterly", "PeriodEnd": "31-03-2024", "NatureOfReport": "Consolidated", "Sales_Cr": 100.0},
            ])
        }
        pack_df = cli.financials("TCS", period_type="Quarterly", use_pack=True)
        assert list(pack_df["PeriodEnd"]) == ["31-03-2024", "30-06-2024", "31-12-2024"]
    finally:
        cli.close()


def test_remote_corporate_actions_merges_bse_nse_fallback_and_seed() -> None:
    """RemoteLakeClient.corporate_actions() merges BSE->NSE split fallback and pre-2007 seed actions without double-counting."""
    cli = RemoteLakeClient("user/bfinance-datalake", load_httpfs=False, use_pack=True)
    bse_idx = {
        "tickers": {"500209": {"meta": {"symbol": "INFY", "bse_code": "500209", "isin": "INE009A01021"}}},
        "aliases": {},
        "bse_to_symbol": {},
        "isin_to_symbol": {"INE009A01021": "500209"},
    }
    nse_idx = {
        "tickers": {"INFY": {"meta": {"bse_code": "500209", "isin": "INE009A01021"}}},
        "aliases": {"INFOSYSTCH": "INFY"},
        "bse_to_symbol": {"500209": "INFY"},
        "isin_to_symbol": {"INE009A01021": "INFY"},
    }
    cli._ticker_index_loaded = True
    cli._ticker_index = nse_idx
    cli._ticker_index_loaded_nse = True
    cli._ticker_index_nse = nse_idx
    cli._ticker_index_loaded_bse = True
    cli._ticker_index_bse = bse_idx

    # BSE dossier has 2015 bonus & dividend, missing 2006-07-13 NSE bonus and pre-2007 INFY seed (2000-01-27, 2004-07-01)
    cli._dossier_cache["500209"] = {
        "actions_bse": pd.DataFrame([
            {"scrip_code": "500209", "ExDate": "2015-06-15", "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
            {"scrip_code": "500209", "ExDate": "2020-05-01", "ActionType": "DIVIDEND", "DividendPerShareRs": 12.0, "ShareMultiplier": 1.0},
        ])
    }
    cli._dossier_cache["INFY"] = {
        "actions": pd.DataFrame([
            {"symbol": "INFY", "ExDate": "2006-07-13", "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
            {"symbol": "INFY", "ExDate": "2015-06-16", "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
        ])
    }

    try:
        bse_ca = cli.corporate_actions("500209", exchange="BSE", use_pack=True)
        ex_dates = set(bse_ca["ExDate"].dt.strftime("%Y-%m-%d"))
        assert {"2000-01-27", "2004-07-01", "2006-07-13", "2015-06-15", "2020-05-01"}.issubset(ex_dates)
        # 2015-06-16 NSE bonus within 5d of BSE 2015-06-15 must not double-count
        assert "2015-06-16" not in ex_dates

        nse_ca = cli.corporate_actions("INFY", exchange="NSE", use_pack=True)
        nse_dates = set(nse_ca["ExDate"].dt.strftime("%Y-%m-%d"))
        assert {"2000-01-27", "2004-07-01", "2006-07-13", "2015-06-16"}.issubset(nse_dates)
    finally:
        cli.close()
