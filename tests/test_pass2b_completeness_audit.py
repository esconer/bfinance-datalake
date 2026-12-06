"""PASS 2B tests:
1. Participant OI/Vol 14-column NUMERIC_FLOAT_COLS & LakeDoctor schema healing (drop Unnamed:, coerce strings).
2. LakeDoctor.audit_completeness across all 17 dataset categories (missing_years, schema_variants, staleness, nse_sme_master < 50).
3. CLI upgrades: `datalake audit [--start-year] [--strict] [--json]`, backfill `--start` default 2000-01-01,
   seed-cloud `--start-year` default 2000, removal of 365-day concalls clamp, `--datasets` filter.
4. sync.build_manifest() recognizing `"Year"` fallback for `documents/annual_reports.parquet`.
"""

from __future__ import annotations

import asyncio
import json
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pandas as pd
import pytest

from datalake.cli import BACKFILL_DATASETS, run_backfill
from datalake.cli import main as cli_main
from datalake.config import LakeConfig, today_ist
from datalake.doctor import LakeDoctor
from datalake.storage import NUMERIC_FLOAT_COLS, read_table_safe, sanitize_for_parquet, write_parquet_atomic
from datalake.sync import build_manifest

PARTICIPANT_NUM_COLS = [
    "Future Index Long",
    "Future Index Short",
    "Future Stock Long",
    "Future Stock Short",
    "Option Index Call Long",
    "Option Index Put Long",
    "Option Index Call Short",
    "Option Index Put Short",
    "Option Stock Call Long",
    "Option Stock Put Long",
    "Option Stock Call Short",
    "Option Stock Put Short",
    "Total Long Contracts",
    "Total Short Contracts",
]

ALL_22_CATEGORIES = {
    "equities_nse",
    "equities_bse",
    "fo_nse",
    "fo_bse",
    "fo_ban_list",
    "indices_30y",
    "indices_daily",
    "amfi_nav",
    "amfi_monthly_aum",
    "participant_oi",
    "participant_vol",
    "cash_fii_dii",
    "fpi_monthly_flows",
    "bulk_block_deals",
    "insider_pit",
    "short_selling",
    "xbrl_financials",
    "shareholding",
    "corporate_actions",
    "universe_masters",
    "macro_fx",
    "macro_rates",
}


def _make_participant_df(dt_str: str, *, as_strings: bool = False, with_unnamed: bool = False) -> pd.DataFrame:
    rows = []
    for idx, client in enumerate(("Client", "DII", "FII", "Pro")):
        row: dict = {"Date": pd.Timestamp(dt_str), "Client Type": client}
        for c_idx, col in enumerate(PARTICIPANT_NUM_COLS):
            val = float((idx + 1) * 1000 + c_idx)
            row[col] = f"{val:,.1f}" if as_strings else val
        if with_unnamed:
            row["Unnamed: 15"] = None
            row["Unnamed: 16"] = ""
        rows.append(row)
    return pd.DataFrame(rows)


def _seed_healthy_lake_for_year(root: Path, yr: int, recent_dt: date) -> None:
    """Populate all 17 categories with fresh, single-schema data for year `yr`."""
    dt_ts = pd.Timestamp(recent_dt)
    eq_df = pd.DataFrame(
        {
            "Date": [dt_ts],
            "Exchange": ["NSE"],
            "Symbol": ["TCS"],
            "Series": ["EQ"],
            "Open": [4000.0],
            "High": [4050.0],
            "Low": [3980.0],
            "Close": [4020.0],
            "PrevClose": [4000.0],
            "Volume": [10000.0],
            "TurnoverValue": [40200000.0],
        }
    )
    write_parquet_atomic(eq_df, root / "equities" / f"nse_cm_{yr}.parquet")
    write_parquet_atomic(eq_df.assign(Exchange="BSE", InstrumentId="532540"), root / "equities" / f"bse_cm_{yr}.parquet")

    fo_df = pd.DataFrame(
        {
            "Date": [dt_ts],
            "Exchange": ["NSE"],
            "InstrumentType": ["OPTIDX"],
            "Symbol": ["NIFTY"],
            "ExpiryDate": [dt_ts + pd.Timedelta(days=7)],
            "StrikePrice": [24000.0],
            "OptionType": ["CE"],
            "Close": [120.0],
        }
    )
    write_parquet_atomic(fo_df, root / "derivatives" / f"nse_fo_{yr}.parquet")
    write_parquet_atomic(fo_df.assign(Exchange="BSE"), root / "derivatives" / f"bse_fo_{yr}.parquet")
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "Symbol": ["SAIL"]}),
        root / "derivatives" / "fo_ban_list.parquet",
    )

    idx_df = pd.DataFrame({"Date": [dt_ts], "IndexName": ["NIFTY 50"], "Close": [24000.0]})
    write_parquet_atomic(idx_df, root / "indices" / "nifty_30y_ohlc_tri_pe.parquet")
    write_parquet_atomic(idx_df, root / "indices" / f"ind_close_all_{yr}.parquet")

    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "SchemeCode": ["100001"], "NAV": [123.45]}),
        root / "mutual_funds" / f"amfi_nav_{yr}.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "Category": ["Equity"], "NetAUM_Cr": [2500000.0]}),
        root / "mutual_funds" / "amfi_monthly_aum.parquet",
    )

    p_df = _make_participant_df(recent_dt.isoformat(), as_strings=False)
    write_parquet_atomic(p_df, root / "flows" / f"fao_participant_oi_{yr}.parquet")
    write_parquet_atomic(p_df, root / "flows" / f"fao_participant_vol_{yr}.parquet")
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "Category": ["FII"], "buyValue": [100.0], "sellValue": [80.0], "netValue": [20.0]}),
        root / "flows" / "cash_fii_dii_flows.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "Equity_Cr": [1200.0], "Debt_Cr": [300.0], "Total_Cr": [1500.0]}),
        root / "flows" / "fpi_monthly_flows.parquet",
    )

    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "Symbol": ["TCS"], "Quantity": [50000.0]}),
        root / "deals" / "bulk_block_deals.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "symbol": ["TCS"], "Acquirer": ["Promoter"]}),
        root / "deals" / "insider_trading_pit.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "Symbol": ["TCS"], "Quantity": [1000.0]}),
        root / "deals" / "short_selling.parquet",
    )

    write_parquet_atomic(
        pd.DataFrame({"Symbol": ["TCS"], "PeriodEnd": [dt_ts], "Sales_Cr": [60000.0]}),
        root / "fundamentals" / "xbrl_financials.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Symbol": ["TCS"], "QuarterEnd": [dt_ts], "PromoterPct": [71.7], "PublicPct": [28.3]}),
        root / "shareholding" / "nse_shareholding_summary.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"symbol": ["TCS"], "ExDate": [dt_ts], "ActionType": ["DIVIDEND"], "DividendPerShareRs": [10.0]}),
        root / "actions" / "nse_corporate_actions.parquet",
    )

    write_parquet_atomic(
        pd.DataFrame({"SYMBOL": ["TCS", "INFY"], "ISIN NUMBER": ["INE467B01029", "INE009A01021"]}),
        root / "universe" / "nse_equity_master.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"SYMBOL": [f"SME{i}" for i in range(60)]}),
        root / "universe" / "nse_sme_master.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "USDINR": [84.5], "EURINR": [91.2], "GBPINR": [108.1], "JPYINR": [0.56]}),
        root / "macro" / "fx_rates_inr.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Date": [dt_ts], "RBIRepo_Pct": [6.5], "GSec10Y_Pct": [6.8]}),
        root / "macro" / "india_macro_rates.parquet",
    )


# =============================================================================
# 1. Participant OI/Vol schema healing (storage.py & doctor.py)
# =============================================================================


class TestParticipantSchemaHealing:
    def test_all_14_participant_cols_in_numeric_float_cols(self) -> None:
        assert len(PARTICIPANT_NUM_COLS) == 14
        missing = [c for c in PARTICIPANT_NUM_COLS if c not in NUMERIC_FLOAT_COLS]
        assert missing == []

    def test_sanitize_coerces_string_participant_cols_to_float64(self) -> None:
        df = _make_participant_df("2024-06-03", as_strings=True)
        clean = sanitize_for_parquet(df)
        for col in PARTICIPANT_NUM_COLS:
            assert clean[col].dtype == "float64"
            assert float(clean[col].iloc[0]) >= 1000.0

    def test_doctor_heals_unnamed_cols_and_multi_schema_participant_oi_vol(self, tmp_path: Path) -> None:
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()

        # Write raw corrupted parquets simulating 8-schema historical drift:
        # 2022: string-typed numbers + Unnamed: 15 & Unnamed: 16
        df_2022 = _make_participant_df("2022-05-02", as_strings=True, with_unnamed=True)
        df_2022.to_parquet(cfg.root_dir / "flows" / "fao_participant_oi_2022.parquet", index=False)

        # 2023: whitespace-padded column header + int64 numbers
        df_2023 = _make_participant_df("2023-05-02", as_strings=False)
        for col in PARTICIPANT_NUM_COLS:
            df_2023[col] = df_2023[col].astype("int64")
        df_2023 = df_2023.rename(columns={"Total Short Contracts": " Total Short Contracts "})
        df_2023.to_parquet(cfg.root_dir / "flows" / "fao_participant_oi_2023.parquet", index=False)

        # 2024: clean float64
        df_2024 = _make_participant_df("2024-05-02", as_strings=False)
        write_parquet_atomic(df_2024, cfg.root_dir / "flows" / "fao_participant_oi_2024.parquet")

        # Also corrupt a participant_vol file
        df_vol = _make_participant_df("2024-05-02", as_strings=True, with_unnamed=True)
        df_vol.to_parquet(cfg.root_dir / "flows" / "fao_participant_vol_2024.parquet", index=False)

        # Before healing: audit_completeness MUST flag multi-schema drift + Unnamed + string-typed numeric cols
        doc = LakeDoctor(cfg)
        before = doc.audit_completeness(start_year=2022, end_year=2024)
        assert before["datasets"]["participant_oi"]["schema_variants"] == 3
        assert before["datasets"]["participant_oi"]["status"] == "degraded"
        assert any("Multi-schema drift" in msg for msg in before["datasets"]["participant_oi"]["issues"])
        assert any("Unnamed:" in msg for msg in before["datasets"]["participant_oi"]["issues"])

        # Heal via LakeDoctor
        doc.run_full_check_and_repair()
        assert doc.last_schemas_healed >= 3

        # Verify all 3 OI partitions + vol partition are clean float64 with no Unnamed: cols
        for yr in (2022, 2023, 2024):
            healed = read_table_safe(cfg.root_dir / "flows" / f"fao_participant_oi_{yr}.parquet")
            assert not any(str(c).startswith("Unnamed:") for c in healed.columns)
            for col in PARTICIPANT_NUM_COLS:
                assert col in healed.columns
                assert pd.api.types.is_float_dtype(healed[col])

        healed_vol = read_table_safe(cfg.root_dir / "flows" / "fao_participant_vol_2024.parquet")
        assert not any(str(c).startswith("Unnamed:") for c in healed_vol.columns)
        for col in PARTICIPANT_NUM_COLS:
            assert pd.api.types.is_float_dtype(healed_vol[col])

        # After healing: schema_variants == 1 and status == "healthy"
        after = doc.audit_completeness(start_year=2022, end_year=2024)
        assert after["datasets"]["participant_oi"]["schema_variants"] == 1
        assert after["datasets"]["participant_oi"]["status"] == "healthy"
        assert after["datasets"]["participant_oi"]["issues"] == []


# =============================================================================
# 2. LakeDoctor.audit_completeness (all 17 categories & concrete issues)
# =============================================================================


class TestCompletenessAudit:
    def test_empty_lake_reports_all_22_categories_missing(self, tmp_path: Path) -> None:
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()
        report = LakeDoctor(cfg).audit_completeness(start_year=2000, end_year=2026)

        assert set(report["datasets"].keys()) == ALL_22_CATEGORIES
        assert report["summary"]["total_datasets"] == 22
        assert report["summary"]["missing"] == 22
        assert report["summary"]["healthy"] == 0
        assert report["summary"]["p0_issue_count"] >= 22

        # Verify inception-aware missing_years:
        # equities_nse starts 2000 -> 27 years (2000..2026)
        assert report["datasets"]["equities_nse"]["missing_years"][0] == 2000
        assert report["datasets"]["equities_nse"]["missing_years"][-1] == 2026
        # equities_bse starts 2006
        assert report["datasets"]["equities_bse"]["missing_years"][0] == 2006
        # fo_bse starts 2024 -> [2024, 2025, 2026]
        assert report["datasets"]["fo_bse"]["missing_years"] == [2024, 2025, 2026]
        # participant_oi starts 2012
        assert report["datasets"]["participant_oi"]["missing_years"][0] == 2012

    def test_healthy_lake_and_specific_degradation_flags(self, tmp_path: Path) -> None:
        today = today_ist()
        yr = today.year
        recent_dt = today - timedelta(days=1) if today.month > 1 or today.day > 1 else today
        if recent_dt.year != yr:
            recent_dt = date(yr, 1, 1)

        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()
        _seed_healthy_lake_for_year(tmp_path, yr, recent_dt)

        doc = LakeDoctor(cfg)
        rep = doc.audit_completeness(start_year=yr, end_year=yr)
        assert rep["summary"]["healthy"] == 22, f"Unexpected issues: {rep['p0_issues']}"
        assert rep["summary"]["degraded"] == 0
        assert rep["summary"]["missing"] == 0
        assert rep["summary"]["p0_issue_count"] == 0

        # Inject concrete issue 1: nse_sme_master < 50 rows
        write_parquet_atomic(
            pd.DataFrame({"SYMBOL": [f"SME{i}" for i in range(12)]}),
            tmp_path / "universe" / "nse_sme_master.parquet",
        )
        # Inject concrete issue 2: stale cash_fii_dii (> 30 days old)
        stale_dt = today - timedelta(days=45)
        write_parquet_atomic(
            pd.DataFrame({"Date": [pd.Timestamp(stale_dt)], "Category": ["FII"], "netValue": [10.0]}),
            tmp_path / "flows" / "cash_fii_dii_flows.parquet",
        )

        rep2 = doc.audit_completeness(start_year=yr, end_year=yr)
        assert rep2["datasets"]["universe_masters"]["status"] == "degraded"
        assert any("nse_sme_master" in i and "< 50" in i for i in rep2["datasets"]["universe_masters"]["issues"])
        assert rep2["datasets"]["cash_fii_dii"]["status"] == "degraded"
        assert any("Stale data" in i for i in rep2["datasets"]["cash_fii_dii"]["issues"])
        assert rep2["summary"]["p0_issue_count"] >= 2


# =============================================================================
# 3. Standalone CLI upgrades (audit, backfill defaults/datasets, concalls, seed-cloud)
# =============================================================================


class TestCliUpgrades:
    def test_cli_audit_json_and_strict_exit_codes(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        today = today_ist()
        yr = today.year
        recent_dt = today - timedelta(days=1) if today.month > 1 or today.day > 1 else today
        if recent_dt.year != yr:
            recent_dt = date(yr, 1, 1)

        # Empty lake -> --strict exits 1, --json emits valid JSON
        with pytest.raises(SystemExit) as exc:
            cli_main(["--data-dir", str(tmp_path / "empty"), "audit", "--start-year", "2000", "--strict", "--json"])
        assert exc.value.code == 1
        payload = json.loads(capsys.readouterr().out)
        assert set(payload["datasets"].keys()) == ALL_22_CATEGORIES
        assert payload["summary"]["p0_issue_count"] > 0

        # Healthy lake -> --strict exits 0
        healthy_dir = tmp_path / "healthy"
        LakeConfig(root_dir=healthy_dir).ensure_dirs()
        _seed_healthy_lake_for_year(healthy_dir, yr, recent_dt)
        cli_main(["--data-dir", str(healthy_dir), "audit", "--start-year", str(yr), "--end-year", str(yr), "--strict"])
        out = capsys.readouterr().out
        assert "22 healthy" in out

    def test_cli_backfill_and_seed_cloud_defaults_and_datasets_validation(self, tmp_path: Path) -> None:
        # backfill --start defaults to 2000-01-01
        with patch("datalake.cli.run_backfill", new_callable=AsyncMock) as mock_bf, patch("datalake.cli.print_status"):
            cli_main(["--data-dir", str(tmp_path), "backfill", "--datasets", "equities,participant_oi"])
            mock_bf.assert_awaited_once()
            _, start_dt, _, _, _ = mock_bf.call_args.args
            assert start_dt == date(2000, 1, 1)
            assert mock_bf.call_args.kwargs["datasets"] == {"equities", "participant_oi"}

        # unknown dataset -> argparse SystemExit(2)
        with pytest.raises(SystemExit) as exc_bad:
            cli_main(["--data-dir", str(tmp_path), "backfill", "--datasets", "equities,bogus_ds"])
        assert exc_bad.value.code == 2

        # seed-cloud --start-year defaults to 2000
        with patch("datalake.cli.run_seed_cloud", new_callable=AsyncMock) as mock_sc, patch("datalake.cli.print_status"):
            cli_main(["--data-dir", str(tmp_path), "seed-cloud"])
            mock_sc.assert_awaited_once()
            _, sy, ey, _ = mock_sc.call_args.args
            assert sy == 2000
            assert ey == 2015

        assert {
            "equities", "fo", "indices", "amfi", "participant_oi",
            "participant_vol", "deals", "insider_pit", "actions", "xbrl", "macro",
        } == BACKFILL_DATASETS

    def test_run_backfill_datasets_filter_and_unclamped_concalls(self, tmp_path: Path) -> None:
        cfg = LakeConfig(root_dir=tmp_path)

        class _FakeHTTP:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return None

        with (
            patch("datalake.cli.ResilientHTTPClient", return_value=_FakeHTTP()),
            patch("datalake.cli._resolve_published_eod_end", new_callable=AsyncMock, return_value=date(2025, 12, 31)),
            patch("datalake.cli.UniverseAndActionsScraper") as mock_univ_cls,
            patch("datalake.cli.IndicesScraper") as mock_idx_cls,
            patch("datalake.cli.EquityEODScraper") as mock_eq_cls,
            patch("datalake.cli.DerivativesEODScraper") as mock_fo_cls,
            patch("datalake.cli.FundsAndFlowsScraper") as mock_ff_cls,
            patch("datalake.cli.DealsAndDocumentsScraper") as mock_dd_cls,
            patch("datalake.cli.XBRLScraper") as mock_xbrl_cls,
        ):
            for cls in (mock_univ_cls, mock_idx_cls, mock_eq_cls, mock_fo_cls, mock_ff_cls, mock_dd_cls, mock_xbrl_cls):
                inst = cls.return_value
                for meth in (
                    "sync_security_masters",
                    "sync_corporate_actions",
                    "backfill_30y_bulk",
                    "sync_daily_snapshots",
                    "sync_range",
                    "sync_participant_oi",
                    "sync_participant_vol",
                    "sync_cash_fii_dii_daily",
                    "backfill_historical_fii_dii",
                    "sync_bulk_and_block_deals",
                    "sync_bse_bulk_block_deals",
                    "backfill_historical_bulk_block_deals",
                    "sync_insider_trading_pit",
                    "sync_concalls_and_presentations",
                    "sync_recent_market_financials_nse",
                    "sync_amfi_daily",
                    "backfill_amfi_history",
                ):
                    setattr(inst, meth, AsyncMock())

            # Run ONLY `deals` from 2010-01-01 -> 2025-12-31
            asyncio.run(
                run_backfill(
                    cfg,
                    start=date(2010, 1, 1),
                    end=date(2025, 12, 31),
                    include_fo=True,
                    include_amfi_history=True,
                    datasets={"deals"},
                )
            )

            # Concalls MUST receive start_date=2010-01-01 (no 365-day clamp!)
            mock_dd_cls.return_value.sync_concalls_and_presentations.assert_awaited_once_with(
                start_date=date(2010, 1, 1),
                end_date=date(2025, 12, 31),
            )
            mock_dd_cls.return_value.sync_bse_bulk_block_deals.assert_awaited_once()
            mock_dd_cls.return_value.backfill_historical_fii_dii.assert_awaited_once_with(
                start_year=2010,
                end_year=2025,
            )
            # Non-selected datasets must NOT have been called
            mock_eq_cls.return_value.sync_range.assert_not_awaited()
            mock_fo_cls.return_value.sync_range.assert_not_awaited()
            mock_univ_cls.return_value.sync_security_masters.assert_not_awaited()
            mock_idx_cls.return_value.backfill_30y_bulk.assert_not_awaited()
            mock_ff_cls.return_value.sync_amfi_daily.assert_not_awaited()


# =============================================================================
# 4. sync.build_manifest() recognizes "Year" for documents/annual_reports.parquet
# =============================================================================


class TestBuildManifestYearFallback:
    def test_build_manifest_extracts_latest_date_from_annual_reports_year_column(self, tmp_path: Path) -> None:
        docs_dir = tmp_path / "documents"
        docs_dir.mkdir(parents=True)

        # Mixed NSE ("2023-2024", "2024-2025") and BSE ("2022", "2024-25") formats
        ar_df = pd.DataFrame(
            {
                "Symbol": ["TCS", "TCS", "INFY", "RELIANCE"],
                "ScripCode": ["", "", "500209", "500325"],
                "Year": ["2023-2024", "2024-2025", "2022", "2024-25"],
                "FileName": ["ar1.pdf", "ar2.pdf", "ar3.pdf", "ar4.pdf"],
                "PDFUrl": ["https://example.com/1", "https://example.com/2", "https://example.com/3", "https://example.com/4"],
            }
        )
        write_parquet_atomic(ar_df, docs_dir / "annual_reports.parquet")

        manifest = build_manifest(tmp_path)
        entry = manifest["files"]["documents/annual_reports.parquet"]
        assert entry.get("latest_date") == "2025-03-31"
        assert manifest["latest_dates"]["documents/annual_reports.parquet"] == "2025-03-31"

        # Integer Year column must NOT be parsed as 1970-01-01 nanoseconds
        ar_int_df = pd.DataFrame({"Symbol": ["TCS"], "Year": [2026], "FileName": ["ar26.pdf"]})
        ar_int_df.to_parquet(docs_dir / "annual_reports.parquet", index=False)
        manifest2 = build_manifest(tmp_path)
        assert manifest2["files"]["documents/annual_reports.parquet"].get("latest_date") == "2026-03-31"
