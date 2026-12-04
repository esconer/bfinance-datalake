from __future__ import annotations

import asyncio
import json
import sys
import threading
import urllib.error
import urllib.request
import zlib
from pathlib import Path
from unittest.mock import AsyncMock, patch

import numpy as np
import pandas as pd
import pytest

from datalake.adjuster import OHLCVAdjuster
from datalake.cli import main as cli_main
from datalake.config import LakeConfig, today_ist
from datalake.doctor import LakeDoctor, measure_turnover_unit, unexplained_price_jumps
from datalake.storage import (
    read_table_safe,
    sanitize_for_parquet,
    upsert_parquet_partition,
    write_parquet_atomic,
)
from datalake.sync import (
    _compute_curr_year_carry_factors,
    build_by_ticker_packs,
    build_compacted_equity_bundles,
    build_company_dossier_pack,
    build_fo_option_chain_snapshot,
    build_manifest,
    prepare_release_staging,
    pull_from_github_release,
)


def _make_equity_rows(
    symbol: str,
    dates: list[str],
    closes: list[float],
    *,
    exchange: str = "NSE",
    series: str = "EQ",
    instrument_id: str | None = None,
    prev_closes: list[float] | None = None,
    turnover_scale: float = 1.0,
) -> pd.DataFrame:
    rows = []
    for idx, (dt, cl) in enumerate(zip(dates, closes)):
        pc = prev_closes[idx] if prev_closes is not None else (closes[idx - 1] if idx > 0 else cl)
        vol = 10_000.0
        row = {
            "Date": pd.Timestamp(dt),
            "Exchange": exchange,
            "Symbol": symbol,
            "Series": series,
            "Open": cl * 0.99,
            "High": cl * 1.02,
            "Low": cl * 0.98,
            "Close": cl,
            "PrevClose": pc,
            "Volume": vol,
            "TurnoverValue": cl * vol * turnover_scale,
        }
        if instrument_id is not None:
            row["InstrumentId"] = instrument_id
        rows.append(row)
    return pd.DataFrame(rows)


# =============================================================================
# 1. storage.py: atomic writes, empty DFs, mixed tz/date, all-NA, custom upsert
# =============================================================================


class TestStorageEdgeCases:
    def test_atomic_write_crash_safety_preserves_existing_file(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        target = tmp_path / "equities" / "nse_cm_2025.parquet"
        orig_df = _make_equity_rows("TCS", ["2025-01-02"], [4000.0])
        write_parquet_atomic(orig_df, target)

        def _boom(*args, **kwargs):
            raise OSError("Simulated disk full mid-write")

        monkeypatch.setattr(pd.DataFrame, "to_parquet", _boom)
        with pytest.raises(OSError, match="Simulated disk full"):
            write_parquet_atomic(_make_equity_rows("TCS", ["2025-01-03"], [4100.0]), target)

        # Original file intact and no stray .tmp files left behind
        assert list(target.parent.glob("*.tmp")) == []
        recovered = read_table_safe(target)
        assert len(recovered) == 1
        assert float(recovered["Close"].iloc[0]) == 4000.0

    def test_empty_dataframes_and_nonpositive_row_group_size(self, tmp_path: Path) -> None:
        df_typed_empty = pd.DataFrame(
            {
                "Date": pd.Series(dtype="datetime64[ns]"),
                "Symbol": pd.Series(dtype="str"),
                "Close": pd.Series(dtype="float64"),
            }
        )
        p1 = tmp_path / "empty_typed.parquet"
        write_parquet_atomic(df_typed_empty, p1, row_group_size=0)
        out1 = read_table_safe(p1)
        assert out1.empty
        assert list(out1.columns) == ["Date", "Symbol", "Close"]

        p2 = tmp_path / "empty_zero_cols.parquet"
        write_parquet_atomic(pd.DataFrame(), p2, row_group_size=-5)
        assert read_table_safe(p2).empty

        assert upsert_parquet_partition(df_typed_empty, p1, dedup_cols=["Date", "Symbol"]) == 0

    def test_mixed_timezone_and_string_date_upsert_deduplication(self, tmp_path: Path) -> None:
        target = tmp_path / "mixed_tz.parquet"
        df1 = pd.DataFrame(
            {
                "Date": pd.to_datetime(["2025-01-02", "2025-01-03"]),
                "Symbol": ["TCS", "TCS"],
                "Close": [4000.0, 4050.0],
            }
        )
        assert upsert_parquet_partition(df1, target, dedup_cols=["Date", "Symbol"]) == 2

        # Upsert tz-aware IST timestamps overlapping 2025-01-03
        df2 = pd.DataFrame(
            {
                "Date": pd.to_datetime(["2025-01-03", "2025-01-06"]).tz_localize("Asia/Kolkata"),
                "Symbol": ["TCS", "TCS"],
                "Close": [4055.0, 4100.0],
            }
        )
        n = upsert_parquet_partition(df2, target, dedup_cols=["Date", "Symbol"])
        assert n == 3
        out = read_table_safe(target)
        assert pd.api.types.is_datetime64_any_dtype(out["Date"])
        assert out["Date"].dt.strftime("%Y-%m-%d").tolist() == ["2025-01-02", "2025-01-03", "2025-01-06"]
        assert float(out.loc[out["Date"] == pd.Timestamp("2025-01-03"), "Close"].iloc[0]) == 4055.0

        # Upsert ISO string dates overlapping 2025-01-06
        df3 = pd.DataFrame(
            {
                "Date": ["2025-01-06", "2025-01-07"],
                "Symbol": ["TCS", "TCS"],
                "Close": [4110.0, 4120.0],
            }
        )
        n2 = upsert_parquet_partition(df3, target, dedup_cols=["Date", "Symbol"])
        assert n2 == 4
        out2 = read_table_safe(target)
        assert pd.api.types.is_datetime64_any_dtype(out2["Date"])
        assert out2["Date"].dt.strftime("%Y-%m-%d").tolist() == [
            "2025-01-02",
            "2025-01-03",
            "2025-01-06",
            "2025-01-07",
        ]
        assert float(out2.loc[out2["Date"] == pd.Timestamp("2025-01-06"), "Close"].iloc[0]) == 4110.0

    def test_all_na_columns_and_custom_dedup_keys(self, tmp_path: Path) -> None:
        target = tmp_path / "custom_keys.parquet"
        df1 = pd.DataFrame(
            {
                "ScripCode": ["500325", "532540"],
                "QuarterEnd": ["2025-03-31", "2025-03-31"],
                "Notes": [None, None],
                "Sales_Cr": [np.nan, np.inf],
                "ExtFloat": pd.Series([pd.NA, np.inf], dtype="Float64"),
            }
        )
        assert upsert_parquet_partition(df1, target, dedup_cols=["ScripCode", "QuarterEnd"], sort_cols=["ScripCode"]) == 2
        df2 = pd.DataFrame(
            {
                "ScripCode": ["532540"],
                "QuarterEnd": ["2025-03-31"],
                "Notes": ["Updated"],
                "Sales_Cr": ["65,000.5"],
                "ExtFloat": pd.Series([12.5], dtype="Float64"),
            }
        )
        assert upsert_parquet_partition(df2, target, dedup_cols=["ScripCode", "QuarterEnd"], sort_cols=["ScripCode"]) == 2
        out = read_table_safe(target)
        assert float(out.loc[out["ScripCode"] == "532540", "Sales_Cr"].iloc[0]) == 65000.5
        assert out.loc[out["ScripCode"] == "532540", "Notes"].iloc[0] == "Updated"
        assert not np.isinf(out["Sales_Cr"].fillna(0.0)).any()

    def test_sanitize_strips_tz_from_datetimetz(self) -> None:
        df = pd.DataFrame(
            {
                "Date": pd.to_datetime(["2025-05-01"]).tz_localize("Asia/Kolkata"),
                "Symbol": ["INFY"],
                "Close": ["1,500.25"],
            }
        )
        clean = sanitize_for_parquet(df)
        assert not isinstance(clean["Date"].dtype, pd.DatetimeTZDtype)
        assert clean["Date"].iloc[0] == pd.Timestamp("2025-05-01")
        assert clean["Close"].dtype == np.float64


# =============================================================================
# 2. doctor.py: corrupt/0-byte, schema drift, Inf/NaN, year-boundary, negatives
# =============================================================================


class TestDoctorEdgeCases:
    def test_doctor_removes_corrupt_and_zero_byte_parquets_and_heals_schema_inf_negatives(self, tmp_path: Path) -> None:
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()

        # 0-byte and garbage parquet files
        (cfg.root_dir / "equities" / "nse_cm_1999.parquet").write_bytes(b"")
        (cfg.root_dir / "equities" / "nse_cm_2000.parquet").write_bytes(b"not-a-parquet")
        (cfg.root_dir / "equities" / "leftover.parquet.tmp").write_bytes(b"tmp")

        # File with NaN Close, Inf Close, negative Close, negative Volume/TurnoverValue, and string _Cr column
        df_bad = pd.DataFrame(
            {
                "Date": pd.to_datetime(["2015-01-02", "2015-01-05", "2015-01-06", "2015-01-07", "2015-01-08"]),
                "Symbol": ["TCS"] * 5,
                "Series": ["EQ"] * 5,
                "Open": [100.0, -50.0, 100.0, 100.0, 100.0],
                "High": [105.0, -40.0, 105.0, 105.0, 105.0],
                "Low": [95.0, -60.0, 95.0, 95.0, 95.0],
                "Close": [102.0, -45.0, np.nan, np.inf, 101.0],
                "PrevClose": [100.0, 102.0, 102.0, 102.0, 102.0],
                "Volume": [1000.0, 1000.0, 1000.0, 1000.0, -500.0],
                "TurnoverValue": [102000.0, 100000.0, 100000.0, 100000.0, -50500.0],
                "MarketCap_Cr": ["1,000.5", "2,000.0", "3,000.0", "4,000.0", "5,000.0"],
            }
        )
        pq_path = cfg.root_dir / "equities" / "nse_cm_2015.parquet"
        df_bad.to_parquet(pq_path, index=False)

        rep = LakeDoctor(cfg).run_full_check_and_repair()
        assert rep["tmp_files_cleaned"] == 1
        assert rep["corrupt_parquets_removed"] == 2
        assert not (cfg.root_dir / "equities" / "nse_cm_1999.parquet").exists()
        assert not (cfg.root_dir / "equities" / "nse_cm_2000.parquet").exists()

        healed = read_table_safe(pq_path)
        assert len(healed) == 2
        assert healed["Date"].dt.strftime("%Y-%m-%d").tolist() == ["2015-01-02", "2015-01-08"]
        assert pd.isna(healed.loc[healed["Date"] == pd.Timestamp("2015-01-08"), "Volume"].iloc[0])
        assert pd.isna(healed.loc[healed["Date"] == pd.Timestamp("2015-01-08"), "TurnoverValue"].iloc[0])
        assert pd.api.types.is_float_dtype(healed["MarketCap_Cr"])

    def test_unexplained_price_jumps_ignores_inf_and_handles_duplicates(self) -> None:
        df = pd.DataFrame(
            {
                "Date": pd.to_datetime(["2025-01-02", "2025-01-03", "2025-01-06", "2025-01-06"]),
                "Symbol": ["TCS", "TCS", "TCS", "TCS"],
                "Series": ["EQ", "EQ", "EQ", "EQ"],
                "Close": [100.0, np.inf, 99.0, 101.0],
                "PrevClose": [100.0, 100.0, 100.0, 100.0],
            }
        )
        jumps = unexplained_price_jumps(df)
        assert jumps.empty

    def test_audit_year_boundary_jumps_nse_multiseries_and_bse(self, tmp_path: Path) -> None:
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()

        # Corrupt actions file should not crash audit_data_quality
        (cfg.root_dir / "actions" / "nse_corporate_actions.parquet").write_bytes(b"corrupt")

        # NSE Dec 31 has BOTH EQ and BE series; Jan 1 EQ drops 50% with PrevClose step-down
        nse_2024 = pd.concat(
            [
                _make_equity_rows("TCS", ["2024-12-31"], [4000.0], exchange="NSE", series="EQ"),
                _make_equity_rows("TCS", ["2024-12-31"], [4000.0], exchange="NSE", series="BE"),
            ],
            ignore_index=True,
        )
        nse_2025 = _make_equity_rows("TCS", ["2025-01-01"], [2000.0], exchange="NSE", series="EQ", prev_closes=[2000.0])
        write_parquet_atomic(nse_2024, cfg.root_dir / "equities" / "nse_cm_2024.parquet")
        write_parquet_atomic(nse_2025, cfg.root_dir / "equities" / "nse_cm_2025.parquet")

        # BSE Dec 31 -> Jan 1 jump with InstrumentId float vs string
        bse_2024 = _make_equity_rows("RELIANCE", ["2024-12-31"], [2600.0], exchange="BSE", instrument_id="500325.0")
        bse_2025 = _make_equity_rows(
            "RELIANCE", ["2025-01-01"], [1300.0], exchange="BSE", instrument_id="500325", prev_closes=[1300.0]
        )
        write_parquet_atomic(bse_2024, cfg.root_dir / "equities" / "bse_cm_2024.parquet")
        write_parquet_atomic(bse_2025, cfg.root_dir / "equities" / "bse_cm_2025.parquet")

        quality = LakeDoctor(cfg).audit_data_quality()
        assert quality["equity_files_checked"] == 4
        assert quality["vwap_unit_anomalies"] == 0
        assert quality["unexplained_price_jumps"] == 2
        assert quality["likely_missing_actions"] == 2
        exchanges = {ex["Exchange"] for ex in quality["jump_examples"]}
        assert exchanges == {"NSE", "BSE"}

    def test_vwap_unit_violation_detection(self) -> None:
        df_lakhs = _make_equity_rows("INFY", ["2025-01-02", "2025-01-03"], [1500.0, 1520.0], turnover_scale=1e-5)
        res = measure_turnover_unit(df_lakhs)
        assert res["detected_unit"] == "lakhs"
        assert res["is_healthy"] is False
        assert res["violation_rate"] == 1.0


# =============================================================================
# 3. sync.py: manifest, bundles, dossier, FO snapshot, carry, --strict, pull
# =============================================================================


class TestSyncEndToEnd:
    def test_fo_option_chain_snapshot_preserves_iso_dates_and_fallback(self, tmp_path: Path) -> None:
        data_dir = tmp_path / "lake"
        stg_dir = tmp_path / "staging"
        (data_dir / "derivatives").mkdir(parents=True)
        yr = today_ist().year

        # ISO string dates where day <= 12 used to invert month/day under dayfirst=True!
        df_fo = pd.DataFrame(
            {
                "Date": [f"{yr}-01-12", f"{yr}-04-15"],
                "Symbol": ["NIFTY", "NIFTY"],
                "ExpiryDate": [f"{yr}-01-29", f"{yr}-04-30"],
                "StrikePrice": [24000.0, 24500.0],
                "OptionType": ["CE", "CE"],
                "Close": [100.0, 200.0],
            }
        )
        write_parquet_atomic(df_fo, data_dir / "derivatives" / f"nse_fo_{yr}.parquet")

        meta = build_fo_option_chain_snapshot(data_dir, stg_dir)
        assert meta is not None
        snap = read_table_safe(stg_dir / "snapshots__fo_option_chain_latest.parquet")
        assert snap["Date"].tolist() == [f"{yr}-04-15"]
        assert float(snap["StrikePrice"].iloc[0]) == 24500.0

    def test_company_dossier_pack_creates_staging_and_cleans_pd_na(self, tmp_path: Path) -> None:
        data_dir = tmp_path / "lake"
        stg_dir = tmp_path / "new_staging_dir"
        (data_dir / "fundamentals").mkdir(parents=True)
        df_fin = pd.DataFrame(
            {
                "Symbol": ["TCS"],
                "PeriodEnd": ["2025-03-31"],
                "Sales_Cr": pd.Series([pd.NA], dtype="Float64"),
                "Note": [pd.NA],
            }
        )
        df_fin.to_parquet(data_dir / "fundamentals" / "xbrl_financials.parquet", index=False)

        offsets = build_company_dossier_pack(data_dir, stg_dir, {})
        assert "TCS" in offsets
        pack_bytes = (stg_dir / "by_ticker__nse_dossier.pack").read_bytes()
        off, length = offsets["TCS"]
        payload = json.loads(zlib.decompress(pack_bytes[off : off + length]).decode("utf-8"))
        row = payload["financials"][0]
        assert row["Sales_Cr"] is None
        assert row["Note"] is None

    def test_compute_curr_year_carry_factors_handles_all_nat_and_split(self, tmp_path: Path) -> None:
        # 1. All-NaT Date must not crash
        adj_empty = OHLCVAdjuster(tmp_path)
        df_nat = pd.DataFrame({"Date": [pd.NaT], "Symbol": ["TCS"], "Close": [4000.0]})
        assert _compute_curr_year_carry_factors([df_nat], {}, "NSE", adj_empty) == {}

        # 2. Real 2:1 split in current year computes carry factor (0.5, 0.5)
        (tmp_path / "actions").mkdir(parents=True, exist_ok=True)
        yr = today_ist().year
        actions_df = pd.DataFrame(
            {
                "symbol": ["INFY"],
                "ExDate": [pd.Timestamp(f"{yr}-02-10")],
                "ActionType": ["SPLIT"],
                "ShareMultiplier": [2.0],
                "DividendPerShareRs": [0.0],
            }
        )
        write_parquet_atomic(actions_df, tmp_path / "actions" / "nse_corporate_actions.parquet")
        adj = OHLCVAdjuster(tmp_path)

        curr_df = pd.DataFrame(
            {
                "Date": pd.to_datetime([f"{yr}-02-09", f"{yr}-02-10"]),
                "Symbol": ["INFY", "INFY"],
                "Series": ["EQ", "EQ"],
                "Open": [2000.0, 1000.0],
                "High": [2020.0, 1020.0],
                "Low": [1980.0, 980.0],
                "Close": [2000.0, 1000.0],
                "PrevClose": [2000.0, 1000.0],
            }
        )
        carry = _compute_curr_year_carry_factors([curr_df], {}, "NSE", adj)
        assert "INFY" in carry
        p_fac, s_fac = carry["INFY"]
        assert abs(p_fac - 0.5) < 1e-6
        assert abs(s_fac - 0.5) < 1e-6

    def test_sync_pipeline_manifest_bundles_packs_and_strict_gate(self, tmp_path: Path) -> None:
        data_dir = tmp_path / "lake"
        stg_dir = tmp_path / "staging"
        cfg = LakeConfig(root_dir=data_dir)
        cfg.ensure_dirs()

        yr = today_ist().year
        hist_yr = yr - 1
        write_parquet_atomic(
            _make_equity_rows("TCS", [f"{hist_yr}-12-30", f"{hist_yr}-12-31"], [4000.0, 4020.0]),
            data_dir / "equities" / f"nse_cm_{hist_yr}.parquet",
        )
        write_parquet_atomic(
            _make_equity_rows("TCS", [f"{yr}-01-02", f"{yr}-01-03"], [4030.0, 4050.0], prev_closes=[4020.0, 4030.0]),
            data_dir / "equities" / f"nse_cm_{yr}.parquet",
        )

        # Build manifest & compacted bundles & by-ticker packs directly
        manifest = build_manifest(data_dir)
        assert manifest["file_count"] == 2
        assert f"equities/nse_cm_{yr}.parquet" in manifest["latest_dates"]

        stg_dir.mkdir(parents=True, exist_ok=True)
        bundles = build_compacted_equity_bundles(data_dir, stg_dir, manifest)
        assert "compacted__nse_cm_hist.parquet" in bundles

        packs = build_by_ticker_packs(data_dir, stg_dir, manifest)
        assert "by_ticker__nse_index.json" in packs

        # staging_dir == data_dir must raise ValueError
        with pytest.raises(ValueError, match="staging_dir must not equal data_dir"):
            prepare_release_staging(data_dir, data_dir, strict=True)

        # --strict PASS case
        staged_manifest = prepare_release_staging(data_dir, stg_dir, strict=True)
        assert (stg_dir / "manifest.json").exists()
        assert staged_manifest["file_count"] >= 2

        # --strict FAIL-BLOCKING case (inject VWAP lakhs anomaly)
        bad_vwap = _make_equity_rows("TCS", [f"{yr}-01-02", f"{yr}-01-03"], [4030.0, 4050.0], turnover_scale=1e-5)
        write_parquet_atomic(bad_vwap, data_dir / "equities" / f"nse_cm_{yr}.parquet")
        with pytest.raises(RuntimeError, match="--strict quality gate"):
            prepare_release_staging(data_dir, stg_dir, strict=True)

    def test_pull_from_github_release_delta_and_sha_verification(self, tmp_path: Path) -> None:
        src_dir = tmp_path / "remote_src"
        (src_dir / "equities").mkdir(parents=True)
        pq_file = src_dir / "equities" / "nse_cm_2026.parquet"
        write_parquet_atomic(_make_equity_rows("TCS", ["2026-01-02"], [4100.0]), pq_file)
        manifest = build_manifest(src_dir)
        pq_bytes = pq_file.read_bytes()

        class _FakeResp:
            def __init__(self, status_code: int, content: bytes):
                self.status_code = status_code
                self.content = content

            def json(self):
                return json.loads(self.content.decode("utf-8"))

            def raise_for_status(self):
                if self.status_code >= 400:
                    raise RuntimeError(f"HTTP {self.status_code}")

        class _FakeHTTP:
            client = None

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return None

            async def get(self, url: str, headers=None, **kwargs):
                if url.endswith("/manifest.json"):
                    return _FakeResp(200, json.dumps(manifest).encode("utf-8"))
                if url.endswith("/equities__nse_cm_2026.parquet"):
                    return _FakeResp(200, pq_bytes)
                return _FakeResp(404, b"")

        local_dir = tmp_path / "local_pull"
        with patch("datalake.sync.ResilientHTTPClient", return_value=_FakeHTTP()):
            res1 = asyncio.run(pull_from_github_release("esconer/bfinance-datalake", local_dir, profile="core_no_fo"))
            assert res1["downloaded"] == 1
            assert res1["up_to_date_skipped"] == 0
            assert (local_dir / "equities" / "nse_cm_2026.parquet").exists()

            # Second pull must skip unchanged file via SHA-256
            res2 = asyncio.run(pull_from_github_release("esconer/bfinance-datalake", local_dir, profile="core_no_fo"))
            assert res2["downloaded"] == 0
            assert res2["up_to_date_skipped"] == 1


# =============================================================================
# 4. cli.py and app.py: subcommands, options, strict exit, workbench endpoints
# =============================================================================


class TestCliAndApp:
    def test_cli_status_doctor_strict_and_backfill_validation(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        # status on fresh directory
        cli_main(["--data-dir", str(tmp_path / "fresh"), "status"])
        out = capsys.readouterr().out
        assert "No datasets recorded yet" in out

        # backfill invalid date order -> argparse SystemExit(2)
        with pytest.raises(SystemExit) as exc_info:
            cli_main(["--data-dir", str(tmp_path), "backfill", "--start", "2026-05-01", "--end", "2026-01-01"])
        assert exc_info.value.code == 2

        # doctor --strict passes on healthy lake, exits 1 on VWAP anomaly
        lake_dir = tmp_path / "lake_cli"
        cfg = LakeConfig(root_dir=lake_dir)
        cfg.ensure_dirs()
        write_parquet_atomic(
            _make_equity_rows("TCS", ["2015-01-02"], [4000.0]),
            lake_dir / "equities" / "nse_cm_2015.parquet",
        )
        cli_main(["--data-dir", str(lake_dir), "doctor", "--strict"])

        write_parquet_atomic(
            _make_equity_rows("TCS", ["2015-01-02"], [4000.0], turnover_scale=1e-5),
            lake_dir / "equities" / "nse_cm_2015.parquet",
        )
        with pytest.raises(SystemExit) as exc_doc:
            cli_main(["--data-dir", str(lake_dir), "doctor", "--strict"])
        assert exc_doc.value.code == 1

    def test_cli_seed_cloud_and_stage_release_tag_wiring(self, tmp_path: Path) -> None:
        with patch("datalake.cli.run_seed_cloud", new_callable=AsyncMock) as mock_sc, patch("datalake.cli.print_status"):
            cli_main(["--data-dir", str(tmp_path), "seed-cloud", "--start-year", "2010", "--end-year", "2012", "--limit", "5"])
            mock_sc.assert_awaited_once()
            _, sy, ey, lim = mock_sc.call_args.args
            assert (sy, ey, lim) == (2010, 2012, 5)

        with patch("datalake.cli.prepare_release_staging") as mock_stg:
            cli_main(
                [
                    "--data-dir",
                    str(tmp_path),
                    "stage-release",
                    "--staging-dir",
                    str(tmp_path / "stg"),
                    "--tag",
                    "custom-tag",
                    "--strict",
                ]
            )
            mock_stg.assert_called_once()
            assert mock_stg.call_args.kwargs["tag"] == "custom-tag"
            assert mock_stg.call_args.kwargs["strict"] is True

    def test_app_workbench_endpoints_and_startup_503_guard(self, tmp_path: Path) -> None:
        root_repo = Path(__file__).resolve().parents[1]
        if str(root_repo) not in sys.path:
            sys.path.insert(0, str(root_repo))
        import app as wb_app

        eng = wb_app._seed_workbench_datalake(tmp_path / "wb_lake")
        state: dict = {"engine": None, "verification": {"status": "passed"}}
        srv = wb_app.create_server(state, port=0)
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            # Before engine is initialized -> HTTP 503
            with pytest.raises(urllib.error.HTTPError) as exc_503:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/api/profile?symbol=TCS")
            assert exc_503.value.code == 503

            # Once engine is ready -> all endpoints return 200 (including /api/screen!)
            state["engine"] = eng
            for ep in (
                "/",
                "/api/status",
                "/api/profile?symbol=TCS",
                "/api/screen?strategy=coffee_can",
                "/api/ai-context-india",
                "/api/bhavcopy",
                "/api/sql?q=SELECT%201%20AS%20ok",
            ):
                with urllib.request.urlopen(f"http://127.0.0.1:{port}{ep}") as resp:
                    assert resp.status == 200
                    body = resp.read()
                    assert len(body) > 0
                    if ep == "/api/screen?strategy=coffee_can":
                        data = json.loads(body.decode("utf-8"))
                        assert "rows" in data
                        assert "error" not in data
        finally:
            srv.shutdown()
            srv.server_close()
            eng.close()
