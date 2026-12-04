from __future__ import annotations

import asyncio
import json
import math
import zlib
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np
import pandas as pd
import pytest

from datalake import storage as storage_mod
from datalake.adjuster import OHLCVAdjuster
from datalake.config import LakeConfig
from datalake.doctor import LakeDoctor
from datalake.engine import UnifiedLakeEngine
from datalake.http_client import SimpleHTTPResponse
from datalake.remote import RemoteLakeClient
from datalake.scrapers.deals_docs import DealsAndDocumentsScraper
from datalake.scrapers.funds_flows import FundsAndFlowsScraper
from datalake.state import StateStore
from datalake.storage import read_table_safe, sanitize_for_parquet, write_parquet_atomic
from datalake.sync import (
    _compute_curr_year_carry_factors,
    build_compacted_equity_bundles,
    build_company_dossier_pack,
    build_fo_option_chain_snapshot,
    build_manifest,
)


def test_storage_scrubs_inf_and_neg_inf_to_nan():
    df = pd.DataFrame({
        "Symbol": ["RELIANCE", "TCS", "INFY"],
        "Close": [100.0, np.inf, -np.inf],
        "Volume": ["1000", "inf", "-Infinity"],
        "CustomFloat": [1.5, np.inf, -np.inf],
    })
    clean = sanitize_for_parquet(df)
    assert not np.isinf(clean["Close"].to_numpy(dtype=float)).any()
    assert not np.isinf(clean["Volume"].to_numpy(dtype=float)).any()
    assert not np.isinf(clean["CustomFloat"].to_numpy(dtype=float)).any()
    assert pd.isna(clean["Close"].iloc[1])
    assert pd.isna(clean["Close"].iloc[2])
    assert pd.isna(clean["Volume"].iloc[1])
    assert pd.isna(clean["CustomFloat"].iloc[1])


def test_storage_fastparquet_fallback_uses_row_group_offsets(tmp_path: Path):
    df = pd.DataFrame({"Symbol": ["TCS"], "Close": [3500.0]})
    target = tmp_path / "out.parquet"
    captured: dict = {}

    def fake_to_parquet(self_df, path, **kwargs):
        captured["kwargs"] = kwargs
        Path(path).write_bytes(b"PAR1dummy")

    with (
        patch.object(storage_mod, "_PARQUET_ENGINE", "fastparquet"),
        patch.object(pd.DataFrame, "to_parquet", autospec=True, side_effect=fake_to_parquet),
    ):
        write_parquet_atomic(df, target, row_group_size=5000)

    assert captured["kwargs"]["engine"] == "fastparquet"
    assert captured["kwargs"]["row_group_offsets"] == 5000
    assert "row_group_size" not in captured["kwargs"]
    assert "write_page_index" not in captured["kwargs"]
    assert target.exists()


def test_doctor_heals_inf_and_avoids_redundant_reads(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()

    # Write a Parquet with raw +Inf directly bypassing sanitize_for_parquet
    eq_path = tmp_path / "equities" / "nse_cm_2015.parquet"
    raw_df = pd.DataFrame({
        "Date": [pd.Timestamp("2015-01-02")],
        "Exchange": ["NSE"],
        "InstrumentId": ["RELIANCE"],
        "Symbol": ["RELIANCE"],
        "Series": ["EQ"],
        "Open": [100.0],
        "High": [105.0],
        "Low": [99.0],
        "Close": [102.0],
        "Volume": [1000.0],
        "DeliveryPct": [np.inf],
    })
    raw_df.to_parquet(eq_path, index=False)

    # Also write short_selling.parquet and xbrl_financials.parquet to verify single-pass read
    short_path = tmp_path / "deals" / "short_selling.parquet"
    write_parquet_atomic(
        pd.DataFrame({"Date": [pd.Timestamp("2025-01-02")], "Symbol": ["TCS"], "Quantity": [500.0]}),
        short_path,
    )
    xbrl_path = tmp_path / "fundamentals" / "xbrl_financials.parquet"
    write_parquet_atomic(
        pd.DataFrame({"Symbol": ["TCS"], "PeriodEnd": ["2025-03-31"], "Revenue_Cr": [1000.0]}),
        xbrl_path,
    )

    read_counts: dict[str, int] = {}
    orig_read = read_table_safe

    def counting_read(p: Path) -> pd.DataFrame:
        read_counts[p.name] = read_counts.get(p.name, 0) + 1
        return orig_read(p)

    with patch("datalake.doctor.read_table_safe", side_effect=counting_read):
        LakeDoctor(cfg).run_full_check_and_repair()

    # Each file should be read at most once (no second pass for watermark sync)
    assert read_counts.get("short_selling.parquet", 0) == 1
    assert read_counts.get("xbrl_financials.parquet", 0) == 1

    # Inf in DeliveryPct should have been healed to NaN
    healed = read_table_safe(eq_path)
    assert not np.isinf(healed["DeliveryPct"].to_numpy(dtype=float)).any()
    assert pd.isna(healed["DeliveryPct"].iloc[0])


def test_doctor_audit_quality_bse_year_boundary_uses_instrument_id(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()

    # Two different BSE scrips sharing the same Symbol string across Dec 31 -> Jan 1
    df_2024 = pd.DataFrame({
        "Date": [pd.Timestamp("2024-12-31"), pd.Timestamp("2024-12-31")],
        "Exchange": ["BSE", "BSE"],
        "InstrumentId": ["500001", "500002"],
        "Symbol": ["SHARED", "SHARED"],
        "Series": ["A", "A"],
        "Open": [100.0, 200.0],
        "High": [101.0, 201.0],
        "Low": [99.0, 199.0],
        "Close": [100.0, 200.0],
        "PrevClose": [100.0, 200.0],
        "Volume": [1000.0, 1000.0],
        "TurnoverValue": [100000.0, 200000.0],
    })
    df_2025 = pd.DataFrame({
        "Date": [pd.Timestamp("2025-01-01"), pd.Timestamp("2025-01-01")],
        "Exchange": ["BSE", "BSE"],
        "InstrumentId": ["500001", "500002"],
        "Symbol": ["SHARED", "SHARED"],
        "Series": ["A", "A"],
        "Open": [50.0, 100.0],
        "High": [51.0, 101.0],
        "Low": [49.0, 99.0],
        "Close": [50.0, 100.0],
        "PrevClose": [50.0, 100.0],
        "Volume": [1000.0, 1000.0],
        "TurnoverValue": [50000.0, 100000.0],
    })
    write_parquet_atomic(df_2024, tmp_path / "equities" / "bse_cm_2024.parquet")
    write_parquet_atomic(df_2025, tmp_path / "equities" / "bse_cm_2025.parquet")

    rep = LakeDoctor(cfg).audit_data_quality()
    # Both scrips dropped 50% across year boundary; neither should be lost due to shared Symbol
    assert rep["unexplained_price_jumps"] == 2
    assert rep["likely_missing_actions"] == 2


def test_sync_build_manifest_uses_parquet_row_group_stats(tmp_path: Path):
    eq_dir = tmp_path / "equities"
    eq_dir.mkdir(parents=True)
    df = pd.DataFrame({
        "Date": [pd.Timestamp("2025-01-02"), pd.Timestamp("2025-06-15"), pd.Timestamp("2025-12-31")],
        "Symbol": ["TCS", "TCS", "TCS"],
        "Close": [100.0, 110.0, 120.0],
    })
    write_parquet_atomic(df, eq_dir / "nse_cm_2025.parquet")

    with patch("datalake.sync.pd.read_parquet", side_effect=AssertionError("Should use Parquet stats fast-path")):
        manifest = build_manifest(tmp_path)

    assert manifest["latest_dates"]["equities/nse_cm_2025.parquet"] == "2025-12-31"


def test_sync_compacted_equity_sanitizes_and_deduplicates(tmp_path: Path):
    data_dir = tmp_path / "data"
    stg_dir = tmp_path / "staging"
    (data_dir / "equities").mkdir(parents=True)
    stg_dir.mkdir(parents=True)

    # Year 2020 has string Date and duplicate row + Inf
    df_2020 = pd.DataFrame({
        "Date": ["2020-01-02", "2020-01-02"],
        "Exchange": ["NSE", "NSE"],
        "InstrumentId": ["TCS", "TCS"],
        "Symbol": ["TCS", "TCS"],
        "Series": ["EQ", "EQ"],
        "Close": [2000.0, 2005.0],
        "DeliveryPct": [np.inf, 55.0],
    })
    df_2021 = pd.DataFrame({
        "Date": [pd.Timestamp("2021-01-04")],
        "Exchange": ["NSE"],
        "InstrumentId": ["TCS"],
        "Symbol": ["TCS"],
        "Series": ["EQ"],
        "Close": [2900.0],
        "DeliveryPct": [60.0],
    })
    df_2020.to_parquet(data_dir / "equities" / "nse_cm_2020.parquet", index=False)
    write_parquet_atomic(df_2021, data_dir / "equities" / "nse_cm_2021.parquet")

    manifest = build_manifest(data_dir)
    comp = build_compacted_equity_bundles(data_dir, stg_dir, manifest)
    assert "compacted__nse_cm_hist.parquet" in comp
    out = read_table_safe(stg_dir / "compacted__nse_cm_hist.parquet")
    assert len(out) == 2
    assert not np.isinf(out["DeliveryPct"].to_numpy(dtype=float)).any()
    assert out["Close"].tolist() == [2005.0, 2900.0]


def test_sync_dossier_pack_emits_strict_json_without_nan(tmp_path: Path):
    data_dir = tmp_path / "data"
    stg_dir = tmp_path / "staging"
    (data_dir / "fundamentals").mkdir(parents=True)
    stg_dir.mkdir(parents=True)

    df_fin = pd.DataFrame({
        "Symbol": ["RELIANCE"],
        "PeriodEnd": ["2025-03-31"],
        "Revenue_Cr": [1000.0],
        "NetProfit_Cr": [float("nan")],
    })
    write_parquet_atomic(df_fin, data_dir / "fundamentals" / "xbrl_financials.parquet")

    offsets = build_company_dossier_pack(data_dir, stg_dir, alias_to_canon={"RELIANCE": "RELIANCE"})
    assert "RELIANCE" in offsets
    raw_blob = (stg_dir / "by_ticker__nse_dossier.pack").read_bytes()
    off, length = offsets["RELIANCE"]
    decoded = zlib.decompress(raw_blob[off : off + length]).decode("utf-8")
    assert "NaN" not in decoded
    assert "Infinity" not in decoded
    parsed = json.loads(decoded)
    assert parsed["financials"][0]["NetProfit_Cr"] is None


def test_sync_carry_factors_handles_nan_prevclose_and_zero_split(tmp_path: Path):
    (tmp_path / "actions").mkdir(parents=True)
    write_parquet_atomic(
        pd.DataFrame({
            "symbol": ["TCS"],
            "ExDate": [pd.Timestamp("2025-02-01")],
            "ActionType": ["SPLIT"],
            "DividendPerShareRs": [0.0],
            "ShareMultiplier": [2.0],
        }),
        tmp_path / "actions" / "nse_corporate_actions.parquet",
    )
    adj = OHLCVAdjuster(tmp_path)
    curr_df = pd.DataFrame({
        "Date": [pd.Timestamp("2025-01-15"), pd.Timestamp("2025-02-01")],
        "Symbol": ["TCS", "TCS"],
        "PrevClose": [float("nan"), 100.0],
        "Open": [100.0, 50.0],
        "High": [102.0, 52.0],
        "Low": [98.0, 49.0],
        "Close": [100.0, 50.0],
        "TurnoverValue": [100000.0, 100000.0],
    })
    carry = _compute_curr_year_carry_factors([curr_df], {"TCS": "TCS"}, "NSE", adj)
    assert "TCS" in carry
    p_fac, s_fac = carry["TCS"]
    assert math.isfinite(p_fac) and math.isfinite(s_fac)
    assert p_fac == pytest.approx(0.5, rel=1e-4)
    assert s_fac == pytest.approx(0.5, rel=1e-4)


def test_sync_fo_option_chain_snapshot_parses_mixed_dates(tmp_path: Path):
    data_dir = tmp_path / "data"
    stg_dir = tmp_path / "staging"
    (data_dir / "derivatives").mkdir(parents=True)
    stg_dir.mkdir(parents=True)

    from datalake.config import today_ist

    yr = today_ist().year
    df_fo = pd.DataFrame({
        "Date": [f"09-01-{yr}", f"15-02-{yr}"],
        "Symbol": ["NIFTY", "NIFTY"],
        "ExpiryDate": [f"{yr}-02-27", f"{yr}-02-27"],
        "StrikePrice": [22000.0, 22500.0],
        "OptionType": ["CE", "CE"],
        "Close": [150.0, 200.0],
    })
    df_fo.to_parquet(data_dir / "derivatives" / f"nse_fo_{yr}.parquet", index=False)

    meta = build_fo_option_chain_snapshot(data_dir, stg_dir)
    assert meta is not None
    snap = read_table_safe(data_dir / "snapshots" / "fo_option_chain_latest.parquet")
    assert len(snap) == 1
    assert snap["StrikePrice"].iloc[0] == 22500.0


def test_adjuster_guards_nonpositive_and_nonfinite_split_multipliers(tmp_path: Path):
    (tmp_path / "actions").mkdir(parents=True)
    write_parquet_atomic(
        pd.DataFrame({
            "symbol": ["BADSPLIT", "BADSPLIT"],
            "ExDate": [pd.Timestamp("2025-01-10"), pd.Timestamp("2025-02-10")],
            "ActionType": ["SPLIT", "SPLIT"],
            "DividendPerShareRs": [0.0, 0.0],
            "ShareMultiplier": [0.0, -2.0],
        }),
        tmp_path / "actions" / "nse_corporate_actions.parquet",
    )
    adj = OHLCVAdjuster(tmp_path)
    df = pd.DataFrame({
        "Date": [pd.Timestamp("2025-01-05"), pd.Timestamp("2025-01-10"), pd.Timestamp("2025-01-15")],
        "Open": [100.0, 100.0, 100.0],
        "High": [105.0, 105.0, 105.0],
        "Low": [95.0, 95.0, 95.0],
        "Close": [100.0, 100.0, 100.0],
        "Volume": [1000.0, 1000.0, 1000.0],
    })
    out = adj.apply_adjustments(df, "BADSPLIT", exchange="NSE", auto_adjust=True, include_future_splits=True)
    assert np.isfinite(out["Adj Close"].to_numpy(dtype=float)).all()
    assert np.isfinite(out["Volume"].to_numpy(dtype=float)).all()


def test_amfi_parser_rejects_inf_and_nan_nav():
    raw = (
        "Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Net Asset Value;Date\n"
        "Open Ended Schemes(Equity Scheme)\n"
        "Test Mutual Fund\n"
        "100001;INF000A01011;-;Valid Scheme;42.50;03-Dec-2026\n"
        "100002;INF000A01012;-;Inf Scheme;inf;03-Dec-2026\n"
        "100003;INF000A01013;-;Nan Scheme;nan;03-Dec-2026\n"
    )
    df = FundsAndFlowsScraper._parse_amfi_text(raw)
    assert len(df) == 1
    assert df["SchemeCode"].iloc[0] == 100001
    assert df["NAV"].iloc[0] == 42.50


def test_deals_cash_fii_dii_drops_invalid_dates(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    payload = [
        {"category": "FII/FPI", "date": "03-Dec-2026", "buyValue": "100.5", "sellValue": "90.0", "netValue": "10.5"},
        {"category": "DII", "date": "INVALID-DATE", "buyValue": "50.0", "sellValue": "40.0", "netValue": "10.0"},
    ]
    mock_http = MagicMock()
    mock_http.get = AsyncMock(return_value=SimpleHTTPResponse(200, json.dumps(payload).encode("utf-8"), {}))

    scraper = DealsAndDocumentsScraper(mock_http, state, cfg)
    asyncio.run(scraper.sync_cash_fii_dii_daily())

    out = read_table_safe(tmp_path / "flows" / "cash_fii_dii_flows.parquet")
    assert len(out) == 1
    assert out["category"].iloc[0] == "FII/FPI"


def test_engine_context_manager_closes_duckdb(tmp_path: Path):
    with UnifiedLakeEngine(tmp_path) as eng:
        res = eng.sql("SELECT 1 AS ok")
        assert res["ok"].iloc[0] == 1
        assert eng._duck is not None
    assert eng._duck is None


def test_remote_participant_volume_and_close_cleanup():
    rc = RemoteLakeClient("user/bfinance-datalake", load_httpfs=False)
    captured_sql: list[str] = []

    def fake_safe_query(sql: str) -> pd.DataFrame:
        captured_sql.append(sql)
        return pd.DataFrame({"Client Type": ["FII"], "Total Long Contracts": [100.0]})

    with patch.object(rc, "_ensure_httpfs"), patch.object(rc, "_safe_query", side_effect=fake_safe_query):
        df = rc.participant_volume(year=2025)

    assert len(df) == 1
    assert "flows__fao_participant_vol_2025.parquet" in captured_sql[0]
    rc.close()
    assert rc.con is None
    assert rc._http_pool is None
