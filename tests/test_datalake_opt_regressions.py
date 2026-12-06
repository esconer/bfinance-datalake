from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np
import pandas as pd
import pytest

from datalake import cli
from datalake.adjuster import OHLCVAdjuster
from datalake.engine import UnifiedLakeEngine
from datalake.scrapers.macro import _parse_frankfurter_fx
from datalake.storage import upsert_parquet_partition, write_parquet_atomic


def test_adjuster_preindexed_nse_and_bse_lookup(tmp_path: Path):
    """Pre-indexed action lookup matches NSE aliases and BSE scrip_code/short_name without full scans."""
    (tmp_path / "actions").mkdir()
    (tmp_path / "universe").mkdir()

    pd.DataFrame([
        {"OldSymbol": "ACMEOLD", "NewSymbol": "ACME", "ChangeDate": "2011-06-16"},
    ]).to_parquet(tmp_path / "universe" / "nse_symbol_changes.parquet", index=False)

    pd.DataFrame([
        {"symbol": "ACMEOLD", "ExDate": "2010-05-10", "ActionType": "DIVIDEND", "DividendPerShareRs": 10.0, "ShareMultiplier": 1.0},
        {"symbol": "ACME", "ExDate": "2018-09-04", "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
        {"symbol": "ACME", "ExDate": "2018-09-04", "ActionType": "DIVIDEND", "DividendPerShareRs": 5.0, "ShareMultiplier": 1.0},
        {"symbol": "ACME", "ExDate": "2019-01-01", "ActionType": "SKIP_NON_EQUITY", "DividendPerShareRs": 99.0, "ShareMultiplier": 1.0},
    ]).to_parquet(tmp_path / "actions" / "nse_corporate_actions.parquet", index=False)

    pd.DataFrame([
        {"scrip_code": "599999.0", "short_name": "ACME", "ExDate": "2020-06-01", "ActionType": "DIVIDEND", "DividendPerShareRs": 12.0, "ShareMultiplier": 1.0},
    ]).to_parquet(tmp_path / "actions" / "bse_corporate_actions.parquet", index=False)

    adj = OHLCVAdjuster(tmp_path)
    nse_acts = adj.get_symbol_actions("acme", exchange="NSE")
    assert len(nse_acts) == 2
    assert list(nse_acts["ExDate"].dt.strftime("%Y-%m-%d")) == ["2010-05-10", "2018-09-04"]
    assert nse_acts.loc[1, "DividendPerShareRs"] == pytest.approx(5.0)
    assert nse_acts.loc[1, "ShareMultiplier"] == pytest.approx(2.0)

    bse_by_code = adj.get_symbol_actions("599999", exchange="BSE")
    bse_by_name = adj.get_symbol_actions("ACME", exchange="BSE")
    assert len(bse_by_code) == 1
    assert len(bse_by_name) == 1
    assert bse_by_code.loc[0, "DividendPerShareRs"] == pytest.approx(12.0)


def test_engine_crosswalk_and_sql_thread_safety(tmp_path: Path):
    """Concurrent resolve() and sql() calls must not observe partially loaded crosswalk or DuckDB races."""
    (tmp_path / "universe").mkdir()
    (tmp_path / "equities").mkdir()

    nse_u = pd.DataFrame({
        "SYMBOL": [f"SYM{i:03d}" for i in range(200)],
        "NAME OF COMPANY": [f"Company {i}" for i in range(200)],
        "ISIN NUMBER": [f"INE{i:06d}010" for i in range(200)],
        "FACE VALUE": ["10" if i % 2 == 0 else "invalid" for i in range(200)],
    })
    bse_u = pd.DataFrame({
        "SCRIP_CD": [f"{500000 + i}.0" for i in range(200)],
        "scrip_id": [f"BSYM{i:03d}" for i in range(200)],
        "Scrip_Name": [f"BSE Co {i}" for i in range(200)],
        "ISIN_NUMBER": [f"INE{i:06d}010" for i in range(200)],
        "FACE_VALUE": ["5"] * 200,
    })
    write_parquet_atomic(nse_u, tmp_path / "universe" / "nse_equity_master.parquet")
    write_parquet_atomic(bse_u, tmp_path / "universe" / "bse_scrip_master.parquet")

    eq = pd.DataFrame({
        "Date": pd.date_range("2025-01-01", periods=10, freq="B"),
        "Symbol": ["SYM001"] * 10,
        "Series": ["EQ"] * 10,
        "Close": np.linspace(100.0, 109.0, 10),
        "Volume": [1000.0] * 10,
    })
    write_parquet_atomic(eq, tmp_path / "equities" / "nse_cm_2025.parquet")

    eng = UnifiedLakeEngine(tmp_path)
    try:
        def _worker(i: int):
            ident = eng.resolve(f"SYM{i % 200:03d}")
            df = eng.sql("SELECT COUNT(*) AS n FROM equities_nse")
            return ident.bse_code, ident.face_value, int(df.iloc[0]["n"])

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(_worker, range(32)))

        for idx, (bse_code, fv, n_rows) in enumerate(results):
            expected_i = idx % 200
            assert bse_code == str(500000 + expected_i)
            # Even rows have NSE face value 10.0; odd rows fall back to BSE face value 5.0
            assert fv == pytest.approx(10.0 if expected_i % 2 == 0 else 5.0)
            assert n_rows == 10
    finally:
        eng.close()


def test_screener_row_for_symbol_pushes_filter_without_throwaway_duckdb(tmp_path: Path):
    """_screener_row_for_symbol pushes Symbol into _compute_live_screener_df and matches full screener()."""
    (tmp_path / "equities").mkdir()
    dts = pd.date_range("2025-01-01", periods=20, freq="B")
    rows = []
    for sym, base in (("RELIANCE", 1300.0), ("TCS", 4000.0), ("INFY", 1800.0)):
        for i, d in enumerate(dts):
            rows.append({
                "Date": d,
                "Symbol": sym,
                "Series": "EQ",
                "Close": base + i,
                "Volume": 10_000.0 + i * 100.0,
            })
    write_parquet_atomic(pd.DataFrame(rows), tmp_path / "equities" / "nse_cm_2025.parquet")

    eng = UnifiedLakeEngine(tmp_path)
    try:
        full_scr = eng.screener()
        row = eng._screener_row_for_symbol("TCS")
        assert row is not None
        ref = full_scr[full_scr["Symbol"] == "TCS"].iloc[0]
        assert float(row["Close"]) == pytest.approx(float(ref["Close"]))
        assert float(row["SMA_50"]) == pytest.approx(float(ref["SMA_50"]))
        assert float(row["High_52W"]) == pytest.approx(float(ref["High_52W"]))
        assert eng._screener_row_for_symbol("NONEXISTENT") is None
    finally:
        eng.close()


def test_index_history_pyarrow_filter_pushdown(tmp_path: Path):
    """index_history pushes IndexName and Date filters to ind_close_all_*.parquet including mixed case."""
    (tmp_path / "indices").mkdir()
    df_2024 = pd.DataFrame([
        {"Date": pd.Timestamp("2024-06-03"), "IndexName": "Nifty 50", "Open": 23000.0, "High": 23100.0, "Low": 22900.0, "Close": 23050.0},
        {"Date": pd.Timestamp("2024-06-03"), "IndexName": "Nifty Fin Service", "Open": 22000.0, "High": 22100.0, "Low": 21900.0, "Close": 22050.0},
    ])
    df_2025 = pd.DataFrame([
        {"Date": pd.Timestamp("2025-01-02"), "IndexName": "Nifty 50", "Open": 24000.0, "High": 24100.0, "Low": 23900.0, "Close": 24050.0},
        {"Date": pd.Timestamp("2025-06-02"), "IndexName": "Nifty 50", "Open": 25000.0, "High": 25100.0, "Low": 24900.0, "Close": 25050.0},
        {"Date": pd.Timestamp("2025-06-02"), "IndexName": "Nifty Fin Service", "Open": 26000.0, "High": 26100.0, "Low": 25900.0, "Close": 26050.0},
    ])
    write_parquet_atomic(df_2024, tmp_path / "indices" / "ind_close_all_2024.parquet")
    write_parquet_atomic(df_2025, tmp_path / "indices" / "ind_close_all_2025.parquet")

    eng = UnifiedLakeEngine(tmp_path)
    try:
        res = eng.index_history("NIFTY 50", start="2025-01-01", end="2025-05-01")
        assert len(res) == 1
        assert res.loc[0, "Close"] == pytest.approx(24050.0)
        assert res.loc[0, "IndexName"] == "NIFTY 50"

        fin = eng.index_history("NIFTY FIN SERVICE")
        assert len(fin) == 2
        assert list(fin["Date"].dt.strftime("%Y-%m-%d")) == ["2024-06-03", "2025-06-02"]

        assert eng.index_history("NIFTY 50", start="2025-06-01", end="2025-01-01").empty
    finally:
        eng.close()


def test_upsert_parquet_partition_sanitizes_new_only(tmp_path: Path):
    """upsert_parquet_partition preserves existing sanitized rows while sanitizing new rows and tz dates."""
    target = tmp_path / "eq.parquet"
    existing = pd.DataFrame({
        "Date": pd.date_range("2025-01-01", periods=5, freq="B"),
        "Symbol": ["RELIANCE"] * 5,
        "Close": [1200.0, 1210.0, 1220.0, 1230.0, 1240.0],
        "ShareMultiplier": [1.0] * 5,
    })
    write_parquet_atomic(existing, target)

    new_rows = pd.DataFrame({
        "Date": [pd.Timestamp("2025-01-07", tz="UTC"), pd.Timestamp("2025-01-08", tz="UTC")],
        "Symbol": ["RELIANCE", "RELIANCE"],
        "Close": ["1,250.5", "1,260.0"],
    })
    n = upsert_parquet_partition(new_rows, target, dedup_cols=["Symbol", "Date"], sort_cols=["Symbol", "Date"])
    assert n == 6
    out = pd.read_parquet(target)
    assert out["Close"].dtype == np.float64
    assert out["Close"].iloc[-1] == pytest.approx(1260.0)
    assert out["ShareMultiplier"].isna().sum() == 0


def test_parse_frankfurter_fx_multi_date_cross_rates():
    """_parse_frankfurter_fx computes exact independent cross-rates per date without closure capture bugs."""
    payload = {
        "base": "EUR",
        "rates": {
            "2025-01-02": {"INR": 90.0, "USD": 1.1, "GBP": 0.85, "JPY": 160.0},
            "2025-01-03": {"INR": 92.0, "USD": 1.0, "GBP": 0.80, "JPY": 184.0},
        },
    }
    df = _parse_frankfurter_fx(payload)
    assert len(df) == 2
    assert df.loc[0, "EURINR"] == pytest.approx(90.0)
    assert df.loc[0, "USDINR"] == pytest.approx(90.0 / 1.1)
    assert df.loc[1, "EURINR"] == pytest.approx(92.0)
    assert df.loc[1, "JPYINR"] == pytest.approx(0.5)


def test_cli_backfill_macro_asyncmock_signature_fallback(tmp_path: Path):
    """_call_macro_method survives AsyncMock where inspect.signature raises TypeError on Python 3.11."""
    macro_fake = MagicMock()
    macro_fake.sync_all = AsyncMock(return_value={"fx_rows": 1})
    with patch("datalake.scrapers.macro.MacroScraper", return_value=macro_fake), \
         patch.object(cli, "LakeDoctor", MagicMock()), \
         patch.object(cli, "StateStore", MagicMock()), \
         patch.object(cli, "ResilientHTTPClient") as mock_http, \
         patch.object(cli, "_resolve_published_eod_end", new=AsyncMock(return_value=date(2025, 1, 2))):
        mock_http.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
        mock_http.return_value.__aexit__ = AsyncMock(return_value=False)
        asyncio.run(
            cli.run_backfill(
                MagicMock(),
                date(2024, 1, 1),
                date(2025, 1, 2),
                include_fo=False,
                include_amfi_history=False,
                datasets={"macro"},
            )
        )
    macro_fake.sync_all.assert_awaited_once_with(start_year=2024)


def test_upsert_parquet_partition_cleans_dirty_legacy_columns(tmp_path: Path):
    """upsert_parquet_partition must sanitize +/-inf, tz-aware datetimes, and dirty object cols in legacy partitions."""
    target = tmp_path / "legacy_dirty.parquet"
    # Raw unsanitized legacy parquet written directly (bypassing write_parquet_atomic)
    legacy = pd.DataFrame({
        "Date": pd.to_datetime(["2025-01-02", "2025-01-03"]),
        "Symbol": ["TCS", "TCS"],
        "Close": [4000.0, float("inf")],
        "LegacyFloat": [1.5, float("-inf")],
        "LegacyTz": pd.to_datetime(["2025-01-02T10:00:00Z", "2025-01-03T10:00:00Z"], utc=True),
        "LegacyBytes": [b"raw_bytes", b"more_bytes"],
    })
    legacy.to_parquet(target, index=False)

    new_rows = pd.DataFrame({
        "Date": [pd.Timestamp("2025-01-06")],
        "Symbol": ["TCS"],
        "Close": [4100.0],
    })
    n = upsert_parquet_partition(new_rows, target, dedup_cols=["Symbol", "Date"], sort_cols=["Symbol", "Date"])
    assert n == 3
    out = pd.read_parquet(target)
    assert not np.isinf(out["Close"].to_numpy(dtype=float)).any()
    assert not np.isinf(out["LegacyFloat"].to_numpy(dtype=float)).any()
    assert pd.isna(out.loc[1, "Close"])
    assert pd.isna(out.loc[1, "LegacyFloat"])
    assert not isinstance(out["LegacyTz"].dtype, pd.DatetimeTZDtype)
    assert out.loc[0, "LegacyBytes"] == "raw_bytes"


def test_index_history_mixed_case_with_string_date_column(tmp_path: Path):
    """index_history must return matching rows when ind_close_all has mixed-case IndexName AND string-typed Date."""
    (tmp_path / "indices").mkdir()
    df_str_date = pd.DataFrame([
        {"Date": "2025-05-15", "IndexName": "Nifty Fin Service", "Open": 25000.0, "High": 25200.0, "Low": 24900.0, "Close": 25100.0},
        {"Date": "2025-06-02", "IndexName": "Nifty Fin Service", "Open": 26000.0, "High": 26200.0, "Low": 25900.0, "Close": 26100.0},
        {"Date": "2025-08-01", "IndexName": "Nifty Fin Service", "Open": 27000.0, "High": 27200.0, "Low": 26900.0, "Close": 27100.0},
    ])
    df_str_date.to_parquet(tmp_path / "indices" / "ind_close_all_2025.parquet", index=False)

    eng = UnifiedLakeEngine(tmp_path)
    try:
        res = eng.index_history("NIFTY FIN SERVICE", start="2025-05-01", end="2025-07-01")
        assert len(res) == 2
        assert list(res["Date"].dt.strftime("%Y-%m-%d")) == ["2025-05-15", "2025-06-02"]
        assert res.loc[1, "Close"] == pytest.approx(26100.0)
    finally:
        eng.close()


def test_strip_tz_to_naive_and_adjuster_mixed_iso_tz_strings_and_nat(tmp_path: Path):
    """_strip_tz_to_naive and apply_adjustments handle mixed ISO tz-offset strings, naive strings, and NaT without crashing."""
    from datalake.storage import _strip_tz_to_naive

    s = pd.Series(["2024-06-10T00:00:00+05:30", "2024-06-11", "2024-06-12T00:00:00Z", pd.NaT], dtype=object)
    naive = _strip_tz_to_naive(s)
    assert pd.api.types.is_datetime64_any_dtype(naive)
    assert not isinstance(naive.dtype, pd.DatetimeTZDtype)
    assert list(naive.dropna().dt.strftime("%Y-%m-%d")) == ["2024-06-10", "2024-06-11", "2024-06-12"]

    ohlcv = pd.DataFrame([
        {"Date": "2024-06-10T00:00:00+05:30", "Symbol": "ISOTZ", "Close": 100.0, "Volume": 1000.0},
        {"Date": "2024-06-11", "Symbol": "ISOTZ", "Close": 105.0, "Volume": 1200.0},
        {"Date": pd.NaT, "Symbol": "ISOTZ", "Close": 110.0, "Volume": 1300.0},
    ])
    adj = OHLCVAdjuster(tmp_path)
    res = adj.apply_adjustments(ohlcv, "ISOTZ", exchange="NSE", auto_adjust=True)
    assert len(res) == 2
    assert list(res["Date"].dt.strftime("%Y-%m-%d")) == ["2024-06-10", "2024-06-11"]


def test_engine_reload_and_resolve_concurrent_stress(tmp_path: Path):
    """Concurrent reload() and resolve() must never observe cleared/empty crosswalk dicts."""
    (tmp_path / "universe").mkdir()
    nse_u = pd.DataFrame({
        "SYMBOL": [f"SYM{i:03d}" for i in range(50)],
        "NAME OF COMPANY": [f"Company {i}" for i in range(50)],
        "ISIN NUMBER": [f"INE{i:06d}010" for i in range(50)],
    })
    write_parquet_atomic(nse_u, tmp_path / "universe" / "nse_equity_master.parquet")

    eng = UnifiedLakeEngine(tmp_path)
    errors: list[str] = []
    stop_flag = False

    def _reloader():
        for _ in range(15):
            eng.reload()

    def _resolver():
        while not stop_flag:
            ident = eng.resolve("SYM001")
            if ident.company_name != "Company 1":
                errors.append(f"Got stale identity: {ident}")
                break

    try:
        with ThreadPoolExecutor(max_workers=5) as pool:
            futs = [pool.submit(_resolver) for _ in range(4)]
            _reloader()
            stop_flag = True
            for f in futs:
                f.result()
        assert errors == []
    finally:
        eng.close()


def test_adjuster_rebuilds_index_on_dataframe_replacement(tmp_path: Path):
    """OHLCVAdjuster tracks source DataFrame by object identity (`is`), not `id()`, and rebuilds on replacement."""
    adj = OHLCVAdjuster(tmp_path)
    df1 = pd.DataFrame([
        {"symbol": "REPLA", "ExDate": "2024-01-10", "ActionType": "DIVIDEND", "DividendPerShareRs": 2.0, "ShareMultiplier": 1.0},
    ])
    adj._nse_actions = df1
    r1 = adj.get_symbol_actions("REPLA", exchange="NSE")
    assert len(r1) == 1 and r1.loc[0, "DividendPerShareRs"] == pytest.approx(2.0)
    assert adj._nse_indexed_src is df1

    df2 = pd.DataFrame([
        {"symbol": "REPLA", "ExDate": "2024-01-10", "ActionType": "DIVIDEND", "DividendPerShareRs": 9.0, "ShareMultiplier": 1.0},
    ])
    adj._nse_actions = df2
    r2 = adj.get_symbol_actions("REPLA", exchange="NSE")
    assert len(r2) == 1 and r2.loc[0, "DividendPerShareRs"] == pytest.approx(9.0)
    assert adj._nse_indexed_src is df2
