from __future__ import annotations

import inspect
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from datalake.adjuster import OHLCVAdjuster
from datalake.engine import (
    UnifiedLakeEngine,
    _PARTICIPANT_NUMERIC_COLS,
    _canonicalize_fo_instrument_type,
    _sanitize_participant_df,
)
from datalake.remote import RemoteLakeClient


# ---------------------------------------------------------------------------
# 1. F&O Cross-Era Continuity (OptionType IN ('XX', 'FF') + UDiFF Cutover)
# ---------------------------------------------------------------------------


def _write_cross_era_fo_lake(root: Path) -> None:
    fo_dir = root / "derivatives"
    fo_dir.mkdir(parents=True, exist_ok=True)

    # 2005 partition with both XX and legacy FF futures rows
    pd.DataFrame(
        [
            {
                "Date": pd.Timestamp("2005-01-03"),
                "Exchange": "NSE",
                "InstrumentType": "FUTSTK",
                "Symbol": "RELIANCE",
                "ExpiryDate": pd.Timestamp("2005-01-27"),
                "StrikePrice": 0.0,
                "OptionType": "XX",
                "Close": 540.0,
            },
            {
                "Date": pd.Timestamp("2005-01-04"),
                "Exchange": "NSE",
                "InstrumentType": "FUTSTK",
                "Symbol": "RELIANCE",
                "ExpiryDate": pd.Timestamp("2005-01-27"),
                "StrikePrice": 0.0,
                "OptionType": "FF",
                "Close": 545.0,
            },
            {
                "Date": pd.Timestamp("2005-01-04"),
                "Exchange": "NSE",
                "InstrumentType": "FUTIDX",
                "Symbol": "NIFTY",
                "ExpiryDate": pd.Timestamp("2005-01-27"),
                "StrikePrice": 0.0,
                "OptionType": "FF",
                "Close": 2110.0,
            },
        ]
    ).to_parquet(fo_dir / "nse_fo_2005.parquet", index=False)

    # 2024 partition spanning the 2024-07-08 UDiFF cutover (FUTIDX/FUTSTK -> IDF/STF)
    pd.DataFrame(
        [
            {
                "Date": pd.Timestamp("2024-07-05"),
                "Exchange": "NSE",
                "InstrumentType": "FUTIDX",
                "Symbol": "NIFTY",
                "ExpiryDate": pd.Timestamp("2024-07-25"),
                "StrikePrice": 0.0,
                "OptionType": "XX",
                "Close": 24350.0,
            },
            {
                "Date": pd.Timestamp("2024-07-08"),
                "Exchange": "NSE",
                "InstrumentType": "IDF",
                "Symbol": "NIFTY",
                "ExpiryDate": pd.Timestamp("2024-07-25"),
                "StrikePrice": 0.0,
                "OptionType": "XX",
                "Close": 24400.0,
            },
            {
                "Date": pd.Timestamp("2024-07-08"),
                "Exchange": "NSE",
                "InstrumentType": "STF",
                "Symbol": "RELIANCE",
                "ExpiryDate": pd.Timestamp("2024-07-25"),
                "StrikePrice": 0.0,
                "OptionType": "XX",
                "Close": 3200.0,
            },
        ]
    ).to_parquet(fo_dir / "nse_fo_2024.parquet", index=False)


def test_engine_continuous_futures_recovers_ff_and_canonicalizes_udiff(tmp_path: Path):
    _write_cross_era_fo_lake(tmp_path)
    eng = UnifiedLakeEngine(tmp_path)
    try:
        # DuckDB path: RELIANCE 2005 recovers FF row + 2024 STF -> FUTSTK
        cf_rel = eng.continuous_futures("RELIANCE", start="2005-01-01", end="2024-12-31")
        assert len(cf_rel) == 3
        assert set(cf_rel["OptionType"]) == {"XX", "FF"}
        assert set(cf_rel["InstrumentType"]) == {"FUTSTK"}

        # DuckDB path: NIFTY 2005 FF + 2024 pre/post UDiFF IDF -> FUTIDX
        cf_nifty = eng.continuous_futures("NIFTY", start="2005-01-01", end="2024-12-31")
        assert len(cf_nifty) == 3
        assert set(cf_nifty["OptionType"]) == {"XX", "FF"}
        assert set(cf_nifty["InstrumentType"]) == {"FUTIDX"}

        # Pandas fallback path (when DuckDB disabled)
        with patch("datalake.engine.HAS_DUCKDB", False):
            cf_fb = eng.continuous_futures("RELIANCE", start="2005-01-01", end="2024-12-31")
            assert len(cf_fb) == 3
            assert set(cf_fb["OptionType"]) == {"XX", "FF"}
            assert set(cf_fb["InstrumentType"]) == {"FUTSTK"}
    finally:
        eng.close()


def test_canonicalize_fo_instrument_type_all_udiff_codes():
    df = pd.DataFrame({"InstrumentType": ["IDF", "STF", "IDO", "STO", "FUTIDX", "OPTSTK"]})
    out = _canonicalize_fo_instrument_type(df)
    assert out["InstrumentType"].tolist() == ["FUTIDX", "FUTSTK", "OPTIDX", "OPTSTK", "FUTIDX", "OPTSTK"]


def test_remote_continuous_futures_ff_and_udiff_sql_and_canonicalization():
    cli = RemoteLakeClient("user/bfinance-datalake", load_httpfs=False)
    captured_sql: list[str] = []

    def fake_safe_query(sql: str, params=None):
        captured_sql.append(sql)
        return pd.DataFrame(
            [
                {"Date": pd.Timestamp("2005-01-04"), "Symbol": "RELIANCE", "OptionType": "FF", "InstrumentType": "FUTSTK", "Close": 545.0},
                {"Date": pd.Timestamp("2024-07-08"), "Symbol": "RELIANCE", "OptionType": "XX", "InstrumentType": "STF", "Close": 3200.0},
            ]
        )

    try:
        with patch.object(cli, "_resolve_cdn_urls_parallel", return_value=["https://cdn/2005.parquet", "https://cdn/2024.parquet"]), \
             patch.object(cli, "_safe_query", side_effect=fake_safe_query):
            df = cli.continuous_futures("RELIANCE", contract=1, start_year=2005, end_year=2024)
            assert len(df) == 2
            assert set(df["OptionType"]) == {"FF", "XX"}
            assert set(df["InstrumentType"]) == {"FUTSTK"}
            assert "OptionType IN ('XX', 'FF')" in captured_sql[0]
            assert "union_by_name=true" in captured_sql[0]
    finally:
        cli.close()


# ---------------------------------------------------------------------------
# 2. Resilient Participant OI/Vol Numeric Reads (2012/2019 String Partitions)
# ---------------------------------------------------------------------------


def _make_participant_row(dt: str, client: str, val: str | int, as_str: bool = False) -> dict:
    row: dict = {"Client Type": client, "Date": pd.Timestamp(dt)}
    for i, col in enumerate(_PARTICIPANT_NUMERIC_COLS):
        row[col] = f"{int(val) + i:,}" if as_str else int(val) + i
    return row


def test_engine_participant_oi_vol_and_duckdb_views_coerce_legacy_strings(tmp_path: Path):
    fl_dir = tmp_path / "flows"
    fl_dir.mkdir(parents=True, exist_ok=True)

    # 2012 legacy string-typed partition with commas and stray Unnamed: 15 column
    r2012 = _make_participant_row("2012-06-01", "FII", 1000, as_str=True)
    r2012["Unnamed: 15"] = None
    pd.DataFrame([r2012]).to_parquet(fl_dir / "fao_participant_oi_2012.parquet", index=False)
    pd.DataFrame([r2012]).to_parquet(fl_dir / "fao_participant_vol_2012.parquet", index=False)

    # 2025 modern int-typed partition
    r2025 = _make_participant_row("2025-06-02", "FII", 2000, as_str=False)
    pd.DataFrame([r2025]).to_parquet(fl_dir / "fao_participant_oi_2025.parquet", index=False)
    pd.DataFrame([r2025]).to_parquet(fl_dir / "fao_participant_vol_2025.parquet", index=False)

    eng = UnifiedLakeEngine(tmp_path)
    try:
        for fn in (eng.participant_oi, eng.participant_vol, eng.participant_volume):
            df = fn(start="2012-01-01", end="2025-12-31", client_type="FII")
            assert len(df) == 2
            assert not any(str(c).startswith("Unnamed:") for c in df.columns)
            for col in _PARTICIPANT_NUMERIC_COLS:
                assert pd.api.types.is_numeric_dtype(df[col]), f"{col} not numeric"
            assert df["Future Index Long"].sum() == pytest.approx(3000.0)

        # DuckDB views must also coerce all 14 contract columns to DOUBLE and drop Unnamed:
        agg_oi = eng.sql('SELECT SUM("Future Index Long") AS total_fil FROM participant_oi')
        assert agg_oi["total_fil"].iloc[0] == pytest.approx(3000.0)
        desc_oi = eng.sql("DESCRIBE participant_oi")
        assert not any(str(c).startswith("Unnamed:") for c in desc_oi["column_name"])

        agg_vol = eng.sql('SELECT SUM("Total Long Contracts") AS total_lc FROM participant_vol')
        assert agg_vol["total_lc"].iloc[0] == pytest.approx(3024.0)
    finally:
        eng.close()


def test_remote_participant_oi_vol_sanitizes_strings_and_unnamed():
    cli = RemoteLakeClient("user/bfinance-datalake", load_httpfs=False)
    raw_row = _make_participant_row("2012-06-01", "FII", 1500, as_str=True)
    raw_row["Unnamed: 15"] = ""
    raw_df = pd.DataFrame([raw_row])

    try:
        with patch.object(cli, "_resolve_cdn_urls_parallel", return_value=["https://cdn/oi_2012.parquet"]), \
             patch.object(cli, "_safe_query", return_value=raw_df):
            poi = cli.participant_oi(year=2012)
            assert "Unnamed: 15" not in poi.columns
            for col in _PARTICIPANT_NUMERIC_COLS:
                assert pd.api.types.is_numeric_dtype(poi[col])
            assert poi["Future Index Long"].sum() == pytest.approx(1500.0)

            pvol = cli.participant_volume(year=2012)
            assert pvol["Future Index Long"].sum() == pytest.approx(1500.0)
    finally:
        cli.close()


def test_sanitize_participant_df_handles_corrupt_strings():
    df = pd.DataFrame(
        {
            "Client Type": ["FII"],
            "Future Index Long": ["N/A"],
            "Future Index Short": [" 4,250 "],
            "Unnamed: 99": ["junk"],
            "Date": [pd.Timestamp("2012-01-02")],
        }
    )
    out = _sanitize_participant_df(df)
    assert "Unnamed: 99" not in out.columns
    assert pd.isna(out["Future Index Long"].iloc[0])
    assert out["Future Index Short"].iloc[0] == pytest.approx(4250.0)


# ---------------------------------------------------------------------------
# 3. Cross-Exchange BSE -> NSE Split Fallback & factor_returns 2000 Floor
# ---------------------------------------------------------------------------


def _write_bse_infy_2006_lake(root: Path) -> None:
    (root / "universe").mkdir(parents=True, exist_ok=True)
    (root / "equities").mkdir(parents=True, exist_ok=True)
    (root / "actions").mkdir(parents=True, exist_ok=True)

    # Crosswalk linking INFY <-> BSE 500209 via ISIN INE009A01021
    pd.DataFrame(
        [{"SYMBOL": "INFY", "NAME OF COMPANY": "Infosys Limited", "ISIN NUMBER": "INE009A01021", "FACE VALUE": 5.0}]
    ).to_parquet(root / "universe" / "nse_equity_master.parquet", index=False)
    pd.DataFrame(
        [{"SCRIP_CD": "500209", "ISIN_NUMBER": "INE009A01021", "Scrip_Name": "INFOSYS", "scrip_id": "INFY"}]
    ).to_parquet(root / "universe" / "bse_scrip_master.parquet", index=False)

    # BSE OHLCV around 2006-07-13 1:1 bonus (Close halves from 3386.45 -> 1680.25)
    pd.DataFrame(
        [
            {"Date": pd.Timestamp("2006-07-11"), "Exchange": "BSE", "InstrumentId": "500209", "Symbol": "INFOSYS", "Open": 3180.0, "High": 3200.0, "Low": 3140.0, "Close": 3150.70, "PrevClose": 3190.25, "Volume": 10000, "TurnoverValue": 3.15e7},
            {"Date": pd.Timestamp("2006-07-12"), "Exchange": "BSE", "InstrumentId": "500209", "Symbol": "INFOSYS", "Open": 3160.0, "High": 3400.0, "Low": 3150.0, "Close": 3386.45, "PrevClose": 3150.70, "Volume": 12000, "TurnoverValue": 4.06e7},
            {"Date": pd.Timestamp("2006-07-13"), "Exchange": "BSE", "InstrumentId": "500209", "Symbol": "INFOSYS", "Open": 1700.0, "High": 1710.0, "Low": 1670.0, "Close": 1680.25, "PrevClose": 3386.45, "Volume": 24000, "TurnoverValue": 4.03e7},
            {"Date": pd.Timestamp("2006-07-14"), "Exchange": "BSE", "InstrumentId": "500209", "Symbol": "INFOSYS", "Open": 1680.0, "High": 1690.0, "Low": 1640.0, "Close": 1650.75, "PrevClose": 1680.25, "Volume": 22000, "TurnoverValue": 3.63e7},
        ]
    ).to_parquet(root / "equities" / "bse_cm_2006.parquet", index=False)

    # BSE actions: MISSING 2006-07-13 bonus, HAS 2014-12-02 bonus (which NSE also has)
    pd.DataFrame(
        [
            {"scrip_code": "500209", "short_name": "INFOSYS", "ExDate": pd.Timestamp("2007-10-18"), "ActionType": "DIVIDEND", "DividendPerShareRs": 6.0, "ShareMultiplier": 1.0},
            {"scrip_code": "500209", "short_name": "INFOSYS", "ExDate": pd.Timestamp("2014-12-02"), "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
        ]
    ).to_parquet(root / "actions" / "bse_corporate_actions.parquet", index=False)

    # NSE actions: HAS 2006-07-13 1:1 bonus + 2014-12-03 (1 day offset) bonus + 2006-10-19 dividend
    pd.DataFrame(
        [
            {"symbol": "INFY", "ExDate": pd.Timestamp("2006-07-13"), "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
            {"symbol": "INFY", "ExDate": pd.Timestamp("2006-10-19"), "ActionType": "DIVIDEND", "DividendPerShareRs": 5.0, "ShareMultiplier": 1.0},
            {"symbol": "INFY", "ExDate": pd.Timestamp("2014-12-03"), "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
        ]
    ).to_parquet(root / "actions" / "nse_corporate_actions.parquet", index=False)


def test_adjuster_and_engine_bse_merges_missing_nse_splits_without_double_counting(tmp_path: Path):
    _write_bse_infy_2006_lake(tmp_path)

    adj = OHLCVAdjuster(tmp_path)
    merged_act = adj.get_symbol_actions("500209", exchange="BSE", fallback_nse_symbol="INFY")
    # 2006-07-13 bonus recovered; 2014-12-03 NSE bonus skipped (within 5d of BSE 2014-12-02); 2006-10-19 NSE div NOT duplicated
    ex_dates = set(merged_act["ExDate"].dt.strftime("%Y-%m-%d"))
    assert "2006-07-13" in ex_dates
    assert "2014-12-02" in ex_dates
    assert "2014-12-03" not in ex_dates
    assert "2006-10-19" not in ex_dates

    eng = UnifiedLakeEngine(tmp_path)
    try:
        hist = eng.history("500209", start="2006-07-11", end="2006-07-14", exchange="BSE", auto_adjust=True)
        assert len(hist) == 4
        d12 = hist.loc[hist["Date"] == pd.Timestamp("2006-07-12"), "Adj Close"].iloc[0]
        d13 = hist.loc[hist["Date"] == pd.Timestamp("2006-07-13"), "Adj Close"].iloc[0]
        sp13 = hist.loc[hist["Date"] == pd.Timestamp("2006-07-13"), "Stock Splits"].iloc[0]
        assert sp13 == pytest.approx(2.0)
        # 3386.45 / 2 = 1693.225 vs 1680.25 -> ~ -0.77% (and both divided by future 2014-12-02 2x split!)
        assert abs(d13 / d12 - 1.0) < 0.02

        dl = eng.download(["500209"], start="2006-07-11", end="2006-07-14", exchange="BSE", auto_adjust=True)
        assert "500209" in dl
        dl_df = dl["500209"]
        assert dl_df.loc[dl_df["Date"] == pd.Timestamp("2006-07-13"), "Stock Splits"].iloc[0] == pytest.approx(2.0)
    finally:
        eng.close()


def test_remote_bse_pack_recovers_missing_nse_split():
    cli = RemoteLakeClient("user/bfinance-datalake", load_httpfs=False)
    precomp_df = pd.DataFrame(
        [
            {"Date": pd.Timestamp("2006-07-12"), "Close": 3386.45, "PrevClose": 3150.70, "TurnoverValue": 4e7, "Volume": 10000, "Adj Close": 250.1710, "Stock Splits": 0.0, "Dividends": 0.0},
            {"Date": pd.Timestamp("2006-07-13"), "Close": 1680.25, "PrevClose": 3386.45, "TurnoverValue": 4e7, "Volume": 20000, "Adj Close": 124.1270, "Stock Splits": 0.0, "Dividends": 0.0},
            {"Date": pd.Timestamp("2014-12-02"), "Close": 2000.00, "PrevClose": 4000.00, "TurnoverValue": 4e7, "Volume": 20000, "Adj Close": 500.0000, "Stock Splits": 2.0, "Dividends": 0.0},
        ]
    )
    nse_act = pd.DataFrame(
        [
            {"ExDate": pd.Timestamp("2006-07-13"), "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
            {"ExDate": pd.Timestamp("2014-12-02"), "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
        ]
    )
    bse_idx = {
        "current_year": 2026,
        "tickers": {
            "500209": {
                "hist": [0, 100],
                "meta": {"symbol": "INFY", "bse_code": "500209", "isin": "INE009A01021"},
            }
        },
        "aliases": {},
        "bse_to_symbol": {},
        "isin_to_symbol": {"INE009A01021": "500209"},
    }
    nse_idx = {
        "current_year": 2026,
        "tickers": {"INFY": {"meta": {"bse_code": "500209", "isin": "INE009A01021"}}},
        "aliases": {},
        "bse_to_symbol": {"500209": "INFY"},
        "isin_to_symbol": {"INE009A01021": "INFY"},
    }

    def fake_load_idx(exchange: str = "NSE"):
        return bse_idx if exchange.upper() == "BSE" else nse_idx

    try:
        with patch.object(cli, "_load_ticker_index", side_effect=fake_load_idx), \
             patch.object(cli, "_fetch_pack_slice", return_value=precomp_df), \
             patch.object(cli, "dossier", return_value={"actions": nse_act}):
            out = cli.history("500209", start="2006-07-12", end="2006-07-13", exchange="BSE", auto_adjust=True, use_pack=True)
            assert len(out) == 2
            d12 = out.loc[out["Date"] == pd.Timestamp("2006-07-12"), "Adj Close"].iloc[0]
            d13 = out.loc[out["Date"] == pd.Timestamp("2006-07-13"), "Adj Close"].iloc[0]
            assert d12 == pytest.approx(125.0855, rel=1e-4)
            assert d13 == pytest.approx(124.1270, rel=1e-4)
            assert abs(d13 / d12 - 1.0) < 0.02
            assert out.loc[out["Date"] == pd.Timestamp("2006-07-13"), "Stock Splits"].iloc[0] == pytest.approx(2.0)
    finally:
        cli.close()


def test_factor_returns_default_start_is_2000(tmp_path: Path):
    sig = inspect.signature(UnifiedLakeEngine.factor_returns)
    assert sig.parameters["start"].default == "2000-01-01"

    idx_dir = tmp_path / "indices"
    idx_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        [
            {"Date": pd.Timestamp("2000-01-03"), "IndexName": "NIFTY 50", "Close": 1500.0, "TRI": 1500.0},
            {"Date": pd.Timestamp("2000-01-04"), "IndexName": "NIFTY 50", "Close": 1530.0, "TRI": 1530.0},
            {"Date": pd.Timestamp("2005-01-03"), "IndexName": "NIFTY 50", "Close": 2100.0, "TRI": 2100.0},
        ]
    ).to_parquet(idx_dir / "nifty_30y_ohlc_tri_pe.parquet", index=False)

    eng = UnifiedLakeEngine(tmp_path)
    try:
        fr = eng.factor_returns()
        assert not fr.empty
        assert pd.Timestamp("2000-01-04") in fr.index
    finally:
        eng.close()
