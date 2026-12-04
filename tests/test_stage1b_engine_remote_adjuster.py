from __future__ import annotations

from datetime import date
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from datalake.adjuster import OHLCVAdjuster
from datalake.engine import UnifiedLakeEngine
from datalake.remote import RemoteLakeClient

# ============================================================================
# 1. OHLCVAdjuster edge cases (adjuster.py)
# ============================================================================


def test_adjuster_sanitizes_zero_and_negative_splits_and_dividends(tmp_path: Path):
    """Zero, negative, and NaN ShareMultiplier/DividendPerShareRs must never corrupt valid same-day actions."""
    (tmp_path / "actions").mkdir()
    acts = pd.DataFrame([
        {"symbol": "TESTCO", "ExDate": "2024-06-10", "ActionType": "SPLIT", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
        {"symbol": "TESTCO", "ExDate": "2024-06-10", "ActionType": "SPLIT", "DividendPerShareRs": 0.0, "ShareMultiplier": 0.0},
        {"symbol": "TESTCO", "ExDate": "2024-06-10", "ActionType": "BONUS", "DividendPerShareRs": -5.0, "ShareMultiplier": 1.5},
        {"symbol": "TESTCO", "ExDate": "2024-06-12", "ActionType": "SPLIT", "DividendPerShareRs": 0.0, "ShareMultiplier": -3.0},
        {"symbol": "TESTCO", "ExDate": "2024-06-13", "ActionType": "SPLIT", "DividendPerShareRs": 0.0, "ShareMultiplier": float("inf")},
    ])
    acts.to_parquet(tmp_path / "actions" / "nse_corporate_actions.parquet", index=False)

    adj = OHLCVAdjuster(tmp_path)
    ga = adj.get_symbol_actions("TESTCO", exchange="NSE")
    assert len(ga) == 1
    assert ga.loc[0, "ShareMultiplier"] == pytest.approx(3.0)
    assert ga.loc[0, "DividendPerShareRs"] == pytest.approx(0.0)

    ohlcv = pd.DataFrame([
        {"Date": "2024-06-07", "Symbol": "TESTCO", "Series": "EQ", "Open": 300.0, "High": 305.0, "Low": 295.0, "Close": 300.0, "PrevClose": 300.0, "Volume": 1000.0, "TurnoverValue": 3e5},
        {"Date": "2024-06-10", "Symbol": "TESTCO", "Series": "EQ", "Open": 100.0, "High": 105.0, "Low": 95.0, "Close": 100.0, "PrevClose": 300.0, "Volume": 3000.0, "TurnoverValue": 3e5},
        {"Date": "2024-06-12", "Symbol": "TESTCO", "Series": "EQ", "Open": 102.0, "High": 106.0, "Low": 98.0, "Close": 102.0, "PrevClose": 100.0, "Volume": 2500.0, "TurnoverValue": 2.5e5},
    ])
    res = adj.apply_adjustments(ohlcv, "TESTCO", exchange="NSE", auto_adjust=True)
    # Exact continuity: pre-split Close 300 / 3 == 100, Volume 1000 * 3 == 3000
    assert res.loc[0, "Adj Close"] == pytest.approx(100.0)
    assert res.loc[0, "Close"] == pytest.approx(100.0)
    assert res.loc[0, "Volume"] == pytest.approx(3000.0)
    assert res.loc[1, "Stock Splits"] == pytest.approx(3.0)
    assert res.loc[2, "Stock Splits"] == pytest.approx(0.0)
    assert not np.isinf(res.select_dtypes(include=[np.number]).to_numpy(dtype=float)).any()


def test_adjuster_unsorted_mixed_date_types_and_zero_close(tmp_path: Path):
    """apply_adjustments must convert Date before sorting (handling mixed date/Timestamp/str) and survive zero Close."""
    (tmp_path / "actions").mkdir()
    acts = pd.DataFrame([
        {"symbol": "MIXDT", "ExDate": "2024-06-10", "ActionType": "SPLIT", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
        {"symbol": "MIXDT", "ExDate": "2024-07-01", "ActionType": "SPLIT", "DividendPerShareRs": 0.0, "ShareMultiplier": 5.0},
    ])
    acts.to_parquet(tmp_path / "actions" / "nse_corporate_actions.parquet", index=False)

    # Deliberately unsorted with mixed date, Timestamp, and non-ISO string
    ohlcv = pd.DataFrame([
        {"Date": "11-Jun-2024", "Symbol": "MIXDT", "Close": 0.0, "Volume": 500.0},
        {"Date": pd.Timestamp("2024-06-10", tz="UTC"), "Symbol": "MIXDT", "Close": 100.0, "Volume": 2000.0},
        {"Date": date(2024, 6, 7), "Symbol": "MIXDT", "Close": 200.0, "Volume": 1000.0},
    ])
    adj = OHLCVAdjuster(tmp_path)
    res = adj.apply_adjustments(ohlcv, "MIXDT", exchange="NSE", auto_adjust=True, include_future_splits=True)
    assert res["Date"].is_monotonic_increasing
    assert list(res["Date"].dt.strftime("%Y-%m-%d")) == ["2024-06-07", "2024-06-10", "2024-06-11"]
    # 2x in-window split + 5x future split -> day 0 factor = 1/10, day 1 factor = 1/5
    assert res.loc[0, "Adj Close"] == pytest.approx(20.0)
    assert res.loc[1, "Adj Close"] == pytest.approx(20.0)
    assert res.loc[0, "Volume"] == pytest.approx(10000.0)
    assert res.loc[1, "Volume"] == pytest.approx(10000.0)
    assert res.loc[2, "Adj Close"] == pytest.approx(0.0)


# ============================================================================
# 2. UnifiedLakeEngine edge cases & parity (engine.py)
# ============================================================================


def _seed_minimal_lake(root: Path) -> None:
    (root / "equities").mkdir(parents=True)
    (root / "indices").mkdir(parents=True)
    (root / "flows").mkdir(parents=True)
    (root / "universe").mkdir(parents=True)
    (root / "mutual_funds").mkdir(parents=True)

    pd.DataFrame([
        {"Date": pd.Timestamp("2025-01-02"), "Symbol": "RELIANCE", "Series": "EQ", "Open": 1200.0, "High": 1210.0, "Low": 1190.0, "Close": 1205.0, "PrevClose": 1200.0, "Volume": 10000, "TurnoverValue": 1.2e7},
        {"Date": pd.Timestamp("2025-01-03"), "Symbol": "RELIANCE", "Series": "EQ", "Open": 1205.0, "High": 1220.0, "Low": 1200.0, "Close": 1215.0, "PrevClose": 1205.0, "Volume": 12000, "TurnoverValue": 1.4e7},
    ]).to_parquet(root / "equities" / "nse_cm_2025.parquet", index=False)

    pd.DataFrame([
        {"Date": pd.Timestamp("2025-01-02"), "IndexName": "NIFTY 50", "Open": 24000.0, "High": 24100.0, "Low": 23900.0, "Close": 24050.0},
        {"Date": pd.Timestamp("2025-01-03"), "IndexName": "NIFTY 50", "Open": 24050.0, "High": 24200.0, "Low": 24000.0, "Close": 24150.0},
        {"Date": pd.Timestamp("2025-01-04"), "IndexName": "NIFTY 50", "Open": 24150.0, "High": 24180.0, "Low": 24100.0, "Close": 24120.0},
    ]).to_parquet(root / "indices" / "nifty_30y_ohlc_tri_pe.parquet", index=False)

    pd.DataFrame([
        {"Date": pd.Timestamp("2025-01-02"), "Client Type": "FII", "Future Index Long": 100},
        {"Date": pd.Timestamp("2025-01-02"), "Client Type": "DII", "Future Index Long": 200},
    ]).to_parquet(root / "flows" / "fao_participant_vol_2025.parquet", index=False)

    pd.DataFrame([
        {"Date": pd.Timestamp("2025-01-02"), "SchemeCode": 119551, "SchemeName": "HDFC Mid-Cap", "NAV": 150.5},
    ]).to_parquet(root / "mutual_funds" / "amfi_nav_2025.parquet", index=False)


def test_engine_date_range_edge_cases_and_aliases(tmp_path: Path):
    """Test start > end, single-day, weekend, tz-aware Timestamp, participant_volume alias, and no Pandas4Warning."""
    _seed_minimal_lake(tmp_path)
    with UnifiedLakeEngine(tmp_path) as eng:
        # start > end returns empty without crashing
        assert eng.history("RELIANCE", start="2025-01-10", end="2025-01-01").empty
        assert eng.download(["RELIANCE"], start="2025-01-10", end="2025-01-01") == {}
        assert eng.index_history("NIFTY 50", start="2025-01-10", end="2025-01-01").empty
        assert eng.mutual_fund(119551, start="2025-01-10", end="2025-01-01").empty

        # single-day window + mixed date / tz-aware Timestamp
        one = eng.history("RELIANCE", start=date(2025, 1, 2), end=pd.Timestamp("2025-01-02 15:30:00", tz="UTC"))
        assert len(one) == 1
        assert one.loc[0, "Close"] == pytest.approx(1205.0)

        # weekend range returns empty
        assert eng.history("RELIANCE", start="2025-01-04", end="2025-01-05").empty

        # participant_volume alias + case-insensitive client_type
        pv = eng.participant_volume(start="2025-01-02", end="2025-01-02", client_type="fii")
        assert len(pv) == 1
        assert pv.loc[0, "Client Type"] == "FII"

        # trading_days uses day_of_week (no Pandas4Warning)
        td = eng.trading_days(start="2025-01-01", end="2025-01-05", include_weekends=False)
        assert len(td) == 2
        assert all(d.day_of_week < 5 for d in td)


# ============================================================================
# 3. RemoteLakeClient bug fixes & parity (remote.py)
# ============================================================================


def test_remote_404_urls_do_not_crash_duckdb():
    """_equity_urls_for_range and continuous_futures must drop empty 404 URLs instead of crashing DuckDB."""
    client = RemoteLakeClient("owner/repo", load_httpfs=False)
    try:
        with patch.object(client, "_resolve_cdn_url", return_value=""), patch.object(client, "_get_compacted_bounds", return_value=None):
            assert client._equity_urls_for_range("NSE", 2099, 2100) == []
            assert client.continuous_futures("NIFTY", 1, 2099, 2100).empty
            assert client.history("RELIANCE", 2099, 2100, use_pack=False).empty
            assert client.fii_dii_flows().empty
            assert client.symbol_changes().empty
            assert client.fo_ban_list().empty
    finally:
        client.close()


def test_remote_apply_pack_actions_parity_and_safety():
    """_apply_pack_actions handles unsorted dates, zero/negative splits, and PrevClose demerger gap like OHLCVAdjuster."""
    df = pd.DataFrame([
        {"Date": "2025-01-03", "Series": "EQ", "Open": 850.0, "High": 860.0, "Low": 840.0, "Close": 850.0, "PrevClose": 850.0, "Volume": 2000.0, "TurnoverValue": 1.7e6},
        {"Date": date(2025, 1, 2), "Series": "EQ", "Open": 1000.0, "High": 1010.0, "Low": 990.0, "Close": 1000.0, "PrevClose": 1000.0, "Volume": 1000.0, "TurnoverValue": 1.0e6},
    ])
    # Include a bad 0.0 future split that previously caused ZeroDivisionError
    out = RemoteLakeClient._apply_pack_actions(
        df,
        actions_list=[["2025-02-01", 0.0, 0.0], ["2025-02-02", -5.0, -2.0]],
        auto_adjust=True,
    )
    assert out["Date"].is_monotonic_increasing
    # PrevClose 850 / prior_close 1000 = 0.85 demerger adjustment applied to day 0
    assert out.loc[0, "Adj Close"] == pytest.approx(850.0)
    assert out.loc[0, "Close"] == pytest.approx(850.0)
    assert out.loc[1, "Adj Close"] == pytest.approx(850.0)
    assert not np.isinf(out.select_dtypes(include=[np.number]).to_numpy(dtype=float)).any()


def test_remote_fii_dii_normalizes_date_1_and_sorts_chronologically():
    """fii_dii_flows must rename DuckDB Date_1 -> Date and sort chronologically, not alphabetically."""
    client = RemoteLakeClient("owner/repo", load_httpfs=False)
    try:
        raw = pd.DataFrame([
            {"buyValue": 100.0, "category": "DII", "date": "30-Oct-2026", "netValue": -10.0, "sellValue": 110.0, "Date_1": pd.Timestamp("2026-10-30")},
            {"buyValue": 200.0, "category": "FII/FPI", "date": "03-Dec-2026", "netValue": 50.0, "sellValue": 150.0, "Date_1": pd.Timestamp("2026-12-03")},
        ])
        with patch.object(client, "_resolve_cdn_url", return_value="https://cdn.example/fii.parquet"), \
             patch.object(client, "_safe_query", return_value=raw):
            res = client.fii_dii_flows()
            assert "Date" in res.columns
            assert "Date_1" not in res.columns
            assert list(res["Date"].dt.strftime("%Y-%m-%d")) == ["2026-10-30", "2026-12-03"]

            clipped = client.fii_dii_flows(start="2026-11-01", end="2026-12-31")
            assert len(clipped) == 1
            assert clipped.loc[0, "Date"] == pd.Timestamp("2026-12-03")
            assert client.fii_dii_flows(start="2026-12-31", end="2026-11-01").empty
    finally:
        client.close()


def test_remote_bse_corporate_actions_normalizes_exdate_1():
    """corporate_actions BSE httpfs must rename DuckDB ExDate_1 -> ExDate."""
    client = RemoteLakeClient("owner/repo", load_httpfs=False, use_pack=False)
    try:
        raw = pd.DataFrame([
            {"scrip_code": "500325", "ExDate_1": pd.Timestamp("2024-10-28"), "ActionType": "BONUS", "DividendPerShareRs": 0.0, "ShareMultiplier": 2.0},
            {"scrip_code": "500325", "ExDate_1": pd.Timestamp("2023-07-20"), "ActionType": "DEMERGER", "DividendPerShareRs": 0.0, "ShareMultiplier": 1.0},
        ])
        with patch.object(client, "_resolve_cdn_url", return_value="https://cdn.example/bse_ca.parquet"), \
             patch.object(client, "_safe_query", return_value=raw):
            all_ca = client.corporate_actions("500325.BO", use_pack=False)
            assert "ExDate" in all_ca.columns
            assert "ExDate_1" not in all_ca.columns
            assert len(all_ca) == 2
            assert all_ca["ExDate"].is_monotonic_increasing

            adj_only = client.corporate_actions("500325.BO", use_pack=False, include_non_adjusting=False)
            assert len(adj_only) == 1
            assert adj_only.loc[0, "ActionType"] == "BONUS"
    finally:
        client.close()


def test_remote_info_resolves_suffix_and_renamed_symbol():
    """info() must strip .NS/.BO suffixes and resolve renamed aliases (ZOMATO -> ETERNAL)."""
    client = RemoteLakeClient("owner/repo", load_httpfs=False, use_pack=True)
    try:
        fake_idx = {
            "aliases": {"ZOMATO": "ETERNAL", "ETERNAL": "ETERNAL", "RELIANCE": "RELIANCE"},
            "tickers": {
                "RELIANCE": {"meta": {"bse_code": "500325", "isin": "INE002A01018", "company_name": "Reliance Industries", "industry": "Energy", "face_value": 10.0}},
                "ETERNAL": {"meta": {"bse_code": "543320", "isin": "INE758T01015", "company_name": "Eternal Ltd", "industry": "Consumer", "face_value": 1.0}},
            },
        }
        client._ticker_index_loaded = True
        client._ticker_index = fake_idx
        client._ticker_index_loaded_nse = True
        client._ticker_index_nse = fake_idx

        client._screener_df_cache = pd.DataFrame([
            {"Symbol": "RELIANCE", "Close": 1335.7, "PE": 39.79, "Volume": 1000000},
            {"Symbol": "ZOMATO", "Close": 215.19, "PE": np.nan, "Volume": 500000},
            {"Symbol": "ETERNAL", "Close": 375.95, "PE": 132.84, "Volume": 2000000},
        ])

        rel_info = client.info("reliance.ns")
        assert rel_info["symbol"] == "RELIANCE"
        assert rel_info["bseCode"] == "500325"
        assert rel_info["regularMarketPrice"] == pytest.approx(1335.7)
        assert rel_info["trailingPE"] == pytest.approx(39.79)

        zom_info = client.info("ZOMATO")
        assert zom_info["symbol"] == "ETERNAL"
        assert zom_info["regularMarketPrice"] == pytest.approx(375.95)
        assert zom_info["trailingPE"] == pytest.approx(132.84)
    finally:
        client.close()


def test_remote_method_parity_aliases_and_ai_context():
    """Verify parity aliases (fundamentals, participant_vol, symbol_changes, mutual_funds) and ai_context_india wiring."""
    client = RemoteLakeClient("owner/repo", load_httpfs=False)
    try:
        assert client.fundamentals == client.financials
        assert client.participant_vol == client.participant_volume
        for name in ("symbol_changes", "mutual_funds", "market_universe", "sme_stocks", "delisted_stocks"):
            assert callable(getattr(client, name))

        # Verify ai_context_india passes participant_oi and fo_ban_symbols
        with patch.object(client, "fii_dii_flows", return_value=pd.DataFrame()), \
             patch.object(client, "delivery_anomalies", return_value={"scope": "test", "anomalies": []}), \
             patch.object(client, "liquidity_limits", return_value={"scope": "test", "positions": []}), \
             patch.object(client, "participant_oi", return_value=pd.DataFrame([{"Date": pd.Timestamp("2026-12-03"), "Client Type": "FII", "Future Index Long": 100, "Future Index Short": 50}])), \
             patch.object(client, "fo_ban_list", return_value=pd.DataFrame([{"Date": pd.Timestamp("2026-12-03"), "Symbol": "AMBUJACEM"}])):
            ctx = client.ai_context_india(symbols=["RELIANCE"])
            assert ctx["fo_ban_symbols"] == ["AMBUJACEM"]
            assert ctx["derivatives_participant_oi"] is not None
    finally:
        client.close()
