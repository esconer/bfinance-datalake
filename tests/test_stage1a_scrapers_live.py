from __future__ import annotations

import asyncio
import io
import json
import math
import zipfile
from datetime import date
from pathlib import Path
from unittest.mock import AsyncMock

import numpy as np
import pandas as pd
import pytest

from datalake.config import LakeConfig
from datalake.http_client import ResilientHTTPClient, SimpleHTTPResponse
from datalake.scrapers.deals_docs import DealsAndDocumentsScraper, _normalize_deals_frame
from datalake.scrapers.equity_eod import EquityEODScraper, repair_ohlc
from datalake.scrapers.fo_eod import DerivativesEODScraper
from datalake.scrapers.funds_flows import FundsAndFlowsScraper
from datalake.scrapers.indices import IndicesScraper
from datalake.scrapers.universe_actions import (
    UniverseAndActionsScraper,
    _normalize_action_frame,
)
from datalake.scrapers.xbrl import XBRLScraper, _safe_float
from datalake.state import StateStore


def _make_zip_bytes(filename: str, content: str | bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, content)
    return buf.getvalue()


class _FakeHTTP:
    """Minimal async HTTP stub mapping URL substrings to SimpleHTTPResponse."""

    def __init__(self, responses: dict[str, SimpleHTTPResponse]):
        self.responses = responses
        self.calls: list[str] = []

    async def get(self, url: str, **kwargs) -> SimpleHTTPResponse:
        self.calls.append(url)
        for key, resp in self.responses.items():
            if key in url:
                return resp
        return SimpleHTTPResponse(404, b"Not Found", {})

    async def post(self, url: str, json_body: dict, **kwargs) -> SimpleHTTPResponse:
        self.calls.append(url)
        for key, resp in self.responses.items():
            if key in url:
                return resp
        return SimpleHTTPResponse(404, b"Not Found", {})


# ---------------------------------------------------------------------------
# 1. http_client.py regressions
# ---------------------------------------------------------------------------


def test_http_client_does_not_reset_session_on_static_nse_404():
    """Static NSE 404 (e.g. holiday sec_bhavdata_full mirror) must return 404 immediately without session resets."""
    client = ResilientHTTPClient()
    client._nse_primed = True

    fake_resp = SimpleHTTPResponse(404, b"Not Found", {"Content-Type": "text/html"})
    mock_curl = AsyncMock()
    mock_curl.get = AsyncMock(return_value=fake_resp)
    client.curl_session = mock_curl
    client._prime_host = AsyncMock()

    url = "https://www.nseindia.com/products/content/sec_bhavdata_full_03012026.csv"
    resp = asyncio.run(client.get(url, prime_nse=True, fallback_proxy=False, retries=3))

    assert resp.status_code == 404
    assert mock_curl.get.await_count == 1
    assert client._prime_host.await_count == 0


def test_http_client_header_case_insensitive_lookup():
    resp = SimpleHTTPResponse(200, b"{}", {"Content-Type": "application/json; charset=utf-8"})
    assert resp.header("content-type") == "application/json; charset=utf-8"
    assert resp.header("CONTENT-TYPE") == "application/json; charset=utf-8"
    assert resp.header("x-missing", "fallback") == "fallback"


# ---------------------------------------------------------------------------
# 2. fo_eod.py regressions
# ---------------------------------------------------------------------------


def test_fo_udiff_repairs_ohlc_and_deduplicates_and_rejects_inf_and_negatives():
    """Live 2026-02-18 IOC STF had Close=180.85 > High=180.80; ensure OHLC repair, Inf/neg clamp, and dedup."""
    raw = pd.DataFrame([
        {
            "FinInstrmTp": "STF",
            "TckrSymb": "IOC",
            "XpryDt": "2026-04-28",
            "StrkPric": 0.0,
            "OptnTp": "XX",
            "OpnPric": 178.05,
            "HghPric": 180.80,
            "LwPric": 178.05,
            "ClsPric": 180.85,
            "SttlmPric": 180.85,
            "UndrlygPric": 179.5,
            "TtlTradgVol": 48,
            "TtlTrfVal": 864000.0,
            "OpnIntrst": 736125,
            "ChngInOpnIntrst": 100,
        },
        # Duplicate key row
        {
            "FinInstrmTp": "STF",
            "TckrSymb": "IOC",
            "XpryDt": "2026-04-28",
            "StrkPric": 0.0,
            "OptnTp": "XX",
            "OpnPric": 178.05,
            "HghPric": 180.80,
            "LwPric": 178.05,
            "ClsPric": 180.85,
            "SttlmPric": 180.85,
            "UndrlygPric": 179.5,
            "TtlTradgVol": 48,
            "TtlTrfVal": 864000.0,
            "OpnIntrst": 736125,
            "ChngInOpnIntrst": 100,
        },
        # Swapped High < Low + negative Turnover + Inf UnderlyingPrice
        {
            "FinInstrmTp": "IDO",
            "TckrSymb": "NIFTY",
            "XpryDt": "2026-02-26",
            "StrkPric": 23000.0,
            "OptnTp": "CE",
            "OpnPric": 120.0,
            "HghPric": 110.0,
            "LwPric": 130.0,
            "ClsPric": 125.0,
            "SttlmPric": 125.0,
            "UndrlygPric": "inf",
            "TtlTradgVol": 10,
            "TtlTrfVal": -500.0,
            "OpnIntrst": 500,
            "ChngInOpnIntrst": 0,
        },
    ])
    out = DerivativesEODScraper._normalize_fo_udiff(raw, date(2026, 2, 18), "NSE")
    assert len(out) == 2
    assert (out["High"] >= out["Low"]).all()
    assert (out["High"] >= out["Open"]).all()
    assert (out["High"] >= out["Close"]).all()
    assert (out["Low"] <= out["Open"]).all()
    assert (out["Low"] <= out["Close"]).all()
    ioc = out[out["Symbol"] == "IOC"].iloc[0]
    assert ioc["High"] == pytest.approx(180.85)
    nifty = out[out["Symbol"] == "NIFTY"].iloc[0]
    assert math.isnan(nifty["UnderlyingPrice"])
    assert math.isnan(nifty["TurnoverValue"])


def test_fo_handles_corrupt_zip_and_missing_columns(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)
    # PK prefix but invalid zip body
    http = _FakeHTTP({"BhavCopy_NSE_FO": SimpleHTTPResponse(200, b"PK\x03\x04corrupt", {})})
    scraper = DerivativesEODScraper(http, state, cfg)  # type: ignore[arg-type]
    df, _, _ = asyncio.run(scraper.fetch_nse_fo_day(date(2026, 2, 18)))
    assert df is None

    empty_norm = DerivativesEODScraper._normalize_fo_udiff(pd.DataFrame({"foo": [1]}), date(2026, 2, 18), "NSE")
    assert empty_norm.empty


# ---------------------------------------------------------------------------
# 3. equity_eod.py regressions
# ---------------------------------------------------------------------------


def test_equity_repair_ohlc_sanitizes_inf_and_negative_volumes():
    df = pd.DataFrame({
        "Open": [0.0, float("inf")],
        "High": [90.0, 110.0],
        "Low": [105.0, 95.0],
        "Close": [100.0, 102.0],
        "PrevClose": [98.0, 100.0],
        "Volume": [-10.0, float("inf")],
        "TurnoverValue": [-100.0, 5000.0],
    })
    fixed = repair_ohlc(df)
    assert not np.isinf(fixed.select_dtypes(include=[np.number]).to_numpy(dtype=float, na_value=np.nan)).any()
    assert (fixed["High"] >= fixed["Low"]).all()
    assert (fixed["High"] >= fixed["Close"]).all()
    assert (fixed["Low"] <= fixed["Close"]).all()
    assert pd.isna(fixed.loc[0, "Volume"])
    assert pd.isna(fixed.loc[1, "Volume"])
    assert pd.isna(fixed.loc[0, "TurnoverValue"])


def test_upstox_v3_handles_title_case_content_type_400_and_bad_candles(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    # Create minimal equity master with 2 symbols
    master = pd.DataFrame({
        "SYMBOL": ["BADSYM", "GOODSYM"],
        "SERIES": ["EQ", "EQ"],
        "ISIN NUMBER": ["INE999Z99999", "INE002A01018"],
        "DATE OF LISTING": ["01-JAN-2010", "01-JAN-2010"],
    })
    master.to_parquet(cfg.root_dir / "universe" / "nse_equity_master.parquet", index=False)

    err_400 = SimpleHTTPResponse(
        400,
        json.dumps({"status": "error", "errors": [{"errorCode": "UDAPI100011", "message": "Invalid"}]}).encode(),
        {"Content-Type": "application/json"},  # Title-case header!
    )
    ok_200 = SimpleHTTPResponse(
        200,
        json.dumps({
            "status": "success",
            "data": {
                "candles": [
                    ["2015-12-31T00:00:00+05:30", 239.1, 243.0, 238.1, 241.8, 17730034, 0],
                    ["bad-date", 100.0, 105.0, 99.0, 102.0, 100, 0],
                    ["2015-12-30T00:00:00+05:30", 100.0, 105.0, 99.0, -5.0, -10, 0],
                ]
            },
        }).encode(),
        {"Content-Type": "application/json"},
    )
    http = _FakeHTTP({"INE999Z99999": err_400, "INE002A01018": ok_200})
    scraper = EquityEODScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.seed_pre2016_via_upstox_cdn(start_year=2015, end_year=2015))

    # Title-case Content-Type 400 UDAPI100011 must be recorded as HOLIDAY (completed)
    assert state.is_completed("upstox_cloud_seed", "upstox_nse:BADSYM:2015_2015")
    # Valid candle written; bad-date & negative-close candles dropped
    p = cfg.root_dir / "equities" / "nse_cm_2015.parquet"
    assert p.exists()
    df = pd.read_parquet(p)
    assert len(df) == 1
    assert df["Symbol"].iloc[0] == "GOODSYM"
    assert df["Date"].iloc[0] == pd.Timestamp("2015-12-31")


def test_equity_udiff_handles_corrupt_zip_and_missing_columns(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)
    http = _FakeHTTP({"BhavCopy_NSE_CM": SimpleHTTPResponse(200, b"PK\x03\x04broken", {})})
    scraper = EquityEODScraper(http, state, cfg)  # type: ignore[arg-type]
    df, _, _ = asyncio.run(scraper._fetch_nse_udiff(date(2026, 2, 18)))
    assert df is None

    empty_norm = EquityEODScraper._normalize_udiff(pd.DataFrame({"foo": [1]}), date(2026, 2, 18), "NSE")
    assert empty_norm.empty


# ---------------------------------------------------------------------------
# 4. funds_flows.py regressions
# ---------------------------------------------------------------------------


def test_mfapi_rejects_inf_nav_and_participant_drops_unnamed_cols(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    mf_payload = {
        "meta": {"scheme_code": 119062, "scheme_name": "Test Fund"},
        "data": [
            {"date": "18-02-2026", "nav": "123.45"},
            {"date": "17-02-2026", "nav": "inf"},
            {"date": "16-02-2026", "nav": "-5.0"},
        ],
    }
    part_csv = (
        "Participant wise Open Interest (no. of contracts)\n"
        "Client Type,Future Index Long,Total Long Contracts,\n"
        "Client,100,100,\n"
        "FII,inf,200,\n"
        "TOTAL,300,300,\n"
    )
    http = _FakeHTTP({
        "api.mfapi.in/mf/119062": SimpleHTTPResponse(200, json.dumps(mf_payload).encode(), {}),
        "fao_participant_oi_18022026.csv": SimpleHTTPResponse(200, part_csv.encode(), {}),
    })
    ff = FundsAndFlowsScraper(http, state, cfg)  # type: ignore[arg-type]
    mf_df = asyncio.run(ff.sync_schemes_via_mfapi((119062,), year_filter=2026))
    assert len(mf_df) == 1
    assert mf_df["NAV"].iloc[0] == pytest.approx(123.45)

    asyncio.run(ff.sync_participant_oi(date(2026, 2, 18), date(2026, 2, 18)))
    oi_df = pd.read_parquet(cfg.root_dir / "flows" / "fao_participant_oi_2026.parquet")
    assert not any(c.startswith("Unnamed:") for c in oi_df.columns)
    assert len(oi_df) == 2
    fii_val = oi_df.loc[oi_df["Client Type"] == "FII", "Future Index Long"].iloc[0]
    assert pd.isna(fii_val)


# ---------------------------------------------------------------------------
# 5. indices.py regressions
# ---------------------------------------------------------------------------


def test_indices_repairs_ohlc_and_parses_single_digit_day_timestamp(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    # 15+ rows required by sync_daily_snapshots minimum row guard
    header = "Index Name,Index Date,Open Index Value,High Index Value,Low Index Value,Closing Index Value,Points Change,Change(%),Volume,Turnover (Rs. Cr.),P/E,P/B,Div Yield\n"
    rows = [
        "Nifty 50,18-02-2026,23000,22900,23100,23200,100,0.4,1000,100,22.5,3.5,1.2",
        "India VIX,18-02-2026,0,0,0,14.5,0.2,1.4,-,-,-,-,-",
    ] + [f"Nifty Test {i},18-02-2026,100,105,95,102,2,2.0,10,1,20,3,1" for i in range(15)]

    all_idx_payload = {
        "timestamp": "4-Dec-2026 15:30:00",  # single-digit day!
        "data": [{"index": "NIFTY 50", "key": "BROAD MARKET", "last": 24000, "open": 23900, "high": 24100, "low": 23850}],
    }
    http = _FakeHTTP({
        "ind_close_all_18022026.csv": SimpleHTTPResponse(200, (header + "\n".join(rows)).encode(), {}),
        "api/allIndices": SimpleHTTPResponse(200, json.dumps(all_idx_payload).encode(), {}),
    })
    idx = IndicesScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(idx.sync_daily_snapshots(date(2026, 2, 18), date(2026, 2, 18)))
    df = pd.read_parquet(cfg.root_dir / "indices" / "ind_close_all_2026.parquet")
    assert (df["High"] >= df["Low"]).all()
    assert (df["High"] >= df["Close"]).all()
    assert (df["Low"] <= df["Close"]).all()
    vix = df[df["IndexName"] == "India VIX"].iloc[0]
    assert vix["Open"] == pytest.approx(14.5)

    snap = asyncio.run(idx.sync_all_indices_snapshot())
    assert len(snap) == 1
    assert snap["Date"].iloc[0] == pd.Timestamp("2026-12-04")


# ---------------------------------------------------------------------------
# 6. deals_docs.py regressions
# ---------------------------------------------------------------------------


def test_short_selling_uses_trade_date_and_parses_comma_quantity(tmp_path: Path):
    """Live shortselling CSV uses `Trade Date` (T-1); must NOT overwrite with request date `d`."""
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    ss_csv = (
        "Trade Date,Symbol,Security Name,Quantity\n"
        "17-Feb-2026, ADANIENT , ADANI ENTERPRISES LTD ,\"1,250\"\n"
        "17-Feb-2026,BADNEG,NEG CO,-50\n"
    )
    fii_json = [
        {"category": "FII/FPI", "date": "18-Feb-2026", "buyValue": "12,345.67", "sellValue": "11,000.00", "netValue": "1,345.67"}
    ]
    http = _FakeHTTP({
        "shortselling_18022026.csv": SimpleHTTPResponse(200, ss_csv.encode(), {}),
        "fiidiiTradeReact": SimpleHTTPResponse(200, json.dumps(fii_json).encode(), {}),
    })
    deals = DealsAndDocumentsScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(deals.sync_short_selling(date(2026, 2, 18)))
    df_ss = pd.read_parquet(cfg.root_dir / "deals" / "short_selling.parquet")
    assert df_ss["Date"].iloc[0] == pd.Timestamp("2026-02-17")
    adani = df_ss[df_ss["Symbol"] == "ADANIENT"].iloc[0]
    assert adani["Quantity"] == pytest.approx(1250.0)
    bad = df_ss[df_ss["Symbol"] == "BADNEG"].iloc[0]
    assert pd.isna(bad["Quantity"])

    asyncio.run(deals.sync_cash_fii_dii_daily())
    df_fii = pd.read_parquet(cfg.root_dir / "flows" / "cash_fii_dii_flows.parquet")
    assert df_fii["buyValue"].iloc[0] == pytest.approx(12345.67)

    # _normalize_deals_frame rejects negative & inf
    raw_deals = pd.DataFrame({
        "Date": ["18-Feb-2026"],
        "Symbol": ["TCS"],
        "Quantity Traded": ["-100"],
        "Trade Price / Wght. Avg. Price": ["inf"],
    })
    norm_d = _normalize_deals_frame(raw_deals, "BULK")
    assert pd.isna(norm_d["Quantity Traded"].iloc[0])
    assert pd.isna(norm_d["Trade Price / Wght. Avg. Price"].iloc[0])


# ---------------------------------------------------------------------------
# 7. universe_actions.py regressions
# ---------------------------------------------------------------------------


def test_fo_ban_parses_header_date_skips_nil_and_supports_special_symbols(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    ban_csv = (
        "Securities in Ban For Trade Date 04-DEC-2026:\n"
        "1,M&M\n"
        "2,360ONE\n"
        "3,BAJAJ-AUTO\n"
        "4,NIL\n"
    )
    http = _FakeHTTP({"fo_secban.csv": SimpleHTTPResponse(200, ban_csv.encode(), {})})
    ua = UniverseAndActionsScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(ua.sync_upcoming_calendar_and_fo_ban())

    ban_df = pd.read_parquet(cfg.root_dir / "derivatives" / "fo_ban_list.parquet")
    assert ban_df["Symbol"].tolist() == ["M&M", "360ONE", "BAJAJ-AUTO"]
    assert (ban_df["Date"] == pd.Timestamp("2026-12-04")).all()


def test_action_frame_sanitizes_inf():
    df = pd.DataFrame({"ActionType": ["SPLIT"], "ShareMultiplier": [float("inf")], "DividendPerShareRs": [float("-inf")]})
    norm = _normalize_action_frame(df)
    assert norm["ShareMultiplier"].iloc[0] == pytest.approx(1.0)
    assert pd.isna(norm["DividendPerShareRs"].iloc[0])


# ---------------------------------------------------------------------------
# 8. xbrl.py regressions
# ---------------------------------------------------------------------------


def test_xbrl_safe_float_and_xml_reject_inf_and_overflow():
    assert math.isnan(_safe_float("inf"))
    assert math.isnan(_safe_float("-Infinity"))
    assert _safe_float("1,234.50") == pytest.approx(1234.5)

    xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance" xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin">
      <xbrli:context id="c1">
        <xbrli:period><xbrli:startDate>2025-10-01</xbrli:startDate><xbrli:endDate>2025-12-31</xbrli:endDate></xbrli:period>
      </xbrli:context>
      <in-bse-fin:RevenueFromOperations contextRef="c1">1000000000</in-bse-fin:RevenueFromOperations>
      <in-bse-fin:ProfitBeforeTax contextRef="c1">inf</in-bse-fin:ProfitBeforeTax>
      <in-bse-fin:TaxExpense contextRef="c1" scale="5000">10</in-bse-fin:TaxExpense>
    </xbrli:xbrl>
    """
    rows = XBRLScraper.parse_indas_xbrl(xml, default_symbol="TEST", source_url="http://example.com/a.xml")
    assert len(rows) == 1
    assert rows[0]["Sales_Cr"] == pytest.approx(100.0)
    assert "PBT_Cr" not in rows[0]
    assert "Tax_Cr" not in rows[0]


def test_bse_shareholding_normalizes_dot_zero_scrip_code(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    payload = {
        "Table": [
            {
                "qtrid": "124",
                "QtrName": "December 2025",
                "scripname": "RELIANCE",
                "ese_p": "50.30",
                "ese_np": "49.70",
                "tot_no_shs": "6765000000",
                "XBRLAttachment": "",
            }
        ]
    }
    http = _FakeHTTP({"Corp_Shareholding_ng": SimpleHTTPResponse(200, json.dumps(payload).encode(), {})})
    xb = XBRLScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(xb.sync_bse_shareholding("500325.0", symbol=None))

    df = pd.read_parquet(cfg.root_dir / "shareholding" / "bse_shareholding_history.parquet")
    assert df["ScripCode"].iloc[0] == "500325"
    assert state.is_completed("bse_shareholding", "500325")
