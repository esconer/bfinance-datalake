from __future__ import annotations

import io
import json
import zipfile
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from datalake.cli import build_parser
from datalake.engine import LakeEngine
from datalake.scrapers.fo_eod import (
    FO_MWPL_COLUMNS,
    fetch_nse_mwpl_official,
    is_official_nse_url,
    parse_nse_mwpl_csv,
    write_fo_mwpl,
)
from datalake.scrapers.macro import (
    RBI_WSS_MACRO_COLS,
    fetch_rbi_wss_official,
    is_official_rbi_url,
    parse_rbi_wss_payload,
    write_rbi_wss_macro,
)


class _MockResponse:
    def __init__(self, status_code: int, content: bytes | str) -> None:
        self.status_code = status_code
        if isinstance(content, str):
            self.text = content
            self.content = content.encode("utf-8")
        else:
            self.content = content
            self.text = content.decode("utf-8", errors="replace")


class _MockHTTPClient:
    def __init__(self, responses: dict[str, _MockResponse]) -> None:
        self._responses = responses
        self.requested_urls: list[str] = []

    async def get(self, url: str, **_kwargs: Any) -> _MockResponse:
        self.requested_urls.append(url)
        return self._responses.get(url, _MockResponse(404, b"Not Found"))


# ---------------------------------------------------------------------------
# 1. Official-Domain-Only URL Guard Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://nsearchives.nseindia.com/archives/nsccl/mwpl/combineoi_05122026.zip", True),
        ("https://www.nseindia.com/api/live-analysis-oi-spurts-underlyings", True),
        ("https://nseindia.com/content/fo/mwpl.csv", True),
        ("https://query1.finance.yahoo.com/v8/finance/chart/RELIANCE.NS", False),
        ("https://evil-nseindia.com/archives/combineoi.zip", False),
        ("https://nseindia.com.attacker.io/archives/combineoi.zip", False),
        ("https://www.moneycontrol.com/stocks/fno/mwpl", False),
        ("https://www.screener.in/company/RELIANCE/", False),
        ("http://www.nseindia.com/api/live-analysis-oi-spurts-underlyings", False),
        ("http://nsearchives.nseindia.com/archives/nsccl/mwpl/combineoi_05122026.zip", False),
        ("file:///etc/passwd", False),
        ("ftp://nsearchives.nseindia.com/archives/combineoi.zip", False),
        ("", False),
    ],
)
def test_is_official_nse_url_guard(url: str, expected: bool) -> None:
    assert is_official_nse_url(url) is expected


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://data.rbi.org.in/DBIE/wss_forex_reserves_m3.csv", True),
        ("https://www.rbi.org.in/Scripts/WSSViewDetail.aspx?TYPE=Section&PARAM1=2", True),
        ("https://cimsdbie.rbi.org.in/api/wss/latest", True),
        ("https://rbi.org.in/home.aspx", True),
        ("https://rbi.org.in.evil.com/wss.csv", False),
        ("https://fake-rbi.org.in/wss.csv", False),
        ("https://trendlyne.com/macro/rbi-wss/", False),
        ("https://www.moneycontrol.com/macro/forex-reserves", False),
        ("http://www.rbi.org.in/Scripts/WSSViewDetail.aspx?TYPE=Section&PARAM1=2", False),
        ("http://data.rbi.org.in/DBIE/wss_forex_reserves_m3.csv", False),
        ("file:///etc/passwd", False),
        ("javascript:alert(1)", False),
        ("", False),
    ],
)
def test_is_official_rbi_url_guard(url: str, expected: bool) -> None:
    assert is_official_rbi_url(url) is expected


@pytest.mark.asyncio
async def test_fetch_nse_mwpl_rejects_spoofed_domain_before_http_call() -> None:
    client = _MockHTTPClient({})
    with pytest.raises(ValueError, match="Unofficial NSE MWPL URL rejected"):
        await fetch_nse_mwpl_official(
            client,
            trade_date=date(2026, 12, 5),
            urls=["https://nseindia.com.spoofed.org/combineoi_05122026.zip"],
        )
    assert client.requested_urls == []


@pytest.mark.asyncio
async def test_fetch_rbi_wss_rejects_spoofed_domain_before_http_call() -> None:
    client = _MockHTTPClient({})
    with pytest.raises(ValueError, match="Unofficial RBI WSS URL rejected"):
        await fetch_rbi_wss_official(
            client,
            as_of_date=date(2026, 12, 5),
            urls=["https://evil-rbi.org.in/DBIE/wss.csv"],
        )
    assert client.requested_urls == []


# ---------------------------------------------------------------------------
# 2. NSE F&O MWPL Parsing, Ban Flagging, Parquet & DuckDB Roundtrip
# ---------------------------------------------------------------------------


def _sample_mwpl_csv() -> str:
    return (
        "Date,ISIN,Scrip Name,NSE Symbol,MWPL,Open Interest\n"
        "05-Dec-2026,INE002A01018,Reliance Industries Ltd,RELIANCE,\"10,000,000\",\"4,200,000\"\n"
        "05-Dec-2026,INE669E01016,Vodafone Idea Ltd,IDEA,\"1,000,000\",\"965,000\"\n"
        "05-Dec-2026,INE081A01020,Tata Steel Ltd,TATASTEEL,\"5,000,000\",\"4,750,000\"\n"
    )


def test_parse_nse_mwpl_csv_and_ban_flagging() -> None:
    df = parse_nse_mwpl_csv(_sample_mwpl_csv())
    assert list(df.columns) == list(FO_MWPL_COLUMNS)
    assert len(df) == 3

    by_sym = df.set_index("symbol")
    assert by_sym.loc["RELIANCE", "isin"] == "INE002A01018"
    assert by_sym.loc["RELIANCE", "mwpl_pct"] == pytest.approx(42.0)
    assert bool(by_sym.loc["RELIANCE", "in_ban"]) is False

    # IDEA at 96.5% -> in_ban True; TATASTEEL at exactly 95.0% -> in_ban True
    assert by_sym.loc["IDEA", "mwpl_pct"] == pytest.approx(96.5)
    assert bool(by_sym.loc["IDEA", "in_ban"]) is True
    assert by_sym.loc["TATASTEEL", "mwpl_pct"] == pytest.approx(95.0)
    assert bool(by_sym.loc["TATASTEEL", "in_ban"]) is True
    assert by_sym.loc["IDEA", "source"] == "NSE_MWPL"


def test_parse_nse_mwpl_zip_payload() -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("combineoi_05122026.csv", _sample_mwpl_csv())
    df = parse_nse_mwpl_csv(buf.getvalue())
    assert len(df) == 3
    assert set(df["symbol"]) == {"IDEA", "RELIANCE", "TATASTEEL"}


@pytest.mark.asyncio
async def test_mwpl_fetch_parquet_duckdb_and_empty_tolerance(tmp_path: Path) -> None:
    # 1. Missing and 0-byte tolerance
    eng_empty = LakeEngine(tmp_path)
    try:
        assert eng_empty.fo_mwpl().empty
        assert list(eng_empty.fo_mwpl().columns) == list(FO_MWPL_COLUMNS)
    finally:
        eng_empty.close()

    zero_p = tmp_path / "derivatives" / "fo_mwpl.parquet"
    zero_p.parent.mkdir(parents=True, exist_ok=True)
    zero_p.write_bytes(b"")
    eng_zero = LakeEngine(tmp_path)
    try:
        assert eng_zero.fo_mwpl().empty
    finally:
        eng_zero.close()
    zero_p.unlink()

    # 2. Official mocked fetch -> Parquet roundtrip -> LakeEngine & DuckDB view
    url = "https://nsearchives.nseindia.com/archives/nsccl/mwpl/combineoi_05122026.zip"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("combineoi_05122026.csv", _sample_mwpl_csv())
    client = _MockHTTPClient({url: _MockResponse(200, buf.getvalue())})

    eng = LakeEngine(tmp_path)
    try:
        written = await eng.sync_mwpl(client, trade_date=date(2026, 12, 5), urls=[url])
        assert written == 3
        assert client.requested_urls == [url]

        all_df = eng.fo_mwpl()
        assert len(all_df) == 3

        ban_df = eng.fo_mwpl(in_ban_only=True)
        assert set(ban_df["symbol"]) == {"IDEA", "TATASTEEL"}

        rel_df = eng.fo_mwpl(symbol="reliance")
        assert len(rel_df) == 1
        assert rel_df.iloc[0]["mwpl_pct"] == pytest.approx(42.0)

        sql_df = eng.sql("SELECT symbol, mwpl_pct, in_ban FROM fo_mwpl WHERE in_ban = TRUE ORDER BY symbol")
        assert list(sql_df["symbol"]) == ["IDEA", "TATASTEEL"]

        # Verify write_fo_mwpl idempotent upsert
        write_fo_mwpl(tmp_path, all_df)
        assert len(eng.fo_mwpl()) == 3
    finally:
        eng.close()


# ---------------------------------------------------------------------------
# 3. RBI WSS (Forex Reserves & M3) Parsing, Parquet & DuckDB Roundtrip
# ---------------------------------------------------------------------------


def _sample_rbi_wss_csv() -> str:
    return (
        "as_of_date,series,value_usd_mn,value_inr_cr,yoy_pct\n"
        "2026-11-27,Total Foreign Exchange Reserves,\"685,420.5\",\"5,785,120.0\",9.4\n"
        "2026-11-27,Broad Money (M3),,\"26,450,800.0\",10.8\n"
    )


def test_parse_rbi_wss_csv_and_json_payloads() -> None:
    df_csv = parse_rbi_wss_payload(_sample_rbi_wss_csv())
    assert list(df_csv.columns) == list(RBI_WSS_MACRO_COLS)
    assert len(df_csv) == 2

    by_ser = df_csv.set_index("series")
    assert by_ser.loc["FOREX_RESERVES", "value_usd_mn"] == pytest.approx(685420.5)
    assert by_ser.loc["FOREX_RESERVES", "value_inr_cr"] == pytest.approx(5785120.0)
    assert by_ser.loc["FOREX_RESERVES", "yoy_pct"] == pytest.approx(9.4)
    assert by_ser.loc["FOREX_RESERVES", "source"] == "RBI_WSS"

    assert pd.isna(by_ser.loc["M3", "value_usd_mn"])
    assert by_ser.loc["M3", "value_inr_cr"] == pytest.approx(26450800.0)
    assert by_ser.loc["M3", "yoy_pct"] == pytest.approx(10.8)

    json_payload = json.dumps(
        {
            "records": [
                {
                    "week_ended": "2026-12-04",
                    "indicator": "Foreign Exchange Reserves",
                    "usd_mn": 688100.0,
                    "inr_cr": 5810000.0,
                    "yoy_pct": 9.6,
                },
                {
                    "week_ended": "2026-12-04",
                    "indicator": "M3",
                    "inr_cr": 26510000.0,
                    "yoy_pct": 10.9,
                },
            ]
        }
    )
    df_json = parse_rbi_wss_payload(json_payload)
    assert len(df_json) == 2
    assert set(df_json["series"]) == {"FOREX_RESERVES", "M3"}


@pytest.mark.asyncio
async def test_rbi_wss_fetch_parquet_duckdb_and_empty_tolerance(tmp_path: Path) -> None:
    # 1. Missing and 0-byte tolerance
    eng_empty = LakeEngine(tmp_path)
    try:
        assert eng_empty.rbi_wss_macro().empty
        assert list(eng_empty.rbi_wss_macro().columns) == list(RBI_WSS_MACRO_COLS)
    finally:
        eng_empty.close()

    zero_p = tmp_path / "macro" / "rbi_wss_macro.parquet"
    zero_p.parent.mkdir(parents=True, exist_ok=True)
    zero_p.write_bytes(b"")
    eng_zero = LakeEngine(tmp_path)
    try:
        assert eng_zero.rbi_wss_macro().empty
    finally:
        eng_zero.close()
    zero_p.unlink()

    # 2. Official mocked fetch -> Parquet roundtrip -> LakeEngine & DuckDB view
    url = "https://data.rbi.org.in/DBIE/wss_forex_reserves_m3.csv"
    client = _MockHTTPClient({url: _MockResponse(200, _sample_rbi_wss_csv())})

    eng = LakeEngine(tmp_path)
    try:
        written = await eng.sync_rbi_wss(client, as_of_date=date(2026, 11, 27), urls=[url])
        assert written == 2
        assert client.requested_urls == [url]

        fx_df = eng.rbi_wss_macro(series="FOREX_RESERVES")
        assert len(fx_df) == 1
        assert fx_df.iloc[0]["value_usd_mn"] == pytest.approx(685420.5)

        m3_df = eng.rbi_wss_macro(series="m3")
        assert len(m3_df) == 1
        assert m3_df.iloc[0]["value_inr_cr"] == pytest.approx(26450800.0)

        sql_df = eng.sql("SELECT series, value_usd_mn, value_inr_cr FROM rbi_wss_macro ORDER BY series")
        assert list(sql_df["series"]) == ["FOREX_RESERVES", "M3"]

        # Verify write_rbi_wss_macro idempotent upsert
        write_rbi_wss_macro(tmp_path, eng.rbi_wss_macro())
        assert len(eng.rbi_wss_macro()) == 2
    finally:
        eng.close()


# ---------------------------------------------------------------------------
# 4. CLI Parser Wiring for sync-mwpl and sync-rbi-wss
# ---------------------------------------------------------------------------


def test_cli_parser_wiring_sync_mwpl_and_sync_rbi_wss() -> None:
    parser = build_parser()

    ns_mwpl = parser.parse_args(["--data-dir", "/tmp/lake", "sync-mwpl", "--trade-date", "2026-12-05"])
    assert ns_mwpl.cmd == "sync-mwpl"
    assert ns_mwpl.data_dir == "/tmp/lake"
    assert ns_mwpl.trade_date == "2026-12-05"

    ns_mwpl_default = parser.parse_args(["sync-mwpl"])
    assert ns_mwpl_default.cmd == "sync-mwpl"
    assert ns_mwpl_default.trade_date is None

    ns_wss = parser.parse_args(["--data-dir", "/tmp/lake", "sync-rbi-wss", "--as-of-date", "2026-12-05"])
    assert ns_wss.cmd == "sync-rbi-wss"
    assert ns_wss.data_dir == "/tmp/lake"
    assert ns_wss.as_of_date == "2026-12-05"

    ns_wss_default = parser.parse_args(["sync-rbi-wss"])
    assert ns_wss_default.cmd == "sync-rbi-wss"
    assert ns_wss_default.as_of_date is None
