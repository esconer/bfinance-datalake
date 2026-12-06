"""Wave 8 tests (W8-DL-LIVE-FETCHERS):
Offline unit tests with mocked HTTP clients verifying:
1. Official FBIL/RBI Sovereign Yield Curve live fetcher & atomic sync (CSV, XLSX, fallback, 503 fail-closed).
2. Official MoSPI eSankhyiki / RBI CPI live fetcher & atomic sync (CSV, JSON, HTTP error fail-closed).
3. Official AMFI TER live fetcher & atomic sync (CSV, XLSX, Direct/Regular pairing, HTTP error fail-closed).
4. Official AMC Monthly Portfolio Holdings registry, CSV/XLSX fetcher, sync & official-domain-only enforcement.
5. LakeEngine Wave 6 methods (`build_sec112a_fmv_2018`, `build_eod_iv_surface`, `sync_wave6`) & CLI parsing.
"""

from __future__ import annotations

import asyncio
import io
import json
import math
from datetime import date
from pathlib import Path
from typing import Any

import openpyxl
import pandas as pd
import pytest

from datalake.cli import build_parser
from datalake.config import LakeConfig
from datalake.engine import LakeEngine, UnifiedLakeEngine
from datalake.http_client import SimpleHTTPResponse
from datalake.scrapers.funds_flows import (
    AMFI_TER_MAP_COLS,
    AMFI_TER_URLS,
    fetch_amfi_ter_map,
    sync_amfi_ter_map,
)
from datalake.scrapers.macro import (
    FBIL_YIELD_CURVE_URLS,
    INDIA_CPI_COLS,
    MOSPI_CPI_URLS,
    SOVEREIGN_YIELD_CURVE_COLS,
    fetch_fbil_yield_curve,
    fetch_mospi_cpi,
    sync_india_cpi,
    sync_sovereign_yield_curve,
)
from datalake.scrapers.mf_holdings import (
    AMC_DISCLOSURE_REGISTRY,
    SCHEME_HOLDINGS_COLS,
    fetch_amc_holdings,
    is_official_amc_url,
    sync_scheme_holdings,
)
from datalake.storage import read_table_safe, write_parquet_atomic


@pytest.fixture(autouse=True)
def _block_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Guarantee zero live network calls in all tests."""
    import socket

    def _forbid(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("Network access is forbidden in offline unit tests")

    monkeypatch.setattr(socket, "create_connection", _forbid)


class MockHTTPClient:
    """Deterministic async HTTP stub mapping URL -> SimpleHTTPResponse or Exception."""

    def __init__(self, responses: dict[str, SimpleHTTPResponse | Exception]):
        self.responses = responses
        self.requested_urls: list[str] = []

    async def get(self, url: str, **kwargs: Any) -> SimpleHTTPResponse:
        self.requested_urls.append(url)
        item = self.responses.get(url)
        if item is None:
            return SimpleHTTPResponse(404, b"Not Found", {})
        if isinstance(item, Exception):
            raise item
        return item


def _make_xlsx_bytes(rows: list[list[Any]]) -> bytes:
    """Build an in-memory .xlsx workbook and return raw bytes."""
    wb = openpyxl.Workbook()
    ws = wb.active
    for row in rows:
        ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


def _bs_price_ref(
    spot: float,
    strike: float,
    t_years: float,
    rate: float,
    sigma: float,
    opt_type: str,
) -> float:
    sqrt_t = math.sqrt(t_years)
    d1 = (math.log(spot / strike) + (rate + 0.5 * sigma * sigma) * t_years) / (sigma * sqrt_t)
    d2 = d1 - sigma * sqrt_t
    nd1 = 0.5 * (1.0 + math.erf(d1 / math.sqrt(2.0)))
    nd2 = 0.5 * (1.0 + math.erf(d2 / math.sqrt(2.0)))
    disc = math.exp(-rate * t_years)
    if opt_type == "CE":
        return spot * nd1 - strike * disc * nd2
    return strike * disc * (1.0 - nd2) - spot * (1.0 - nd1)


# ---------------------------------------------------------------------------
# 1. Official FBIL / RBI Sovereign Yield Curve Fetcher & Sync
# ---------------------------------------------------------------------------


def test_fetch_and_sync_fbil_yield_curve_success_fallback_and_fail_closed(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    fbil_csv = (
        b"Date,Tenor,Yield (%)\n"
        b"2026-03-31,91D,6.50\n"
        b"2026-03-31,1Y,6.72\n"
        b"2026-03-31,10Y,7.04\n"
    )

    primary_url = "https://www.fbil.org.in/uploads/gsec/FBIL_GSec_Par_Yield_Curve.csv"
    fallback_url = "https://data.rbi.org.in/DBIE/gsec_yield_curve.csv"

    # (a) Primary success + atomic sync
    http_ok = MockHTTPClient({primary_url: SimpleHTTPResponse(200, fbil_csv)})
    written = asyncio.run(sync_sovereign_yield_curve(cfg, http_ok, urls=[primary_url]))
    assert written == 3
    pq_path = tmp_path / "macro" / "sovereign_yield_curve.parquet"
    assert pq_path.exists()
    stored = read_table_safe(pq_path)
    assert list(stored.columns) == SOVEREIGN_YIELD_CURVE_COLS
    assert len(stored) == 3
    assert (stored["source"] == "FBIL_GSEC").all()

    # (b) Fallback URL when primary returns HTML error page
    http_fb = MockHTTPClient({
        primary_url: SimpleHTTPResponse(200, b"<html><body>Service Maintenance</body></html>"),
        fallback_url: SimpleHTTPResponse(200, fbil_csv),
    })
    df_fb = asyncio.run(fetch_fbil_yield_curve(http_fb, urls=[primary_url, fallback_url]))
    assert len(df_fb) == 3
    assert (df_fb["source"] == "RBI_DBIE_GSEC").all()
    assert http_fb.requested_urls == [primary_url, fallback_url]

    # (c) HTTP 503 fail-closed preserves existing Parquet without raising
    http_503 = MockHTTPClient({
        primary_url: SimpleHTTPResponse(503, b"Service Unavailable"),
        fallback_url: SimpleHTTPResponse(503, b"Service Unavailable"),
    })
    written_503 = asyncio.run(sync_sovereign_yield_curve(cfg, http_503, urls=[primary_url, fallback_url]))
    assert written_503 == 0
    preserved = read_table_safe(pq_path)
    assert len(preserved) == 3
    assert preserved.loc[preserved["tenor"] == "10Y", "yield_pct"].iloc[0] == pytest.approx(7.04)


def test_fetch_fbil_yield_curve_xlsx_bytes() -> None:
    xlsx_bytes = _make_xlsx_bytes([
        ["Date", "Tenor", "Yield (%)"],
        ["2026-03-31", "1Y", 6.75],
        ["2026-03-31", "10Y", 7.08],
    ])
    url = "https://www.fbil.org.in/uploads/gsec/FBIL_GSec_Par_Yield_Curve.xlsx"
    http = MockHTTPClient({url: SimpleHTTPResponse(200, xlsx_bytes)})
    df = asyncio.run(fetch_fbil_yield_curve(http, urls=[url]))
    assert len(df) == 2
    assert set(df["tenor"]) == {"1Y", "10Y"}
    assert df.loc[df["tenor"] == "10Y", "yield_pct"].iloc[0] == pytest.approx(7.08)


# ---------------------------------------------------------------------------
# 2. Official MoSPI eSankhyiki / RBI CPI Fetcher & Sync
# ---------------------------------------------------------------------------


def test_fetch_and_sync_mospi_cpi_csv_json_and_fail_closed(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    csv_url = "https://mospi.gov.in/sites/default/files/publication_reports/CPI_Combined_All_India.csv"
    json_url = "https://esankhyiki.mospi.gov.in/api/cpi/all-india-combined"

    # (a) eSankhyiki JSON payload
    esankhyiki_payload = json.dumps({
        "data": [
            {"Year": 2025, "Month": "January", "Combined": 190.0, "Status": "Final"},
            {"Year": 2026, "Month": "January", "Combined": 199.5, "Status": "Final"},
            {"Year": 2026, "Month": "February", "Combined": 200.4, "Status": "Provisional"},
        ]
    }).encode("utf-8")

    http_json = MockHTTPClient({json_url: SimpleHTTPResponse(200, esankhyiki_payload)})
    written = asyncio.run(sync_india_cpi(cfg, http_json, urls=[json_url]))
    assert written == 3
    pq_path = tmp_path / "macro" / "india_cpi.parquet"
    stored = read_table_safe(pq_path)
    assert list(stored.columns) == INDIA_CPI_COLS
    assert len(stored) == 3
    by_mo = stored.set_index(pd.to_datetime(stored["period_month"]).dt.strftime("%Y-%m"))
    assert by_mo.loc["2026-01", "yoy_inflation_pct"] == pytest.approx(((199.5 / 190.0) - 1.0) * 100.0)
    assert pd.isna(by_mo.loc["2026-02", "yoy_inflation_pct"])
    assert bool(by_mo.loc["2026-02", "provisional"]) is True

    # (b) CSV payload
    cpi_csv = (
        b"Period,CPI Combined,Provisional\n"
        b"2026-03,201.6,P\n"
    )
    http_csv = MockHTTPClient({csv_url: SimpleHTTPResponse(200, cpi_csv)})
    df_csv = asyncio.run(fetch_mospi_cpi(http_csv, urls=[csv_url]))
    assert len(df_csv) == 1
    assert df_csv.iloc[0]["cpi_combined"] == pytest.approx(201.6)
    assert bool(df_csv.iloc[0]["provisional"]) is True

    # (c) HTTP 500 fail-closed preserves existing Parquet
    http_err = MockHTTPClient({json_url: SimpleHTTPResponse(500, b"Internal Server Error")})
    written_err = asyncio.run(sync_india_cpi(cfg, http_err, urls=[json_url]))
    assert written_err == 0
    preserved = read_table_safe(pq_path)
    assert len(preserved) == 3


# ---------------------------------------------------------------------------
# 3. Official AMFI TER Fetcher & Sync
# ---------------------------------------------------------------------------


def test_fetch_and_sync_amfi_ter_csv_xlsx_and_fail_closed(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    csv_url = "https://www.amfiindia.com/spages/TER_Of_MF_Schemes.csv"
    xlsx_url = "https://portal.amfiindia.com/spages/TER_Of_MF_Schemes.xlsx"

    ter_csv = (
        b"Scheme Code,Scheme Name,AMC,Category,ISIN Growth,Total TER (%)\n"
        b"122639,Parag Parikh Flexi Cap Fund - Direct Plan - Growth,PPFAS Mutual Fund,Flexi Cap,INF879O01027,0.62\n"
        b"122640,Parag Parikh Flexi Cap Fund - Regular Plan - Growth,PPFAS Mutual Fund,Flexi Cap,INF879O01019,1.32\n"
    )

    # (a) CSV success + Direct/Regular pairing + atomic sync
    http_csv = MockHTTPClient({csv_url: SimpleHTTPResponse(200, ter_csv)})
    written = asyncio.run(
        sync_amfi_ter_map(cfg, http_csv, as_of_date=date(2026, 3, 31), urls=[csv_url])
    )
    assert written == 2
    pq_path = tmp_path / "mutual_funds" / "amfi_ter_map.parquet"
    stored = read_table_safe(pq_path)
    assert list(stored.columns) == AMFI_TER_MAP_COLS
    by_code = stored.set_index("scheme_code")
    assert by_code.loc["122639", "paired_scheme_code"] == "122640"
    assert by_code.loc["122639", "ter_spread_pct"] == pytest.approx(0.70)

    # (b) In-memory XLSX with title banner row
    xlsx_bytes = _make_xlsx_bytes([
        ["AMFI Total Expense Ratio Disclosure"],
        ["Scheme Code", "Scheme Name", "AMC", "Category", "ISIN Growth", "Total TER (%)"],
        [118989, "HDFC Flexi Cap Fund - Direct Plan - Growth", "HDFC Mutual Fund", "Flexi Cap", "INF179K01UT0", 0.74],
        [100119, "HDFC Flexi Cap Fund - Regular Plan - Growth", "HDFC Mutual Fund", "Flexi Cap", "INF179K01BF8", 1.44],
    ])
    http_xlsx = MockHTTPClient({xlsx_url: SimpleHTTPResponse(200, xlsx_bytes)})
    df_xlsx = asyncio.run(
        fetch_amfi_ter_map(http_xlsx, as_of_date=date(2026, 3, 31), urls=[xlsx_url])
    )
    assert len(df_xlsx) == 2
    by_code_x = df_xlsx.set_index("scheme_code")
    assert by_code_x.loc["118989", "paired_scheme_code"] == "100119"
    assert by_code_x.loc["118989", "ter_spread_pct"] == pytest.approx(0.70)

    # (c) HTTP 503 fail-closed preserves existing Parquet
    http_fail = MockHTTPClient({csv_url: SimpleHTTPResponse(503, b"Unavailable")})
    written_fail = asyncio.run(sync_amfi_ter_map(cfg, http_fail, urls=[csv_url]))
    assert written_fail == 0
    assert len(read_table_safe(pq_path)) == 2


# ---------------------------------------------------------------------------
# 4. Official AMC Monthly Portfolio Holdings Fetcher, Sync & Domain Enforcement
# ---------------------------------------------------------------------------


def test_official_sources_contain_zero_third_party_aggregators() -> None:
    forbidden = ("yahoo", "screener.in", "trendlyne", "moneycontrol", "valueresearch", "kuvera")
    all_urls = [
        *FBIL_YIELD_CURVE_URLS,
        *MOSPI_CPI_URLS,
        *AMFI_TER_URLS,
        *(m["disclosure_page"] for m in AMC_DISCLOSURE_REGISTRY.values()),
        *(m["url_template"] for m in AMC_DISCLOSURE_REGISTRY.values()),
    ]
    for url in all_urls:
        low = url.lower()
        assert not any(bad in low for bad in forbidden), f"Forbidden aggregator URL found: {url}"

    assert {
        "SBI_MF",
        "HDFC_MF",
        "ICICI_PRUDENTIAL",
        "PPFAS",
        "NIPPON_INDIA",
        "KOTAK_MF",
        "AXIS_MF",
        "MIRAE_ASSET",
    }.issubset(set(AMC_DISCLOSURE_REGISTRY.keys()))


def test_fetch_and_sync_amc_holdings_csv_xlsx_and_official_domain_only(tmp_path: Path) -> None:
    cfg = LakeConfig(root_dir=tmp_path)
    ppfas_csv_url = "https://amc.ppfas.com/downloads/portfolio-disclosure/ppfas_202603.csv"
    hdfc_xlsx_url = "https://files.hdfcfund.com/s3fs-public/Others/2026-03/Monthly_Portfolio_March_2026.xlsx"
    unofficial_urls = [
        "https://www.moneycontrol.com/mutual-funds/nav/ppfas/holdings.csv",
        "https://www.valueresearchonline.com/funds/122639/holdings.xlsx",
        "https://kuvera.in/api/v3/funds/122639.json",
        "https://query1.finance.yahoo.com/v8/finance/chart/INFY.NS",
        "https://www.screener.in/company/RELIANCE/",
        "https://trendlyne.com/mutual-fund/nav/122639/",
    ]

    for bad_url in unofficial_urls:
        assert not is_official_amc_url(bad_url)
        with pytest.raises(ValueError, match="Unofficial MF holdings URL rejected"):
            asyncio.run(
                fetch_amc_holdings(
                    MockHTTPClient({}),
                    amc="PPFAS Mutual Fund",
                    url=bad_url,
                    disclosure_month="2026-03",
                    scheme_code="122639",
                )
            )

    csv_payload = (
        b"ISIN,Name of the Instrument,Asset Class,Industry / Rating,% to Net Assets,Market/Fair Value (Rs. in Lacs)\n"
        b"INE040A01034,HDFC Bank Ltd.,Equity,Banks,55.0,55000.0\n"
        b"INE002A01018,Reliance Industries Ltd.,Equity,Energy,45.0,45000.0\n"
    )

    xlsx_payload = _make_xlsx_bytes([
        ["HDFC Mutual Fund - Monthly Portfolio Statement as on 31-Mar-2026"],
        ["ISIN", "Name of the Instrument", "Asset Class", "Industry / Rating", "% to Net Assets", "Market/Fair Value (Rs. in Lacs)"],
        ["INE467B01029", "Tata Consultancy Services Ltd.", "Equity", "IT", 60.0, 60000.0],
        ["IN0020230085", "7.18% GOI 2033", "Debt", "Sovereign", 40.0, 40000.0],
    ])

    http = MockHTTPClient({
        ppfas_csv_url: SimpleHTTPResponse(200, csv_payload),
        hdfc_xlsx_url: SimpleHTTPResponse(200, xlsx_payload),
    })

    # sync_scheme_holdings skips unofficial sources while writing valid official ones
    sources = [
        {"amc": "PPFAS Mutual Fund", "url": ppfas_csv_url, "scheme_code": "122639"},
        {"amc": "HDFC Mutual Fund", "url": hdfc_xlsx_url, "scheme_code": "118989"},
        {"amc": "Unofficial", "url": unofficial_urls[0], "scheme_code": "999999"},
    ]
    written = asyncio.run(sync_scheme_holdings(cfg, http, sources=sources, disclosure_month="2026-03"))
    assert written == 4
    # Unofficial URL must never even be requested
    assert unofficial_urls[0] not in http.requested_urls

    pq_path = tmp_path / "mutual_funds" / "scheme_holdings_202603.parquet"
    assert pq_path.exists()
    stored = read_table_safe(pq_path)
    assert list(stored.columns) == SCHEME_HOLDINGS_COLS
    assert len(stored) == 4
    assert set(stored["scheme_code"]) == {"122639", "118989"}
    assert set(stored["asset_class"]) == {"EQUITY", "DEBT"}


# ---------------------------------------------------------------------------
# 5. LakeEngine Wave 6 Methods & CLI Argument Parsing
# ---------------------------------------------------------------------------


def test_lake_engine_wave6_builders_and_sync_wave6(tmp_path: Path) -> None:
    assert LakeEngine is UnifiedLakeEngine
    eng = LakeEngine(tmp_path)

    # Seed local 2018 NSE & BSE equity Bhavcopies for Sec 112A FMV builder
    eq_dir = tmp_path / "equities"
    eq_dir.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(
        pd.DataFrame([
            {"ISIN": "INE002A01018", "SYMBOL": "RELIANCE", "HIGH": 965.0, "CLOSE": 961.2, "TIMESTAMP": "2018-01-31"},
        ]),
        eq_dir / "nse_cm_2018.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame([
            {"ISIN": "INE002A01018", "SC_CODE": "500325", "HIGH": 972.5, "CLOSE": 962.0, "Date": "2018-01-31"},
        ]),
        eq_dir / "bse_cm_2018.parquet",
    )

    # Seed local 2025 NSE F&O option chain for EOD IV surface builder
    deriv_dir = tmp_path / "derivatives"
    deriv_dir.mkdir(parents=True, exist_ok=True)
    trade_dt = date(2025, 3, 3)
    expiry_dt = date(2025, 3, 27)
    t_years = (expiry_dt - trade_dt).days / 365.0
    spot = 22500.0
    rate = 0.065
    fo_rows = []
    for k in (22000.0, 22500.0, 23000.0):
        fo_rows.append({
            "Date": pd.Timestamp(trade_dt),
            "Symbol": "NIFTY",
            "ExpiryDate": pd.Timestamp(expiry_dt),
            "StrikePrice": k,
            "OptionType": "CE",
            "Close": _bs_price_ref(spot, k, t_years, rate, 0.20, "CE"),
            "UnderlyingPrice": spot,
            "OpenInterest": 1000.0,
        })
        fo_rows.append({
            "Date": pd.Timestamp(trade_dt),
            "Symbol": "NIFTY",
            "ExpiryDate": pd.Timestamp(expiry_dt),
            "StrikePrice": k,
            "OptionType": "PE",
            "Close": _bs_price_ref(spot, k, t_years, rate, 0.22, "PE"),
            "UnderlyingPrice": spot,
            "OpenInterest": 1200.0,
        })
    write_parquet_atomic(pd.DataFrame(fo_rows), deriv_dir / "nse_fo_2025.parquet")

    # Direct local builders
    fmv_count = eng.build_sec112a_fmv_2018()
    assert fmv_count == 1
    fmv_stored = read_table_safe(tmp_path / "reference" / "sec112a_fmv_2018.parquet")
    assert float(fmv_stored.iloc[0]["fmv_inr"]) == pytest.approx(972.5)

    iv_count = eng.build_eod_iv_surface(year=2025, risk_free_rate=rate)
    assert iv_count == 1
    iv_stored = read_table_safe(tmp_path / "derivatives" / "iv_surface_2025.parquet")
    assert iv_stored.iloc[0]["underlying"] == "NIFTY"
    assert float(iv_stored.iloc[0]["atm_iv"]) == pytest.approx(0.21, abs=0.02)

    # Full sync_wave6 orchestration with mocked HTTP client
    fbil_url = "https://www.fbil.org.in/uploads/gsec/FBIL_GSec_Par_Yield_Curve.csv"
    cpi_url = "https://esankhyiki.mospi.gov.in/api/cpi/all-india-combined"
    ter_url = "https://www.amfiindia.com/spages/TER_Of_MF_Schemes.csv"
    amc_url = "https://amc.ppfas.com/downloads/portfolio-disclosure/ppfas_202603.csv"

    http = MockHTTPClient({
        fbil_url: SimpleHTTPResponse(200, b"Date,Tenor,Yield (%)\n2026-03-31,10Y,7.02\n"),
        cpi_url: SimpleHTTPResponse(
            200,
            json.dumps({"data": [{"Year": 2026, "Month": "March", "Combined": 201.5, "Status": "Provisional"}]}).encode(),
        ),
        ter_url: SimpleHTTPResponse(
            200,
            (
                b"Scheme Code,Scheme Name,AMC,Category,ISIN Growth,Total TER (%)\n"
                b"122639,Parag Parikh Flexi Cap Fund - Direct Plan - Growth,PPFAS,Flexi Cap,INF879O01027,0.62\n"
            ),
        ),
        amc_url: SimpleHTTPResponse(
            200,
            (
                b"ISIN,Name of the Instrument,Asset Class,Industry / Rating,% to Net Assets,Market/Fair Value (Rs. in Lacs)\n"
                b"INE040A01034,HDFC Bank Ltd.,Equity,Banks,100.0,100000.0\n"
            ),
        ),
    })

    summary = asyncio.run(
        eng.sync_wave6(
            http_client=http,
            as_of_date=date(2026, 3, 31),
            mf_sources=[{"amc": "PPFAS Mutual Fund", "url": amc_url, "scheme_code": "122639"}],
            disclosure_month="2026-03",
            iv_year=2025,
            fbil_urls=[fbil_url],
            cpi_urls=[cpi_url],
            ter_urls=[ter_url],
        )
    )
    assert summary == {
        "sovereign_yield_curve": 1,
        "india_cpi": 1,
        "amfi_ter_map": 1,
        "scheme_holdings": 1,
        "sec112a_fmv_2018": 1,
        "iv_surface": 1,
    }
    eng.close()


def test_cli_wave6_argument_parsing() -> None:
    parser = build_parser()

    args_w6 = parser.parse_args([
        "--data-dir", "/tmp/lake",
        "sync-wave6",
        "--as-of-date", "2026-03-31",
        "--iv-year", "2025",
        "--risk-free-rate", "0.068",
        "--disclosure-month", "2026-03",
        "--mf-sources-json", "sources.json",
    ])
    assert args_w6.cmd == "sync-wave6"
    assert args_w6.data_dir == "/tmp/lake"
    assert args_w6.as_of_date == "2026-03-31"
    assert args_w6.iv_year == 2025
    assert args_w6.risk_free_rate == pytest.approx(0.068)
    assert args_w6.disclosure_month == "2026-03"
    assert args_w6.mf_sources_json == "sources.json"

    args_macro = parser.parse_args(["sync-macro-wave6", "--as-of-date", "2026-03-31"])
    assert args_macro.cmd == "sync-macro-wave6"
    assert args_macro.as_of_date == "2026-03-31"

    args_ter = parser.parse_args(["sync-mf-ter", "--as-of-date", "2026-03-31"])
    assert args_ter.cmd == "sync-mf-ter"
    assert args_ter.as_of_date == "2026-03-31"

    args_fmv = parser.parse_args(["build-fmv-2018", "--trade-date", "2018-01-31"])
    assert args_fmv.cmd == "build-fmv-2018"
    assert args_fmv.trade_date == "2018-01-31"

    args_iv = parser.parse_args(["build-iv-surface", "--year", "2025", "--risk-free-rate", "0.07"])
    assert args_iv.cmd == "build-iv-surface"
    assert args_iv.year == 2025
    assert args_iv.risk_free_rate == pytest.approx(0.07)
