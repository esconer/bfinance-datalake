from __future__ import annotations

import asyncio
import io
import zipfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from datalake.config import today_ist
from datalake.doctor import WAVE6_DATASET_SPECS
from datalake.engine import UnifiedLakeEngine
from datalake.remote import RemoteLakeEngine
from datalake.scrapers.fo_eod import _decode_mwpl_payload, fetch_nse_mwpl_official
from datalake.scrapers.funds_flows import (
    _find_ter_col,
    _normalize_ter_excel_frame,
    fetch_amfi_ter_map,
    is_official_amfi_url,
    parse_amfi_ter_csv,
)
from datalake.scrapers.macro import (
    fetch_fbil_yield_curve,
    fetch_mospi_cpi,
    is_official_fbil_or_rbi_url,
    is_official_mospi_or_rbi_url,
    parse_fbil_yield_curve_csv,
    parse_mospi_cpi_csv,
    write_india_cpi,
)
from datalake.scrapers.mf_holdings import (
    _detect_holdings_header_frame,
    is_official_amc_url,
    parse_amc_holdings_frame,
    write_scheme_holdings,
)
from datalake.storage import read_table_safe, write_parquet_atomic


@dataclass
class _StubResponse:
    status_code: int
    content: bytes

    @property
    def text(self) -> str:
        return self.content.decode("utf-8", errors="replace")


class _StubHTTPClient:
    def __init__(self, responses: dict[str, _StubResponse]) -> None:
        self._responses = responses
        self.requested_urls: list[str] = []

    async def get(self, url: str, **_kwargs: Any) -> _StubResponse:
        self.requested_urls.append(url)
        if url in self._responses:
            return self._responses[url]
        return _StubResponse(404, b"Not Found")


# ---------------------------------------------------------------------------
# P0-1: Strict HTTPS & official-domain guards + hostname-based source labels
# ---------------------------------------------------------------------------


def test_p0_1_is_official_amc_url_strict_https() -> None:
    assert is_official_amc_url("https://amc.ppfas.com/downloads/holdings.xlsx")
    assert not is_official_amc_url("http://amc.ppfas.com/downloads/holdings.xlsx")
    assert not is_official_amc_url("file:///etc/passwd")
    assert not is_official_amc_url("https://evil.com/amc.ppfas.com/holdings.xlsx")


def test_p0_1_official_url_guards_macro_and_amfi() -> None:
    # FBIL / RBI
    assert is_official_fbil_or_rbi_url("https://www.fbil.org.in/uploads/gsec/curve.csv")
    assert is_official_fbil_or_rbi_url("https://fbil.org.in/curve.csv")
    assert is_official_fbil_or_rbi_url("https://data.rbi.org.in/DBIE/gsec.csv")
    assert not is_official_fbil_or_rbi_url("http://www.fbil.org.in/uploads/gsec/curve.csv")
    assert not is_official_fbil_or_rbi_url("https://evil.com/rbi.org.in/curve.csv")
    assert not is_official_fbil_or_rbi_url("https://notfbil.org.in/curve.csv")

    # MoSPI / RBI
    assert is_official_mospi_or_rbi_url("https://esankhyiki.mospi.gov.in/api/cpi")
    assert is_official_mospi_or_rbi_url("https://rbi.org.in/cpi.csv")
    assert not is_official_mospi_or_rbi_url("http://esankhyiki.mospi.gov.in/api/cpi")
    assert not is_official_mospi_or_rbi_url("https://evil.com/mospi.gov.in/cpi.csv")

    # AMFI
    assert is_official_amfi_url("https://www.amfiindia.com/spages/ter.csv")
    assert is_official_amfi_url("https://portal.amfiindia.com/spages/ter.csv")
    assert not is_official_amfi_url("http://www.amfiindia.com/spages/ter.csv")
    assert not is_official_amfi_url("https://fakeamfiindia.com/ter.csv")


def test_p0_1_fetchers_reject_unofficial_and_http_urls_upfront() -> None:
    http = _StubHTTPClient({})
    bad_urls = [
        "http://www.fbil.org.in/curve.csv",
        "https://evil.com/rbi.org.in/curve.csv",
        "file:///tmp/data.csv",
    ]
    for bad in bad_urls:
        with pytest.raises(ValueError, match="Unofficial FBIL/RBI"):
            asyncio.run(fetch_fbil_yield_curve(http, urls=[bad]))

    for bad in ["http://esankhyiki.mospi.gov.in/cpi.csv", "https://evil.com/rbi.org.in/cpi.csv"]:
        with pytest.raises(ValueError, match="Unofficial MoSPI/RBI"):
            asyncio.run(fetch_mospi_cpi(http, urls=[bad]))

    for bad in ["http://www.amfiindia.com/ter.csv", "https://moneycontrol.com/ter.csv"]:
        with pytest.raises(ValueError, match="Unofficial AMFI TER"):
            asyncio.run(fetch_amfi_ter_map(http, urls=[bad]))

    assert http.requested_urls == []


def test_p0_1_source_label_uses_hostname_not_path_substring() -> None:
    yc_csv = b"Date,Tenor,Yield\n2026-12-05,10Y,6.85\n"
    cpi_csv = b"Period,CPI_Combined\n2026-11-01,195.2\n"

    fbil_with_rbi_in_path = "https://www.fbil.org.in/rbi.org.in/yc.csv"
    mospi_with_rbi_in_path = "https://esankhyiki.mospi.gov.in/rbi.org.in/cpi.csv"
    rbi_yc_url = "https://data.rbi.org.in/DBIE/yc.csv"

    http = _StubHTTPClient({
        fbil_with_rbi_in_path: _StubResponse(200, yc_csv),
        mospi_with_rbi_in_path: _StubResponse(200, cpi_csv),
        rbi_yc_url: _StubResponse(200, yc_csv),
    })

    df_fbil = asyncio.run(fetch_fbil_yield_curve(http, urls=[fbil_with_rbi_in_path]))
    assert list(df_fbil["source"]) == ["FBIL_GSEC"]

    df_rbi = asyncio.run(fetch_fbil_yield_curve(http, urls=[rbi_yc_url]))
    assert list(df_rbi["source"]) == ["RBI_DBIE_GSEC"]

    df_mospi = asyncio.run(fetch_mospi_cpi(http, urls=[mospi_with_rbi_in_path]))
    assert list(df_mospi["source"]) == ["MOSPI_CPI"]


# ---------------------------------------------------------------------------
# P0-2: fetch_nse_mwpl_official default trade_date fallback
# ---------------------------------------------------------------------------


def test_p0_2_fetch_nse_mwpl_official_default_date_no_date_col() -> None:
    expected_dt = today_ist()
    dt_slug = expected_dt.strftime("%d%m%Y")
    url = f"https://nsearchives.nseindia.com/archives/nsccl/mwpl/combineoi_{dt_slug}.zip"

    # Official NSE combineoi CSV without an explicit Date column
    csv_bytes = (
        b"ISIN,Scrip Name,NSE Symbol,MWPL,Open Interest,Limit for Next Day\n"
        b"INE002A01018,RELIANCE INDUSTRIES LTD,RELIANCE,100000000,82000000,No Fresh Positions\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"combineoi_{dt_slug}.csv", csv_bytes)

    http = _StubHTTPClient({url: _StubResponse(200, buf.getvalue())})
    df = asyncio.run(fetch_nse_mwpl_official(http))
    assert len(df) == 1
    assert df.loc[0, "symbol"] == "RELIANCE"
    assert pd.Timestamp(df.loc[0, "trade_date"]).date() == expected_dt


# ---------------------------------------------------------------------------
# P1-1: Wave 6 sync methods call self.reload() so DuckDB views work immediately
# ---------------------------------------------------------------------------


def test_p1_1_engine_wave6_sync_methods_reload_duckdb_views(tmp_path: Path) -> None:
    eng = UnifiedLakeEngine(tmp_path)
    try:
        yc_url = "https://www.fbil.org.in/uploads/gsec/yc.csv"
        cpi_url = "https://esankhyiki.mospi.gov.in/api/cpi.csv"
        ter_url = "https://www.amfiindia.com/spages/ter.csv"
        amc_url = "https://amc.ppfas.com/downloads/holdings.csv"

        http = _StubHTTPClient({
            yc_url: _StubResponse(200, b"Date,Tenor,Yield\n05-12-2026,10Y,6.85\n"),
            cpi_url: _StubResponse(200, b"Period,CPI_Combined\n01-11-2026,195.2\n"),
            ter_url: _StubResponse(
                200,
                b"Scheme Code,Scheme Name,AMC,Regular Plan - Total TER (%),Direct Plan - Total TER (%)\n"
                b"122639,Parag Parikh Flexi Cap Fund - Direct Plan - Growth,PPFAS Mutual Fund,1.33,0.62\n",
            ),
            amc_url: _StubResponse(
                200,
                b"ISIN,Name of the Instrument,Asset Class,Industry / Rating,% to Net Assets,Market/Fair Value (Rs. in Lacs)\n"
                b"INE040A01034,HDFC Bank Ltd.,Equity,Banks,100.0,100000.0\n",
            ),
        })

        assert asyncio.run(eng.sync_sovereign_yield_curve(http, urls=[yc_url])) == 1
        assert int(eng.sql("SELECT COUNT(*) AS c FROM sovereign_yield_curve").iloc[0]["c"]) == 1

        assert asyncio.run(eng.sync_india_cpi(http, urls=[cpi_url])) == 1
        assert int(eng.sql("SELECT COUNT(*) AS c FROM india_cpi").iloc[0]["c"]) == 1

        assert asyncio.run(eng.sync_amfi_ter_map(http, urls=[ter_url])) == 1
        assert int(eng.sql("SELECT COUNT(*) AS c FROM amfi_ter_map").iloc[0]["c"]) == 1

        assert (
            asyncio.run(
                eng.sync_scheme_holdings(
                    [{"amc": "PPFAS Mutual Fund", "url": amc_url, "scheme_code": "122639"}],
                    disclosure_month="2026-11",
                    http_client=http,
                )
            )
            == 1
        )
        assert int(eng.sql("SELECT COUNT(*) AS c FROM scheme_holdings").iloc[0]["c"]) == 1
    finally:
        eng.close()


# ---------------------------------------------------------------------------
# P1-2: Indian DD-MM-YYYY and ISO YYYY-MM-DD date parsing
# ---------------------------------------------------------------------------


def test_p1_2_indian_dayfirst_and_iso_dates() -> None:
    # FBIL long format
    yc_long = parse_fbil_yield_curve_csv("Date,Tenor,Yield\n05-12-2026,10Y,6.85\n2026-12-05,5Y,6.60\n")
    assert all(pd.Timestamp(d).date() == date(2026, 12, 5) for d in yc_long["date"])

    # FBIL wide format
    yc_wide = parse_fbil_yield_curve_csv("Date,10Y\n05/12/2026,6.85\n")
    assert pd.Timestamp(yc_wide.loc[0, "date"]).date() == date(2026, 12, 5)

    # MoSPI CPI
    cpi = parse_mospi_cpi_csv("Period,CPI_Combined\n05-12-2026,195.2\n2026-11-01,194.0\n")
    months = [pd.Timestamp(d).date() for d in cpi["period_month"]]
    assert months == [date(2026, 11, 1), date(2026, 12, 1)]

    # AMFI TER
    ter = parse_amfi_ter_csv(
        "As Of Date,Scheme Code,Scheme Name,Total TER (%)\n"
        "05-12-2026,122639,Parag Parikh Flexi Cap Fund - Direct Plan - Growth,0.62\n"
    )
    assert pd.Timestamp(ter.loc[0, "as_of_date"]).date() == date(2026, 12, 5)


# ---------------------------------------------------------------------------
# P1-3: Mixed timezone offsets & IST conversion in engine.py and remote.py
# ---------------------------------------------------------------------------


def test_p1_3_mixed_tz_offsets_and_ist_conversion_engine_and_remote(tmp_path: Path) -> None:
    # 2025-07-13T20:00:00Z == 2025-07-14T01:30:00+05:30 (IST day is 2025-07-14!)
    fin_df = pd.DataFrame([
        {
            "Symbol": "TCS",
            "PeriodEnd": "2025-06-30",
            "PeriodType": "Quarterly",
            "NatureOfReport": "Consolidated",
            "FilingDate": "2025-07-13T20:00:00Z",
            "Revenue": 60000.0,
        },
        {
            "Symbol": "TCS",
            "PeriodEnd": "2025-03-31",
            "PeriodType": "Quarterly",
            "NatureOfReport": "Consolidated",
            "FilingDate": "2025-04-14T14:30:00+05:30",
            "Revenue": 58000.0,
        },
    ])
    write_parquet_atomic(fin_df, tmp_path / "fundamentals" / "xbrl_financials.parquet")

    eng = UnifiedLakeEngine(tmp_path)
    try:
        # Must not crash on mixed timezone offsets, and must exclude 2025-07-13T20:00:00Z (July 14 IST) when as_of=2025-07-13
        res_before = eng.financials("TCS", as_of="2025-07-13")
        assert len(res_before) == 1
        assert str(res_before.iloc[0]["PeriodEnd"]).startswith("2025-03-31")

        # Included when as_of is July 14 IST or equivalent UTC timestamp 2025-07-13T20:00:00Z
        res_on_ist = eng.financials("TCS", as_of="2025-07-13T20:00:00Z")
        assert len(res_on_ist) == 2
    finally:
        eng.close()

    # RemoteLakeEngine parity test
    remote = RemoteLakeEngine.__new__(RemoteLakeEngine)
    remote.use_pack = True
    remote.dossier = lambda _sym: {"financials": fin_df.copy()}  # type: ignore[method-assign]

    rem_before = remote.financials("TCS", as_of="2025-07-13")
    assert len(rem_before) == 1
    assert str(rem_before.iloc[0]["PeriodEnd"]).startswith("2025-03-31")

    rem_on_ist = remote.financials("TCS", as_of="2025-07-13T20:00:00Z")
    assert len(rem_on_ist) == 2


# ---------------------------------------------------------------------------
# P1-4: Synthetic ISIN collision disambiguation in mf_holdings.py
# ---------------------------------------------------------------------------


def test_p1_4_synthetic_isin_collision_preserved_in_write(tmp_path: Path) -> None:
    raw = pd.DataFrame([
        {
            "ISIN": "",
            "Name of the Instrument": "TREPS - Tri-Party Repo Deal 01",
            "Asset Class": "Cash",
            "Industry / Rating": "TREPS",
            "% to Net Assets": 50.0,
            "Market/Fair Value (Rs. in Lacs)": 5000.0,
        },
        {
            "ISIN": "",
            "Name of the Instrument": "TREPS - Tri-Party Repo Deal 02",
            "Asset Class": "Cash",
            "Industry / Rating": "TREPS",
            "% to Net Assets": 50.0,
            "Market/Fair Value (Rs. in Lacs)": 5000.0,
        },
    ])
    parsed, warnings_list = parse_amc_holdings_frame(
        raw, disclosure_month="2026-03", scheme_code="122639", amc="PPFAS Mutual Fund"
    )
    assert warnings_list == []
    assert len(parsed) == 2
    assert parsed["isin"].nunique() == 2

    out_path = write_scheme_holdings(tmp_path, parsed, disclosure_month="2026-03")
    stored = read_table_safe(out_path)
    assert len(stored) == 2
    assert stored["isin"].nunique() == 2


# ---------------------------------------------------------------------------
# P1-5: Excel NaN header cells do not become literal "nan"
# ---------------------------------------------------------------------------


def test_p1_5_excel_nan_headers_not_literal_nan() -> None:
    ter_raw = pd.DataFrame([
        ["Scheme Code", "Scheme Name", float("nan"), "Total TER (%)"],
        ["122639", "Test Fund - Direct - Growth", None, "0.50"],
    ])
    csv_out = _normalize_ter_excel_frame(ter_raw)
    header_line = csv_out.splitlines()[0]
    assert "nan" not in header_line.lower().split(",")

    hold_raw = pd.DataFrame([
        ["ISIN", "Name of the Instrument", float("nan"), "% to Net Assets"],
        ["INE040A01034", "HDFC Bank", None, 100.0],
    ])
    hold_df = _detect_holdings_header_frame(hold_raw)
    assert "nan" not in [c.lower() for c in hold_df.columns]
    assert "" in list(hold_df.columns)


# ---------------------------------------------------------------------------
# P1-6: Bounded ZIP decompression in _decode_mwpl_payload
# ---------------------------------------------------------------------------


def test_p1_6_mwpl_zip_bomb_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("combineoi_05122026.csv", b"ISIN,NSE Symbol\nINE002A01018,RELIANCE\n")
    zip_bytes = buf.getvalue()

    orig_getinfo = zipfile.ZipFile.getinfo

    def _huge_getinfo(self: zipfile.ZipFile, name: str) -> zipfile.ZipInfo:
        info = orig_getinfo(self, name)
        info.file_size = 51 * 1024 * 1024  # 51 MB > 50 MB limit
        return info

    monkeypatch.setattr(zipfile.ZipFile, "getinfo", _huge_getinfo)
    assert _decode_mwpl_payload(zip_bytes) == ""


# ---------------------------------------------------------------------------
# P1-7: write_india_cpi coerces unparseable period_month safely
# ---------------------------------------------------------------------------


def test_p1_7_write_india_cpi_coerces_invalid_dates(tmp_path: Path) -> None:
    df = pd.DataFrame([
        {
            "period_month": "NOT_A_DATE",
            "cpi_combined": 190.0,
            "yoy_inflation_pct": 4.5,
            "provisional": False,
            "source": "MOSPI_CPI",
        },
        {
            "period_month": "2026-11-01",
            "cpi_combined": 195.2,
            "yoy_inflation_pct": 5.1,
            "provisional": True,
            "source": "MOSPI_CPI",
        },
    ])
    out_path = write_india_cpi(tmp_path, df)
    stored = read_table_safe(out_path)
    assert len(stored) == 1
    assert pd.Timestamp(stored.loc[0, "period_month"]).date() == date(2026, 11, 1)


# ---------------------------------------------------------------------------
# P2-1 & P2-2: _find_ter_col word-boundary & doctor scheme_holdings is_yearly
# ---------------------------------------------------------------------------


def test_p2_1_find_ter_col_word_boundary() -> None:
    assert _find_ter_col(["Quarter", "Master", "Scheme Code"], ("total ter", "ter")) is None
    assert _find_ter_col(["Quarter", "Scheme TER", "Scheme Code"], ("total ter", "ter")) == "Scheme TER"


def test_p2_2_doctor_scheme_holdings_is_monthly() -> None:
    assert WAVE6_DATASET_SPECS["scheme_holdings"]["is_yearly"] is False


# ---------------------------------------------------------------------------
# P3 Audit Fixes: zero scipy, cross-exchange IV dedup, multi-sheet MF holdings,
# incremental CPI YoY, and dayfirst Sec112A date parsing
# ---------------------------------------------------------------------------


def test_p3_fo_eod_imports_and_runs_without_scipy(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib
    import sys

    import datalake.scrapers.fo_eod as fo_mod

    monkeypatch.setitem(sys.modules, "scipy", None)
    monkeypatch.setitem(sys.modules, "scipy.optimize", None)
    monkeypatch.setitem(sys.modules, "scipy.special", None)
    reloaded = importlib.reload(fo_mod)

    iv = reloaded._solve_implied_vol(
        reloaded._bs_price(22500.0, 22500.0, 30 / 365.0, 0.065, 0.22, "CE"),
        22500.0,
        22500.0,
        30 / 365.0,
        0.065,
        "CE",
    )
    assert iv == pytest.approx(0.22, abs=1e-6)


def test_p3_compute_eod_iv_surface_dedups_cross_exchange_preferring_nse() -> None:
    from datalake.scrapers.fo_eod import _bs_price, compute_eod_iv_surface

    trade_dt = date(2025, 3, 3)
    expiry_dt = date(2025, 3, 27)
    t_years = (expiry_dt - trade_dt).days / 365.0
    spot = 22500.0
    rate = 0.065

    df = pd.DataFrame([
        {
            "Date": pd.Timestamp(trade_dt),
            "Exchange": "BSE",
            "Symbol": "NIFTY",
            "ExpiryDate": pd.Timestamp(expiry_dt),
            "StrikePrice": 22500.0,
            "OptionType": "CE",
            "Close": _bs_price(spot, 22500.0, t_years, rate, 0.35, "CE"),
            "UnderlyingPrice": spot,
            "OpenInterest": 900.0,
        },
        {
            "Date": pd.Timestamp(trade_dt),
            "Exchange": "NSE",
            "Symbol": "NIFTY",
            "ExpiryDate": pd.Timestamp(expiry_dt),
            "StrikePrice": 22500.0,
            "OptionType": "CE",
            "Close": _bs_price(spot, 22500.0, t_years, rate, 0.20, "CE"),
            "UnderlyingPrice": spot,
            "OpenInterest": 1000.0,
        },
        {
            "Date": pd.Timestamp(trade_dt),
            "Exchange": "NSE",
            "Symbol": "NIFTY",
            "ExpiryDate": pd.Timestamp(expiry_dt),
            "StrikePrice": 22500.0,
            "OptionType": "PE",
            "Close": _bs_price(spot, 22500.0, t_years, rate, 0.22, "PE"),
            "UnderlyingPrice": spot,
            "OpenInterest": 1500.0,
        },
    ])
    surface = compute_eod_iv_surface(df, risk_free_rate=rate)
    assert len(surface) == 1
    assert float(surface.iloc[0]["atm_iv"]) == pytest.approx(0.21, abs=1e-4)
    # Must use NSE CE OI (1000), not NSE+BSE (1900)
    assert float(surface.iloc[0]["pcr_oi"]) == pytest.approx(1.5, rel=1e-6)


def test_p3_mf_holdings_multisheet_xlsx_and_float_scheme_code() -> None:
    import openpyxl

    from datalake.scrapers.mf_holdings import fetch_amc_holdings

    wb = openpyxl.Workbook()
    ws_idx = wb.active
    ws_idx.title = "Index"
    ws_idx.append(["Monthly Portfolio Index"])
    ws_idx.append(["Sheet", "Scheme"])
    ws_idx.append(["SchemeA", "PPFAS Flexi Cap"])

    ws1 = wb.create_sheet("SchemeA")
    ws1.append(["Scheme Code", "ISIN", "Name of the Instrument", "Asset Class", "% to Net Assets"])
    ws1.append([122639.0, "INE040A01034", "HDFC Bank Ltd.", "Equity", 100.0])

    ws2 = wb.create_sheet("SchemeB")
    ws2.append(["Scheme Code", "ISIN", "Name of the Instrument", "Asset Class", "% to Net Assets"])
    ws2.append([118989.0, "INE002A01018", "Reliance Industries Ltd.", "Equity", 100.0])

    buf = io.BytesIO()
    wb.save(buf)
    wb.close()

    url = "https://amc.ppfas.com/downloads/all_schemes_202603.xlsx"
    http = _StubHTTPClient({url: _StubResponse(200, buf.getvalue())})
    df = asyncio.run(fetch_amc_holdings(http, amc="PPFAS Mutual Fund", url=url, disclosure_month="2026-03"))
    assert len(df) == 2
    assert set(df["scheme_code"]) == {"122639", "118989"}


def test_p3_write_india_cpi_incremental_yoy_and_sec112a_dayfirst(tmp_path: Path) -> None:
    from datalake.scrapers.universe_actions import build_sec112a_fmv_2018

    base_df = parse_mospi_cpi_csv("Period,CPI Combined,Provisional\n2025-03,192.0,Final\n")
    write_india_cpi(tmp_path, base_df)

    # Single-month incremental update without YoY column must compute YoY from existing t-12m row
    inc_df = parse_mospi_cpi_csv("Period,CPI Combined,Provisional\n2026-03,201.6,Final\n")
    assert pd.isna(inc_df.loc[0, "yoy_inflation_pct"])
    out_path = write_india_cpi(tmp_path, inc_df)
    stored = read_table_safe(out_path)
    mar_26 = stored[pd.to_datetime(stored["period_month"]).dt.year == 2026].iloc[0]
    assert float(mar_26["yoy_inflation_pct"]) == pytest.approx(((201.6 / 192.0) - 1.0) * 100.0)

    # Sec 112A dayfirst=True parsing on DD-MM-YYYY where day <= 12
    bhav = pd.DataFrame([
        {"ISIN": "INE002A01018", "SYMBOL": "RELIANCE", "HIGH": 950.0, "CLOSE": 945.0, "TIMESTAMP": "05-01-2018"},
    ])
    fmv = build_sec112a_fmv_2018(bhav, trade_date=date(2018, 1, 5))
    assert len(fmv) == 1
    assert float(fmv.iloc[0]["fmv_inr"]) == pytest.approx(950.0)
