from __future__ import annotations

import asyncio
import json
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from datalake.config import LakeConfig
from datalake.http_client import SimpleHTTPResponse
from datalake.scrapers.deals_docs import (
    DealsAndDocumentsScraper,
    _normalize_bse_deals_frame,
    _parse_nsdl_fpi_daily_html,
    _parse_nsdl_fpi_yearly_html,
)
from datalake.scrapers.macro import (
    FX_OUTPUT_COLS,
    MACRO_OUTPUT_COLS,
    MacroScraper,
    _parse_frankfurter_fx,
    _parse_fred_csv,
)
from datalake.state import StateStore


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


# ---------------------------------------------------------------------------
# 1. MacroScraper FX tests
# ---------------------------------------------------------------------------


def test_parse_frankfurter_fx_scrubs_invalid_and_computes_cross_rates():
    payload = {
        "amount": 1.0,
        "base": "EUR",
        "rates": {
            "2026-12-03": {"INR": 100.0, "USD": 1.08, "GBP": 0.84, "JPY": 170.0},
            "2026-12-02": {"INR": -10.0, "USD": 1.08, "GBP": 0.84, "JPY": 170.0},  # <= 0 dropped
            "2026-12-01": {"INR": 100.0, "USD": 0.0, "GBP": 0.84, "JPY": 170.0},    # div-by-zero dropped
            "2026-11-30": {"INR": 99.0, "USD": float("inf"), "GBP": 0.84, "JPY": 170.0},  # inf dropped
        },
    }
    df = _parse_frankfurter_fx(payload)
    assert list(df.columns) == FX_OUTPUT_COLS
    assert len(df) == 1
    row = df.iloc[0]
    assert row["Date"] == pd.Timestamp("2026-12-03")
    assert row["EURINR"] == pytest.approx(100.0)
    assert row["USDINR"] == pytest.approx(100.0 / 1.08)
    assert row["GBPINR"] == pytest.approx(100.0 / 0.84)
    assert row["JPYINR"] == pytest.approx(100.0 / 170.0)
    assert row["Source"] == "ECB_Frankfurter"


def test_macro_sync_fx_rates_writes_clean_sorted_parquet(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    payload = {
        "base": "EUR",
        "rates": {
            "1999-12-30": {"INR": 43.7, "USD": 1.005, "GBP": 0.62, "JPY": 102.5},  # filtered out by start_year=2000
            "2026-12-03": {"INR": 100.6625, "USD": 1.0827, "GBP": 0.834, "JPY": 173.61},
            "2000-01-13": {"INR": 44.724, "USD": 1.0276, "GBP": 0.6255, "JPY": 108.89},
        },
    }
    http = _FakeHTTP({
        "api.frankfurter.app": SimpleHTTPResponse(200, json.dumps(payload).encode(), {}),
    })
    scraper = MacroScraper(http, state, cfg)  # type: ignore[arg-type]
    df = asyncio.run(scraper.sync_fx_rates(start_year=2000))

    target = cfg.root_dir / "macro" / "fx_rates_inr.parquet"
    assert target.exists()
    out = pd.read_parquet(target)
    assert list(out.columns) == FX_OUTPUT_COLS
    assert len(df) == 2
    assert len(out) == 2
    assert out["Date"].is_monotonic_increasing
    assert out["Date"].iloc[0] == pd.Timestamp("2000-01-13")
    assert out["Date"].iloc[-1] == pd.Timestamp("2026-12-03")
    assert state.is_completed("macro_fx_rates", "2026-12-03")


def test_macro_sync_fx_rates_falls_back_to_fred_dexinus(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    dex_csv = (
        "observation_date,DEXINUS\n"
        "1999-12-31,43.55\n"
        "2000-01-03,43.55\n"
        "2026-11-23,92.91\n"
        "2026-11-24,.\n"
        "2026-11-25,-5.0\n"
        "2026-11-26,inf\n"
    )
    http = _FakeHTTP({
        "api.frankfurter.app": SimpleHTTPResponse(503, b"Service Unavailable", {}),
        "api.frankfurter.dev": SimpleHTTPResponse(503, b"Service Unavailable", {}),
        "id=DEXINUS": SimpleHTTPResponse(200, dex_csv.encode(), {}),
    })
    scraper = MacroScraper(http, state, cfg)  # type: ignore[arg-type]
    df = asyncio.run(scraper.sync_fx_rates(start_year=2000))

    assert len(df) == 2
    assert df["Source"].iloc[0] == "FRED_DEXINUS"
    assert df["USDINR"].tolist() == pytest.approx([43.55, 92.91])


# ---------------------------------------------------------------------------
# 2. MacroScraper India macro rates tests
# ---------------------------------------------------------------------------


def test_macro_sync_india_rates_merges_and_scrubs_fred_series(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    csv_10y = "observation_date,INDIRLTLT01STM\n2011-12-01,8.56\n2026-10-01,7.38\n2026-11-01,inf\n"
    csv_short = "observation_date,IRSTCI01INM156N\n1999-12-01,8.0\n2000-01-01,8.25\n2026-10-01,5.69\n"
    csv_repo = "observation_date,INTDSRINM193N\n2000-01-01,8.0\n2022-07-01,5.15\n"
    csv_cpi = "observation_date,INDCPIALLMINMEI\n2000-01-01,37.8\n2025-03-01,157.5517\n2025-04-01,-10.0\n"

    http = _FakeHTTP({
        "id=INDIRLTLT01STM": SimpleHTTPResponse(200, csv_10y.encode(), {}),
        "id=IRSTCI01INM156N": SimpleHTTPResponse(200, csv_short.encode(), {}),
        "id=INTDSRINM193N": SimpleHTTPResponse(200, csv_repo.encode(), {}),
        "id=INDCPIALLMINMEI": SimpleHTTPResponse(200, csv_cpi.encode(), {}),
    })
    scraper = MacroScraper(http, state, cfg)  # type: ignore[arg-type]
    df = asyncio.run(scraper.sync_india_macro_rates(start_year=2000))

    target = cfg.root_dir / "macro" / "india_macro_rates.parquet"
    assert target.exists()
    out = pd.read_parquet(target)
    assert list(out.columns) == MACRO_OUTPUT_COLS
    assert len(df) == 5
    assert out["Date"].is_monotonic_increasing
    assert out["Date"].min() == pd.Timestamp("2000-01-01")
    assert out["Date"].max() == pd.Timestamp("2026-10-01")
    assert not np.isinf(out[["India10Y_Pct", "IndiaShortRate_Pct", "RBIRepo_Pct", "IndiaCPI_Index"]].to_numpy(dtype=float, na_value=np.nan)).any()
    last = out.iloc[-1]
    assert last["India10Y_Pct"] == pytest.approx(7.38)
    assert last["IndiaShortRate_Pct"] == pytest.approx(5.69)
    assert last["Source"] == "FRED"


def test_parse_fred_csv_handles_html_error_page():
    assert _parse_fred_csv("<html><body>503 Error</body></html>", "India10Y_Pct").empty


# ---------------------------------------------------------------------------
# 3. BSE Bulk/Block Deals tests
# ---------------------------------------------------------------------------


def test_bse_bulk_block_deals_html_fallback_and_schema(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    bulk_html = """
    <html><body><table>
      <tr><th>Deal Date</th><th>Security Code</th><th>Security Name</th><th>Client Name</th><th>Deal Type *</th><th>Quantity</th><th>Price **</th></tr>
      <tr><td>03/12/2026</td><td>545024</td><td>ANTALA</td><td>CLIENT A</td><td>S</td><td>1,52,000</td><td>30.83</td></tr>
      <tr><td>01/12/2026</td><td>500325</td><td>RELIANCE</td><td>CLIENT OLD</td><td>B</td><td>10,000</td><td>1300.00</td></tr>
    </table></body></html>
    """
    block_html = """
    <html><body><table>
      <tr><th>Deal Date</th><th>Security Code</th><th>Security Name</th><th>Client Name</th><th>Deal Type *</th><th>Quantity</th><th>Trade Price</th></tr>
      <tr><td>02/12/2026</td><td>544600</td><td>LENSKART</td><td>BNP PARIBAS</td><td>B</td><td>30,07,000</td><td>706.65</td></tr>
    </table></body></html>
    """
    http = _FakeHTTP({
        "BulkBlockDeal/w": SimpleHTTPResponse(200, b"<html>Error</html>", {}),
        "BlockDeal/w": SimpleHTTPResponse(200, b"<html>Error</html>", {}),
        "bulk_deals.aspx": SimpleHTTPResponse(200, bulk_html.encode(), {}),
        "block_deals.aspx": SimpleHTTPResponse(200, block_html.encode(), {}),
    })
    scraper = DealsAndDocumentsScraper(http, state, cfg)  # type: ignore[arg-type]
    df = asyncio.run(scraper.sync_bse_bulk_block_deals(start_date=date(2026, 12, 2), end_date=date(2026, 12, 3)))

    target = cfg.root_dir / "deals" / "bulk_block_deals.parquet"
    assert target.exists()
    out = pd.read_parquet(target)
    assert len(df) == 2
    assert len(out) == 2
    assert set(out["Exchange"]) == {"BSE"}
    assert set(out["DealType"]) == {"BULK", "BLOCK"}
    antala = out[out["Symbol"] == "ANTALA"].iloc[0]
    assert antala["Buy/Sell"] == "SELL"
    assert antala["Quantity Traded"] == pytest.approx(152000.0)
    assert antala["Trade Price / Wght. Avg. Price"] == pytest.approx(30.83)
    assert antala["Remarks"] == "BSE:545024"


def test_normalize_bse_deals_json_payload_scrubs_inf_and_negatives():
    raw = pd.DataFrame([
        {
            "Deal Date": "03/12/2026",
            "Security Code": "500325.0",
            "Security Name": "reliance",
            "Client Name": "FUND X",
            "Deal Type": "P",
            "Quantity": "-100",
            "Price": "inf",
        }
    ])
    norm = _normalize_bse_deals_frame(raw, "BULK")
    assert len(norm) == 1
    assert norm["Exchange"].iloc[0] == "BSE"
    assert norm["Symbol"].iloc[0] == "RELIANCE"
    assert norm["Buy/Sell"].iloc[0] == "BUY"
    assert norm["Remarks"].iloc[0] == "BSE:500325"
    assert pd.isna(norm["Quantity Traded"].iloc[0])
    assert pd.isna(norm["Trade Price / Wght. Avg. Price"].iloc[0])


# ---------------------------------------------------------------------------
# 4. NSDL FPI Historical Cash Flow tests
# ---------------------------------------------------------------------------


def test_nsdl_fpi_backfill_parses_daily_and_yearly_and_handles_errors(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    monthly_html = """
    <html><body><table>
      <tr>
        <th>Reporting Date</th><th>Debt/Debt-VRR/Equity/Hybrid</th><th>Investment Route</th>
        <th>Gross Purchases(Rs. Crore)</th><th>Gross Sales (Rs. Crore)</th><th>Net Investment (Rs. Crore)</th>
      </tr>
      <tr><td>04-Dec-2026</td><td>Equity</td><td>Stock Exchange</td><td>15,691.23</td><td>15,243.74</td><td>447.49</td></tr>
      <tr><td>04-Dec-2026</td><td>Equity</td><td>Sub-total</td><td>16,000.00</td><td>15,500.00</td><td>500.00</td></tr>
      <tr><td>04-Dec-2026</td><td>Debt</td><td>Stock Exchange</td><td>2,000.00</td><td>1,000.00</td><td>1,000.00</td></tr>
    </table></body></html>
    """
    yearly_html = """
    <html><body><table>
      <tr>
        <th>Calendar Year</th><th>INR Crores Equity</th><th>INR Crores Debt-General Limit</th>
        <th>INR Crores Debt-VRR</th><th>INR Crores Total</th>
      </tr>
      <tr><td>January</td><td>-35,962</td><td>-7,308</td><td>60</td><td>-43,210</td></tr>
      <tr><td>February</td><td>12,000</td><td>3,000</td><td>500</td><td>15,500</td></tr>
      <tr><td>Total</td><td>-23,962</td><td>-4,308</td><td>560</td><td>-27,710</td></tr>
    </table></body></html>
    """
    http = _FakeHTTP({
        "Monthly.aspx": SimpleHTTPResponse(200, monthly_html.encode(), {}),
        "Yearwise.aspx": SimpleHTTPResponse(200, yearly_html.encode(), {}),
    })
    scraper = DealsAndDocumentsScraper(http, state, cfg)  # type: ignore[arg-type]
    df = asyncio.run(scraper.backfill_historical_fii_dii(start_year=2026, end_year=2026))

    daily_out = pd.read_parquet(cfg.root_dir / "flows" / "cash_fii_dii_flows.parquet")
    assert len(daily_out) == 1
    assert daily_out["category"].iloc[0] == "FII/FPI"
    assert daily_out["netValue"].iloc[0] == pytest.approx(500.0)

    monthly_out = pd.read_parquet(cfg.root_dir / "flows" / "fpi_monthly_flows.parquet")
    assert len(df) == 2
    assert len(monthly_out) == 2
    assert monthly_out["Equity_Net_Cr"].tolist() == pytest.approx([-35962.0, 12000.0])
    assert monthly_out["Debt_Net_Cr"].tolist() == pytest.approx([-7248.0, 3500.0])

    # Graceful handling on blocked/403 endpoint
    blocked_http = _FakeHTTP({
        "Monthly.aspx": SimpleHTTPResponse(403, b"Forbidden", {}),
        "Yearwise.aspx": SimpleHTTPResponse(403, b"Forbidden", {}),
    })
    blocked_scraper = DealsAndDocumentsScraper(blocked_http, state, cfg)  # type: ignore[arg-type]
    assert asyncio.run(blocked_scraper.backfill_historical_fii_dii(start_year=2026, end_year=2026)).empty
    assert _parse_nsdl_fpi_daily_html("<html>no table</html>").empty
    assert _parse_nsdl_fpi_yearly_html("<html>no table</html>", 2026).empty
