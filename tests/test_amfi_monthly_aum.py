from __future__ import annotations

import asyncio
import io
import json
from datetime import date
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import openpyxl
import pandas as pd
import pytest

from datalake.config import LakeConfig
from datalake.engine import UnifiedLakeEngine
from datalake.remote import RemoteLakeClient
from datalake.scrapers.funds_flows import AMFI_MONTHLY_INDEX_URL, FundsAndFlowsScraper
from datalake.state import StateStore


def _build_rsc_html(monthly_data: list[dict]) -> str:
    payload = '5:["$","$L17",null,' + json.dumps({"monthlyData": monthly_data}) + "]"
    escaped = json.dumps(payload)  # includes surrounding quotes
    # Split across two RSC push chunks to verify multi-chunk reassembly
    mid = len(escaped) // 2
    # Avoid splitting in the middle of an escape sequence
    while mid > 1 and escaped[mid - 1] == "\\":
        mid -= 1
    p1 = escaped[1:mid]
    p2 = escaped[mid:-1]
    return (
        "<html><head></head><body>"
        f'<script>self.__next_f.push([1,"{p1}"])</script>'
        f'<script>self.__next_f.push([1,"{p2}"])</script>'
        "</body></html>"
    )


def _build_xlsx_workbook_bytes(
    month_label: str = "October 2026",
    liquid_aum: float = 699869.83,
    large_cap_aum: float = 393541.43,
    grand_total_aum: float = 8338858.06,
    include_inf: bool = False,
) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "MCR_MonthlyReport"
    ws.append([f"Monthly Report for the month of {month_label}"])
    ws.append([
        "Sr ",
        "Scheme Name ",
        f"No. of Schemes as on {month_label}",
        f"No. of Folios as on {month_label}",
        f"Funds Mobilized for the month of {month_label} (INR in crore)",
        f"Repurchase/Redemption for the month of {month_label} (INR in crore)",
        f"Net Inflow (+ve)/Outflow (-ve) for the month of {month_label} (INR in crore)",
        f"Net Assets Under Management as on {month_label} (INR in crore)",
        f"Average Net Assets Under Management for the month {month_label} (INR in crore)",
    ])
    ws.append(["A", "Open ended Schemes"])
    ws.append(["I", "Debt Schemes"])
    ws.append(["i", "Liquid Fund", 44, 4288627, 580700.80, 510167.05, 70533.75, liquid_aum, 759010.49])
    ws.append(["ii", "Sectoral Fund", 2, 1501, 1209.07, 37.17, 1171.90, 1869.07, 1223.99])
    ws.append(["", "Sub Total - I ", 46, 4290128, 581909.87, 510204.22, 71705.65, liquid_aum + 1869.07, 760234.48])
    ws.append(["II", "Equity Schemes"])
    ws.append([
        "i",
        "Large Cap Fund",
        35,
        16929204,
        4338.74,
        3306.35,
        float("inf") if include_inf else 1032.39,
        large_cap_aum,
        390419.26,
    ])
    ws.append(["ii", "Sectoral Fund", 60, 9640641, 2491.10, 1939.51, 551.59, 147816.36, 147209.65])
    ws.append(["", "Sub Total - II", 95, 26569845, 6829.84, 5245.86, 1583.98, large_cap_aum + 147816.36, 537628.91])
    ws.append(["", "Total A-Open ended Schemes", 141, 30859973, 588739.71, 515450.08, 73289.63, grand_total_aum - 15000.0, 8502881.00])
    ws.append(["", "Grand Total", 2015, 287811511, 1568132.38, 1394303.39, 173828.98, grand_total_aum, 8517504.70])
    ws.append(["", "Fund of Funds Scheme (Domestic) **", "## 161", 14342627, 4131.19, 3591.75, 539.44, 214748.50, 225708.01])
    ws.append(["", "** Data in respect Fund of Funds Domestic is shown for information only."])
    ws.append(["", "## Include NFOs - Sample FOF"])

    # Add a secondary NSR sheet that must be ignored
    nsr = wb.create_sheet("NSR")
    nsr.append(["Type and Category of the Scheme", "Name of the Schemes", "No. of Schemes", "Funds mobilized"])
    nsr.append(["Liquid Fund", "Dummy NFO", 1, 23.0])

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


class _FakeResp:
    def __init__(self, status_code: int = 200, text: str = "", content: bytes = b""):
        self.status_code = status_code
        self.text = text
        self.content = content if content else text.encode("utf-8")

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def test_parse_amfi_monthly_index_rsc():
    monthly_data = [
        {
            "Year": "April 2026-March 2027",
            "Pages": [
                {
                    "Title": "October 2026",
                    "month": "10",
                    "year": "2026",
                    "pdf_url": "https://portal.amfiindia.com/spages/amoct2026repo.pdf",
                    "excel_url": "https://portal.amfiindia.com/spages/amoct2026repo.xls",
                    "financial_year": "April 2026-March 2027",
                },
                {
                    "Title": "September 2026",
                    "month": "09",
                    "year": "2026",
                    "pdf_url": "https://portal.amfiindia.com/spages/amsep2026repo.pdf",
                    "excel_url": "https://portal.amfiindia.com/spages/amsep2026repo.xls",
                    "financial_year": "April 2026-March 2027",
                },
            ],
        },
        {
            "Year": "April 1999-March 2000",
            "Pages": [
                {
                    "Title": "July 1999",
                    "month": "07",
                    "year": "1999",
                    "pdf_url": "https://portal.amfiindia.com/spages/amjul1999repo.html",
                    "excel_url": None,
                    "financial_year": "April 1999-March 2000",
                }
            ],
        },
    ]
    html = _build_rsc_html(monthly_data)
    entries = FundsAndFlowsScraper._parse_amfi_monthly_index(html)
    assert len(entries) == 2
    assert [e["key"] for e in entries] == ["2026-10", "2026-09"]
    assert entries[0]["excel_url"] == "https://portal.amfiindia.com/spages/amoct2026repo.xls"


def test_parse_amfi_monthly_workbook_xlsx_and_disambiguation():
    raw = _build_xlsx_workbook_bytes(include_inf=True)
    url = "https://portal.amfiindia.com/spages/amoct2026repo.xls"
    df = FundsAndFlowsScraper._parse_amfi_monthly_workbook(raw, 2026, 10, url)

    expected_cols = {
        "Date",
        "Category",
        "SubCategory",
        "Schemes",
        "Folios",
        "FundsMobilized_Cr",
        "Repurchase_Cr",
        "NetInflow_Cr",
        "NetAUM_Cr",
        "AvgAUM_Cr",
        "SourceURL",
    }
    assert expected_cols.issubset(df.columns)
    assert (df["Date"] == pd.Timestamp("2026-10-31")).all()
    assert (df["SourceURL"] == url).all()

    # Debt Sectoral Fund and Equity Sectoral Fund must NOT collide
    cats = set(df["Category"])
    assert "Open Ended Schemes - Debt Schemes - Sectoral Fund" in cats
    assert "Open Ended Schemes - Equity Schemes - Sectoral Fund" in cats
    assert "Open Ended Schemes - Equity Schemes - Large Cap Fund" in cats
    assert "Grand Total" in cats

    # Footnote markers like "## 161" and "**" must be cleaned
    fof = df[df["Category"] == "Fund of Funds Scheme (Domestic)"]
    assert len(fof) == 1
    assert fof.iloc[0]["Schemes"] == pytest.approx(161.0)

    # ±Inf scrubbed to NaN
    lc = df[df["SubCategory"] == "Large Cap Fund"].iloc[0]
    assert pd.isna(lc["NetInflow_Cr"])

    # Footnote prose rows excluded
    assert not df["Category"].str.contains("shown for information only", case=False).any()


def test_sync_amfi_monthly_aum_incremental_and_force(tmp_path: Path):
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)

    monthly_data = [
        {
            "Year": "April 2026-March 2027",
            "Pages": [
                {
                    "Title": "October 2026",
                    "month": "10",
                    "year": "2026",
                    "excel_url": "https://portal.amfiindia.com/spages/amoct2026repo.xls",
                },
                {
                    "Title": "September 2026",
                    "month": "09",
                    "year": "2026",
                    "excel_url": "https://portal.amfiindia.com/spages/amsep2026repo.xls",
                },
                {
                    "Title": "August 2026",
                    "month": "08",
                    "year": "2026",
                    "excel_url": "https://portal.amfiindia.com/spages/amaug2026repo.xls",
                },
            ],
        }
    ]
    index_html = _build_rsc_html(monthly_data)
    oct_bytes = _build_xlsx_workbook_bytes("October 2026", grand_total_aum=8338858.06)
    sep_bytes = _build_xlsx_workbook_bytes("September 2026", grand_total_aum=8123456.78)

    calls: list[str] = []

    async def fake_get(url: str, **kwargs):
        calls.append(url)
        if url == AMFI_MONTHLY_INDEX_URL:
            return _FakeResp(200, text=index_html)
        if url.endswith("amoct2026repo.xls"):
            return _FakeResp(200, content=oct_bytes)
        if url.endswith("amsep2026repo.xls"):
            return _FakeResp(200, content=sep_bytes)
        return _FakeResp(404)

    http = MagicMock()
    http.get = AsyncMock(side_effect=fake_get)

    scraper = FundsAndFlowsScraper(http, state, cfg)

    # First run: sync latest 2 months
    df1 = asyncio.run(scraper.sync_amfi_monthly_aum(start_year=2026, max_months=2))
    assert not df1.empty
    assert state.is_completed("amfi_monthly_aum", "2026-10")
    assert state.is_completed("amfi_monthly_aum", "2026-09")
    assert not state.is_completed("amfi_monthly_aum", "2026-08")
    assert len(calls) == 3  # 1 index + 2 workbooks

    # Second run without force: skips already-synced months
    calls.clear()
    df2 = asyncio.run(scraper.sync_amfi_monthly_aum(start_year=2026, max_months=2))
    assert df2.empty
    assert calls == [AMFI_MONTHLY_INDEX_URL]

    # Third run with force=True: re-downloads and deduplicates cleanly
    calls.clear()
    df3 = asyncio.run(scraper.sync_amfi_monthly_aum(start_year=2026, max_months=2, force=True))
    assert not df3.empty
    assert len(calls) == 3

    pq_path = tmp_path / "mutual_funds" / "amfi_monthly_aum.parquet"
    assert pq_path.exists()
    persisted = pd.read_parquet(pq_path)
    assert len(persisted) == len(persisted.drop_duplicates(subset=["Date", "Category"]))
    gt = persisted[persisted["Category"] == "Grand Total"].sort_values("Date")
    assert len(gt) == 2
    assert gt.iloc[0]["NetAUM_Cr"] == pytest.approx(8123456.78)
    assert gt.iloc[1]["NetAUM_Cr"] == pytest.approx(8338858.06)


def test_engine_and_remote_amfi_monthly_aum(tmp_path: Path):
    mf_dir = tmp_path / "mutual_funds"
    mf_dir.mkdir(parents=True, exist_ok=True)
    pq_path = mf_dir / "amfi_monthly_aum.parquet"

    oct_df = FundsAndFlowsScraper._parse_amfi_monthly_workbook(
        _build_xlsx_workbook_bytes("October 2026", grand_total_aum=8338858.06),
        2026,
        10,
        "https://portal.amfiindia.com/spages/amoct2026repo.xls",
    )
    sep_df = FundsAndFlowsScraper._parse_amfi_monthly_workbook(
        _build_xlsx_workbook_bytes("September 2026", grand_total_aum=8123456.78),
        2026,
        9,
        "https://portal.amfiindia.com/spages/amsep2026repo.xls",
    )
    pd.concat([sep_df, oct_df], ignore_index=True).to_parquet(pq_path, index=False)

    # 1. UnifiedLakeEngine query + DuckDB view
    with UnifiedLakeEngine(tmp_path) as eng:
        all_df = eng.amfi_monthly_aum()
        assert len(all_df) == len(sep_df) + len(oct_df)

        oct_only = eng.amfi_monthly_aum(start="2026-10-01", end="2026-10-31")
        assert len(oct_only) == len(oct_df)
        assert (oct_only["Date"] == pd.Timestamp("2026-10-31")).all()

        eq_only = eng.amfi_monthly_aum(category="Large Cap")
        assert len(eq_only) == 2
        assert (eq_only["SubCategory"] == "Large Cap Fund").all()

        assert eng.amfi_monthly_aum(start="2026-11-01", end="2026-10-01").empty

        sql_df = eng.sql("SELECT Date, NetAUM_Cr FROM amfi_monthly_aum WHERE Category = 'Grand Total' ORDER BY Date")
        assert len(sql_df) == 2
        assert float(sql_df.iloc[1]["NetAUM_Cr"]) == pytest.approx(8338858.06)

    # 2. RemoteLakeClient query
    with RemoteLakeClient("esconer/bfinance-datalake", load_httpfs=False) as client:
        seen_urls: list[str] = []

        def fake_resolve(gh_url: str) -> str:
            seen_urls.append(gh_url)
            return str(pq_path.as_posix())

        with patch.object(client, "_ensure_httpfs"), patch.object(client, "_resolve_cdn_url", side_effect=fake_resolve):
            rem_df = client.amfi_monthly_aum(start="2026-10-01", category="Grand Total")
            assert len(rem_df) == 1
            assert rem_df.iloc[0]["NetAUM_Cr"] == pytest.approx(8338858.06)
            assert any("mutual_funds__amfi_monthly_aum.parquet" in u for u in seen_urls)
            assert client.amfi_monthly_aum(start="2026-11-01", end="2026-10-01").empty


def test_cli_backfill_wires_amfi_monthly_aum(tmp_path: Path):
    from datalake import cli

    cfg = LakeConfig(root_dir=tmp_path)
    mock_ff = MagicMock()
    mock_ff.sync_amfi_daily = AsyncMock()
    mock_ff.backfill_amfi_history = AsyncMock()
    mock_ff.sync_amfi_monthly_aum = AsyncMock()

    with (
        patch.object(cli, "LakeDoctor"),
        patch.object(cli, "ResilientHTTPClient") as mock_http_cls,
        patch.object(cli, "_resolve_published_eod_end", new=AsyncMock(return_value=date(2026, 10, 31))),
        patch.object(cli, "FundsAndFlowsScraper", return_value=mock_ff),
        patch.object(cli, "UniverseAndActionsScraper"),
        patch.object(cli, "IndicesScraper"),
        patch.object(cli, "EquityEODScraper"),
        patch.object(cli, "DerivativesEODScraper"),
        patch.object(cli, "DealsAndDocumentsScraper"),
    ):
        mock_http_cls.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
        mock_http_cls.return_value.__aexit__ = AsyncMock(return_value=None)
        asyncio.run(
            cli.run_backfill(
                cfg=cfg,
                start=date(2025, 1, 1),
                end=date(2026, 10, 31),
                include_fo=False,
                include_amfi_history=False,
                force=False,
                datasets={"amfi"},
            )
        )

    mock_ff.sync_amfi_daily.assert_awaited_once()
    mock_ff.backfill_amfi_history.assert_awaited_once()
    mock_ff.sync_amfi_monthly_aum.assert_awaited_once_with(start_year=2025, force=False)
