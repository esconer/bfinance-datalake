from __future__ import annotations

import asyncio
import io
import zipfile
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pandas as pd

from datalake.config import LakeConfig
from datalake.scrapers.fo_eod import DerivativesEODScraper
from datalake.scrapers.indices import SPECIAL_HISTORICAL_INDEX_MAP, IndicesScraper
from datalake.scrapers.universe_actions import UniverseAndActionsScraper
from datalake.scrapers.xbrl import XBRLScraper, _is_html_response
from datalake.state import StateStore


class _FakeResp:
    def __init__(self, status_code: int = 200, text: str = "", content: bytes | None = None, json_data=None):
        self.status_code = status_code
        self._json_data = json_data
        if content is not None:
            self.content = content
            self.text = text or content.decode("utf-8", errors="replace")
        else:
            self.text = text
            self.content = text.encode("utf-8")

    def json(self):
        if self._json_data is not None:
            return self._json_data
        import json

        return json.loads(self.text)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class _RouterHTTP:
    def __init__(self, routes: list[tuple[str, _FakeResp]]):
        self.routes = routes
        self.calls: list[str] = []

    async def get(self, url: str, **kwargs):
        self.calls.append(url)
        for needle, resp in self.routes:
            if needle in url:
                return resp
        return _FakeResp(404, "Not Found")


SAMPLE_INDAS_XBRL = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance" xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin/2020-03-31/in-bse-fin">
  <xbrli:context id="OneD">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com">RELIANCE</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period>
  </xbrli:context>
  <xbrli:context id="OneI">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com">RELIANCE</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <in-bse-fin:NatureOfReportStandaloneConsolidated contextRef="OneD">Consolidated</in-bse-fin:NatureOfReportStandaloneConsolidated>
  <in-bse-fin:RevenueFromOperations contextRef="OneD">3328610000000</in-bse-fin:RevenueFromOperations>
  <in-bse-fin:ProfitLossForPeriod contextRef="OneD">295500000000</in-bse-fin:ProfitLossForPeriod>
  <in-bse-fin:OtherEquity contextRef="OneI">9308710000000</in-bse-fin:OtherEquity>
</xbrli:xbrl>
"""


def _make_cfg(tmp_path: Path) -> tuple[LakeConfig, StateStore]:
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)
    return cfg, state


# ---------------------------------------------------------------------------
# 1. XBRL: Integrated Filing Results + Dead BSE HTML/XHTML Guards
# ---------------------------------------------------------------------------


def test_xbrl_integrated_filing_results_ingests_2026_and_skips_governance(tmp_path: Path):
    cfg, state = _make_cfg(tmp_path)
    xbrl_url = "https://nsearchives.nseindia.in/corporate/xbrl/INTEGRATED_FILING_INDAS_1750537_30102026093254_WEB.xml"
    gov_url = "https://nsearchives.nseindia.in/corporate/xbrl/INTEGRATED_FILING_GOVERNANCE_1750443_30102026075907_WEB.xml"

    legacy_json = [
        {
            "symbol": "RELIANCE",
            "fromDate": "01-Jul-2026",
            "toDate": "30-Sep-2026",
            "consolidated": "Consolidated",
            "income": "33286100",
            "netProfit": "2955000",
            "xbrl": "https://nsearchives.nseindia.com/corporate/xbrl/-",
            "filingDate": "30-Oct-2026",
        },
        {
            "symbol": "RELIANCE",
            "fromDate": "01-Oct-2024",
            "toDate": "31-Dec-2024",
            "consolidated": "Consolidated",
            "income": "24000000",
            "netProfit": "1850000",
            "xbrl": "https://nsearchives.nseindia.com/corporate/xbrl/-",
            "filingDate": "16-Jan-2025",
        },
    ]
    integrated_json = {
        "data": [
            {
                "symbol": "RELIANCE",
                "qe_Date": "30-SEP-2026",
                "consolidated": "Consolidated",
                "audited": "Un-Audited",
                "broadcast_Date": "30-Oct-2026 21:32:55",
                "type": "Integrated Filing- Financials",
                "xbrl": xbrl_url,
                "ixbrl": None,
            },
            {
                "symbol": "RELIANCE",
                "qe_Date": "30-SEP-2026",
                "consolidated": None,
                "type": "Integrated Filing- Governance",
                "xbrl": gov_url,
            },
        ],
        "size": 20,
        "page": -1,
        "totalCount": 2,
    }
    import json

    http = _RouterHTTP([
        ("corporates-financial-results?index=equities&symbol=RELIANCE&period=Quarterly", _FakeResp(200, json.dumps(legacy_json))),
        ("corporates-financial-results?index=equities&symbol=RELIANCE&period=Annual", _FakeResp(200, "[]")),
        ("integrated-filing-results?index=equities&symbol=RELIANCE", _FakeResp(200, json.dumps(integrated_json))),
        ("INTEGRATED_FILING_INDAS_1750537", _FakeResp(200, content=SAMPLE_INDAS_XBRL)),
    ])
    scraper = XBRLScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.sync_symbol_financials_nse("RELIANCE"))

    # Governance XML must never be fetched
    assert not any("GOVERNANCE" in c for c in http.calls)

    fin_p = cfg.root_dir / "fundamentals" / "xbrl_financials.parquet"
    assert fin_p.exists()
    df = pd.read_parquet(fin_p)
    assert set(df["PeriodEnd"]) == {"2024-12-31", "2026-09-30"}
    # Deduplication keeps the rich XBRL row (with Reserves_Cr) over the sparse legacy JSON row for 2026-09-30
    row_2026 = df[df["PeriodEnd"] == "2026-09-30"]
    assert len(row_2026) == 1
    assert row_2026.iloc[0]["Sales_Cr"] == 332861.0
    assert row_2026.iloc[0]["NetProfit_Cr"] == 29550.0
    assert row_2026.iloc[0]["Reserves_Cr"] == 930871.0
    assert str(row_2026.iloc[0]["SourceURL"]).endswith(".xml")


def test_bse_peergp_and_shareholding_guard_html_xhtml_error_pages(tmp_path: Path):
    cfg, state = _make_cfg(tmp_path)
    xhtml_error = (
        '\r\n<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Transitional//EN" '
        '"http://www.w3.org/TR/xhtml1/DTD/xhtml1-transitional.dtd">\r\n'
        '<html xmlns="http://www.w3.org/1999/xhtml"><head><title>Error</title></head><body>404</body></html>'
    )
    assert _is_html_response(xhtml_error)
    assert _is_html_response("<html><body>Access Denied</body></html>")
    assert not _is_html_response('{"Table": []}')

    http = _RouterHTTP([
        ("GetReportNewFor_Result/w", _FakeResp(200, xhtml_error)),
        ("PeerGp/w", _FakeResp(200, xhtml_error)),
        ("Corp_Shareholding_ng/w", _FakeResp(200, xhtml_error)),
    ])
    scraper = XBRLScraper(http, state, cfg)  # type: ignore[arg-type]

    bse_cnt = asyncio.run(scraper.sync_symbol_financials_bse("500325", "RELIANCE"))
    assert bse_cnt == 0
    assert not (cfg.root_dir / "fundamentals" / "xbrl_financials.parquet").exists()

    asyncio.run(scraper.sync_bse_shareholding("500325", symbol=None))
    assert not (cfg.root_dir / "shareholding" / "bse_shareholding_history.parquet").exists()
    assert not state.is_completed("bse_shareholding", "500325")


# ---------------------------------------------------------------------------
# 2. Universe & Actions: SME Emerge Fallback, Delisted Unnamed Strip, ExDate
# ---------------------------------------------------------------------------


def test_universe_sme_emerge_fallback_and_delisted_unnamed_strip(tmp_path: Path):
    cfg, state = _make_cfg(tmp_path)
    import json

    sme_csv = (
        "SYMBOL,NAME OF COMPANY, SERIES, DATE OF LISTING, PAID UP VALUE, MARKET LOT, ISIN NUMBER, FACE VALUE\n"
        "THEJO,Thejo Engineering Limited,SM,18-SEP-2012,10,300,INE121N01019,10\n"
        "\n"
        "**This file is updated at 10:30 am everyday.\n"
    )
    delisted_csv = (
        "Symbol,Company,Delisted Date,Type of Delisting,,,,,\n"
        "CABOTINDIA,Cabot India Ltd,15-Apr-02,Voluntary Delisting ,extra_junk,,,,\n"
        "HOGANAS,Hoganas India Ltd,07-Aug-02,Voluntary Delisting ,,,,,\n"
    )
    emerge_payload = {
        "data": [
            {
                "symbol": f"SMESTOCK{i:03d}",
                "series": "SM" if i % 2 == 0 else "ST",
                "lastPrice": 100.0 + i,
                "previousClose": 99.0 + i,
                "yearHigh": 120.0 + i,
                "yearLow": 80.0 + i,
                "totalTradedVolume": 1000 * i,
                "totalTradedValue": 100000.0 * i,
            }
            for i in range(1, 121)
        ]
        + [
            {
                "symbol": "THEJO",
                "series": "SM",
                "lastPrice": 2500.0,
                "previousClose": 2480.0,
                "yearHigh": 2800.0,
                "yearLow": 1900.0,
                "totalTradedVolume": 500,
                "totalTradedValue": 1250000.0,
            }
        ]
    }

    http = _RouterHTTP([
        ("SME_EQUITY_L.csv", _FakeResp(200, sme_csv)),
        ("delisted.csv", _FakeResp(200, delisted_csv)),
        ("live-analysis-emerge", _FakeResp(200, json.dumps(emerge_payload))),
    ])
    scraper = UniverseAndActionsScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.sync_security_masters())

    sme_df = pd.read_parquet(cfg.root_dir / "universe" / "nse_sme_master.parquet")
    assert len(sme_df) == 121
    assert not sme_df["SYMBOL"].astype(str).str.startswith("*").any()
    thejo = sme_df[sme_df["SYMBOL"] == "THEJO"].iloc[0]
    assert thejo["NAME OF COMPANY"] == "Thejo Engineering Limited"
    assert thejo["ISIN NUMBER"] == "INE121N01019"
    assert thejo["LastPrice"] == 2500.0

    del_df = pd.read_parquet(cfg.root_dir / "universe" / "nse_delisted_master.parquet")
    assert not any(c.startswith("Unnamed:") for c in del_df.columns)
    assert list(del_df.columns) == ["Symbol", "Company", "Delisted Date", "Type of Delisting"]
    assert len(del_df) == 2


def test_corporate_actions_drop_raw_exdate_preventing_duckdb_exdate_1(tmp_path: Path):
    cfg, state = _make_cfg(tmp_path)
    import json

    bse_rows = [
        {"scrip_code": "500325", "exdate": "20260814", "Purpose": "Dividend - Rs. 10.00 Per Share"},
    ]
    nse_rows = [
        {"symbol": "RELIANCE", "series": "EQ", "exDate": "14-Aug-2026", "subject": "Dividend - Rs 10 Per Share"},
    ]
    http = _RouterHTTP([
        ("DefaultData/w", _FakeResp(200, json.dumps(bse_rows))),
        ("corporates-corporateActions?index=equities", _FakeResp(200, json.dumps(nse_rows))),
        ("corporates-corporateActions?index=sme", _FakeResp(200, "[]")),
    ])
    scraper = UniverseAndActionsScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.sync_corporate_actions(start_year=2026, end_year=2026, force=True))

    bse_p = cfg.root_dir / "actions" / "bse_corporate_actions.parquet"
    nse_p = cfg.root_dir / "actions" / "nse_corporate_actions.parquet"
    assert bse_p.exists() and nse_p.exists()

    for p in (bse_p, nse_p):
        df = pd.read_parquet(p)
        assert "ExDate" in df.columns
        assert "exdate" not in df.columns
        assert "exDate" not in df.columns
        # Verify DuckDB never renames ExDate -> ExDate_1 due to case-insensitive collision
        duck_cols = [
            r[0]
            for r in duckdb.execute(f"DESCRIBE SELECT * FROM read_parquet('{p}')").fetchall()
        ]
        assert "ExDate" in duck_cols
        assert "ExDate_1" not in duck_cols


# ---------------------------------------------------------------------------
# 3. F&O EOD: Normalize Legacy OptionType='FF' -> 'XX'
# ---------------------------------------------------------------------------


def test_fo_legacy_option_type_ff_normalized_to_xx(tmp_path: Path):
    cfg, state = _make_cfg(tmp_path)
    legacy_csv = (
        "INSTRUMENT,SYMBOL,EXPIRY_DT,STRIKE_PR,OPTION_TYP,OPEN,HIGH,LOW,CLOSE,SETTLE_PR,CONTRACTS,VAL_INLAKH,OPEN_INT,CHG_IN_OI,TIMESTAMP\n"
        "FUTSTK,RELIANCE,28-Apr-2005,0,FF,540.0,550.0,535.0,545.0,545.0,1200,3270.0,45000,1500,04-APR-2005\n"
        "OPTSTK,RELIANCE,28-Apr-2005,550,CE,12.0,15.0,10.0,14.0,14.0,300,82.5,9000,200,04-APR-2005\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("fo04APR2005bhav.csv", legacy_csv)

    http = _RouterHTTP([("fo04APR2005bhav.csv.zip", _FakeResp(200, content=buf.getvalue()))])
    scraper = DerivativesEODScraper(http, state, cfg)  # type: ignore[arg-type]
    df, _, _ = asyncio.run(scraper.fetch_nse_fo_day(date(2005, 4, 4)))

    assert df is not None and len(df) == 2
    fut_row = df[df["InstrumentType"] == "FUTSTK"].iloc[0]
    opt_row = df[df["InstrumentType"] == "OPTSTK"].iloc[0]
    assert fut_row["OptionType"] == "XX"
    assert opt_row["OptionType"] == "CE"


# ---------------------------------------------------------------------------
# 4. Indices: Legacy 2014-2015 G-Sec Names Mapped to Canonical Nifty Names
# ---------------------------------------------------------------------------


def test_indices_legacy_gsec_names_mapped_in_special_snapshot_sync(tmp_path: Path):
    cfg, state = _make_cfg(tmp_path)
    assert SPECIAL_HISTORICAL_INDEX_MAP["GSEC10 NSE INDEX"] == "NIFTY 8-13 YR G-SEC"
    assert SPECIAL_HISTORICAL_INDEX_MAP["GSECBM NSE INDEX"] == "NIFTY 10 YR BENCHMARK G-SEC"
    assert (
        SPECIAL_HISTORICAL_INDEX_MAP["NSE GSECBM CLEAN PRICE INDEX"]
        == "NIFTY 10 YR BENCHMARK G-SEC (CLEAN PRICE)"
    )

    snap_df = pd.DataFrame([
        {"Date": pd.Timestamp("2014-05-15"), "IndexName": "GSEC10 NSE Index", "Open": 1207.0, "High": 1208.0, "Low": 1206.0, "Close": 1207.08},
        {"Date": pd.Timestamp("2014-05-15"), "IndexName": "GSECBM NSE Index", "Open": 1173.0, "High": 1174.0, "Low": 1172.0, "Close": 1173.36},
        {"Date": pd.Timestamp("2015-11-06"), "IndexName": "NSE GSECBM Clean Price Index", "Open": 936.5, "High": 937.5, "Low": 936.0, "Close": 936.99},
    ])
    snap_df.to_parquet(cfg.root_dir / "indices" / "ind_close_all_2014.parquet", index=False)

    scraper = IndicesScraper(SimpleNamespace(), state, cfg)  # type: ignore[arg-type]
    written = scraper.sync_special_and_fixed_income_indices_from_snapshots()
    assert written == 3

    out = pd.read_parquet(cfg.root_dir / "indices" / "nifty_30y_ohlc_tri_pe.parquet")
    assert set(out["IndexName"]) == {
        "NIFTY 8-13 YR G-SEC",
        "NIFTY 10 YR BENCHMARK G-SEC",
        "NIFTY 10 YR BENCHMARK G-SEC (CLEAN PRICE)",
    }
    assert out.loc[out["IndexName"] == "NIFTY 8-13 YR G-SEC", "Close"].iloc[0] == 1207.08
    assert out.loc[out["IndexName"] == "NIFTY 10 YR BENCHMARK G-SEC", "Close"].iloc[0] == 1173.36
    assert out.loc[out["IndexName"] == "NIFTY 10 YR BENCHMARK G-SEC (CLEAN PRICE)", "Close"].iloc[0] == 936.99
