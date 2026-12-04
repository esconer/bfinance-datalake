from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pandas as pd
import pytest

from datalake.config import LakeConfig
from datalake.scrapers.xbrl import XBRLScraper
from datalake.state import StateStore


class _FakeResp:
    def __init__(self, status_code: int = 200, text: str = "", content: bytes | None = None):
        self.status_code = status_code
        if content is not None:
            self.content = content
            self.text = text or content.decode("utf-8", errors="replace")
        else:
            self.text = text
            self.content = text.encode("utf-8")

    def json(self):
        return json.loads(self.text)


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


def _make_cfg(tmp_path: Path) -> tuple[LakeConfig, StateStore]:
    cfg = LakeConfig(root_dir=tmp_path)
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)
    return cfg, state


# ---------------------------------------------------------------------------
# 1. Promoter Pledge XBRL Fixtures (2026 NSE Taxonomy, Zero-Pledge, Legacy)
# ---------------------------------------------------------------------------

NSE_2026_SHP_PLEDGED_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:xbrldi="http://xbrl.org/2006/xbrldi"
            xmlns:in-bse-shp="http://www.bseindia.com/xbrl/shp/2025-03-31/in-bse-shp">
  <xbrli:context id="MainI">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com">JSWSTEEL</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="PromoI">
    <xbrli:entity>
      <xbrli:identifier scheme="http://www.nseindia.com">JSWSTEEL</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:explicitMember dimension="in-bse-shp:ShareholdingPatternAxis">in-bse-shp:ShareholdingOfPromoterAndPromoterGroupMember</xbrldi:explicitMember>
      </xbrli:segment>
    </xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="PubI">
    <xbrli:entity>
      <xbrli:identifier scheme="http://www.nseindia.com">JSWSTEEL</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:explicitMember dimension="in-bse-shp:ShareholdingPatternAxis">in-bse-shp:PublicShareholdingMember</xbrldi:explicitMember>
      </xbrli:segment>
    </xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="Holder1I">
    <xbrli:entity>
      <xbrli:identifier scheme="http://www.nseindia.com">JSWSTEEL</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:typedMember dimension="in-bse-shp:OthersIndianShareholdersAxis">
          <in-bse-shp:OthersIndianShareholdersDomain>OthersIndianShareholders_Context1</in-bse-shp:OthersIndianShareholdersDomain>
        </xbrldi:typedMember>
      </xbrli:segment>
    </xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <in-bse-shp:WhetherAnySharesHeldByPromotersAreEncumberedUnderPledged contextRef="MainI">true</in-bse-shp:WhetherAnySharesHeldByPromotersAreEncumberedUnderPledged>
  <in-bse-shp:NumberOfShares contextRef="PromoI" unitRef="shares">1083214750</in-bse-shp:NumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="PromoI" unitRef="pure">0.443</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:NumberOfSharesEncumberedUnderPledged contextRef="PromoI" unitRef="shares">132730505</in-bse-shp:NumberOfSharesEncumberedUnderPledged>
  <in-bse-shp:EncumberedShareUnderPledgedAsPercentageOfTotalNumberOfShares contextRef="PromoI" unitRef="pure">0.1225</in-bse-shp:EncumberedShareUnderPledgedAsPercentageOfTotalNumberOfShares>
  <in-bse-shp:NumberOfSharesEncumbered contextRef="PromoI" unitRef="shares">132730505</in-bse-shp:NumberOfSharesEncumbered>
  <in-bse-shp:EncumberedSharesHeldAsPercentageOfTotalNumberOfShares contextRef="PromoI" unitRef="pure">0.1225</in-bse-shp:EncumberedSharesHeldAsPercentageOfTotalNumberOfShares>
  <in-bse-shp:NumberOfShares contextRef="PubI" unitRef="shares">1358400000</in-bse-shp:NumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="PubI" unitRef="pure">0.5556</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:NameOfTheShareholder contextRef="Holder1I">JSW TECHNO PROJECTS MANAGEMENT LTD</in-bse-shp:NameOfTheShareholder>
  <in-bse-shp:NumberOfShares contextRef="Holder1I" unitRef="shares">260000000</in-bse-shp:NumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="Holder1I" unitRef="pure">0.1063</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:NumberOfSharesEncumbered contextRef="Holder1I" unitRef="shares">55466244</in-bse-shp:NumberOfSharesEncumbered>
</xbrli:xbrl>
"""

NSE_2026_SHP_ZERO_PLEDGE_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:xbrldi="http://xbrl.org/2006/xbrldi"
            xmlns:in-bse-shp="http://www.bseindia.com/xbrl/shp/2025-03-31/in-bse-shp">
  <xbrli:context id="MainI">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com">RELIANCE</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="PromoI">
    <xbrli:entity>
      <xbrli:identifier scheme="http://www.nseindia.com">RELIANCE</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:explicitMember dimension="in-bse-shp:ShareholdingPatternAxis">in-bse-shp:ShareholdingOfPromoterAndPromoterGroupMember</xbrldi:explicitMember>
      </xbrli:segment>
    </xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="PubI">
    <xbrli:entity>
      <xbrli:identifier scheme="http://www.nseindia.com">RELIANCE</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:explicitMember dimension="in-bse-shp:ShareholdingPatternAxis">in-bse-shp:PublicShareholdingMember</xbrldi:explicitMember>
      </xbrli:segment>
    </xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <in-bse-shp:WhetherAnySharesHeldByPromotersAreEncumberedUnderPledged contextRef="MainI">false</in-bse-shp:WhetherAnySharesHeldByPromotersAreEncumberedUnderPledged>
  <in-bse-shp:NumberOfShares contextRef="PromoI" unitRef="shares">6715496096</in-bse-shp:NumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="PromoI" unitRef="pure">0.5044</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:NumberOfShares contextRef="PubI" unitRef="shares">6598000000</in-bse-shp:NumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="PubI" unitRef="pure">0.4956</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
</xbrli:xbrl>
"""


def test_parse_full_shp_xbrl_2026_pledges_and_zero_pledge():
    parsed_jsw = XBRLScraper.parse_full_shp_xbrl(NSE_2026_SHP_PLEDGED_XML)
    s = parsed_jsw["summary"]
    assert s["PromoterPct"] == 44.3
    assert s["PublicPct"] == 55.56
    assert s["PromoterPledgedShares"] == 132730505.0
    assert s["PromoterPledgedPct"] == 12.25
    assert len(parsed_jsw["named_holders"]) == 1
    nh = parsed_jsw["named_holders"][0]
    assert nh["HolderName"] == "JSW TECHNO PROJECTS MANAGEMENT LTD"
    assert nh["PledgedShares"] == 55466244.0
    assert nh["PctOfTotal"] == 10.63

    parsed_rel = XBRLScraper.parse_full_shp_xbrl(NSE_2026_SHP_ZERO_PLEDGE_XML)
    sr = parsed_rel["summary"]
    assert sr["PromoterPct"] == 50.44
    assert sr["PromoterPledgedShares"] == 0.0
    assert sr["PromoterPledgedPct"] == 0.0


def test_sync_symbol_shareholding_nse_writes_pledges(tmp_path: Path):
    cfg, state = _make_cfg(tmp_path)
    xbrl_url = "https://nsearchives.nseindia.in/corporate/xbrl/SHP_JSW_WEB.xml"
    master_json = [
        {
            "symbol": "JSWSTEEL",
            "date": "30-SEP-2026",
            "pr_and_prgrp": "44.3",
            "public_val": "55.56",
            "xbrl": xbrl_url,
        }
    ]
    http = _RouterHTTP([
        ("corporate-share-holdings-master?index=equities&symbol=JSWSTEEL", _FakeResp(200, json.dumps(master_json))),
        ("SHP_JSW_WEB.xml", _FakeResp(200, content=NSE_2026_SHP_PLEDGED_XML)),
    ])
    scraper = XBRLScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.sync_symbol_shareholding_nse("JSWSTEEL"))

    shp_df = pd.read_parquet(cfg.root_dir / "shareholding" / "nse_shareholding_summary.parquet")
    assert len(shp_df) == 1
    assert shp_df.iloc[0]["PromoterPledgedShares"] == 132730505.0
    assert shp_df.iloc[0]["PromoterPledgedPct"] == 12.25

    nh_df = pd.read_parquet(cfg.root_dir / "shareholding" / "named_shareholders.parquet")
    assert len(nh_df) == 1
    assert nh_df.iloc[0]["PledgedShares"] == 55466244.0


# ---------------------------------------------------------------------------
# 2. Expanded Ind-AS XBRL BS/CF & Official Exchange-Only Comprehensive Sync
# ---------------------------------------------------------------------------

FULL_INDAS_ANNUAL_XBRL = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin/2020-03-31/in-bse-fin">
  <xbrli:context id="AnnD">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com">RELIANCE</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:startDate>2025-04-01</xbrli:startDate><xbrli:endDate>2026-03-31</xbrli:endDate></xbrli:period>
  </xbrli:context>
  <xbrli:context id="AnnI">
    <xbrli:entity><xbrli:identifier scheme="http://www.nseindia.com">RELIANCE</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-03-31</xbrli:instant></xbrli:period>
  </xbrli:context>
  <in-bse-fin:NatureOfReportStandaloneConsolidated contextRef="AnnD">Consolidated</in-bse-fin:NatureOfReportStandaloneConsolidated>
  <in-bse-fin:RevenueFromOperations contextRef="AnnD">10756750000000</in-bse-fin:RevenueFromOperations>
  <in-bse-fin:ProfitLossForPeriod contextRef="AnnD">957540000000</in-bse-fin:ProfitLossForPeriod>
  <in-bse-fin:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations contextRef="AnnD">59.69</in-bse-fin:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations>
  <in-bse-fin:EquityShareCapital contextRef="AnnI">135330000000</in-bse-fin:EquityShareCapital>
  <in-bse-fin:OtherEquity contextRef="AnnI">8904980000000</in-bse-fin:OtherEquity>
  <in-bse-fin:BorrowingsNoncurrent contextRef="AnnI">2500000000000</in-bse-fin:BorrowingsNoncurrent>
  <in-bse-fin:BorrowingsCurrent contextRef="AnnI">1244210000000</in-bse-fin:BorrowingsCurrent>
  <in-bse-fin:CashAndCashEquivalents contextRef="AnnI">1000000000000</in-bse-fin:CashAndCashEquivalents>
  <in-bse-fin:BankBalanceOtherThanCashAndCashEquivalents contextRef="AnnI">800000000000</in-bse-fin:BankBalanceOtherThanCashAndCashEquivalents>
  <in-bse-fin:Assets contextRef="AnnI">21781400000000</in-bse-fin:Assets>
  <in-bse-fin:CashFlowsFromUsedInOperatingActivities contextRef="AnnD">1921130000000</in-bse-fin:CashFlowsFromUsedInOperatingActivities>
  <in-bse-fin:CashFlowsFromUsedInInvestingActivities contextRef="AnnD">-1010890000000</in-bse-fin:CashFlowsFromUsedInInvestingActivities>
  <in-bse-fin:CashFlowsFromUsedInFinancingActivities contextRef="AnnD">-515490000000</in-bse-fin:CashFlowsFromUsedInFinancingActivities>
  <in-bse-fin:PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities contextRef="AnnD">1229160000000</in-bse-fin:PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities>
</xbrli:xbrl>
"""

def test_sync_symbol_financials_comprehensive_uses_only_official_nse_and_bse(tmp_path: Path):
    """Comprehensive financial sync combines official NSE XBRL + BSE API with zero unofficial portal calls."""
    cfg, state = _make_cfg(tmp_path)

    nse_integrated_payload = {
        "data": [
            {
                "symbol": "RELIANCE",
                "consolidated": "Consolidated",
                "period": "Annual",
                "qe_Date": "31-MAR-2026",
                "filingDate": "24-Apr-2026",
                "xbrl": "https://nsearchives.nseindia.com/corporate/xbrl/INDAS_REL_FY26.xml",
            }
        ]
    }
    bse_payload = [
        {
            "Description": "Revenue from Operations",
            "Q1": "250000",
        }
    ]
    http = _RouterHTTP([
        ("integrated-filing-results", _FakeResp(200, json.dumps(nse_integrated_payload))),
        ("corporates-financial-results", _FakeResp(200, "[]")),
        ("INDAS_REL_FY26.xml", _FakeResp(200, content=FULL_INDAS_ANNUAL_XBRL)),
        ("GetReportNewFor_Result", _FakeResp(200, json.dumps(bse_payload))),
        ("PeerGp", _FakeResp(200, "[]")),
    ])
    scraper = XBRLScraper(http, state, cfg)  # type: ignore[arg-type]
    summary = asyncio.run(scraper.sync_symbol_financials_comprehensive("RELIANCE", scrip_code="500325"))

    assert "NSE_XBRL" in summary["sources"]
    assert all("screener.in" not in u.lower() for u in http.calls)
    assert summary["annual_bs_periods"] >= 1
    assert summary["annual_cf_periods"] >= 1

    df = pd.read_parquet(tmp_path / "fundamentals" / "xbrl_financials.parquet")
    rel_fy26 = df[(df["Symbol"] == "RELIANCE") & (df["PeriodEnd"] == "2026-03-31")]
    assert not rel_fy26.empty
    row = rel_fy26.iloc[0]
    assert row["Sales_Cr"] == pytest.approx(1075675.0)
    assert row["Borrowings_Cr"] == pytest.approx(374421.0)
    assert row["CFO_Cr"] == pytest.approx(192113.0)
    assert row["FCF_Cr"] == pytest.approx(69197.0)


def test_sync_symbol_financials_comprehensive_bse_collision_never_overwrites_nse_xbrl(tmp_path: Path):
    """Overlapping BSE P&L-only rows (even across DD-MM-YYYY vs YYYY-MM-DD PeriodEnd) must never overwrite or duplicate NSE XBRL rows."""
    cfg, state = _make_cfg(tmp_path)
    fin_path = cfg.root_dir / "fundamentals" / "xbrl_financials.parquet"

    # Pre-seed an older DD-MM-YYYY format NSE_XBRL row for 31-03-2025 to verify date-normalized dedup
    pd.DataFrame([
        {
            "Symbol": "RELIANCE",
            "NatureOfReport": "Consolidated",
            "PeriodType": "Annual",
            "PeriodStart": "2024-04-01",
            "PeriodEnd": "31-03-2025",
            "FilingDate": "2025-04-25",
            "Source": "NSE_XBRL",
            "SourceURL": "https://nsearchives.nseindia.com/corporate/xbrl/INDAS_REL_FY25.xml",
            "Sales_Cr": 980136.0,
            "NetProfit_Cr": 81309.0,
            "Reserves_Cr": 829668.0,
            "TotalAssets_Cr": 1950121.0,
            "CFO_Cr": 178703.0,
        }
    ]).to_parquet(fin_path, index=False)

    nse_integrated_payload = {
        "data": [
            {
                "symbol": "RELIANCE",
                "consolidated": "Consolidated",
                "period": "Annual",
                "qe_Date": "31-MAR-2026",
                "filingDate": "24-Apr-2026",
                "xbrl": "https://nsearchives.nseindia.com/corporate/xbrl/INDAS_REL_FY26.xml",
            }
        ]
    }
    # BSE returns: Mar-26 (collides with 2026-03-31), Mar-25 (collides with DD-MM-YYYY 31-03-2025), and Mar-21 (genuinely missing)
    ann_html = (
        "<tr><td>(In Cr.)</td><td>Mar-26</td><td>Mar-25</td><td>Mar-21</td></tr>"
        "<tr><td>Revenue</td><td>999999</td><td>888888</td><td>466924</td></tr>"
        "<tr><td>Net Profit</td><td>11111</td><td>22222</td><td>53739</td></tr>"
        "<tr><td>EPS</td><td>10.0</td><td>20.0</td><td>75.2</td></tr>"
    )
    http = _RouterHTTP([
        ("integrated-filing-results", _FakeResp(200, json.dumps(nse_integrated_payload))),
        ("corporates-financial-results", _FakeResp(200, "[]")),
        ("INDAS_REL_FY26.xml", _FakeResp(200, content=FULL_INDAS_ANNUAL_XBRL)),
        ("GetReportNewFor_Result", _FakeResp(200, json.dumps({"QtlyinCr": "", "AnninCr": ann_html}))),
        ("PeerGp", _FakeResp(200, "[]")),
    ])
    scraper = XBRLScraper(http, state, cfg)  # type: ignore[arg-type]
    asyncio.run(scraper.sync_symbol_financials_comprehensive("RELIANCE", scrip_code="500325"))

    df = pd.read_parquet(fin_path)
    assert len(df) == 3

    fy26 = df[df["PeriodEnd"] == "2026-03-31"]
    assert len(fy26) == 1
    assert fy26.iloc[0]["Source"] == "NSE_XBRL"
    assert fy26.iloc[0]["Sales_Cr"] == pytest.approx(1075675.0)
    assert fy26.iloc[0]["Reserves_Cr"] == pytest.approx(890498.0)
    assert fy26.iloc[0]["CFO_Cr"] == pytest.approx(192113.0)
    assert fy26.iloc[0]["FCF_Cr"] == pytest.approx(69197.0)

    fy25 = df[df["PeriodEnd"] == "31-03-2025"]
    assert len(fy25) == 1
    assert fy25.iloc[0]["Source"] == "NSE_XBRL"
    assert fy25.iloc[0]["Sales_Cr"] == pytest.approx(980136.0)
    assert fy25.iloc[0]["Reserves_Cr"] == pytest.approx(829668.0)

    fy21 = df[df["PeriodEnd"] == "2021-03-31"]
    assert len(fy21) == 1
    assert fy21.iloc[0]["Source"] == "BSE_API"
    assert fy21.iloc[0]["Sales_Cr"] == pytest.approx(466924.0)
