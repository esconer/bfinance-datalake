from __future__ import annotations

import asyncio
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd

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
# 2. Expanded Ind-AS XBRL BS/CF + Screener.in Fallback & Comprehensive Sync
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

SAMPLE_SCREENER_HTML = """
<html><body>
<section id="profit-loss">
  <table>
    <thead><tr><th></th><th>Mar 2022</th><th>Mar 2023</th><th>Mar 2024</th><th>Mar 2025</th><th>Mar 2026</th><th>TTM</th></tr></thead>
    <tbody>
      <tr><td>Sales +</td><td>700,000</td><td>876,396</td><td>899,041</td><td>980,136</td><td>999,999</td><td>1,199,033</td></tr>
      <tr><td>Net Profit +</td><td>60,705</td><td>74,088</td><td>79,020</td><td>81,309</td><td>88,888</td><td>95,625</td></tr>
      <tr><td>EPS in Rs</td><td>44.80</td><td>49.29</td><td>51.45</td><td>51.47</td><td>55.00</td><td>60.68</td></tr>
    </tbody>
  </table>
</section>
<section id="balance-sheet">
  <table>
    <thead><tr><th></th><th>Mar 2022</th><th>Mar 2023</th><th>Mar 2024</th><th>Mar 2025</th><th>Mar 2026</th></tr></thead>
    <tbody>
      <tr><td>Equity Capital</td><td>6,765</td><td>6,766</td><td>6,766</td><td>13,532</td><td>13,533</td></tr>
      <tr><td>Reserves</td><td>650,000</td><td>709,106</td><td>786,715</td><td>829,668</td><td>880,000</td></tr>
      <tr><td>Borrowings +</td><td>280,000</td><td>451,664</td><td>350,719</td><td>347,530</td><td>370,000</td></tr>
      <tr><td>Total Assets</td><td>1,499,665</td><td>1,605,882</td><td>1,755,048</td><td>1,950,121</td><td>2,100,000</td></tr>
    </tbody>
  </table>
</section>
<section id="cash-flow">
  <table>
    <thead><tr><th></th><th>Mar 2022</th><th>Mar 2023</th><th>Mar 2024</th><th>Mar 2025</th><th>Mar 2026</th></tr></thead>
    <tbody>
      <tr><td>Cash from Operating Activity +</td><td>110,654</td><td>115,032</td><td>158,788</td><td>178,703</td><td>190,000</td></tr>
      <tr><td>Cash from Investing Activity +</td><td>-90,000</td><td>-95,000</td><td>-110,000</td><td>-120,000</td><td>-100,000</td></tr>
      <tr><td>Cash from Financing Activity +</td><td>-10,000</td><td>-15,000</td><td>-40,000</td><td>-45,000</td><td>-50,000</td></tr>
      <tr><td>Net Cash Flow</td><td>10,654</td><td>5,032</td><td>8,788</td><td>13,703</td><td>40,000</td></tr>
      <tr><td>Free Cash Flow</td><td>10,654</td><td>-16,770</td><td>21,212</td><td>38,736</td><td>68,000</td></tr>
    </tbody>
  </table>
</section>
</body></html>
"""


def test_parse_indas_xbrl_extracts_bs_cf_capex_fcf_and_aliases():
    rows = XBRLScraper.parse_indas_xbrl(
        FULL_INDAS_ANNUAL_XBRL,
        default_symbol="RELIANCE",
        source_url="https://nsearchives.nseindia.com/corporate/xbrl/INDAS_REL_2026.xml",
    )
    assert len(rows) == 1
    r = rows[0]
    assert r["Source"] == "NSE_XBRL"
    assert r["PeriodType"] == "Annual"
    assert r["Sales_Cr"] == 1075675.0
    assert r["EPS_Rs"] == 59.69
    assert r["BasicEPS_Rs"] == 59.69
    assert r["Reserves_Cr"] == 890498.0
    assert r["Borrowings_Cr"] == 374421.0
    assert r["TotalBorrowings_Cr"] == 374421.0
    assert r["Cash_Cr"] == 180000.0
    assert r["TotalCashAndBank_Cr"] == 180000.0
    assert r["TotalAssets_Cr"] == 2178140.0
    assert r["CFO_Cr"] == 192113.0
    assert r["CFI_Cr"] == -101089.0
    assert r["CFF_Cr"] == -51549.0
    assert r["Capex_Cr"] == 122916.0
    assert r["FCF_Cr"] == round(192113.0 - 122916.0, 4)


def test_parse_screener_financials_html_skips_ttm_and_computes_capex():
    rows = XBRLScraper.parse_screener_financials_html(
        SAMPLE_SCREENER_HTML,
        symbol="RELIANCE",
        nature_of_report="Consolidated",
        source_url="https://www.screener.in/company/RELIANCE/consolidated/",
    )
    assert len(rows) == 5
    by_end = {r["PeriodEnd"]: r for r in rows}
    assert "TTM" not in by_end
    r2024 = by_end["2024-03-31"]
    assert r2024["Source"] == "SCREENER_HTML"
    assert r2024["Sales_Cr"] == 899041.0
    assert r2024["Reserves_Cr"] == 786715.0
    assert r2024["Borrowings_Cr"] == 350719.0
    assert r2024["TotalBorrowings_Cr"] == 350719.0
    assert r2024["TotalAssets_Cr"] == 1755048.0
    assert r2024["CFO_Cr"] == 158788.0
    assert r2024["FCF_Cr"] == 21212.0
    assert r2024["Capex_Cr"] == 137576.0


def test_sync_symbol_financials_comprehensive_merges_xbrl_and_screener_without_clobber(tmp_path: Path):
    cfg, state = _make_cfg(tmp_path)
    xbrl_url = "https://nsearchives.nseindia.com/corporate/xbrl/INTEGRATED_FILING_INDAS_2026_WEB.xml"
    integrated_json = {
        "data": [
            {
                "symbol": "RELIANCE",
                "qe_Date": "31-MAR-2026",
                "consolidated": "Consolidated",
                "audited": "Audited",
                "broadcast_Date": "24-Apr-2026",
                "type": "Integrated Filing- Financials",
                "xbrl": xbrl_url,
            }
        ]
    }
    http = _RouterHTTP([
        ("corporates-financial-results", _FakeResp(200, "[]")),
        ("integrated-filing-results?index=equities&symbol=RELIANCE", _FakeResp(200, json.dumps(integrated_json))),
        ("INTEGRATED_FILING_INDAS_2026_WEB.xml", _FakeResp(200, content=FULL_INDAS_ANNUAL_XBRL)),
        ("screener.in/company/RELIANCE/consolidated/", _FakeResp(200, SAMPLE_SCREENER_HTML)),
    ])
    scraper = XBRLScraper(http, state, cfg)  # type: ignore[arg-type]
    summary = asyncio.run(scraper.sync_symbol_financials_comprehensive("RELIANCE"))

    assert summary["annual_bs_periods"] == 5
    assert summary["annual_cf_periods"] == 5
    assert "SCREENER_HTML:Consolidated" in summary["sources"]

    df = pd.read_parquet(cfg.root_dir / "fundamentals" / "xbrl_financials.parquet")
    num_cols = df.select_dtypes(include=[np.number]).columns
    assert not np.isinf(df[num_cols].to_numpy(dtype=float, na_value=0.0)).any()

    # 2026-03-31 must preserve authoritative NSE_XBRL values (1,075,675 Cr), NOT Screener's 999,999
    r2026 = df[df["PeriodEnd"] == "2026-03-31"].iloc[0]
    assert r2026["Source"] == "NSE_XBRL"
    assert math.isclose(r2026["Sales_Cr"], 1075675.0)
    assert math.isclose(r2026["Reserves_Cr"], 890498.0)

    # Older years (2022-2025) are backfilled from SCREENER_HTML with full BS + CF
    r2023 = df[df["PeriodEnd"] == "2023-03-31"].iloc[0]
    assert r2023["Source"] == "SCREENER_HTML"
    assert math.isclose(r2023["Reserves_Cr"], 709106.0)
    assert math.isclose(r2023["CFO_Cr"], 115032.0)
