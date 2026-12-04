from __future__ import annotations

import asyncio
import logging
import math
from datetime import date
from lxml import etree
import pandas as pd

from datalake.config import LakeConfig
from datalake.http_client import ARCHIVE_HEADERS, BSE_API_HEADERS, NSE_API_HEADERS, ResilientHTTPClient
from datalake.state import StateStore
from datalake.storage import read_table_safe, upsert_parquet_partition

logger = logging.getLogger("datalake.xbrl")

XBRL_FIN_TAGS = {
    "RevenueFromOperations": "Sales_Cr",
    "OtherIncome": "OtherIncome_Cr",
    "Income": "TotalIncome_Cr",
    "CostOfMaterialsConsumed": "MaterialCost_Cr",
    "PurchasesOfStockInTrade": "StockInTradePurchases_Cr",
    "EmployeeBenefitExpense": "EmployeeCost_Cr",
    "FinanceCosts": "Interest_Cr",
    "DepreciationDepletionAndAmortisationExpense": "Depreciation_Cr",
    "OtherExpenses": "OtherExpenses_Cr",
    "ProfitBeforeTax": "PBT_Cr",
    "TaxExpense": "Tax_Cr",
    "ProfitLossForPeriod": "NetProfit_Cr",
    "ProfitLossForPeriodFromContinuingOperations": "NetProfit_Cr",
    "BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations": "BasicEPS_Rs",
    "BasicEarningsLossPerShareFromContinuingOperations": "BasicEPS_Rs",
    "DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations": "DilutedEPS_Rs",
    "DilutedEarningsLossPerShareFromContinuingOperations": "DilutedEPS_Rs",
    "InterestEarned": "InterestEarned_Cr",
    "InterestExpended": "InterestExpended_Cr",
    "OtherOperatingIncomeBanking": "OtherBankingIncome_Cr",
    "OperatingProfitBeforeProvisionsAndContingencies": "OperatingProfitPreProvision_Cr",
    "ProvisionsAndContingencies": "ProvisionsAndContingencies_Cr",
    "GrossNonPerformingAssets": "GrossNPA_Cr",
    "NetNonPerformingAssets": "NetNPA_Cr",
    "PercentageOfGrossNPA": "GrossNPA_Pct",
    "PercentageOfNetNPA": "NetNPA_Pct",
    "CapitalAdequacyRatio": "CapitalAdequacyRatio_Pct",
    "Deposits": "Deposits_Cr",
    "Advances": "Advances_Cr",
    "EquityShareCapital": "EquityCapital_Cr",
    "PaidUpValueOfEquityShareCapital": "EquityCapital_Cr",
    "OtherEquity": "Reserves_Cr",
    "ReservesAndSurplus": "Reserves_Cr",
    "EquityAttributableToOwnersOfParent": "EquityAttributableToOwners_Cr",
    "Equity": "TotalEquity_Cr",
    "BorrowingsNoncurrent": "LongTermBorrowings_Cr",
    "BorrowingsCurrent": "ShortTermBorrowings_Cr",
    "Borrowings": "Borrowings_Cr",
    "LeaseLiabilitiesNoncurrent": "LeaseLiabilitiesNonCurrent_Cr",
    "LeaseLiabilitiesCurrent": "LeaseLiabilitiesCurrent_Cr",
    "CashAndCashEquivalents": "CashAndEquivalents_Cr",
    "CashAndCashEquivalentsCashFlowStatement": "CashAndEquivalents_Cr",
    "BankBalanceOtherThanCashAndCashEquivalents": "OtherBankBalances_Cr",
    "Inventories": "Inventories_Cr",
    "TradeReceivablesCurrent": "TradeReceivables_Cr",
    "TradePayablesCurrent": "TradePayables_Cr",
    "CurrentAssets": "CurrentAssets_Cr",
    "CurrentLiabilities": "CurrentLiabilities_Cr",
    "NoncurrentAssets": "NonCurrentAssets_Cr",
    "NoncurrentLiabilities": "NonCurrentLiabilities_Cr",
    "PropertyPlantAndEquipment": "FixedAssets_Cr",
    "CapitalWorkInProgress": "CWIP_Cr",
    "InvestmentProperty": "InvestmentProperty_Cr",
    "Goodwill": "Goodwill_Cr",
    "OtherIntangibleAssets": "IntangibleAssets_Cr",
    "InvestmentsNoncurrent": "NonCurrentInvestments_Cr",
    "InvestmentsCurrent": "CurrentInvestments_Cr",
    "InvestmentsAccountedForUsingEquityMethod": "EquityMethodInvestments_Cr",
    "Assets": "TotalAssets_Cr",
    "Liabilities": "TotalLiabilities_Cr",
    "EquityAndLiabilities": "TotalLiabilitiesAndEquity_Cr",
    "CashFlowsFromUsedInOperatingActivities": "OperatingCashFlow_Cr",
    "CashFlowsFromUsedInOperations": "OperatingCashFlow_Cr",
    "CashFlowsFromUsedInInvestingActivities": "InvestingCashFlow_Cr",
    "CashFlowsFromUsedInFinancingActivities": "FinancingCashFlow_Cr",
    "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities": "Capex_Cr",
    "PurchaseOfIntangibleAssetsClassifiedAsInvestingActivities": "IntangibleCapex_Cr",
    "IncreaseDecreaseInCashAndCashEquivalents": "NetCashFlow_Cr",
    "IncreaseDecreaseInCashAndCashEquivalentsBeforeEffectOfExchangeRateChanges": "NetCashFlow_Cr",
    "DividendsPaidClassifiedAsFinancingActivities": "DividendsPaid_Cr",
    "InterestPaidClassifiedAsFinancingActivities": "InterestPaid_Cr",
}

XBRL_FALLBACK_TAGS = {
    "ProfitLossForPeriodFromContinuingOperations",
    "BasicEarningsLossPerShareFromContinuingOperations",
    "DilutedEarningsLossPerShareFromContinuingOperations",
    "PaidUpValueOfEquityShareCapital",
    "ReservesAndSurplus",
    "CashAndCashEquivalentsCashFlowStatement",
    "CashFlowsFromUsedInOperations",
    "IncreaseDecreaseInCashAndCashEquivalentsBeforeEffectOfExchangeRateChanges",
}

UNSCALED_TAGS = {
    "BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
    "BasicEarningsLossPerShareFromContinuingOperations",
    "DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
    "DilutedEarningsLossPerShareFromContinuingOperations",
    "PercentageOfGrossNPA",
    "PercentageOfNetNPA",
    "CapitalAdequacyRatio",
}

SCREENER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def _is_valid_xbrl_url(url: str | None) -> bool:
    if not url:
        return False
    s = str(url).strip()
    if not s.startswith("http") or s.endswith("/-") or s.endswith("-"):
        return False
    return s.lower().endswith((".xml", ".html"))


def _is_html_response(text: str | None) -> bool:
    """Detect HTML/XHTML error pages returned with HTTP 200 by dead or WAF-blocked endpoints."""
    if not text:
        return False
    head = str(text).lstrip()[:512].lower()
    return (
        head.startswith("<!doctype html")
        or head.startswith("<html")
        or "<!doctype html" in head
        or "<html" in head
    )


def _safe_float(v: object) -> float:
    if v is None or v is pd.NA:
        return float("nan")
    s = str(v).replace(",", "").strip()
    if not s or s == "-":
        return float("nan")
    try:
        val = float(s)
        return val if math.isfinite(val) else float("nan")
    except (ValueError, TypeError):
        return float("nan")


_DEFAULT_BSE_SCRIP_MAP = {
    "RELIANCE": "500325",
    "TCS": "532540",
    "HDFCBANK": "500180",
    "INFY": "500209",
    "ICICIBANK": "532174",
    "SBIN": "500112",
    "ITC": "500875",
    "WIPRO": "507685",
    "BHARTIARTL": "532454",
    "LT": "500510",
    "AXISBANK": "532215",
    "KOTAKBANK": "500247",
    "MARUTI": "532500",
    "SUNPHARMA": "524715",
    "TATAMOTORS": "500570",
}


def _parse_bse_period_header(hdr: str, is_annual_table: bool) -> tuple[str, str | None, str | None]:
    h = str(hdr or "").strip()
    if not h:
        return ("Annual" if is_annual_table else "Quarterly"), None, None
    if h.upper().startswith("FY"):
        parts = h.upper().replace("FY", "").strip().split("-")
        if len(parts) == 2 and parts[-1].strip().isdigit():
            yr = int(parts[-1].strip())
            if yr < 100:
                yr += 2000
            return "Annual", f"{yr - 1}-04-01", f"{yr}-03-31"
    if h.isdigit() and len(h) == 4:
        yr = int(h)
        return "Annual", f"{yr - 1}-04-01", f"{yr}-03-31"
    try:
        dt = pd.to_datetime("01-" + h, format="%d-%b-%y", errors="coerce")
        if pd.notna(dt):
            end_dt = (dt + pd.offsets.MonthEnd(1)).date()
            if is_annual_table:
                return "Annual", f"{end_dt.year - 1}-04-01", end_dt.isoformat()
            start_dt = (dt - pd.DateOffset(months=2)).date().replace(day=1)
            return "Quarterly", start_dt.isoformat(), end_dt.isoformat()
    except Exception:
        pass
    return ("Annual" if is_annual_table else "Quarterly"), None, h


class XBRLScraper:
    """
    Discovers and parses NSE/BSE Ind-AS Financial XBRL XMLs (with JSON & BSE fallback when NSE is blocked)
    and Shareholding XBRL/iXBRLs (Promoter Pledge, FPI/MF/Insurance %, and Named >1% Holders).
    """

    def __init__(self, http: ResilientHTTPClient, state: StateStore, cfg: LakeConfig):
        self.http = http
        self.state = state
        self.cfg = cfg

    def _build_bse_nse_maps(self) -> tuple[dict[str, str], dict[str, str]]:
        sym_to_scrip: dict[str, str] = dict(_DEFAULT_BSE_SCRIP_MAP)
        scrip_to_sym: dict[str, str] = {v: k for k, v in _DEFAULT_BSE_SCRIP_MAP.items()}
        nse_master = self.cfg.root_dir / "universe" / "nse_equity_master.parquet"
        bse_master = self.cfg.root_dir / "universe" / "bse_scrip_master.parquet"
        isin_to_sym: dict[str, str] = {}
        if nse_master.exists():
            ndf = read_table_safe(nse_master)
            isin_col = next((c for c in ndf.columns if "ISIN" in c.upper()), None)
            sym_col = next((c for c in ndf.columns if c.strip().upper() == "SYMBOL"), "SYMBOL")
            if sym_col in ndf.columns and isin_col:
                for r in ndf[[sym_col, isin_col]].dropna().to_dict("records"):
                    s = str(r[sym_col]).strip().upper()
                    isin = str(r[isin_col]).strip().upper()
                    if s and isin:
                        isin_to_sym[isin] = s
        if bse_master.exists():
            bdf = read_table_safe(bse_master)
            for r in bdf.to_dict("records"):
                sc = str(r.get("SCRIP_CD") or "").replace(".0", "").strip()
                if not sc:
                    continue
                isin = str(r.get("ISIN_NUMBER") or "").strip().upper()
                scrip_id = str(r.get("scrip_id") or "").strip().upper()
                matched = isin_to_sym.get(isin) or scrip_id
                if matched:
                    if matched not in sym_to_scrip:
                        sym_to_scrip[matched] = sc
                    if sc not in scrip_to_sym:
                        scrip_to_sym[sc] = matched
        return sym_to_scrip, scrip_to_sym

    def _resolve_bse_scrip_for_symbol(self, symbol: str) -> str | None:
        sym = symbol.strip().upper()
        bse_master = self.cfg.root_dir / "universe" / "bse_scrip_master.parquet"
        if bse_master.exists():
            bdf = read_table_safe(bse_master)
            if "scrip_id" in bdf.columns and "SCRIP_CD" in bdf.columns:
                m = bdf[bdf["scrip_id"].astype(str).str.strip().str.upper() == sym]
                if not m.empty:
                    return str(m.iloc[0]["SCRIP_CD"]).replace(".0", "").strip()
        sym_to_scrip, _ = self._build_bse_nse_maps()
        return sym_to_scrip.get(sym)

    def _sparse_financial_symbols(self) -> set[str]:
        """Return symbols in xbrl_financials.parquet that only have sparse P&L rows (no Balance Sheet Reserves_Cr)."""
        fin_p = self.cfg.root_dir / "fundamentals" / "xbrl_financials.parquet"
        if not fin_p.exists():
            return set()
        try:
            fdf = read_table_safe(fin_p)
        except Exception:
            return set()
        if fdf.empty or "Symbol" not in fdf.columns:
            return set()
        syms = fdf["Symbol"].dropna().astype(str).str.strip().str.upper()
        if "Reserves_Cr" not in fdf.columns:
            return set(syms.unique())
        has_bs = fdf["Reserves_Cr"].notna().groupby(syms).any()
        return set(has_bs[~has_bs].index.tolist())

    async def sync_all_market(
        self,
        max_companies: int | None = None,
        force: bool = False,
        upgrade_sparse: bool = False,
        comprehensive: bool = False,
    ) -> tuple[list[str], list[str]]:
        nse_master = self.cfg.root_dir / "universe" / "nse_equity_master.parquet"
        bse_master = self.cfg.root_dir / "universe" / "bse_scrip_master.parquet"
        synced_syms: list[str] = []
        synced_scrips: list[str] = []
        sym_to_scrip, scrip_to_sym = self._build_bse_nse_maps()

        if nse_master.exists():
            ndf = read_table_safe(nse_master)
            done_fin = self.state.completed_keys("xbrl_financials_symbol")
            if upgrade_sparse:
                sparse_syms = self._sparse_financial_symbols()
                done_fin = done_fin - sparse_syms
            done_shp = self.state.completed_keys("nse_shareholding_symbol")
            raw_syms = ndf["SYMBOL"].dropna().astype(str).str.strip().unique().tolist()
            prio_syms = [s for s in _DEFAULT_BSE_SCRIP_MAP if s in raw_syms]
            other_syms = [s for s in raw_syms if s not in _DEFAULT_BSE_SCRIP_MAP]
            all_syms = prio_syms + other_syms
            syms = all_syms if force else [s for s in all_syms if not (s in done_fin and s in done_shp)]
            if max_companies:
                syms = syms[:max_companies]
            synced_syms = syms
            if syms:
                logger.info("[XBRL All-Market] Syncing NSE Financials + Shareholding for %d symbols...", len(syms))
                sem = asyncio.Semaphore(4)
                async def _sync_one_sym(s: str) -> None:
                    async with sem:
                        if force or s not in done_fin:
                            try:
                                if comprehensive:
                                    await self.sync_symbol_financials_comprehensive(s, scrip_code=sym_to_scrip.get(s))
                                else:
                                    await self.sync_symbol_financials_nse(s)
                            except Exception as exc:
                                logger.warning("[XBRL All-Market] NSE Financials failed for %s: %s", s, exc)
                        if force or s not in done_shp:
                            try:
                                await self.sync_symbol_shareholding_nse(s)
                            except Exception as exc:
                                logger.warning("[XBRL All-Market] NSE Shareholding failed for %s: %s", s, exc)
                        await asyncio.sleep(self.cfg.polite_delay_sec)
                await asyncio.gather(*[_sync_one_sym(s) for s in syms])
            else:
                logger.info("[XBRL All-Market] All %d NSE symbols already completed in state.db.", len(all_syms))

        if bse_master.exists():
            bdf = read_table_safe(bse_master)
            bdf = bdf[bdf["Status"] == "Active"] if "Status" in bdf.columns else bdf
            done_bse = self.state.completed_keys("bse_shareholding")
            raw_scrips = [str(x).replace(".0", "").strip() for x in bdf["SCRIP_CD"].dropna().unique().tolist()]
            # Prioritize core bluechips and NSE-crosswalked scrips so e.g. 532540 (TCS) is synced first
            core_scrips = [sc for sc in _DEFAULT_BSE_SCRIP_MAP.values() if sc in raw_scrips]
            nse_mapped_scrips = [sc for sc in raw_scrips if sc in scrip_to_sym and sc not in core_scrips]
            bse_only_scrips = [sc for sc in raw_scrips if sc not in scrip_to_sym]
            all_scrips = core_scrips + nse_mapped_scrips + bse_only_scrips
            scrips = all_scrips if force else [sc for sc in all_scrips if sc not in done_bse]
            if max_companies:
                scrips = scrips[:max_companies]
            synced_scrips = scrips
            if scrips:
                logger.info("[XBRL All-Market] Syncing BSE Shareholding for %d scrips...", len(scrips))
                sem_bse = asyncio.Semaphore(4)
                async def _sync_one_scrip(sc: str) -> None:
                    async with sem_bse:
                        try:
                            await self.sync_bse_shareholding(sc, symbol=scrip_to_sym.get(sc))
                        except Exception as exc:
                            logger.warning("[XBRL All-Market] BSE Shareholding failed for %s: %s", sc, exc)
                        await asyncio.sleep(self.cfg.polite_delay_sec)
                await asyncio.gather(*[_sync_one_scrip(sc) for sc in scrips])
            else:
                logger.info("[XBRL All-Market] All %d BSE scrips already completed in state.db.", len(all_scrips))

        return synced_syms, synced_scrips

    async def sync_recent_market_financials_nse(self, max_new_xmls: int = 100) -> int:
        """
        Fetches NSE's market-wide recent financial results manifest in 1 HTTP call and
        ingests any new quarterly/annual XBRL filings not yet in `state.db`.
        Automatically falls back to BSE financials if NSE is blocked on cloud runners.
        """
        rows: list[dict] = []
        sem = asyncio.Semaphore(4)
        for period in ("Quarterly", "Annual"):
            url = f"https://www.nseindia.com/api/corporates-financial-results?index=equities&period={period}"
            try:
                resp = await self.http.get(url, headers=NSE_API_HEADERS, prime_nse=True)
                if resp.status_code != 200 or not resp.text.strip().startswith("["):
                    continue
                filings = resp.json()
            except Exception:
                continue
            if not isinstance(filings, list):
                continue

            pending = []
            for item in filings:
                sym = str(item.get("symbol") or "").strip().upper()
                if not sym:
                    continue
                xbrl_url = item.get("xbrl")
                filing_dt = item.get("filingDate") or item.get("re_create_dt") or item.get("broadcastDate")
                if _is_valid_xbrl_url(xbrl_url):
                    f_key = f"{sym}:{xbrl_url.split('/')[-1]}"
                    if not self.state.is_completed("xbrl_financials", f_key):
                        pending.append((sym, period, item, xbrl_url, f_key, filing_dt))

            async def _dl_xml(entry):
                sym, per, item, x_url, f_key, f_dt = entry
                async with sem:
                    try:
                        xml_resp = await self.http.get(x_url, headers=ARCHIVE_HEADERS, prime_nse=True)
                        await asyncio.sleep(0.1)
                        if xml_resp.status_code == 200 and b"<" in xml_resp.content[:200]:
                            parsed = self.parse_indas_xbrl(xml_resp.content, default_symbol=sym, source_url=x_url, filing_date=f_dt)
                            if parsed:
                                self.state.record("xbrl_financials", f_key, "OK", len(parsed), xml_resp.content, x_url)
                                return parsed
                    except Exception:
                        pass
                fb = self._extract_json_financial_row(item, sym, per, filing_date=f_dt)
                return [fb] if fb else []

            if pending[:max_new_xmls]:
                batches = await asyncio.gather(*[_dl_xml(e) for e in pending[:max_new_xmls]])
                for b in batches:
                    rows.extend(b)

        target = self.cfg.root_dir / "fundamentals" / "xbrl_financials.parquet"
        if rows:
            upsert_parquet_partition(
                pd.DataFrame(rows),
                target,
                dedup_cols=["Symbol", "NatureOfReport", "PeriodType", "PeriodEnd"],
                sort_cols=["Symbol", "PeriodEnd", "PeriodType", "FilingDate"],
            )
            return len(rows)

        # Fallback: if NSE was blocked on a cloud runner or xbrl_financials.parquet does not exist yet,
        # populate financials from BSE for core benchmark equities so financials are never empty
        bse_total = 0
        done_fin = self.state.completed_keys("xbrl_financials_symbol")
        for sym, sc in _DEFAULT_BSE_SCRIP_MAP.items():
            if not target.exists() or sym not in done_fin:
                try:
                    bse_total += await self.sync_symbol_financials_bse(sc, sym)
                except Exception as exc:
                    logger.debug("[BSE Market Financials Fallback %s] %s", sym, exc)
        return bse_total

    async def sync_symbol_financials_bse(self, scrip_code: str, symbol: str) -> int:
        """
        Fallback financial statements fetcher via `api.bseindia.com` (works reliably on GitHub Actions
        US runners even when Akamai blocks `www.nseindia.com`).
        Queries both `GetReportNewFor_Result/w` (5 Quarterly + 5 Annual statements in Rs Cr) and `PeerGp/w`.
        """
        sc = str(scrip_code).replace(".0", "").strip()
        sym = symbol.strip().upper()
        if not sc:
            return 0
        rows: list[dict] = []

        # 1. Primary BSE structured results endpoint (`GetReportNewFor_Result/w` -> `QtlyinCr` & `AnninCr`)
        rep_url = f"https://api.bseindia.com/BseIndiaAPI/api/GetReportNewFor_Result/w?scripcode={sc}"
        try:
            resp = await self.http.get(rep_url, headers=BSE_API_HEADERS, prime_bse=True)
            if (
                resp.status_code == 200
                and not _is_html_response(resp.text)
                and resp.text.strip().startswith("{")
            ):
                data = resp.json()
                if not isinstance(data, dict):
                    data = {}
                row_map = {
                    "revenue": "Sales_Cr",
                    "interest earned": "InterestEarned_Cr",
                    "other income": "OtherIncome_Cr",
                    "total income": "TotalIncome_Cr",
                    "interest": "Interest_Cr",
                    "interest expended": "InterestExpended_Cr",
                    "depreciation": "Depreciation_Cr",
                    "pbt": "PBT_Cr",
                    "tax": "Tax_Cr",
                    "net profit": "NetProfit_Cr",
                    "equity": "EquityCapital_Cr",
                    "eps": "BasicEPS_Rs",
                }
                for tbl_key, is_ann in (("QtlyinCr", False), ("AnninCr", True)):
                    raw_html = str(data.get(tbl_key) or "").strip()
                    if not raw_html:
                        continue
                    root = etree.HTML("<table>" + raw_html + "</table>")
                    if root is None:
                        continue
                    headers: list[str] = []
                    metrics_by_col: dict[int, dict[str, float]] = {}
                    for tr in root.xpath("//tr"):
                        cells = ["".join(td.itertext()).strip() for td in tr.xpath("./td|./th")]
                        if not cells:
                            continue
                        if cells[0].strip().lower().startswith(("(in cr", "particulars")) and len(cells) > 1:
                            headers = cells[1:]
                            metrics_by_col = {i: {} for i in range(len(headers))}
                            continue
                        if not headers or len(cells) < 2:
                            continue
                        col_target = row_map.get(cells[0].strip().lower())
                        if not col_target:
                            continue
                        for idx, val_str in enumerate(cells[1 : len(headers) + 1]):
                            fval = _safe_float(val_str)
                            if pd.notna(fval):
                                if col_target in ("Interest_Cr", "Depreciation_Cr", "Tax_Cr", "InterestExpended_Cr"):
                                    fval = abs(fval)
                                metrics_by_col[idx][col_target] = fval
                    for idx, h_str in enumerate(headers):
                        m = metrics_by_col.get(idx, {})
                        if not m:
                            continue
                        if "Sales_Cr" not in m and "InterestEarned_Cr" in m:
                            m["Sales_Cr"] = m["InterestEarned_Cr"]
                        ptype, pstart, pend = _parse_bse_period_header(h_str, is_ann)
                        if not pend or (pd.isna(m.get("Sales_Cr", float("nan"))) and pd.isna(m.get("NetProfit_Cr", float("nan")))):
                            continue
                        if "BasicEPS_Rs" in m:
                            m["EPS_Rs"] = m["BasicEPS_Rs"]
                        rows.append({
                            "Symbol": sym,
                            "NatureOfReport": "Consolidated",
                            "PeriodType": ptype,
                            "PeriodStart": pstart,
                            "PeriodEnd": pend,
                            "FilingDate": pend,
                            "Source": "BSE_API",
                            "SourceURL": rep_url,
                            **m,
                        })
        except Exception as exc:
            logger.debug("[BSE GetReportNewFor_Result %s] %s", sym, exc)

        # 2. Secondary fallback (`PeerGp/w`) if `GetReportNewFor_Result/w` returned no rows
        if not rows:
            try:
                q_url = f"https://api.bseindia.com/BseIndiaAPI/api/PeerGp/w?scripcode={sc}&scripcomare="
                resp = await self.http.get(q_url, headers=BSE_API_HEADERS, prime_bse=True)
                if _is_html_response(resp.text):
                    logger.debug("[BSE PeerGp %s] Skipping HTML/XHTML error response", sym)
                elif resp.status_code == 200 and resp.text.strip().startswith("{"):
                    data = resp.json()
                    if not isinstance(data, dict):
                        data = {}
                    for tbl_key in ("Table", "Table1"):
                        for item in data.get(tbl_key, []) or []:
                            qtr = str(item.get("Qtr") or item.get("Year") or "").strip()
                            sales = _safe_float(item.get("Sales") or item.get("NetSales") or item.get("TotalIncome"))
                            pat = _safe_float(item.get("NP") or item.get("NetProfit") or item.get("PAT"))
                            eps = _safe_float(item.get("EPS") or item.get("BasicEPS"))
                            if qtr and (pd.notna(sales) or pd.notna(pat)):
                                ptype, pstart, pend = _parse_bse_period_header(
                                    qtr, "FY" in qtr.upper() or len(qtr) == 4
                                )
                                rows.append({
                                    "Symbol": sym,
                                    "NatureOfReport": "Consolidated",
                                    "PeriodType": ptype,
                                    "PeriodStart": pstart,
                                    "PeriodEnd": pend or qtr,
                                    "FilingDate": pend or qtr,
                                    "Source": "BSE_API",
                                    "SourceURL": q_url,
                                    "Sales_Cr": sales,
                                    "NetProfit_Cr": pat,
                                    "BasicEPS_Rs": eps,
                                    "EPS_Rs": eps,
                                })
            except Exception as exc:
                logger.debug("[BSE Financials Fallback %s] %s", sym, exc)

        if rows:
            target = self.cfg.root_dir / "fundamentals" / "xbrl_financials.parquet"
            bse_df = pd.DataFrame(rows)
            # BSE is a sparse P&L-only fallback. Never overwrite a richer Ind-AS XBRL
            # row (Balance Sheet + Cash Flow columns) already stored for the same key.
            if target.exists():
                existing = read_table_safe(target)
                key_cols = ["Symbol", "NatureOfReport", "PeriodType", "PeriodEnd"]
                if not existing.empty and all(c in existing.columns for c in key_cols):
                    existing_keys = set(
                        existing[key_cols].astype(str).itertuples(index=False, name=None)
                    )
                    keep_mask = [
                        tuple(str(r[c]) for c in key_cols) not in existing_keys
                        for _, r in bse_df.iterrows()
                    ]
                    bse_df = bse_df[keep_mask].reset_index(drop=True)
            if not bse_df.empty:
                upsert_parquet_partition(
                    bse_df,
                    target,
                    dedup_cols=["Symbol", "NatureOfReport", "PeriodType", "PeriodEnd"],
                    sort_cols=["Symbol", "PeriodEnd", "PeriodType"],
                )
            self.state.record("xbrl_financials_symbol", sym, "OK", len(rows))
        return len(rows)

    async def sync_symbol_financials_nse(self, symbol: str) -> None:
        sym = symbol.strip().upper()
        rows: list[dict] = []
        any_200_ok = False
        already_completed_filings = 0
        seen_xbrl_keys: set[str] = set()
        sem = asyncio.Semaphore(4)

        async def _download_and_parse_xbrl(
            xbrl_candidates: list[str],
            filing_dt: str | None,
            fallback_nature: str | None = None,
        ) -> tuple[list[dict], bool]:
            """Try candidate XBRL/iXBRL URLs; returns (parsed_rows, was_already_completed)."""
            for raw_url in xbrl_candidates:
                if not _is_valid_xbrl_url(raw_url):
                    continue
                filing_key = f"{sym}:{raw_url.split('/')[-1]}"
                if filing_key in seen_xbrl_keys:
                    return [], False
                seen_xbrl_keys.add(filing_key)
                if self.state.is_completed("xbrl_financials", filing_key):
                    return [], True

                url_variants = [raw_url]
                if "nsearchives.nseindia.in" in raw_url:
                    url_variants.append(raw_url.replace("nsearchives.nseindia.in", "nsearchives.nseindia.com"))

                async with sem:
                    for try_url in url_variants:
                        try:
                            xml_resp = await self.http.get(
                                try_url, headers=ARCHIVE_HEADERS, prime_nse=True, timeout=15.0
                            )
                            if xml_resp.status_code == 200 and b"<" in xml_resp.content[:200]:
                                parsed_rows = self.parse_indas_xbrl(
                                    xml_resp.content,
                                    default_symbol=sym,
                                    source_url=try_url,
                                    filing_date=filing_dt,
                                )
                                if parsed_rows:
                                    if fallback_nature:
                                        for prow in parsed_rows:
                                            if prow.get("NatureOfReport") in (None, "", "Unknown"):
                                                prow["NatureOfReport"] = fallback_nature
                                    self.state.record(
                                        "xbrl_financials",
                                        filing_key,
                                        "OK",
                                        len(parsed_rows),
                                        xml_resp.content,
                                        try_url,
                                    )
                                    return parsed_rows, False
                        except Exception:
                            continue
            return [], False

        async def _process_fin_item(
            item: dict,
            _period: str,
            _source_url: str,
        ) -> list[dict]:
            nonlocal already_completed_filings
            if not isinstance(item, dict):
                return []
            filing_dt = (
                item.get("filingDate")
                or item.get("re_create_dt")
                or item.get("broadcastDate")
                or item.get("broadcast_dttm")
                or item.get("broadcast_Date")
                or item.get("creation_Date")
                or item.get("revised_Date")
            )
            fallback_nature = str(item.get("consolidated") or "").strip() or None
            xbrl_candidates = [u for u in (item.get("xbrl"), item.get("ixbrl")) if _is_valid_xbrl_url(u)]
            if xbrl_candidates:
                parsed_rows, was_completed = await _download_and_parse_xbrl(
                    xbrl_candidates, filing_dt, fallback_nature=fallback_nature
                )
                if parsed_rows:
                    return parsed_rows
                if was_completed:
                    already_completed_filings += 1
                    return []

            # JSON Fallback when `xbrl` is `.../corporate/xbrl/-` or XML download unavailable
            fb_row = self._extract_json_financial_row(
                item, sym, _period, filing_date=filing_dt, source_url=_source_url
            )
            return [fb_row] if fb_row is not None else []

        # 1a. Fetch historical NSE Ind-AS XBRL statements via legacy `corporates-financial-results`.
        for period in ("Quarterly", "Annual"):
            disc_url = (
                f"https://www.nseindia.com/api/corporates-financial-results"
                f"?index=equities&symbol={sym}&period={period}"
            )
            try:
                resp = await self.http.get(disc_url, headers=NSE_API_HEADERS, prime_nse=True)
                if (
                    resp.status_code != 200
                    or _is_html_response(resp.text)
                    or not resp.text.strip().startswith("[")
                ):
                    continue
                filings = resp.json()
                if isinstance(filings, list):
                    any_200_ok = True
                else:
                    continue
            except Exception as exc:
                logger.debug("[XBRL Financials %s %s] %s", sym, period, exc)
                continue

            batches = await asyncio.gather(
                *[_process_fin_item(it, period, "https://www.nseindia.com/api/corporates-financial-results") for it in filings]
            )
            for b in batches:
                rows.extend(b)

        # 1b. Fetch 2025+ NSE Integrated Filing financial statements (`integrated-filing-results`).
        if_url = f"https://www.nseindia.com/api/integrated-filing-results?index=equities&symbol={sym}"
        try:
            if_resp = await self.http.get(if_url, headers=NSE_API_HEADERS, prime_nse=True)
            if (
                if_resp.status_code == 200
                and not _is_html_response(if_resp.text)
                and if_resp.text.strip().startswith(("{", "["))
            ):
                if_payload = if_resp.json()
                if_filings = if_payload.get("data", []) if isinstance(if_payload, dict) else if_payload
                if isinstance(if_filings, list):
                    any_200_ok = True
                    fin_only = [
                        it
                        for it in if_filings
                        if isinstance(it, dict)
                        and (
                            "financial" in str(it.get("type") or "").lower()
                            or (
                                not it.get("type")
                                and "GOVERNANCE" not in str(it.get("xbrl") or "").upper()
                            )
                        )
                    ]
                    if fin_only:
                        if_batches = await asyncio.gather(
                            *[
                                _process_fin_item(
                                    it,
                                    "Annual" if str(it.get("audited") or "").strip().lower() == "audited" else "Quarterly",
                                    "https://www.nseindia.com/api/integrated-filing-results",
                                )
                                for it in fin_only
                            ]
                        )
                        for b in if_batches:
                            rows.extend(b)
        except Exception as exc:
            logger.debug("[XBRL Integrated Financials %s] %s", sym, exc)

        # 2. Fall back to sparse BSE financials ONLY when NSE yielded nothing and
        #    no NSE filing was already completed. A BSE-first baseline would let
        #    P&L-only rows overwrite rich Ind-AS Balance Sheet / Cash Flow columns.
        bse_rows = 0
        if not rows and already_completed_filings == 0:
            sc = self._resolve_bse_scrip_for_symbol(sym)
            if sc:
                try:
                    bse_rows = await self.sync_symbol_financials_bse(sc, sym)
                except Exception as exc:
                    logger.debug("[BSE Fallback Financials %s] %s", sym, exc)

        if rows:
            # Prefer richer XBRL-parsed rows over sparse JSON fallback rows when deduplicating.
            df_rows = pd.DataFrame(rows)
            df_rows["_xbrl_rank"] = df_rows["SourceURL"].astype(str).str.lower().str.endswith((".xml", ".html")).astype(int)
            df_rows = df_rows.sort_values(
                ["Symbol", "PeriodEnd", "PeriodType", "_xbrl_rank", "FilingDate"],
                na_position="first",
            ).drop(columns=["_xbrl_rank"])
            target = self.cfg.root_dir / "fundamentals" / "xbrl_financials.parquet"
            upsert_parquet_partition(
                df_rows,
                target,
                dedup_cols=["Symbol", "NatureOfReport", "PeriodType", "PeriodEnd"],
                sort_cols=["Symbol", "PeriodEnd", "PeriodType", "FilingDate"],
            )
            self.state.record("xbrl_financials_symbol", sym, "OK", len(rows) + bse_rows)
        elif already_completed_filings > 0 or bse_rows > 0:
            self.state.record("xbrl_financials_symbol", sym, "OK", already_completed_filings + bse_rows)
        elif any_200_ok:
            self.state.record("xbrl_financials_symbol", sym, "HOLIDAY")

    @staticmethod
    def _extract_json_financial_row(
        item: dict,
        default_symbol: str,
        default_period: str,
        filing_date: str | None = None,
        source_url: str = "https://www.nseindia.com/api/corporates-financial-results",
    ) -> dict | None:
        to_dt = item.get("toDate") or item.get("periodEnd") or item.get("qe_Date")
        from_dt = item.get("fromDate") or item.get("periodStart")
        if not to_dt:
            return None

        def _num(val) -> float | None:
            if val is None or str(val).strip() in ("", "-", "NA", "null"):
                return None
            try:
                f = float(str(val).replace(",", "").strip())
                return f if math.isfinite(f) else None
            except ValueError:
                return None

        inc_lakhs = _num(item.get("income") or item.get("re_net_sale") or item.get("totalIncome"))
        pat_lakhs = _num(item.get("netProfit") or item.get("re_net_profit") or item.get("proLossAftTax"))
        pbt_lakhs = _num(item.get("re_pro_loss_bef_tax") or item.get("profitBeforeTax"))
        eps = _num(item.get("eps") or item.get("re_basic_eps_for_cont_dic_opr"))
        if inc_lakhs is None and pat_lakhs is None:
            return None

        def _iso_dt(val: str | None) -> str | None:
            if not val:
                return None
            s = str(val).strip()
            try:
                return pd.to_datetime(s, format="mixed", dayfirst=True).strftime("%Y-%m-%d")
            except Exception:
                return s

        f_dt = (
            filing_date
            or item.get("broadcast_Date")
            or item.get("creation_Date")
            or item.get("filingDate")
        )
        nature = item.get("consolidated") or "Standalone"
        return {
            "Symbol": item.get("symbol") or default_symbol,
            "NatureOfReport": str(nature).strip(),
            "PeriodType": default_period,
            "PeriodStart": _iso_dt(from_dt),
            "PeriodEnd": _iso_dt(to_dt) or str(to_dt).strip(),
            "FilingDate": str(f_dt).strip() if f_dt else None,
            "Source": "NSE_JSON",
            "SourceURL": source_url,
            "Sales_Cr": round(inc_lakhs / 100.0, 4) if inc_lakhs is not None else None,
            "PBT_Cr": round(pbt_lakhs / 100.0, 4) if pbt_lakhs is not None else None,
            "NetProfit_Cr": round(pat_lakhs / 100.0, 4) if pat_lakhs is not None else None,
            "BasicEPS_Rs": eps,
            "EPS_Rs": eps,
        }

    @staticmethod
    def _classify_duration_days(start_str: str | None, end_str: str | None) -> str:
        if not start_str or not end_str:
            return "Instant"
        try:
            days = (date.fromisoformat(end_str) - date.fromisoformat(start_str)).days
            if 70 <= days <= 105:
                return "Quarterly"
            if 165 <= days <= 200:
                return "HalfYearly"
            if 255 <= days <= 290:
                return "NineMonths"
            if 345 <= days <= 380:
                return "Annual"
            return f"Duration_{days}d"
        except ValueError:
            return "Unknown"

    @classmethod
    def parse_indas_xbrl(
        cls,
        xml_bytes: bytes,
        default_symbol: str,
        source_url: str,
        filing_date: str | None = None,
    ) -> list[dict]:
        if not xml_bytes or not xml_bytes.strip():
            return []
        parser = etree.XMLParser(recover=True, huge_tree=True)
        root = etree.fromstring(xml_bytes, parser=parser)
        if root is None:
            return []

        board_mtg = root.xpath("//*[local-name()='DateOfBoardMeetingWhenFinancialResultsWereApproved']/text()")
        f_dt = str(filing_date).strip() if filing_date else (board_mtg[0].strip() if board_mtg else None)

        contexts: dict[str, dict] = {}
        for ctx in root.xpath("//*[local-name()='context']"):
            cid = ctx.get("id")
            if not cid or ctx.xpath(".//*[local-name()='explicitMember']"):
                continue
            start = ctx.xpath(".//*[local-name()='startDate']/text()")
            end = ctx.xpath(".//*[local-name()='endDate']/text()")
            inst = ctx.xpath(".//*[local-name()='instant']/text()")
            s_str = start[0].strip() if start else None
            e_str = (end[0] if end else (inst[0] if inst else "")).strip()
            contexts[cid] = {
                "start": s_str,
                "end": e_str,
                "period_type": cls._classify_duration_days(s_str, e_str),
            }

        nature_vals = root.xpath("//*[local-name()='NatureOfReportStandaloneConsolidated']/text()")
        nature = nature_vals[0].strip() if nature_vals else "Unknown"

        duration_records: dict[tuple[str, str], dict] = {}
        instant_bs_by_end: dict[str, dict] = {}

        for tag, col_name in XBRL_FIN_TAGS.items():
            xpath = (
                f"//*[local-name()='{tag}'] | "
                f"//*[local-name()='nonFraction'][contains(@name, ':{tag}')]"
            )
            for elem in root.xpath(xpath):
                cref = elem.get("contextRef")
                val_txt = "".join(elem.itertext()).strip()
                if cref not in contexts or not val_txt:
                    continue
                try:
                    val = float(val_txt.replace(",", ""))
                    if elem.get("sign") == "-":
                        val = -val
                    scale_attr = elem.get("scale")
                    if scale_attr is not None and str(scale_attr).strip():
                        val *= 10 ** int(str(scale_attr).strip())
                    if not math.isfinite(val):
                        continue
                except (ValueError, OverflowError):
                    continue
                scaled = val if tag in UNSCALED_TAGS else round(val / 1e7, 4)
                cinfo = contexts[cref]
                end_dt = cinfo["end"]
                start_dt = cinfo["start"]

                is_fallback = tag in XBRL_FALLBACK_TAGS
                if start_dt is None:
                    bs_bucket = instant_bs_by_end.setdefault(end_dt, {})
                    if not is_fallback or col_name not in bs_bucket:
                        bs_bucket[col_name] = scaled
                else:
                    rec = duration_records.setdefault(
                        (start_dt, end_dt),
                        {
                            "Symbol": default_symbol,
                            "NatureOfReport": nature,
                            "PeriodType": cinfo["period_type"],
                            "PeriodStart": start_dt,
                            "PeriodEnd": end_dt,
                            "FilingDate": f_dt,
                            "Source": "NSE_XBRL",
                            "SourceURL": source_url,
                        },
                    )
                    if not is_fallback or col_name not in rec:
                        rec[col_name] = scaled

        out_list: list[dict] = []
        for (_, end_dt), rec in duration_records.items():
            if end_dt in instant_bs_by_end:
                rec.update(instant_bs_by_end[end_dt])
            if "Sales_Cr" not in rec and "InterestEarned_Cr" in rec:
                rec["Sales_Cr"] = rec["InterestEarned_Cr"]
            if "BasicEPS_Rs" in rec and "EPS_Rs" not in rec:
                rec["EPS_Rs"] = rec["BasicEPS_Rs"]
            if (
                "Reserves_Cr" not in rec
                and "EquityAttributableToOwners_Cr" in rec
                and "EquityCapital_Cr" in rec
            ):
                rec["Reserves_Cr"] = round(
                    rec["EquityAttributableToOwners_Cr"] - rec["EquityCapital_Cr"], 4
                )
            if "CashAndEquivalents_Cr" in rec or "OtherBankBalances_Cr" in rec:
                cash_total = round(
                    rec.get("CashAndEquivalents_Cr", 0.0) + rec.get("OtherBankBalances_Cr", 0.0), 4
                )
                rec["TotalCashAndBank_Cr"] = cash_total
                rec["Cash_Cr"] = cash_total
            if "LongTermBorrowings_Cr" in rec or "ShortTermBorrowings_Cr" in rec:
                borr_total = round(
                    rec.get("LongTermBorrowings_Cr", 0.0) + rec.get("ShortTermBorrowings_Cr", 0.0), 4
                )
                rec["TotalBorrowings_Cr"] = borr_total
                rec["Borrowings_Cr"] = borr_total
            elif "Borrowings_Cr" in rec:
                rec["TotalBorrowings_Cr"] = rec["Borrowings_Cr"]
            if "OperatingCashFlow_Cr" in rec:
                rec["CFO_Cr"] = rec["OperatingCashFlow_Cr"]
            if "InvestingCashFlow_Cr" in rec:
                rec["CFI_Cr"] = rec["InvestingCashFlow_Cr"]
            if "FinancingCashFlow_Cr" in rec:
                rec["CFF_Cr"] = rec["FinancingCashFlow_Cr"]
            if "NetCashFlow_Cr" not in rec and any(k in rec for k in ("CFO_Cr", "CFI_Cr", "CFF_Cr")):
                rec["NetCashFlow_Cr"] = round(
                    rec.get("CFO_Cr", 0.0) + rec.get("CFI_Cr", 0.0) + rec.get("CFF_Cr", 0.0), 4
                )
            if "CFO_Cr" in rec and "Capex_Cr" in rec:
                rec["FCF_Cr"] = round(rec["CFO_Cr"] - abs(rec["Capex_Cr"]), 4)
            out_list.append(rec)

        return out_list

    @staticmethod
    def _parse_screener_period_header(hdr: str, is_annual: bool) -> tuple[str | None, str | None, str | None]:
        """Parse Screener.in column headers like 'Mar 2026' or 'Sep 2026' into (PeriodType, PeriodStart, PeriodEnd)."""
        h = str(hdr or "").strip()
        if not h or h.upper() == "TTM":
            return None, None, None
        try:
            dt = pd.to_datetime("01 " + h, format="%d %b %Y", errors="coerce")
            if pd.isna(dt):
                return None, None, None
            end_dt = (dt + pd.offsets.MonthEnd(1)).date()
            if is_annual:
                start_dt = (end_dt.replace(year=end_dt.year - 1) + pd.Timedelta(days=1))
                return "Annual", start_dt.isoformat(), end_dt.isoformat()
            start_dt = (dt - pd.DateOffset(months=2)).date().replace(day=1)
            return "Quarterly", start_dt.isoformat(), end_dt.isoformat()
        except Exception:
            return None, None, None

    @classmethod
    def parse_screener_financials_html(
        cls,
        html_text: str,
        symbol: str,
        nature_of_report: str = "Consolidated",
        source_url: str = "",
    ) -> list[dict]:
        """
        Parse Screener.in HTML tables (#quarters, #profit-loss, #balance-sheet, #cash-flow)
        into normalized rows matching `fundamentals/xbrl_financials.parquet` schema.
        """
        if not html_text or not html_text.strip():
            return []
        doc = etree.HTML(html_text)
        if doc is None:
            return []
        sym = symbol.strip().upper()

        def _clean_label(raw: str) -> str:
            first_line = str(raw or "").replace("\xa0", " ").splitlines()[0].strip()
            return first_line.rstrip("+").strip().lower()

        def _extract_section(sec_id: str) -> tuple[list[str], dict[str, list[float]]]:
            sec = doc.xpath(f"//section[@id='{sec_id}']")
            if not sec:
                return [], {}
            headers = ["".join(th.itertext()).strip() for th in sec[0].xpath(".//thead//th")]
            if len(headers) < 2:
                return [], {}
            col_headers = headers[1:]
            rows_map: dict[str, list[float]] = {}
            for tr in sec[0].xpath(".//tbody/tr"):
                tds = ["".join(td.itertext()).strip() for td in tr.xpath("./td")]
                if len(tds) < 2:
                    continue
                lbl = _clean_label(tds[0])
                if not lbl or lbl in ("raw pdf", "pdf"):
                    continue
                vals = [_safe_float(v.replace("%", "")) for v in tds[1 : len(col_headers) + 1]]
                rows_map[lbl] = vals
            return col_headers, rows_map

        pl_row_map = {
            "sales": "Sales_Cr",
            "revenue": "Sales_Cr",
            "expenses": "Expenses_Cr",
            "operating profit": "OperatingProfit_Cr",
            "financing profit": "OperatingProfit_Cr",
            "other income": "OtherIncome_Cr",
            "interest": "Interest_Cr",
            "depreciation": "Depreciation_Cr",
            "profit before tax": "PBT_Cr",
            "net profit": "NetProfit_Cr",
            "eps in rs": "BasicEPS_Rs",
        }
        bs_row_map = {
            "equity capital": "EquityCapital_Cr",
            "reserves": "Reserves_Cr",
            "borrowings": "Borrowings_Cr",
            "other liabilities": "OtherLiabilities_Cr",
            "total liabilities": "TotalLiabilitiesAndEquity_Cr",
            "fixed assets": "FixedAssets_Cr",
            "cwip": "CWIP_Cr",
            "investments": "NonCurrentInvestments_Cr",
            "other assets": "OtherAssets_Cr",
            "total assets": "TotalAssets_Cr",
            "deposits": "Deposits_Cr",
        }
        cf_row_map = {
            "cash from operating activity": "CFO_Cr",
            "cash from investing activity": "CFI_Cr",
            "cash from financing activity": "CFF_Cr",
            "net cash flow": "NetCashFlow_Cr",
            "free cash flow": "FCF_Cr",
        }

        annual_by_end: dict[str, dict] = {}
        quarterly_by_end: dict[str, dict] = {}

        def _ensure_rec(bucket: dict[str, dict], ptype: str, pstart: str | None, pend: str) -> dict:
            return bucket.setdefault(
                pend,
                {
                    "Symbol": sym,
                    "NatureOfReport": nature_of_report,
                    "PeriodType": ptype,
                    "PeriodStart": pstart,
                    "PeriodEnd": pend,
                    "FilingDate": pend,
                    "Source": "SCREENER_HTML",
                    "SourceURL": source_url,
                },
            )

        # 1. Quarterly P&L
        q_hdrs, q_rows = _extract_section("quarters")
        for idx, h in enumerate(q_hdrs):
            ptype, pstart, pend = cls._parse_screener_period_header(h, is_annual=False)
            if not ptype or not pend:
                continue
            rec = _ensure_rec(quarterly_by_end, ptype, pstart, pend)
            for lbl, col in pl_row_map.items():
                vals = q_rows.get(lbl)
                if vals and idx < len(vals) and math.isfinite(vals[idx]):
                    rec[col] = vals[idx]
            if "BasicEPS_Rs" in rec:
                rec["EPS_Rs"] = rec["BasicEPS_Rs"]

        # 2. Annual P&L
        pl_hdrs, pl_rows = _extract_section("profit-loss")
        for idx, h in enumerate(pl_hdrs):
            ptype, pstart, pend = cls._parse_screener_period_header(h, is_annual=True)
            if not ptype or not pend:
                continue
            rec = _ensure_rec(annual_by_end, ptype, pstart, pend)
            for lbl, col in pl_row_map.items():
                vals = pl_rows.get(lbl)
                if vals and idx < len(vals) and math.isfinite(vals[idx]):
                    rec[col] = vals[idx]
            if "BasicEPS_Rs" in rec:
                rec["EPS_Rs"] = rec["BasicEPS_Rs"]

        # 3. Balance Sheet (merge into matching Annual period, else matching Quarterly period)
        bs_hdrs, bs_rows = _extract_section("balance-sheet")
        for idx, h in enumerate(bs_hdrs):
            _, pstart_a, pend = cls._parse_screener_period_header(h, is_annual=True)
            if not pend:
                continue
            if pend in annual_by_end:
                rec = annual_by_end[pend]
            elif pend in quarterly_by_end:
                rec = quarterly_by_end[pend]
            else:
                rec = _ensure_rec(annual_by_end, "Annual", pstart_a, pend)
            for lbl, col in bs_row_map.items():
                vals = bs_rows.get(lbl)
                if vals and idx < len(vals) and math.isfinite(vals[idx]):
                    rec[col] = vals[idx]
            if "Borrowings_Cr" in rec:
                rec["TotalBorrowings_Cr"] = rec["Borrowings_Cr"]

        # 4. Cash Flow (merge into Annual periods)
        cf_hdrs, cf_rows = _extract_section("cash-flow")
        for idx, h in enumerate(cf_hdrs):
            ptype, pstart, pend = cls._parse_screener_period_header(h, is_annual=True)
            if not ptype or not pend:
                continue
            rec = _ensure_rec(annual_by_end, ptype, pstart, pend)
            for lbl, col in cf_row_map.items():
                vals = cf_rows.get(lbl)
                if vals and idx < len(vals) and math.isfinite(vals[idx]):
                    rec[col] = vals[idx]
            if "CFO_Cr" in rec:
                rec["OperatingCashFlow_Cr"] = rec["CFO_Cr"]
            if "CFI_Cr" in rec:
                rec["InvestingCashFlow_Cr"] = rec["CFI_Cr"]
            if "CFF_Cr" in rec:
                rec["FinancingCashFlow_Cr"] = rec["CFF_Cr"]
            if "CFO_Cr" in rec and "FCF_Cr" in rec and "Capex_Cr" not in rec:
                rec["Capex_Cr"] = round(rec["CFO_Cr"] - rec["FCF_Cr"], 4)

        out: list[dict] = []
        for bucket in (annual_by_end, quarterly_by_end):
            for rec in bucket.values():
                has_data = any(
                    k in rec
                    for k in ("Sales_Cr", "NetProfit_Cr", "TotalAssets_Cr", "Reserves_Cr", "CFO_Cr")
                )
                if has_data:
                    out.append(rec)
        return out

    async def sync_symbol_financials_comprehensive(
        self,
        symbol: str,
        scrip_code: str | None = None,
    ) -> dict:
        """
        Comprehensive financial sync combining:
        (a) NSE Integrated Filing + legacy XBRL (P&L + BS + CF),
        (b) BSE GetReportNewFor_Result/w (when scrip_code provided), and
        (c) Screener.in consolidated/standalone HTML P&L + BS + CF fallback
            whenever XBRL has < 4 annual Balance Sheet or Cash Flow periods.
        """
        sym = symbol.strip().upper()
        target = self.cfg.root_dir / "fundamentals" / "xbrl_financials.parquet"
        sources_used: list[str] = []

        # (a) NSE Integrated Filing + legacy XBRL
        try:
            await self.sync_symbol_financials_nse(sym)
            sources_used.append("NSE_XBRL")
        except Exception as exc:
            logger.debug("[Comprehensive Financials NSE %s] %s", sym, exc)

        # (b) BSE GetReportNewFor_Result/w when scrip_code provided
        bse_rows = 0
        if scrip_code:
            try:
                bse_rows = await self.sync_symbol_financials_bse(str(scrip_code), sym)
                if bse_rows > 0:
                    sources_used.append("BSE_API")
            except Exception as exc:
                logger.debug("[Comprehensive Financials BSE %s] %s", sym, exc)

        def _count_annual_bs_cf(df_all: pd.DataFrame) -> tuple[int, int]:
            if df_all.empty or "Symbol" not in df_all.columns:
                return 0, 0
            sub = df_all[
                (df_all["Symbol"].astype(str).str.strip().str.upper() == sym)
                & (df_all["PeriodType"].astype(str) == "Annual")
            ]
            if sub.empty:
                return 0, 0
            bs_cols = [c for c in ("Reserves_Cr", "TotalAssets_Cr") if c in sub.columns]
            cf_cols = [c for c in ("CFO_Cr", "OperatingCashFlow_Cr") if c in sub.columns]
            bs_mask = sub[bs_cols].notna().any(axis=1) if bs_cols else pd.Series(False, index=sub.index)
            cf_mask = sub[cf_cols].notna().any(axis=1) if cf_cols else pd.Series(False, index=sub.index)
            return int(sub.loc[bs_mask, "PeriodEnd"].nunique()), int(sub.loc[cf_mask, "PeriodEnd"].nunique())

        existing_df = read_table_safe(target) if target.exists() else pd.DataFrame()
        ann_bs, ann_cf = _count_annual_bs_cf(existing_df)

        # (c) Screener.in consolidated -> standalone fallback if < 4 annual BS or CF periods
        screener_rows: list[dict] = []
        if ann_bs < 4 or ann_cf < 4:
            for nature, url in (
                ("Consolidated", f"https://www.screener.in/company/{sym}/consolidated/"),
                ("Standalone", f"https://www.screener.in/company/{sym}/"),
            ):
                try:
                    resp = await self.http.get(url, headers=SCREENER_HEADERS, timeout=20.0)
                    if resp.status_code == 200 and resp.text:
                        parsed = self.parse_screener_financials_html(
                            resp.text, symbol=sym, nature_of_report=nature, source_url=url
                        )
                        if parsed:
                            screener_rows = parsed
                            sources_used.append(f"SCREENER_HTML:{nature}")
                            break
                except Exception as exc:
                    logger.debug("[Comprehensive Financials Screener %s %s] %s", sym, nature, exc)

        if screener_rows:
            scr_df = pd.DataFrame(screener_rows)
            key_cols = ["Symbol", "NatureOfReport", "PeriodType", "PeriodEnd"]
            if not existing_df.empty and all(c in existing_df.columns for c in key_cols):
                # Merge without clobbering existing non-null XBRL columns:
                # combine_first gives priority to existing_df values while filling NaN gaps from scr_df.
                all_cols = list(dict.fromkeys(list(existing_df.columns) + list(scr_df.columns)))
                ex_idx = existing_df.reindex(columns=all_cols).set_index(key_cols)
                ex_idx = ex_idx[~ex_idx.index.duplicated(keep="last")]
                sc_idx = scr_df.reindex(columns=all_cols).set_index(key_cols)
                sc_idx = sc_idx[~sc_idx.index.duplicated(keep="last")]
                merged = ex_idx.combine_first(sc_idx).reset_index()
            else:
                merged = scr_df
            # Guarantee zero +/-Inf corruption across numeric columns
            num_cols = merged.select_dtypes(include=["number"]).columns
            if len(num_cols) > 0:
                merged[num_cols] = merged[num_cols].replace([float("inf"), float("-inf")], float("nan"))
            upsert_parquet_partition(
                merged,
                target,
                dedup_cols=key_cols,
                sort_cols=["Symbol", "PeriodEnd", "PeriodType", "FilingDate"],
            )
            self.state.record("xbrl_financials_symbol", sym, "OK", len(merged))

        final_df = read_table_safe(target) if target.exists() else pd.DataFrame()
        final_bs, final_cf = _count_annual_bs_cf(final_df)
        sym_rows = (
            int((final_df["Symbol"].astype(str).str.strip().str.upper() == sym).sum())
            if not final_df.empty and "Symbol" in final_df.columns
            else 0
        )
        return {
            "symbol": sym,
            "total_rows": sym_rows,
            "annual_bs_periods": final_bs,
            "annual_cf_periods": final_cf,
            "bse_rows": bse_rows,
            "screener_rows": len(screener_rows),
            "sources": sources_used,
        }

    async def sync_symbol_shareholding_nse(self, symbol: str, force: bool = False) -> None:
        sym = symbol.strip().upper()
        url = f"https://www.nseindia.com/api/corporate-share-holdings-master?index=equities&symbol={sym}"
        try:
            resp = await self.http.get(url, headers=NSE_API_HEADERS, prime_nse=True)
            if resp.status_code != 200 or not resp.text.strip().startswith("["):
                return
            items = resp.json()
            if not isinstance(items, list):
                return
        except Exception as exc:
            logger.debug("[NSE Shareholding %s] %s", sym, exc)
            return

        nse_p = self.cfg.root_dir / "shareholding" / "nse_shareholding_summary.parquet"
        existing_qtrs = set()
        if nse_p.exists():
            try:
                ex_df = read_table_safe(nse_p)
                if not ex_df.empty and "Symbol" in ex_df.columns and "QuarterEnd" in ex_df.columns:
                    existing_qtrs = set(ex_df.loc[ex_df["Symbol"] == sym, "QuarterEnd"].astype(str))
            except Exception:
                pass

        summary_rows = []
        named_rows = []
        sem = asyncio.Semaphore(6)
        xbrl_fetched = 0

        async def _process_shp_item(item: dict) -> tuple[dict | None, list[dict]]:
            nonlocal xbrl_fetched
            if not isinstance(item, dict):
                return None, []
            xbrl_url = item.get("xbrl")
            qtr_date = str(item.get("date") or "").strip()
            if not qtr_date:
                return None, []
            base_row = {
                "Symbol": sym,
                "QuarterEnd": qtr_date,
                "PromoterPct": _safe_float(item.get("pr_and_prgrp")),
                "PublicPct": _safe_float(item.get("public_val")),
                "PromoterPledgedShares": float("nan"),
                "PromoterPledgedPct": float("nan"),
                "MutualFundsPct": float("nan"),
                "FPI_Pct": float("nan"),
                "InsurancePct": float("nan"),
                "RetailPct": float("nan"),
                "SourceURL": str(xbrl_url or url),
            }
            local_nh: list[dict] = []
            if _is_valid_xbrl_url(xbrl_url):
                key = f"{sym}:{qtr_date}"
                if force or not self.state.is_completed("nse_shareholding_xbrl", key):
                    if xbrl_fetched < 12:
                        xbrl_fetched += 1
                        async with sem:
                            try:
                                x_resp = await self.http.get(xbrl_url, headers=ARCHIVE_HEADERS, prime_nse=True, timeout=15.0)
                                if x_resp.status_code == 200 and b"<" in x_resp.content[:200]:
                                    parsed = self.parse_full_shp_xbrl(x_resp.content)
                                    for k, v in parsed["summary"].items():
                                        if v is not None:
                                            base_row[k] = float(v)
                                    for nh in parsed["named_holders"]:
                                        local_nh.append({"Symbol": sym, "QuarterEnd": qtr_date, **nh})
                                    self.state.record("nse_shareholding_xbrl", key, "OK", 1, x_resp.content, xbrl_url)
                            except Exception:
                                pass
                elif qtr_date in existing_qtrs:
                    return None, []
            return base_row, local_nh

        shp_results = await asyncio.gather(*[_process_shp_item(it) for it in items])
        for row_item, nh_list in shp_results:
            if row_item is not None:
                summary_rows.append(row_item)
            named_rows.extend(nh_list)

        if summary_rows:
            upsert_parquet_partition(
                pd.DataFrame(summary_rows),
                self.cfg.root_dir / "shareholding" / "nse_shareholding_summary.parquet",
                dedup_cols=["Symbol", "QuarterEnd"],
                sort_cols=["Symbol", "QuarterEnd"],
            )
            self.state.record("nse_shareholding_symbol", sym, "OK", len(summary_rows))
        else:
            self.state.record("nse_shareholding_symbol", sym, "HOLIDAY")

        if named_rows:
            upsert_parquet_partition(
                pd.DataFrame(named_rows),
                self.cfg.root_dir / "shareholding" / "named_shareholders.parquet",
                dedup_cols=["Symbol", "QuarterEnd", "CategoryMember", "HolderName"],
                sort_cols=["Symbol", "QuarterEnd", "PctOfTotal"],
            )

    async def sync_bse_shareholding(
        self,
        scrip_code: str | int,
        symbol: str | None = None,
        max_xbrl_quarters: int | None = 4,
    ) -> None:
        # Also sync NSE shareholding if a symbol was provided and not already synced
        if symbol and not self.state.is_completed("nse_shareholding_symbol", symbol.strip().upper()):
            await self.sync_symbol_shareholding_nse(symbol)

        scrip_str = str(scrip_code).strip().removesuffix(".0")

        url = (
            f"https://api.bseindia.com/BseIndiaAPI/api/Corp_Shareholding_ng/w"
            f"?scripcode={scrip_str}&flag=0&indtype="
        )
        try:
            resp = await self.http.get(url, headers=BSE_API_HEADERS, prime_bse=True)
            if _is_html_response(resp.text):
                logger.debug("[BSE Shareholding %s] Skipping HTML/XHTML error response", scrip_code)
                return
            if resp.status_code != 200 or not resp.text.strip().startswith("{"):
                return
            payload = resp.json()
            if not isinstance(payload, dict):
                return
            table = payload.get("Table", [])
            if not isinstance(table, list):
                return
        except Exception as exc:
            logger.debug("[BSE Shareholding %s] %s", scrip_code, exc)
            return

        if not table:
            self.state.record("bse_shareholding", scrip_str, "HOLIDAY", source_url=url)
            return

        bse_hist_p = self.cfg.root_dir / "shareholding" / "bse_shareholding_history.parquet"
        existing_qtrs = set()
        if bse_hist_p.exists():
            try:
                ex_df = read_table_safe(bse_hist_p)
                if not ex_df.empty and "ScripCode" in ex_df.columns and "QuarterId" in ex_df.columns:
                    sc_mask = ex_df["ScripCode"].astype(str) == scrip_str
                    existing_qtrs = set(ex_df.loc[sc_mask, "QuarterId"].astype(str))
            except Exception:
                pass

        pending_items = []
        for item in table:
            qtr_id = str(item.get("qtrid", item.get("nqtrid", "")))
            qtr_name = item.get("QtrName") or item.get("sQtrName")
            sym = symbol or item.get("scripname") or item.get("Company_NAme") or scrip_str
            xbrl_rel = item.get("XBRLAttachment")
            row_data = {
                "ScripCode": scrip_str,
                "Symbol": sym,
                "QuarterId": qtr_id,
                "QuarterEnd": qtr_name,
                "PromoterPct": _safe_float(item.get("ese_p")),
                "PublicPct": _safe_float(item.get("ese_np")),
                "TotalShares": _safe_float(item.get(" tot_no_shs", item.get("tot_no_shs"))),
                "PromoterPledgedShares": float("nan"),
                "PromoterPledgedPct": float("nan"),
                "MutualFundsPct": float("nan"),
                "FPI_Pct": float("nan"),
                "InsurancePct": float("nan"),
                "RetailPct": float("nan"),
            }
            pending_items.append((row_data, xbrl_rel, qtr_id, qtr_name, sym))

        sem = asyncio.Semaphore(4)
        xbrl_fetches = 0

        async def _fetch_xbrl_entry(entry):
            nonlocal xbrl_fetches
            row_data, xbrl_rel, qtr_id, qtr_name, sym = entry
            local_named = []
            if not xbrl_rel or not str(xbrl_rel).startswith("/XBRLFILES/"):
                return row_data, local_named

            xbrl_key = f"{scrip_str}:{qtr_id}"
            if self.state.is_completed("bse_shareholding_xbrl", xbrl_key) and qtr_id in existing_qtrs:
                return None, local_named

            if max_xbrl_quarters is not None and xbrl_fetches >= max_xbrl_quarters:
                return row_data, local_named

            xbrl_fetches += 1
            xbrl_url = f"https://www.bseindia.com{xbrl_rel}"
            async with sem:
                try:
                    x_resp = await self.http.get(xbrl_url, headers=ARCHIVE_HEADERS, prime_bse=True)
                    if x_resp.status_code == 200 and b"<" in x_resp.content[:200]:
                        parsed = self.parse_full_shp_xbrl(x_resp.content)
                        for k, v in parsed["summary"].items():
                            if v is not None:
                                row_data[k] = v
                        for nh in parsed["named_holders"]:
                            local_named.append({
                                "Symbol": sym,
                                "ScripCode": scrip_str,
                                "QuarterEnd": qtr_name,
                                **nh,
                            })
                        self.state.record("bse_shareholding_xbrl", xbrl_key, "OK", 1, x_resp.content, xbrl_url)
                except Exception:
                    pass
            return row_data, local_named

        results = await asyncio.gather(*[_fetch_xbrl_entry(e) for e in pending_items])
        rows = [r[0] for r in results if r[0] is not None]
        named_rows = [nh for r in results for nh in r[1]]

        if rows:
            upsert_parquet_partition(
                pd.DataFrame(rows),
                self.cfg.root_dir / "shareholding" / "bse_shareholding_history.parquet",
                dedup_cols=["ScripCode", "QuarterId"],
                sort_cols=["ScripCode", "QuarterId"],
            )
            self.state.record("bse_shareholding", scrip_str, "OK", len(rows))
        if named_rows:
            upsert_parquet_partition(
                pd.DataFrame(named_rows),
                self.cfg.root_dir / "shareholding" / "named_shareholders.parquet",
                dedup_cols=["Symbol", "QuarterEnd", "CategoryMember", "HolderName"],
                sort_cols=["Symbol", "QuarterEnd", "PctOfTotal"],
            )

    @staticmethod
    def parse_full_shp_xbrl(raw_bytes: bytes) -> dict:
        if not raw_bytes or not raw_bytes.strip():
            return {"summary": {}, "named_holders": []}
        parser = etree.XMLParser(recover=True, huge_tree=True)
        root = etree.fromstring(raw_bytes, parser=parser)
        if root is None:
            return {"summary": {}, "named_holders": []}

        ctx_to_member: dict[str, tuple[str, bool]] = {}
        for ctx in root.xpath("//*[local-name()='context']"):
            cid = ctx.get("id")
            members = ctx.xpath(".//*[local-name()='explicitMember']/text()")
            typed = [t.strip() for t in ctx.xpath(".//*[local-name()='typedMember']//text()") if t.strip()]
            if cid and members:
                m_clean = members[-1].split(":")[-1].strip()
                if typed:
                    ctx_to_member[cid] = (f"{m_clean}:{typed[0].strip()}", True)
                else:
                    ctx_to_member[cid] = (m_clean, False)
            elif cid and typed:
                typed_elems = ctx.xpath(".//*[local-name()='typedMember']")
                dim = typed_elems[0].get("dimension", "").split(":")[-1].strip() if typed_elems else "TypedHolder"
                ctx_to_member[cid] = (f"{dim}:{typed[0].strip()}", True)

        # Ordered by priority: primary tags first, fallback/newer taxonomy tags next.
        tags = [
            ("NumberOfShares", "Shares", False),
            ("ShareholdingAsAPercentageOfTotalNumberOfShares", "PctOfTotal", False),
            ("PercentageOfTotalNumberOfShares", "PctOfTotal", True),
            ("NumberOfSharesPledgedOrOtherwiseEncumbered", "PledgedShares", False),
            ("NumberOfSharesEncumbered", "PledgedShares", False),
            ("NumberOfSharesEncumberedUnderPledged", "PledgedShares", True),
            ("SharesPledgedOrOtherwiseEncumbered", "PledgedShares", True),
            ("SharesPledgedOrOtherwiseEncumberedAsAPercentageOfTotalNumberOfShares", "PledgedPct", False),
            ("PercentageOfSharesPledgedOrOtherwiseEncumbered", "PledgedPct", False),
            ("EncumberedSharesHeldAsPercentageOfTotalNumberOfShares", "PledgedPct", False),
            ("EncumberedShareUnderPledgedAsPercentageOfTotalNumberOfShares", "PledgedPct", True),
            ("NameOfTheShareHolders", "HolderName", False),
            ("NameOfTheShareholder", "HolderName", False),
            ("PermanentAccountNumberOfShareholder", "PAN", False),
        ]

        by_member: dict[str, dict] = {}
        for tag, key, is_fallback in tags:
            xpath = (
                f"//*[local-name()='{tag}'] | "
                f"//*[local-name()='nonFraction' or local-name()='nonNumeric'][contains(@name, ':{tag}')]"
            )
            for elem in root.xpath(xpath):
                cref = elem.get("contextRef")
                val_txt = "".join(elem.itertext()).strip()
                if cref not in ctx_to_member or not val_txt:
                    continue
                m_key, is_typed = ctx_to_member[cref]
                entry = by_member.setdefault(m_key, {"_is_typed": is_typed, "CategoryMember": m_key.split(":")[0]})
                if is_fallback and key in entry:
                    continue
                if key in ("HolderName", "PAN"):
                    entry[key] = val_txt
                else:
                    try:
                        fval = float(val_txt.replace(",", ""))
                        if elem.get("sign") == "-":
                            fval = -fval
                        if math.isfinite(fval):
                            entry[key] = fval
                    except ValueError:
                        pass

        # Detect whether NSE XBRL stores percentages as [0, 1] decimal ratios (unitRef="pure")
        # rather than [0, 100] percentages (e.g. 0.443 -> 44.3%, 0.1225 -> 12.25%).
        summary_pcts = [
            v["PctOfTotal"]
            for v in by_member.values()
            if not v.get("_is_typed") and "PctOfTotal" in v and v["PctOfTotal"] is not None
        ]
        is_fractional_pct = bool(summary_pcts) and max(summary_pcts) <= 1.005 and max(summary_pcts) > 0.0
        if is_fractional_pct:
            for v in by_member.values():
                if "PctOfTotal" in v and v["PctOfTotal"] is not None:
                    v["PctOfTotal"] = round(v["PctOfTotal"] * 100.0, 4)
                if "PledgedPct" in v and v["PledgedPct"] is not None:
                    v["PledgedPct"] = round(v["PledgedPct"] * 100.0, 4)

        def _get_pct(*member_names: str) -> float | None:
            for m in member_names:
                if m in by_member and "PctOfTotal" in by_member[m]:
                    return by_member[m]["PctOfTotal"]
            return None

        promo = (
            by_member.get("ShareholdingOfPromoterAndPromoterGroupMember")
            or by_member.get("PromoterAndPromoterGroupMember")
            or by_member.get("PromoterMember")
            or {}
        )
        promo_shares = promo.get("Shares")
        pledged_shares = promo.get("PledgedShares")
        pledged_pct = promo.get("PledgedPct")

        # Cross-check or derive PromoterPledgedPct from PromoterPledgedShares / PromoterShares
        if pledged_shares is not None and promo_shares and promo_shares > 0:
            ratio = pledged_shares / promo_shares
            if pledged_pct is None:
                pledged_pct = round(ratio * 100.0, 4)
            elif pledged_shares > 0 and pledged_pct <= 1.0 and abs(pledged_pct - ratio) < 0.005:
                pledged_pct = round(pledged_pct * 100.0, 4)

        # When promoter holding is present (or XML explicitly declares no encumbrances) and
        # no encumbered share tags appear, promoter pledge is 0.0 rather than NaN.
        if pledged_shares is None:
            encumb_flags = [
                "".join(e.itertext()).strip().lower()
                for e in root.xpath(
                    "//*[local-name()='WhetherAnySharesHeldByPromotersAreEncumberedUnderPledged' or "
                    "local-name()='WhetherAnySharesHeldByPromotersAreEncumberedUnderPledgedForPromoterAndPromoterGroup']"
                )
            ]
            has_promo_data = promo.get("Shares") is not None or promo.get("PctOfTotal") is not None
            if has_promo_data or ("false" in encumb_flags and "true" not in encumb_flags):
                pledged_shares = 0.0
                if pledged_pct is None:
                    pledged_pct = 0.0

        fpi_pct = (
            _get_pct(
                "ForeignPortfolioInvestorsCategoryIMember",
                "InstitutionsForeignPortfolioInvestorCategoryOneMember",
                "ForeignPortfolioInvestorsMember",
            )
            or 0.0
        ) + (
            _get_pct(
                "ForeignPortfolioInvestorsCategoryIIMember",
                "InstitutionsForeignPortfolioInvestorCategoryTwoMember",
            )
            or 0.0
        )

        pub_entry = by_member.get("PublicShareholdingMember", {})
        tot_sh = (promo.get("Shares") or 0.0) + (pub_entry.get("Shares") or 0.0)

        summary = {
            "PromoterPct": promo.get("PctOfTotal"),
            "PromoterPledgedShares": pledged_shares,
            "PromoterPledgedPct": pledged_pct,
            "PublicPct": _get_pct("PublicShareholdingMember"),
            "TotalShares": tot_sh if tot_sh > 0 else None,
            "MutualFundsPct": _get_pct("MutualFundsOrUTIMember", "MutualFundsMember"),
            "FPI_Pct": round(fpi_pct, 4)
            if fpi_pct > 0
            else _get_pct("ForeignInstitutionsMember", "InstitutionsForeignMember"),
            "InsurancePct": _get_pct("InsuranceCompaniesMember"),
            "RetailPct": _get_pct(
                "IndividualsShareholdersHoldingNominalShareCapitalUpToTwoLakhMember",
                "ResidentIndividualsHoldingNominalShareCapitalUpToTwoLakhsMember",
                "ResidentIndividualShareholdersHoldingNominalShareCapitalUpToRsTwoLakhMember",
            ),
        }

        named_holders = [
            {
                "CategoryMember": v["CategoryMember"],
                "HolderName": v["HolderName"],
                "PAN": v.get("PAN"),
                "Shares": v.get("Shares"),
                "PctOfTotal": v.get("PctOfTotal"),
                "PledgedShares": v.get("PledgedShares"),
            }
            for v in by_member.values()
            if v.get("_is_typed") and v.get("HolderName")
        ]
        return {"summary": summary, "named_holders": named_holders}
