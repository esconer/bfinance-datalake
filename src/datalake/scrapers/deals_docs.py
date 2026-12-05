from __future__ import annotations

import io
import logging
import re
from datetime import date, timedelta

import numpy as np
import pandas as pd

from datalake.config import LakeConfig, today_ist
from datalake.http_client import (
    ARCHIVE_HEADERS,
    BSE_API_HEADERS,
    NSE_API_HEADERS,
    ResilientHTTPClient,
)
from datalake.state import StateStore
from datalake.storage import upsert_parquet_partition

logger = logging.getLogger("datalake.deals_docs")

BSE_DOC_SUBCATEGORIES = (
    ("Concall_Transcript", "Company Update", "Earnings Call Transcript"),
    ("Investor_Presentation", "Company Update", "Investor Presentation"),
    ("Concall_Audio_Video", "Company Update", "Audio or Video recordings of post earnings or quarterly calls"),
    ("Credit_Rating", "Company Update", "Credit Rating"),
    ("Press_Release", "Company Update", "Press Release / Media Release"),
)


def _normalize_deals_frame(df: pd.DataFrame, deal_type: str, exchange: str = "NSE") -> pd.DataFrame:
    """Clean and normalize Bulk & Block deals from either static CSV or historicalOR CSV."""
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.copy()
    out.columns = [c.strip() for c in out.columns]
    col_map = {
        "BD_DT_DATE": "Date",
        "BD_SYMBOL": "Symbol",
        "BD_SCRIP_NAME": "Security Name",
        "BD_CLIENT_NAME": "Client Name",
        "BD_BUY_SELL": "Buy/Sell",
        "BD_QTY_TRD": "Quantity Traded",
        "BD_TP_WATP": "Trade Price / Wght. Avg. Price",
        "BD_REMARKS": "Remarks",
    }
    out = out.rename(columns={k: v for k, v in col_map.items() if k in out.columns})
    if "Date" not in out.columns:
        return pd.DataFrame()

    out = out[~out["Date"].astype(str).str.strip().str.upper().str.contains("NO RECORDS")].copy()
    if "Symbol" in out.columns:
        out = out[out["Symbol"].notna() & (out["Symbol"].astype(str).str.strip() != "")].copy()
    if out.empty:
        return pd.DataFrame()

    out["Date"] = pd.to_datetime(out["Date"].astype(str).str.strip(), format="mixed", dayfirst=True, errors="coerce")
    out = out.dropna(subset=["Date"])
    if out.empty:
        return pd.DataFrame()

    for num_col in ("Quantity Traded", "Trade Price / Wght. Avg. Price"):
        if num_col in out.columns:
            s = pd.to_numeric(
                out[num_col].astype(str).str.replace(",", "").str.strip(), errors="coerce"
            ).replace([np.inf, -np.inf], np.nan)
            out[num_col] = s.where(s >= 0, np.nan)

    for str_col in ("Symbol", "Security Name", "Client Name", "Buy/Sell", "Remarks"):
        if str_col in out.columns:
            out[str_col] = out[str_col].fillna("").astype(str).str.strip()

    out["DealType"] = deal_type
    out["Exchange"] = exchange
    keep = [
        c for c in (
            "Date", "Exchange", "DealType", "Symbol", "Security Name",
            "Client Name", "Buy/Sell", "Quantity Traded", "Trade Price / Wght. Avg. Price", "Remarks",
        )
        if c in out.columns
    ]
    return out[keep].reset_index(drop=True)




BSE_BULK_BLOCK_ENDPOINTS: tuple[tuple[str, str, str], ...] = (
    # (deal_type, bse_json_api_url, bse_html_table_url)
    (
        "BULK",
        "https://api.bseindia.com/BseIndiaAPI/api/BulkBlockDeal/w",
        "https://beta.bseindia.com/markets/equity/EQReports/bulk_deals.aspx",
    ),
    (
        "BLOCK",
        "https://api.bseindia.com/BseIndiaAPI/api/BlockDeal/w",
        "https://beta.bseindia.com/markets/equity/EQReports/block_deals.aspx",
    ),
)

NSDL_FPI_MONTHLY_URL = "https://www.fpi.nsdl.co.in/web/Reports/Monthly.aspx"
NSDL_FPI_YEARWISE_URL = "https://www.fpi.nsdl.co.in/web/Reports/Yearwise.aspx?RptType=6"

_NSDL_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (compatible; Google-Agent; "
        "+https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

_MONTH_MAP = {
    "january": 1, "february": 2, "march": 3, "april": 4,
    "may": 5, "june": 6, "july": 7, "august": 8,
    "september": 9, "october": 10, "november": 11, "december": 12,
}


def _normalize_bse_deals_frame(df: pd.DataFrame, deal_type: str) -> pd.DataFrame:
    """
    Normalize BSE Bulk/Block Deals (from BSE JSON API or beta.bseindia.com HTML table)
    into the exact `deals/bulk_block_deals.parquet` schema with `Exchange="BSE"`.
    """
    if df is None or df.empty:
        return pd.DataFrame()

    out = df.copy()
    out.columns = [re.sub(r"\s+", " ", str(c)).strip() for c in out.columns]

    rename_map: dict[str, str] = {}
    for col in out.columns:
        low = col.lower().replace("*", "").strip()
        if low in ("deal date", "date", "dt_tm", "tdate", "trade date"):
            rename_map[col] = "Date"
        elif low in ("security code", "scrip code", "scrip_cd", "scripcode"):
            rename_map[col] = "_ScripCode"
        elif low in ("security name", "scrip name", "scripname", "symbol", "company name"):
            rename_map[col] = "Security Name"
        elif low in ("client name", "client_name", "clientname"):
            rename_map[col] = "Client Name"
        elif low in ("deal type", "buy/sell", "buy_sell", "buysell", "transaction type"):
            rename_map[col] = "Buy/Sell"
        elif low in ("quantity", "qty", "quantity traded", "no_of_shrs"):
            rename_map[col] = "Quantity Traded"
        elif low in ("price", "trade price", "trade price / wght. avg. price", "weighted average price", "watp"):
            rename_map[col] = "Trade Price / Wght. Avg. Price"
    out = out.rename(columns=rename_map)
    out = out.loc[:, ~out.columns.duplicated()].copy()

    if "Date" not in out.columns:
        return pd.DataFrame()

    if "Security Name" in out.columns:
        out["Symbol"] = out["Security Name"].fillna("").astype(str).str.strip().str.upper()
    elif "_ScripCode" in out.columns:
        out["Symbol"] = out["_ScripCode"].fillna("").astype(str).str.strip()
        out["Security Name"] = out["Symbol"]
    else:
        return pd.DataFrame()

    if "_ScripCode" in out.columns:
        codes = out["_ScripCode"].fillna("").astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
        out["Remarks"] = np.where(codes != "", "BSE:" + codes, "")
        out["Symbol"] = np.where(out["Symbol"] == "", codes, out["Symbol"])
    elif "Remarks" not in out.columns:
        out["Remarks"] = ""

    if "Buy/Sell" in out.columns:
        bs = out["Buy/Sell"].fillna("").astype(str).str.strip().str.upper()
        out["Buy/Sell"] = bs.replace({"B": "BUY", "P": "BUY", "S": "SELL"})

    return _normalize_deals_frame(out, deal_type=deal_type, exchange="BSE")


def _parse_nsdl_fpi_daily_html(html: str) -> pd.DataFrame:
    """Parse NSDL `Monthly.aspx` daily FPI Equity flows into `cash_fii_dii_flows.parquet` schema."""
    if not html or "<table" not in html.lower():
        return pd.DataFrame()
    try:
        tables = pd.read_html(io.StringIO(html))
    except Exception:
        return pd.DataFrame()

    for tbl in tables:
        if tbl.empty or tbl.shape[1] < 6:
            continue
        flat_cols = [
            str(c[-1] if isinstance(c, tuple) else c).strip()
            for c in tbl.columns
        ]
        joined = " | ".join(flat_cols).lower()
        if "reporting date" not in joined or "gross purchases" not in joined:
            continue

        df = tbl.copy()
        df.columns = flat_cols
        date_col = next((c for c in df.columns if "reporting date" in c.lower()), None)
        seg_col = next((c for c in df.columns if "equity" in c.lower() and "debt" in c.lower()), None)
        route_col = next((c for c in df.columns if "route" in c.lower()), None)
        buy_col = next((c for c in df.columns if "gross purchases" in c.lower()), None)
        sell_col = next((c for c in df.columns if "gross sales" in c.lower()), None)
        net_col = next((c for c in df.columns if "net investment" in c.lower() and "usd" not in c.lower()), None)
        if not all((date_col, seg_col, buy_col, sell_col)):
            continue

        df[date_col] = df[date_col].ffill()
        df[seg_col] = df[seg_col].ffill()
        mask_eq = df[seg_col].astype(str).str.strip().str.lower() == "equity"
        if route_col is not None:
            routes = df[route_col].astype(str).str.strip().str.lower()
            if (mask_eq & routes.str.contains("sub-total|subtotal")).any():
                mask_eq = mask_eq & routes.str.contains("sub-total|subtotal")
            else:
                mask_eq = mask_eq & routes.str.contains("stock exchange")
        sub = df[mask_eq].copy()
        if sub.empty:
            continue

        parsed_dt = pd.to_datetime(sub[date_col].astype(str).str.strip(), format="%d-%b-%Y", errors="coerce")
        if parsed_dt.isna().all():
            parsed_dt = pd.to_datetime(sub[date_col].astype(str).str.strip(), format="mixed", dayfirst=True, errors="coerce")
        sub["Date"] = parsed_dt
        sub = sub.dropna(subset=["Date"])
        if sub.empty:
            continue

        buy = pd.to_numeric(sub[buy_col].astype(str).str.replace(",", "").str.strip(), errors="coerce").replace([np.inf, -np.inf], np.nan)
        sell = pd.to_numeric(sub[sell_col].astype(str).str.replace(",", "").str.strip(), errors="coerce").replace([np.inf, -np.inf], np.nan)
        if net_col is not None:
            net = pd.to_numeric(sub[net_col].astype(str).str.replace(",", "").str.strip(), errors="coerce").replace([np.inf, -np.inf], np.nan)
        else:
            net = buy - sell

        out = pd.DataFrame({
            "category": "FII/FPI",
            "date": sub["Date"].dt.strftime("%d-%b-%Y"),
            "buyValue": buy,
            "sellValue": sell,
            "netValue": net,
            "Date": sub["Date"],
            "Source": "NSDL_FPI_DAILY",
        })
        out = out.dropna(subset=["Date", "buyValue", "sellValue"])
        if not out.empty:
            return out.drop_duplicates(subset=["Date", "category"], keep="last").sort_values("Date").reset_index(drop=True)
    return pd.DataFrame()


def _parse_nsdl_fpi_yearly_html(html: str, year: int) -> pd.DataFrame:
    """Parse NSDL `Yearwise.aspx?RptType=6` monthly FPI Net Investment (Rs. Crore) table."""
    if not html or "<table" not in html.lower():
        return pd.DataFrame()
    try:
        tables = pd.read_html(io.StringIO(html))
    except Exception:
        return pd.DataFrame()

    for tbl in tables:
        if tbl.empty or tbl.shape[1] < 4:
            continue
        flat_cols = [
            " ".join(str(x).strip() for x in c if "unnamed" not in str(x).lower()).strip()
            if isinstance(c, tuple)
            else str(c).strip()
            for c in tbl.columns
        ]
        joined = " | ".join(flat_cols).lower()
        if "equity" not in joined or "calendar year" not in joined:
            continue

        df = tbl.copy()
        df.columns = flat_cols
        month_col = df.columns[0]
        eq_col = next((c for c in df.columns if "inr" in c.lower() and "equity" in c.lower()), None)
        if eq_col is None:
            eq_col = next((c for c in df.columns if "equity" in c.lower() and "usd" not in c.lower()), None)
        tot_col = next((c for c in df.columns if "inr" in c.lower() and "total" in c.lower()), None)
        if tot_col is None:
            tot_col = next((c for c in df.columns if "total" in c.lower() and "usd" not in c.lower()), None)
        debt_cols = [c for c in df.columns if "debt" in c.lower() and "usd" not in c.lower()]
        if eq_col is None:
            continue

        rows: list[dict] = []
        for _, r in df.iterrows():
            m_name = str(r[month_col]).strip().lower()
            if m_name not in _MONTH_MAP:
                continue
            m_num = _MONTH_MAP[m_name]
            eq_v = pd.to_numeric(str(r[eq_col]).replace(",", "").strip(), errors="coerce")
            if not np.isfinite(eq_v):
                continue
            debt_vals = [
                pd.to_numeric(str(r[dc]).replace(",", "").strip(), errors="coerce")
                for dc in debt_cols
            ]
            debt_finite = [float(v) for v in debt_vals if np.isfinite(v)]
            debt_v = float(sum(debt_finite)) if debt_finite else np.nan
            tot_v = (
                pd.to_numeric(str(r[tot_col]).replace(",", "").strip(), errors="coerce")
                if tot_col is not None
                else np.nan
            )
            if not np.isfinite(tot_v):
                tot_v = float(eq_v) + (debt_v if np.isfinite(debt_v) else 0.0)
            rows.append({
                "Date": pd.Timestamp(year=year, month=m_num, day=1),
                "Year": int(year),
                "Month": m_num,
                "Equity_Net_Cr": float(eq_v),
                "Debt_Net_Cr": debt_v,
                "Total_Net_Cr": float(tot_v),
                "Source": "NSDL_FPI_YEARWISE",
            })
        if rows:
            return pd.DataFrame(rows).drop_duplicates(subset=["Date"], keep="last").sort_values("Date").reset_index(drop=True)
    return pd.DataFrame()


class DealsAndDocumentsScraper:
    """
    Scrapes:
      1. NSE & BSE Bulk and Block Deals (daily static CSV + historical `/api/historicalOR/bulk-block-short-deals`)
      2. SEBI PIT Insider Trading Disclosures (`/api/corporates-pit`)
      3. Cash-Market FII/DII Daily Provisional Net Flows (`/api/fiidiiTradeReact`)
      4. BSE Concall Transcripts (PDF), Investor Presentations (PPT), Concall Audio, & Credit Ratings
      5. 20-Year Annual Reports Catalog (Dual NSE `/api/annual-reports` + BSE `AnnualReport/w`)
    """

    def __init__(self, http: ResilientHTTPClient, state: StateStore, cfg: LakeConfig):
        self.http = http
        self.state = state
        self.cfg = cfg

    async def sync_bulk_and_block_deals(self) -> None:
        for deal_type, url in (
            ("BULK", "https://nsearchives.nseindia.com/content/equities/bulk.csv"),
            ("BLOCK", "https://nsearchives.nseindia.com/content/equities/block.csv"),
        ):
            raw_df = pd.DataFrame()
            used_url = url
            try:
                resp = await self.http.get(url, headers=ARCHIVE_HEADERS)
                if resp.status_code == 200 and not resp.text.lstrip().startswith("<"):
                    raw_df = pd.read_csv(io.StringIO(resp.text), on_bad_lines="skip")
            except Exception as exc:
                logger.warning("[NSE %s Deals] Archive fetch skipped: %s", deal_type, exc)

            # Dynamic endpoint fallback if static archive CSV returned empty
            if raw_df.empty:
                today_str = today_ist().strftime("%d-%m-%Y")
                opt_type = "bulk_deals" if deal_type == "BULK" else "block_deals"
                dyn_url = (
                    f"https://www.nseindia.com/api/historicalOR/bulk-block-short-deals"
                    f"?optionType={opt_type}&from={today_str}&to={today_str}&csv=true"
                )
                try:
                    d_resp = await self.http.get(dyn_url, headers=NSE_API_HEADERS, prime_nse=True)
                    if d_resp.status_code == 200 and not d_resp.text.lstrip().startswith("<"):
                        raw_df = pd.read_csv(io.StringIO(d_resp.text), on_bad_lines="skip")
                        used_url = dyn_url
                except Exception as dyn_exc:
                    logger.debug("[NSE %s Dynamic Deals Fallback] %s", deal_type, dyn_exc)

            if raw_df.empty:
                continue
            df = _normalize_deals_frame(raw_df, deal_type=deal_type, exchange="NSE")
            if df.empty:
                continue
            target = self.cfg.root_dir / "deals" / "bulk_block_deals.parquet"
            upsert_parquet_partition(
                df,
                target,
                dedup_cols=["Date", "Exchange", "DealType", "Symbol", "Client Name", "Buy/Sell", "Quantity Traded"],
                sort_cols=["Symbol", "Date"],
            )
            self.state.record(f"nse_{deal_type.lower()}_deals", today_ist().isoformat(), "OK", len(df), source_url=used_url)

    async def sync_short_selling(self, target_date: date | None = None) -> None:
        """Syncs daily NSE institutional and retail short selling disclosures."""
        d = target_date or today_ist()
        d_str = d.strftime("%d%m%Y")
        url = f"https://nsearchives.nseindia.com/archives/equities/shortSelling/shortselling_{d_str}.csv"
        df = pd.DataFrame()
        raw_bytes: bytes | None = None
        try:
            resp = await self.http.get(url, headers=ARCHIVE_HEADERS)
            if resp.status_code == 200 and resp.text.strip() and not resp.text.lstrip().startswith("<"):
                df = pd.read_csv(io.StringIO(resp.text), on_bad_lines="skip")
                raw_bytes = resp.content
        except Exception as exc:
            logger.debug("[NSE Short Selling %s] Skipped: %s", d, exc)

        if df.empty:
            from_d = (d - timedelta(days=7)).strftime("%d-%m-%Y")
            to_d = d.strftime("%d-%m-%Y")
            dyn_url = (
                f"https://www.nseindia.com/api/historicalOR/bulk-block-short-deals"
                f"?optionType=short_deals&from={from_d}&to={to_d}&csv=true"
            )
            try:
                d_resp = await self.http.get(dyn_url, headers=NSE_API_HEADERS, prime_nse=True)
                if d_resp.status_code == 200 and d_resp.text.strip() and not d_resp.text.lstrip().startswith("<"):
                    df = pd.read_csv(io.StringIO(d_resp.text), on_bad_lines="skip")
                    raw_bytes = d_resp.content
                    url = dyn_url
            except Exception as dyn_exc:
                logger.debug("[NSE Dynamic Short Selling Fallback] %s", dyn_exc)

        if df.empty:
            return
        df.columns = [str(c).lstrip("\ufeff").strip() for c in df.columns]
        col_map = {
            "Trade Date": "Date",
            "SD_DATE": "Date",
            "SD_SYMBOL": "Symbol",
            "Symbol Name": "Symbol",
            "SD_QTY": "Quantity",
            "Quantity Traded": "Quantity",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        df = df.loc[:, ~df.columns.duplicated()].copy()
        if "Symbol" not in df.columns:
            return
        df = df[~df["Symbol"].astype(str).str.upper().str.contains("NO RECORDS")].copy()
        df["Symbol"] = df["Symbol"].astype(str).str.strip()
        if "Security Name" in df.columns:
            df["Security Name"] = df["Security Name"].astype(str).str.strip()
        if "Quantity" in df.columns:
            q = pd.to_numeric(
                df["Quantity"].astype(str).str.replace(",", "").str.strip(), errors="coerce"
            ).replace([np.inf, -np.inf], np.nan)
            df["Quantity"] = q.where(q >= 0, np.nan)
        if df.empty:
            return
        if "Date" in df.columns:
            df["Date"] = pd.to_datetime(
                df["Date"].astype(str).str.strip(), format="mixed", dayfirst=True, errors="coerce"
            ).fillna(pd.Timestamp(d))
        else:
            df["Date"] = pd.Timestamp(d)
        target = self.cfg.root_dir / "deals" / "short_selling.parquet"
        upsert_parquet_partition(
            df,
            target,
            dedup_cols=["Date", "Symbol", "Client Name"] if "Client Name" in df.columns else ["Date", "Symbol"],
            sort_cols=["Symbol", "Date"],
        )
        self.state.record("nse_short_selling", d.isoformat(), "OK", len(df), raw_bytes, url)

    async def backfill_historical_bulk_block_deals(
        self, start_year: int = 2005, end_year: int | None = None, force: bool = False
    ) -> None:
        cur_year = end_year or today_ist().year
        target = self.cfg.root_dir / "deals" / "bulk_block_deals.parquet"

        for opt_type, label in (("bulk_deals", "BULK"), ("block_deals", "BLOCK")):
            for year in range(start_year, cur_year + 1):
                key = f"{label}:{year}"
                if not force and year < cur_year and self.state.is_completed("nse_historical_or_deals", key):
                    continue
                url = (
                    f"https://www.nseindia.com/api/historicalOR/bulk-block-short-deals"
                    f"?optionType={opt_type}&from=01-01-{year}&to=31-12-{year}&csv=true"
                )
                try:
                    resp = await self.http.get(url, headers=NSE_API_HEADERS, prime_nse=True)
                    if resp.status_code != 200 or not resp.text.strip() or resp.text.lstrip().startswith("<"):
                        continue
                    raw_df = pd.read_csv(io.StringIO(resp.text), on_bad_lines="skip")
                    df = _normalize_deals_frame(raw_df, deal_type=label, exchange="NSE")
                    if df.empty:
                        self.state.record("nse_historical_or_deals", key, "HOLIDAY", source_url=url)
                        continue
                    upsert_parquet_partition(
                        df,
                        target,
                        dedup_cols=["Date", "Exchange", "DealType", "Symbol", "Client Name", "Buy/Sell", "Quantity Traded"],
                        sort_cols=["Symbol", "Date"],
                    )
                    self.state.record("nse_historical_or_deals", key, "OK", len(df), resp.content, url)
                    logger.info("[Historical Deals %s] Saved %d deals", key, len(df))
                except Exception as exc:
                    logger.warning("[Historical Deals %s] Failed: %s", key, exc)

    async def sync_insider_trading_pit(
        self, start_date: date, end_date: date, force: bool = False
    ) -> None:
        cur = start_date
        target = self.cfg.root_dir / "deals" / "insider_trading_pit.parquet"

        while cur <= end_date:
            win_end = min(end_date, cur + timedelta(days=89))
            key = f"{cur:%Y-%m-%d}_{win_end:%Y-%m-%d}"
            if not force and win_end < today_ist() - timedelta(days=7) and self.state.is_completed("insider_pit", key):
                cur = win_end + timedelta(days=1)
                continue

            url = (
                "https://www.nseindia.com/api/corporates-pit?index=equities"
                f"&from_date={cur:%d-%m-%Y}&to_date={win_end:%d-%m-%Y}"
            )
            try:
                resp = await self.http.get(url, headers=NSE_API_HEADERS, prime_nse=True)
                if resp.status_code == 200 and resp.text.strip().startswith("{"):
                    data = resp.json().get("data", [])
                    if data:
                        df = pd.DataFrame(data)
                        upsert_parquet_partition(
                            df,
                            target,
                            dedup_cols=["symbol", "acqName", "date", "secVal", "tdpTransactionType"],
                            sort_cols=["symbol", "date"],
                        )
                        self.state.record("insider_pit", key, "OK", len(df), resp.content, url)
            except Exception as exc:
                logger.warning("[Insider Trading PIT %s] Failed: %s", key, exc)
            cur = win_end + timedelta(days=1)

    async def sync_cash_fii_dii_daily(self) -> None:
        url = "https://www.nseindia.com/api/fiidiiTradeReact"
        try:
            resp = await self.http.get(url, headers=NSE_API_HEADERS, prime_nse=True)
            if resp.status_code != 200:
                return
            payload = resp.json()
            if not isinstance(payload, list) or not payload:
                return
            df = pd.DataFrame(payload)
            if df.empty or "date" not in df.columns:
                return
            parsed_dt = pd.to_datetime(df["date"].astype(str).str.strip(), format="%d-%b-%Y", errors="coerce")
            if parsed_dt.isna().all():
                parsed_dt = pd.to_datetime(df["date"].astype(str).str.strip(), format="mixed", dayfirst=True, errors="coerce")
            df["Date"] = parsed_dt
            df = df.dropna(subset=["Date"])
            if df.empty:
                return
            for col in ("buyValue", "sellValue", "netValue"):
                if col in df.columns:
                    df[col] = pd.to_numeric(
                        df[col].astype(str).str.replace(",", "").str.strip(), errors="coerce"
                    ).replace([np.inf, -np.inf], np.nan)
            target = self.cfg.root_dir / "flows" / "cash_fii_dii_flows.parquet"
            upsert_parquet_partition(df, target, dedup_cols=["Date", "category"], sort_cols=["Date", "category"])
            self.state.record("cash_fii_dii", today_ist().isoformat(), "OK", len(df), resp.content, url)
        except Exception as exc:
            logger.warning("[Cash FII/DII] Failed: %s", exc)

    async def sync_concalls_and_presentations(
        self, start_date: date, end_date: date, scrip_code: str = ""
    ) -> None:
        target = self.cfg.root_dir / "documents" / "concalls_and_filings.parquet"
        all_rows = []

        # BSE AnnSubCategoryGetData/w enforces: "Date range cannot exceed 1 month."
        cur = start_date
        windows: list[tuple[date, date]] = []
        while cur <= end_date:
            win_end = min(end_date, cur + timedelta(days=27))
            windows.append((cur, win_end))
            cur = win_end + timedelta(days=1)

        for w_start, w_end in windows:
            for doc_label, cat, subcat in BSE_DOC_SUBCATEGORIES:
                page = 1
                while page <= 25:
                    params = {
                        "pageno": str(page),
                        "strCat": cat,
                        "strPrevDate": w_start.strftime("%Y%m%d"),
                        "strScrip": scrip_code,
                        "strSearch": "P",
                        "strToDate": w_end.strftime("%Y%m%d"),
                        "strType": "C",
                        "subcategory": subcat,
                    }
                    url = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                    try:
                        resp = await self.http.get(url, headers=BSE_API_HEADERS, params=params, prime_bse=True)
                        if resp.status_code != 200 or not resp.text.strip().startswith("{"):
                            break
                        table = resp.json().get("Table", [])
                    except Exception:
                        break
                    if not table:
                        break

                    for item in table:
                        att = item.get("ATTACHMENTNAME")
                        folder = "AttachHis" if item.get("OLD") == 1 else "AttachLive"
                        pdf_url = f"https://www.bseindia.com/xml-data/corpfiling/{folder}/{att}" if att else None
                        all_rows.append({
                            "NewsId": str(item.get("NEWSID", "")),
                            "ScripCode": str(item.get("SCRIP_CD", "")),
                            "CompanyName": str(item.get("SLONGNAME", "")),
                            "DocumentType": doc_label,
                            "Category": cat,
                            "SubCategory": subcat,
                            "Headline": str(item.get("NEWSSUB", "")),
                            "FilingTimestamp": str(item.get("NEWS_DT", "")),
                            "PDFUrl": pdf_url,
                        })
                    if len(table) < 50:
                        break
                    page += 1

        if all_rows:
            df = pd.DataFrame(all_rows)
            upsert_parquet_partition(
                df, target, dedup_cols=["NewsId"], sort_cols=["ScripCode", "FilingTimestamp"]
            )
            self.state.record(
                "bse_concalls_filings", f"{start_date}_{end_date}", "OK", len(df)
            )

    async def sync_annual_reports_nse(self, symbols: list[str]) -> None:
        """Fetch 15–20+ years of direct Annual Report PDF/ZIP links from NSE `/api/annual-reports`."""
        target = self.cfg.root_dir / "documents" / "annual_reports.parquet"
        rows = []
        for sym in symbols:
            clean = sym.strip().upper()
            url = f"https://www.nseindia.com/api/annual-reports?index=equities&symbol={clean}"
            try:
                resp = await self.http.get(url, headers=NSE_API_HEADERS, prime_nse=True)
                if resp.status_code != 200 or not resp.text.strip().startswith("{"):
                    continue
                data = resp.json().get("data", [])
                for item in data:
                    fname = item.get("fileName")
                    if fname:
                        rows.append({
                            "Symbol": clean,
                            "ScripCode": "",
                            "Year": f"{item.get('fromYr', '')}-{item.get('toYr', '')}",
                            "FileName": str(fname).split("/")[-1],
                            "PDFUrl": fname,
                        })
            except Exception as exc:
                logger.debug("[NSE Annual Reports %s] %s", clean, exc)

        if rows:
            upsert_parquet_partition(
                pd.DataFrame(rows),
                target,
                dedup_cols=["Symbol", "ScripCode", "Year", "FileName"],
                sort_cols=["Symbol", "ScripCode", "Year"],
            )
            self.state.record("annual_reports_nse", f"batch_{len(symbols)}", "OK", len(rows))

    async def sync_annual_reports_bse(self, scrip_codes: list[str], symbols: list[str] | None = None) -> None:
        if symbols:
            await self.sync_annual_reports_nse(symbols)

        target = self.cfg.root_dir / "documents" / "annual_reports.parquet"
        rows = []
        for scrip in scrip_codes:
            url = f"https://api.bseindia.com/BseIndiaAPI/api/AnnualReport/w?scripcode={scrip}&type=C"
            try:
                resp = await self.http.get(url, headers=BSE_API_HEADERS, prime_bse=True)
                if resp.status_code != 200 or not resp.text.strip().startswith("{"):
                    continue
                table = resp.json().get("Table", [])
            except Exception:
                continue
            for item in table:
                fname = item.get("file_name")
                if fname:
                    rows.append({
                        "Symbol": "",
                        "ScripCode": str(scrip),
                        "Year": str(item.get("year", "")),
                        "FileName": fname,
                        "PDFUrl": f"https://www.bseindia.com/AnnualReports/{scrip}/{fname}",
                    })
        if rows:
            upsert_parquet_partition(
                pd.DataFrame(rows),
                target,
                dedup_cols=["Symbol", "ScripCode", "Year", "FileName"],
                sort_cols=["Symbol", "ScripCode", "Year"],
            )
            self.state.record("annual_reports_bse", f"batch_{len(scrip_codes)}", "OK", len(rows))

    async def sync_bse_bulk_block_deals(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> pd.DataFrame:
        """
        Sync BSE Bulk & Block Deals into `deals/bulk_block_deals.parquet` with `Exchange="BSE"`.
        Probes BSE JSON API first, then falls back cleanly to live `beta.bseindia.com` HTML tables.
        """
        frames: list[pd.DataFrame] = []
        used_urls: list[str] = []

        for deal_type, json_url, html_url in BSE_BULK_BLOCK_ENDPOINTS:
            raw_df = pd.DataFrame()
            used_url = html_url

            # 1. Try BSE JSON API (if active)
            params: dict[str, str] = {"flag": "B" if deal_type == "BULK" else "L"}
            if start_date is not None:
                params["fdate"] = start_date.strftime("%Y%m%d")
            if end_date is not None:
                params["tdate"] = end_date.strftime("%Y%m%d")
            try:
                j_resp = await self.http.get(
                    json_url, headers=BSE_API_HEADERS, params=params, prime_bse=True, timeout=20.0
                )
                if j_resp.status_code == 200 and j_resp.text.lstrip().startswith(("{", "[")):
                    payload = j_resp.json()
                    records = payload.get("Table", []) if isinstance(payload, dict) else payload
                    if isinstance(records, list) and records:
                        raw_df = pd.DataFrame(records)
                        used_url = json_url
            except Exception as exc:
                logger.debug("[BSE %s JSON API] Skipped: %s", deal_type, exc)

            # 2. Fallback to live beta.bseindia.com HTML table
            if raw_df.empty:
                try:
                    h_resp = await self.http.get(
                        html_url, headers=BSE_API_HEADERS, prime_bse=True, timeout=25.0
                    )
                    if h_resp.status_code == 200 and "<table" in h_resp.text.lower():
                        tables = pd.read_html(io.StringIO(h_resp.text))
                        for tbl in tables:
                            cols_low = " ".join(str(c).lower() for c in tbl.columns)
                            if "deal date" in cols_low and "client name" in cols_low and len(tbl) > 0:
                                raw_df = tbl
                                used_url = html_url
                                break
                except Exception as exc:
                    logger.warning("[BSE %s HTML Table] Failed: %s", deal_type, exc)

            if raw_df.empty:
                continue
            norm = _normalize_bse_deals_frame(raw_df, deal_type=deal_type)
            if norm.empty:
                continue
            if start_date is not None:
                norm = norm[norm["Date"] >= pd.Timestamp(start_date)].copy()
            if end_date is not None:
                norm = norm[norm["Date"] <= pd.Timestamp(end_date)].copy()
            if not norm.empty:
                frames.append(norm)
                used_urls.append(used_url)

        if not frames:
            return pd.DataFrame()

        combined = pd.concat(frames, ignore_index=True)
        target = self.cfg.root_dir / "deals" / "bulk_block_deals.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        upsert_parquet_partition(
            combined,
            target,
            dedup_cols=["Date", "Exchange", "DealType", "Symbol", "Client Name", "Buy/Sell", "Quantity Traded"],
            sort_cols=["Symbol", "Date"],
        )
        key = f"{start_date.isoformat() if start_date else 'latest'}_{end_date.isoformat() if end_date else today_ist().isoformat()}"
        self.state.record("bse_bulk_block_deals", key, "OK", len(combined), source_url=used_urls[0])
        logger.info("[BSE Bulk/Block Deals] Saved %d deals", len(combined))
        return combined

    async def backfill_historical_fii_dii(
        self, start_year: int = 2015, end_year: int | None = None, force: bool = False
    ) -> pd.DataFrame:
        """
        Backfill FPI/FII cash flows from NSDL public reports:
          1. Current-month daily FPI Equity cash flows (`Monthly.aspx`) -> `flows/cash_fii_dii_flows.parquet`
          2. Calendar-year monthly FPI net flows (`Yearwise.aspx?RptType=6`) -> `flows/fpi_monthly_flows.parquet`
        Gracefully handles ASP.NET postback / network blocks without raising.
        """
        cur_year = end_year or today_ist().year

        # 1. Daily current-month FPI cash equity flows
        try:
            m_resp = await self.http.get(NSDL_FPI_MONTHLY_URL, headers=_NSDL_HEADERS, timeout=25.0)
            if m_resp.status_code == 200:
                daily_df = _parse_nsdl_fpi_daily_html(m_resp.text)
                if not daily_df.empty:
                    daily_target = self.cfg.root_dir / "flows" / "cash_fii_dii_flows.parquet"
                    daily_target.parent.mkdir(parents=True, exist_ok=True)
                    upsert_parquet_partition(
                        daily_df, daily_target, dedup_cols=["Date", "category"], sort_cols=["Date", "category"]
                    )
                    self.state.record(
                        "nsdl_fpi_daily",
                        daily_df["Date"].max().date().isoformat(),
                        "OK",
                        len(daily_df),
                        source_url=NSDL_FPI_MONTHLY_URL,
                    )
        except Exception as exc:
            logger.warning("[NSDL FPI Daily] Skipped: %s", exc)

        # 2. Calendar-year monthly FPI net flows (current year GET + historical ASP.NET POST if supported)
        monthly_frames: list[pd.DataFrame] = []
        base_html = ""
        try:
            y_resp = await self.http.get(NSDL_FPI_YEARWISE_URL, headers=_NSDL_HEADERS, timeout=25.0)
            if y_resp.status_code == 200:
                base_html = y_resp.text
                cur_df = _parse_nsdl_fpi_yearly_html(base_html, year=cur_year)
                if not cur_df.empty:
                    monthly_frames.append(cur_df)
                    self.state.record("nsdl_fpi_yearly", str(cur_year), "OK", len(cur_df), source_url=NSDL_FPI_YEARWISE_URL)
        except Exception as exc:
            logger.warning("[NSDL FPI Yearwise GET] Failed: %s", exc)
            return pd.DataFrame()

        # Attempt historical year postbacks when httpx client is available
        httpx_client = getattr(self.http, "client", None)
        if base_html and httpx_client is not None and start_year < cur_year:
            inputs = dict(re.findall(r'<input[^>]*name="([^"]+)"[^>]*value="([^"]*)"', base_html))
            viewstate = inputs.get("__VIEWSTATE", "")
            viewstate_gen = inputs.get("__VIEWSTATEGENERATOR", "")
            event_val = inputs.get("__EVENTVALIDATION", "")
            if viewstate:
                for yr in range(start_year, cur_year):
                    if not force and self.state.is_completed("nsdl_fpi_yearly", str(yr)):
                        continue
                    try:
                        post_data = {
                            "__EVENTTARGET": "ddl",
                            "__EVENTARGUMENT": "",
                            "__VIEWSTATE": viewstate,
                            "__VIEWSTATEGENERATOR": viewstate_gen,
                            "__EVENTVALIDATION": event_val,
                            "ddl": str(yr),
                        }
                        p_resp = await httpx_client.post(
                            NSDL_FPI_YEARWISE_URL,
                            data=post_data,
                            headers={**_NSDL_HEADERS, "Referer": NSDL_FPI_YEARWISE_URL},
                            timeout=25.0,
                        )
                        if p_resp.status_code == 200:
                            yr_df = _parse_nsdl_fpi_yearly_html(p_resp.text, year=yr)
                            if not yr_df.empty:
                                monthly_frames.append(yr_df)
                                self.state.record(
                                    "nsdl_fpi_yearly", str(yr), "OK", len(yr_df), source_url=NSDL_FPI_YEARWISE_URL
                                )
                            # Refresh tokens from response for next postback
                            next_inputs = dict(re.findall(r'<input[^>]*name="([^"]+)"[^>]*value="([^"]*)"', p_resp.text))
                            if next_inputs.get("__VIEWSTATE"):
                                viewstate = next_inputs["__VIEWSTATE"]
                                viewstate_gen = next_inputs.get("__VIEWSTATEGENERATOR", viewstate_gen)
                                event_val = next_inputs.get("__EVENTVALIDATION", event_val)
                    except Exception as exc:
                        logger.warning("[NSDL FPI Yearwise %d] Postback skipped: %s", yr, exc)

        if not monthly_frames:
            return pd.DataFrame()

        combined = (
            pd.concat(monthly_frames, ignore_index=True)
            .drop_duplicates(subset=["Date"], keep="last")
            .sort_values("Date")
            .reset_index(drop=True)
        )
        target = self.cfg.root_dir / "flows" / "fpi_monthly_flows.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        upsert_parquet_partition(combined, target, dedup_cols=["Date"], sort_cols=["Date"])
        logger.info(
            "[NSDL FPI Monthly] Saved %d monthly rows (%s to %s)",
            len(combined),
            combined["Date"].min().date(),
            combined["Date"].max().date(),
        )
        return combined
