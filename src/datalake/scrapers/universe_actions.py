from __future__ import annotations

import io
import logging
import re
from datetime import date
from pathlib import Path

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
from datalake.storage import parse_dates_ist_naive, upsert_parquet_partition, write_parquet_atomic

logger = logging.getLogger("datalake.universe_actions")

NIFTY_CONSTITUENT_URLS = {
    "NIFTY 50": "https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv",
    "NIFTY NEXT 50": "https://nsearchives.nseindia.com/content/indices/ind_niftynext50list.csv",
    "NIFTY 100": "https://nsearchives.nseindia.com/content/indices/ind_nifty100list.csv",
    "NIFTY 200": "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv",
    "NIFTY 500": "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv",
    "NIFTY MIDCAP 150": "https://nsearchives.nseindia.com/content/indices/ind_niftymidcap150list.csv",
    "NIFTY SMALLCAP 250": "https://nsearchives.nseindia.com/content/indices/ind_niftysmallcap250list.csv",
    "NIFTY BANK": "https://nsearchives.nseindia.com/content/indices/ind_niftybanklist.csv",
    "NIFTY IT": "https://nsearchives.nseindia.com/content/indices/ind_niftyitlist.csv",
    "NIFTY PHARMA": "https://nsearchives.nseindia.com/content/indices/ind_niftypharmalist.csv",
    "NIFTY AUTO": "https://nsearchives.nseindia.com/content/indices/ind_niftyautolist.csv",
    "NIFTY FMCG": "https://nsearchives.nseindia.com/content/indices/ind_niftyfmcglist.csv",
    "NIFTY METAL": "https://nsearchives.nseindia.com/content/indices/ind_niftymetallist.csv",
    "NIFTY ENERGY": "https://nsearchives.nseindia.com/content/indices/ind_niftyenergylist.csv",
    "NIFTY REALTY": "https://nsearchives.nseindia.com/content/indices/ind_niftyrealtylist.csv",
}

_RS_DASH_GAP_RE = re.compile(r"((?:rs|re|inr|₹)\.?)[\s]*-[\s]*(?=\d)", re.IGNORECASE)
_NON_EQUITY_ISSUE_RE = re.compile(
    r"\b(?:debenture|ncd|ccd|ccps|preference|ncrps|dvr|warrant|bond)\b", re.IGNORECASE
)
_FV_EXTRACT_RE = re.compile(
    r"\b(?:face\s*value|fv|f\.v\.)\b\s*(?:of\s+)?(?:rs\.?|re\.?|₹|inr)?\s*[-:]?\s*(\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_FV_NOISE_RE = re.compile(
    r"\(?[,\s]*(?:\b(?:on|of)\s+)?\b(?:face\s*value|fv|f\.v\.)\b\s*(?:of\s+)?(?:rs\.?|re\.?|₹|inr)?\s*[-:]?\s*\d+(?:\.\d+)?(?:\s*/-)?(?:\s*(?:each|per\s+(?:share|unit|security)))?\s*\)?",
    re.IGNORECASE,
)
_PCT_DIV_RE = re.compile(
    r"\b(?:dividend|div)\b[^₹\d]*?(?:@\s*)?(\d+(?:\.\d+)?)\s*%",
    re.IGNORECASE,
)
_DIV_RE = re.compile(
    r"\b(?:dividend|div|interest|income\s+distribution|dist)\b.*?(?:rs\.?|re\.?|₹|inr)\s*[-:]?\s*(\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_BONUS_RE = re.compile(r"\bbonus\b.*?(\d+)\s*:\s*(\d+)", re.IGNORECASE)
# Reverse splits are also notified as "Face Value Consolidation From Rs 1/- To Rs 10/-".
# Anchor that trigger to explicit face-value context: generic "Consolidated Results" /
# "consolidated financials" are reporting boilerplate, not share actions.
_FV_CONSOLIDATION_TRIGGER = (
    r"(?:\b(?:face\s*value(?:\s+of\s+shares?)?|fv|f\.v\.)\s*(?:of\s+)?consolidat(?:ion|e)"
    r"|consolidat(?:ion|e)\s+(?:of\s+)?\b(?:face\s*value(?:\s+of\s+shares?)?|fv|f\.v\.))"
)
_SPLIT_RE = re.compile(
    r"(?:split|sub[-\s]*division|" + _FV_CONSOLIDATION_TRIGGER + r").*?(?:from\s+)?(?:rs\.?|re\.?|₹|inr)?\s*(\d+(?:\.\d+)?)\s*(?:/-)?(?:\s*(?:per\s+(?:share|unit|security)|each))?\s*(?:to|into)\s*(?:rs\.?|re\.?|₹|inr)?\s*(\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_RIGHTS_RE = re.compile(r"\brights?\b.*?(\d+)\s*:\s*(\d+)", re.IGNORECASE)


def parse_action_purpose(text: str, face_value: float | None = None) -> dict:
    """Parse raw NSE/BSE corporate action subject into structured numerical fields."""
    s = _RS_DASH_GAP_RE.sub(r"\1 ", str(text or "").strip())
    out = {
        "ActionType": "OTHER",
        "DividendPerShareRs": None,
        "BonusNew": None,
        "BonusHeld": None,
        "SplitFromFV": None,
        "SplitToFV": None,
        "ShareMultiplier": 1.0,
    }
    if _NON_EQUITY_ISSUE_RE.search(s) and re.search(r"\b(?:bonus|rights?)\b", s, re.IGNORECASE):
        out["ActionType"] = "SKIP_NON_EQUITY"
        return out

    fv_match = _FV_EXTRACT_RE.search(s)
    detected_fv = float(fv_match.group(1)) if fv_match else face_value

    has_div_context = bool(re.search(r"\b(?:dividend|div)\b", s, re.IGNORECASE)) and ("per unit" not in s.lower())
    _bare_rs_re = re.compile(r"\b(?:rs\.?|re\.?|₹|inr)\s*[-:]?\s*(\d+(?:\.\d+)?)", re.IGNORECASE)
    clauses = re.split(r"[/;]|(?:\band\b)", s, flags=re.IGNORECASE)
    for clause in clauses:
        if re.search(
            r"buy\s*back|\brights?\b|split|sub[-\s]*division|" + _FV_CONSOLIDATION_TRIGGER,
            clause,
            re.IGNORECASE,
        ):
            continue
        clean_clause = _FV_NOISE_RE.sub(" ", clause)
        found_rs_div = False
        for m_div in _DIV_RE.finditer(clean_clause):
            val = float(m_div.group(1))
            out["DividendPerShareRs"] = (out["DividendPerShareRs"] or 0.0) + val
            out["ActionType"] = "DIVIDEND"
            found_rs_div = True
        if not found_rs_div and has_div_context and re.search(r"\b(?:special|final|interim)\b", clause, re.IGNORECASE):
            for m_sp in _bare_rs_re.finditer(clean_clause):
                out["DividendPerShareRs"] = round((out["DividendPerShareRs"] or 0.0) + float(m_sp.group(1)), 4)
                out["ActionType"] = "DIVIDEND"
                found_rs_div = True
        if not found_rs_div and detected_fv and detected_fv > 0:
            for m_pct in _PCT_DIV_RE.finditer(clean_clause):
                pct = float(m_pct.group(1))
                out["DividendPerShareRs"] = round((out["DividendPerShareRs"] or 0.0) + (pct / 100.0) * detected_fv, 4)
                out["ActionType"] = "DIVIDEND"

    m_bon = _BONUS_RE.search(s)
    if m_bon:
        new_sh, held_sh = float(m_bon.group(1)), float(m_bon.group(2))
        if 0 < held_sh <= 100:
            out["BonusNew"] = new_sh
            out["BonusHeld"] = held_sh
            out["ShareMultiplier"] *= (new_sh + held_sh) / held_sh
            out["ActionType"] = "BONUS"

    m_spl = _SPLIT_RE.search(s)
    if m_spl:
        old_fv, new_fv = float(m_spl.group(1)), float(m_spl.group(2))
        if new_fv > 0 and old_fv > 0 and old_fv != new_fv:
            out["SplitFromFV"] = old_fv
            out["SplitToFV"] = new_fv
            out["ShareMultiplier"] *= old_fv / new_fv
            out["ActionType"] = "SPLIT" if old_fv > new_fv else "CONSOLIDATION"

    if out["ActionType"] == "OTHER":
        if _RIGHTS_RE.search(s):
            out["ActionType"] = "RIGHTS"
        elif re.search(r"demerger|spin[-\s]*off|scheme", s, re.IGNORECASE):
            out["ActionType"] = "DEMERGER"
        elif re.search(r"buy\s*back", s, re.IGNORECASE):
            out["ActionType"] = "BUYBACK"

    return out


ACTION_NUMERIC_COLS: tuple[str, ...] = (
    "DividendPerShareRs",
    "BonusNew",
    "BonusHeld",
    "SplitFromFV",
    "SplitToFV",
    "ShareMultiplier",
)


def _normalize_action_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure all parsed corporate action numeric columns have strict float64 dtype."""
    out = df.copy()
    for col in ACTION_NUMERIC_COLS:
        if col in out.columns:
            out[col] = (
                pd.to_numeric(out[col], errors="coerce")
                .replace([np.inf, -np.inf], np.nan)
                .astype("float64")
            )
        else:
            out[col] = pd.Series(
                1.0 if col == "ShareMultiplier" else float("nan"),
                index=out.index,
                dtype="float64",
            )
    out["ShareMultiplier"] = out["ShareMultiplier"].fillna(1.0).astype("float64")
    if "ActionType" in out.columns:
        out["ActionType"] = out["ActionType"].fillna("OTHER").astype(str)
    return out


class UniverseAndActionsScraper:
    """Syncs NSE/BSE Security Masters, Symbol Rename History, PIT Nifty Constituents, and 30Y Corporate Actions."""

    def __init__(self, http: ResilientHTTPClient, state: StateStore, cfg: LakeConfig):
        self.http = http
        self.state = state
        self.cfg = cfg

    @staticmethod
    def _clean_sme_csv_frame(df: pd.DataFrame) -> pd.DataFrame:
        """Strip disclaimer footer rows (e.g. `*...`) and empty symbols from SME_EQUITY_L.csv."""
        out = df.copy()
        out.columns = [str(c).strip() for c in out.columns]
        out = out.loc[:, [c for c in out.columns if not c.startswith("Unnamed:")]]
        if out.empty:
            return out
        sym_col = next((c for c in out.columns if c.upper() == "SYMBOL"), out.columns[0])
        sym_s = out[sym_col].fillna("").astype(str).str.strip()
        valid_mask = (sym_s != "") & (~sym_s.str.startswith("*")) & (sym_s.str.upper() != "NAN")
        out = out.loc[valid_mask].copy()
        if not out.empty:
            out[sym_col] = out[sym_col].astype(str).str.strip().str.upper()
            if sym_col != "SYMBOL":
                out = out.rename(columns={sym_col: "SYMBOL"})
            if "SERIES" in out.columns:
                out["SERIES"] = out["SERIES"].fillna("SM").astype(str).str.strip().str.upper()
            out = out.drop_duplicates(subset=["SYMBOL"], keep="first").reset_index(drop=True)
        return out

    @staticmethod
    def _normalize_emerge_sme_payload(
        payload: dict | list, csv_df: pd.DataFrame | None = None
    ) -> pd.DataFrame:
        """Normalize NSE `/api/live-analysis-emerge` payload into `nse_sme_master` schema."""
        items = payload.get("data", []) if isinstance(payload, dict) else payload
        if not isinstance(items, list) or not items:
            return csv_df.copy() if csv_df is not None else pd.DataFrame()
        rows = []
        for it in items:
            if not isinstance(it, dict):
                continue
            sym = str(it.get("symbol") or "").strip().upper()
            if not sym or sym.startswith("*"):
                continue
            rows.append({
                "SYMBOL": sym,
                "SERIES": str(it.get("series") or "SM").strip().upper(),
                "LastPrice": pd.to_numeric(it.get("lastPrice"), errors="coerce"),
                "PreviousClose": pd.to_numeric(it.get("previousClose"), errors="coerce"),
                "YearHigh": pd.to_numeric(it.get("yearHigh"), errors="coerce"),
                "YearLow": pd.to_numeric(it.get("yearLow"), errors="coerce"),
                "TotalTradedVolume": pd.to_numeric(it.get("totalTradedVolume"), errors="coerce"),
                "TotalTradedValue": pd.to_numeric(it.get("totalTradedValue"), errors="coerce"),
            })
        if not rows:
            return csv_df.copy() if csv_df is not None else pd.DataFrame()
        emerge_df = pd.DataFrame(rows).drop_duplicates(subset=["SYMBOL"], keep="first").reset_index(drop=True)
        if csv_df is not None and not csv_df.empty and "SYMBOL" in csv_df.columns:
            meta_cols = [c for c in csv_df.columns if c not in emerge_df.columns or c == "SYMBOL"]
            if len(meta_cols) > 1:
                emerge_df = emerge_df.merge(
                    csv_df[meta_cols].drop_duplicates(subset=["SYMBOL"], keep="first"),
                    on="SYMBOL",
                    how="left",
                )
            missing_csv = csv_df[~csv_df["SYMBOL"].isin(emerge_df["SYMBOL"])]
            if not missing_csv.empty:
                emerge_df = pd.concat([emerge_df, missing_csv], ignore_index=True)
        return emerge_df.drop_duplicates(subset=["SYMBOL"], keep="first").reset_index(drop=True)

    async def sync_security_masters(self) -> None:
        for name, url in (
            ("nse_equity_master.parquet", "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"),
            ("nse_sme_master.parquet", "https://nsearchives.nseindia.com/content/equities/SME_EQUITY_L.csv"),
            ("nse_etf_master.parquet", "https://nsearchives.nseindia.com/content/equities/eq_etfseclist.csv"),
            ("nse_delisted_master.parquet", "https://nsearchives.nseindia.com/content/equities/delisted.csv"),
        ):
            target_path = self.cfg.root_dir / "universe" / name
            df_loaded = False
            loaded_df: pd.DataFrame | None = None
            loaded_bytes: bytes | None = None
            loaded_url: str | None = None
            for fetch_url in (url, url.replace("https://nsearchives.nseindia.com", "https://www.nseindia.com")):
                try:
                    use_prime = "www.nseindia.com" in fetch_url
                    resp = await self.http.get(
                        fetch_url,
                        headers=NSE_API_HEADERS if use_prime else ARCHIVE_HEADERS,
                        prime_nse=use_prime,
                    )
                    if resp.status_code == 200 and not resp.text.lstrip().startswith("<"):
                        df = pd.read_csv(io.StringIO(resp.text), on_bad_lines="skip")
                        df.columns = [str(c).strip() for c in df.columns]
                        # Strip ALL ragged `Unnamed:` columns (notably in `delisted.csv`).
                        df = df.loc[:, [c for c in df.columns if not c.startswith("Unnamed:")]]
                        if name == "nse_sme_master.parquet":
                            df = self._clean_sme_csv_frame(df)
                        loaded_df = df
                        loaded_bytes = resp.content
                        loaded_url = fetch_url
                        df_loaded = True
                        break
                except Exception as exc:  # noqa: BLE001
                    logger.debug("[Security Master %s via %s] %s", name, fetch_url, exc)

            # NSE's static `SME_EQUITY_L.csv` is often truncated (<50 symbols); fall back to live Emerge API.
            if name == "nse_sme_master.parquet" and (loaded_df is None or len(loaded_df) < 50):
                emerge_url = "https://www.nseindia.com/api/live-analysis-emerge"
                try:
                    em_resp = await self.http.get(emerge_url, headers=NSE_API_HEADERS, prime_nse=True)
                    if em_resp.status_code == 200 and em_resp.text.lstrip().startswith(("{", "[")):
                        em_df = self._normalize_emerge_sme_payload(em_resp.json(), csv_df=loaded_df)
                        if not em_df.empty and (loaded_df is None or len(em_df) > len(loaded_df)):
                            loaded_df = em_df
                            loaded_bytes = em_resp.content
                            loaded_url = emerge_url
                            df_loaded = True
                except Exception as exc:  # noqa: BLE001
                    logger.debug("[Security Master %s via live-analysis-emerge] %s", name, exc)

            if df_loaded and loaded_df is not None:
                write_parquet_atomic(loaded_df, target_path)
                self.state.record("security_master", name, "OK", len(loaded_df), loaded_bytes, loaded_url)
            elif not target_path.exists():
                logger.warning("[Security Master %s] Skipped: exhausted endpoints", name)

        sym_chg_url = "https://nsearchives.nseindia.com/content/equities/symbolchange.csv"
        try:
            sc_resp = await self.http.get(sym_chg_url, headers=ARCHIVE_HEADERS)
            if sc_resp.status_code == 200 and not sc_resp.text.lstrip().startswith("<"):
                sc_df = pd.read_csv(
                    io.StringIO(sc_resp.text),
                    names=["CompanyName", "OldSymbol", "NewSymbol", "ChangeDate"],
                    on_bad_lines="skip",
                )
                sc_df["CompanyName"] = sc_df["CompanyName"].astype(str).str.strip()
                for c in ("OldSymbol", "NewSymbol"):
                    sc_df[c] = sc_df[c].astype(str).str.strip().str.upper()
                sc_df["ChangeDate"] = pd.to_datetime(sc_df["ChangeDate"], format="%d-%b-%Y", errors="coerce")
                sc_df = sc_df.dropna(subset=["ChangeDate"])
                write_parquet_atomic(sc_df, self.cfg.root_dir / "universe" / "nse_symbol_changes.parquet")
                self.state.record("security_master", "nse_symbol_changes", "OK", len(sc_df), sc_resp.content, sym_chg_url)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[Symbol Changes] Skipped: %s", exc)

        # NSE-only: Enriched market universe with 52W high/low and pre-open volumes
        try:
            po_resp = await self.http.get(
                "https://www.nseindia.com/api/market-data-pre-open?key=ALL",
                headers=NSE_API_HEADERS,
                prime_nse=True,
            )
            if po_resp.status_code == 200 and po_resp.text.lstrip().startswith("{"):
                po_data = po_resp.json().get("data", [])
                if isinstance(po_data, list) and po_data:
                    po_rows = []
                    for it in po_data:
                        meta = it.get("metadata", {})
                        det = it.get("detail", {}).get("preOpenMarket", {})
                        sym = str(meta.get("symbol") or "").strip().upper()
                        if sym:
                            po_rows.append({
                                "Symbol": sym,
                                "Series": str(meta.get("series") or "EQ").strip().upper(),
                                "ISIN": str(meta.get("identifier") or "").strip().upper(),
                                "LastPrice": pd.to_numeric(meta.get("lastPrice"), errors="coerce"),
                                "YearHigh": pd.to_numeric(meta.get("yearHigh"), errors="coerce"),
                                "YearLow": pd.to_numeric(meta.get("yearLow"), errors="coerce"),
                                "PreOpenVolume": pd.to_numeric(det.get("totalTradedVolume"), errors="coerce"),
                            })
                    if po_rows:
                        po_df = pd.DataFrame(po_rows)
                        write_parquet_atomic(po_df, self.cfg.root_dir / "universe" / "nse_market_universe.parquet")
                        self.state.record("security_master", "nse_market_universe", "OK", len(po_df))
                        eq_master_path = self.cfg.root_dir / "universe" / "nse_equity_master.parquet"
                        if not eq_master_path.exists():
                            synth_eq = pd.DataFrame({
                                "SYMBOL": po_df["Symbol"],
                                "NAME OF COMPANY": po_df["Symbol"],
                                "SERIES": po_df["Series"],
                                "ISIN NUMBER": po_df["ISIN"],
                            })
                            write_parquet_atomic(synth_eq, eq_master_path)
                            self.state.record("security_master", "nse_equity_master.parquet", "OK", len(synth_eq))
        except Exception as exc:  # noqa: BLE001
            logger.warning("[NSE Market Universe] Skipped: %s", exc)

        # Fallback: If pre-open market data is unavailable, ensure nse_market_universe is populated from equity master
        market_univ_path = self.cfg.root_dir / "universe" / "nse_market_universe.parquet"
        eq_master_path = self.cfg.root_dir / "universe" / "nse_equity_master.parquet"
        if not market_univ_path.exists() and eq_master_path.exists():
            try:
                eq_df = pd.read_parquet(eq_master_path)
                sym_col = "SYMBOL" if "SYMBOL" in eq_df.columns else "Symbol"
                series_col = "SERIES" if "SERIES" in eq_df.columns else "Series"
                isin_col = "ISIN NUMBER" if "ISIN NUMBER" in eq_df.columns else ("ISIN" if "ISIN" in eq_df.columns else None)
                synth_univ = pd.DataFrame({
                    "Symbol": eq_df[sym_col].astype(str).str.strip().str.upper(),
                    "Series": eq_df[series_col].astype(str).str.strip().str.upper() if series_col in eq_df.columns else "EQ",
                    "ISIN": eq_df[isin_col].astype(str).str.strip().str.upper() if isin_col else "",
                    "LastPrice": None,
                    "YearHigh": None,
                    "YearLow": None,
                    "PreOpenVolume": None,
                })
                write_parquet_atomic(synth_univ, market_univ_path)
                self.state.record("security_master", "nse_market_universe", "OK", len(synth_univ))
                logger.info("[NSE Market Universe] Synthesized %d securities from equity master", len(synth_univ))
            except Exception as synth_exc:  # noqa: BLE001
                logger.debug("[NSE Market Universe Synth] %s", synth_exc)

        bse_frames = []
        for status in ("Active", "Suspended"):
            bse_url = (
                "https://api.bseindia.com/BseIndiaAPI/api/ListofScripData/w"
                f"?Group=&Scripcode=&industry=&segment=Equity&status={status}"
            )
            try:
                b_resp = await self.http.get(bse_url, headers=BSE_API_HEADERS)
                if b_resp.status_code == 200 and b_resp.text.lstrip().startswith("["):
                    payload = b_resp.json()
                    if isinstance(payload, list) and payload:
                        bse_frames.append(pd.DataFrame(payload).assign(Status=status))
            except Exception as exc:  # noqa: BLE001
                logger.warning("[BSE Scrip Master %s] Skipped: %s", status, exc)

        if bse_frames:
            bse_df = pd.concat(bse_frames, ignore_index=True)
            write_parquet_atomic(bse_df, self.cfg.root_dir / "universe" / "bse_scrip_master.parquet")
            self.state.record("security_master", "bse_equity", "OK", len(bse_df))

        today = today_ist()
        const_frames = []
        for idx_name, url in NIFTY_CONSTITUENT_URLS.items():
            try:
                c_resp = await self.http.get(url, headers=ARCHIVE_HEADERS)
                if c_resp.status_code == 200 and not c_resp.text.lstrip().startswith("<"):
                    cdf = pd.read_csv(io.StringIO(c_resp.text))
                    cdf.columns = [c.strip() for c in cdf.columns]
                    cdf["IndexName"] = idx_name
                    cdf["SnapshotDate"] = pd.Timestamp(today)
                    const_frames.append(cdf)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[Nifty Constituents %s] Skipped: %s", idx_name, exc)

        if const_frames:
            target = self.cfg.root_dir / "universe" / "nifty_constituents_pit.parquet"
            upsert_parquet_partition(
                pd.concat(const_frames, ignore_index=True),
                target,
                dedup_cols=["SnapshotDate", "IndexName", "Symbol"],
                sort_cols=["SnapshotDate", "IndexName", "Symbol"],
            )
            self.state.record("nifty_constituents_pit", today.isoformat(), "OK", sum(len(f) for f in const_frames))

        await self.sync_upcoming_calendar_and_fo_ban()

    async def sync_upcoming_calendar_and_fo_ban(self) -> None:
        """
        Syncs:
          1. Upcoming NSE Corporate Board Meetings (`/api/corporate-board-meetings?index=equities`)
             into `actions/upcoming_board_meetings.parquet` (powers `ticker.calendar` in bfinance).
          2. Daily NSE F&O Security Ban List (`fo_secban.csv`) into `derivatives/fo_ban_list.parquet`.
        """
        bm_url = "https://www.nseindia.com/api/corporate-board-meetings?index=equities"
        try:
            resp = await self.http.get(bm_url, headers=NSE_API_HEADERS, prime_nse=True)
            if resp.status_code == 200 and resp.text.lstrip().startswith("["):
                rows = resp.json()
                if isinstance(rows, list) and rows:
                    bm_df = pd.DataFrame(rows)
                    bm_df = bm_df.rename(columns={
                        "bm_symbol": "Symbol",
                        "bm_date": "MeetingDate",
                        "bm_purpose": "Purpose",
                        "bm_desc": "Description",
                        "sm_name": "CompanyName",
                    })
                    if "MeetingDate" in bm_df.columns:
                        bm_df["MeetingDate"] = pd.to_datetime(bm_df["MeetingDate"], format="mixed", dayfirst=True, errors="coerce")
                    upsert_parquet_partition(
                        bm_df,
                        self.cfg.root_dir / "actions" / "upcoming_board_meetings.parquet",
                        dedup_cols=["Symbol", "MeetingDate", "Purpose"],
                        sort_cols=["Symbol", "MeetingDate"],
                    )
                    self.state.record(
                        "upcoming_board_meetings",
                        today_ist().isoformat(),
                        "OK",
                        len(bm_df),
                        resp.content,
                        bm_url,
                    )
        except Exception as exc:  # noqa: BLE001
            logger.debug("[Board Meetings] %s", exc)

        ban_url = "https://nsearchives.nseindia.com/content/fo/fo_secban.csv"
        try:
            b_resp = await self.http.get(ban_url, headers=ARCHIVE_HEADERS)
            if b_resp.status_code == 200 and not b_resp.text.lstrip().startswith("<"):
                lines = [ln.strip() for ln in b_resp.text.splitlines() if ln.strip()]
                ban_date = pd.Timestamp(today_ist())
                if lines:
                    m_dt = re.search(r"(\d{1,2}-[A-Za-z]{3}-\d{4})", lines[0])
                    if m_dt:
                        parsed_ban_dt = pd.to_datetime(m_dt.group(1), format="%d-%b-%Y", errors="coerce")
                        if pd.notna(parsed_ban_dt):
                            ban_date = parsed_ban_dt
                syms = []
                for ln in lines[1:]:
                    cand = ln.split(",")[-1].strip().upper() if "," in ln else ln.strip().upper()
                    if not cand or cand in ("NIL", "NONE", "SYMBOL") or "NO SECURITIES" in cand:
                        continue
                    if re.match(r"^[A-Z0-9&_-]+$", cand):
                        syms.append(cand)
                ban_df = pd.DataFrame({
                    "Date": [ban_date] * len(syms),
                    "Symbol": syms,
                })
                write_parquet_atomic(ban_df, self.cfg.root_dir / "derivatives" / "fo_ban_list.parquet")
                if not ban_df.empty:
                    self.state.record(
                        "fo_ban_list",
                        pd.Timestamp(ban_date).strftime("%Y-%m-%d"),
                        "OK",
                        len(ban_df),
                        b_resp.content,
                        ban_url,
                    )
        except Exception as exc:  # noqa: BLE001
            logger.debug("[FO Ban List] %s", exc)

    async def sync_corporate_actions(
        self, start_year: int = 2000, end_year: int | None = None, force: bool = False
    ) -> None:
        cur_year = end_year or today_ist().year
        dataset = "corporate_actions_bse"
        target = self.cfg.root_dir / "actions" / "bse_corporate_actions.parquet"

        frames = []
        for year in range(start_year, cur_year + 1):
            key = str(year)
            if not force and year < cur_year and self.state.is_completed(dataset, key):
                continue

            url = (
                "https://api.bseindia.com/BseIndiaAPI/api/DefaultData/w"
                f"?scripcode=&Fdate={year}0101&TDate={year}1231"
                "&Purposecode=&ddlcategorys=E&ddlindustrys=&segment=0&strSearch=S"
            )
            try:
                resp = await self.http.get(url, headers=BSE_API_HEADERS)
                resp.raise_for_status()
                if not resp.text.lstrip().startswith("["):
                    continue
                rows = resp.json()
                if isinstance(rows, list) and rows:
                    df = pd.DataFrame(rows)
                    df["ExDate"] = pd.to_datetime(df.get("exdate"), format="%Y%m%d", errors="coerce")
                    drop_raw_ex = [c for c in df.columns if c.lower() == "exdate" and c != "ExDate"]
                    if drop_raw_ex:
                        df = df.drop(columns=drop_raw_ex)
                    parsed_cols = _normalize_action_frame(
                        pd.DataFrame([parse_action_purpose(p) for p in df.get("Purpose", [])])
                    )
                    df = pd.concat([df.reset_index(drop=True), parsed_cols], axis=1)
                    frames.append(df)
                    self.state.record(dataset, key, "OK", len(df), resp.content, url)
                    logger.info("[BSE Corporate Actions %d] Fetched & parsed %d actions", year, len(df))
            except Exception as exc:  # noqa: BLE001
                logger.warning("[BSE Corporate Actions %d] Failed: %s", year, exc)

        if frames:
            upsert_parquet_partition(
                _normalize_action_frame(pd.concat(frames, ignore_index=True)),
                target,
                dedup_cols=["scrip_code", "ExDate", "Purpose"],
                sort_cols=["scrip_code", "ExDate"],
                row_group_size=2_000,
            )

        await self.sync_nse_corporate_actions(start_year=start_year, end_year=cur_year, force=force)

    async def sync_nse_corporate_actions(
        self, start_year: int = 1995, end_year: int | None = None, force: bool = False
    ) -> None:
        """Walks NSE Corporate Actions year-by-year across both `equities` (1995+) and `sme` (2013+)."""
        cur_year = end_year or today_ist().year
        target = self.cfg.root_dir / "actions" / "nse_corporate_actions.parquet"

        for idx_type in ("equities", "sme"):
            min_yr = max(start_year, 2013 if idx_type == "sme" else 1995)
            dataset = f"corporate_actions_nse_{idx_type}"
            frames = []
            for year in range(min_yr, cur_year + 1):
                key = str(year)
                if not force and year < cur_year and self.state.is_completed(dataset, key):
                    continue
                url = (
                    f"https://www.nseindia.com/api/corporates-corporateActions?index={idx_type}"
                    f"&from_date=01-01-{year}&to_date=31-12-{year}"
                )
                try:
                    resp = await self.http.get(url, headers=NSE_API_HEADERS, prime_nse=True)
                    if resp.status_code != 200 or not resp.text.lstrip().startswith("["):
                        continue
                    rows = resp.json()
                    if not isinstance(rows, list):
                        continue
                    if not rows:
                        self.state.record(dataset, key, "HOLIDAY", source_url=url)
                        continue
                    df = pd.DataFrame(rows)
                    df["ExDate"] = pd.to_datetime(df.get("exDate"), format="%d-%b-%Y", errors="coerce")
                    drop_raw_ex = [c for c in df.columns if c.lower() == "exdate" and c != "ExDate"]
                    if drop_raw_ex:
                        df = df.drop(columns=drop_raw_ex)
                    parsed_cols = _normalize_action_frame(
                        pd.DataFrame([parse_action_purpose(p) for p in df.get("subject", [])])
                    )
                    df = pd.concat([df.reset_index(drop=True), parsed_cols], axis=1)
                    frames.append(df)
                    self.state.record(dataset, key, "OK", len(df), resp.content, url)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("[NSE Corporate Actions %s %d] Failed: %s", idx_type, year, exc)

            if frames:
                upsert_parquet_partition(
                    _normalize_action_frame(pd.concat(frames, ignore_index=True)),
                    target,
                    dedup_cols=["symbol", "series", "ExDate", "subject"],
                    sort_cols=["symbol", "ExDate"],
                    row_group_size=2_000,
                )


SEC112A_FMV_COLUMNS: tuple[str, ...] = (
    "isin",
    "nse_symbol",
    "bse_code",
    "trade_date",
    "high_price_inr",
    "close_price_inr",
    "fmv_inr",
    "exchange_source",
)


def _find_col(df: pd.DataFrame, candidates: tuple[str, ...]) -> str | None:
    lookup = {str(c).strip().lower(): str(c) for c in df.columns}
    for cand in candidates:
        hit = lookup.get(cand.lower())
        if hit is not None:
            return hit
    return None


def _clean_positive_price(series: pd.Series) -> pd.Series:
    num = pd.to_numeric(series, errors="coerce").replace([np.inf, -np.inf], np.nan).astype("float64")
    return num.where(num > 0.0, np.nan)


def _extract_sec112a_exchange_frame(
    df: pd.DataFrame | None,
    *,
    exchange: str,
    trade_date: date,
) -> pd.DataFrame:
    cols = ["isin", "code", "high", "close", "eff_fmv"]
    if df is None or df.empty:
        return pd.DataFrame(columns=cols)

    work = df.copy()
    date_col = _find_col(work, ("date", "timestamp", "trade_date", "traddt"))
    if date_col is not None:
        parsed_dt = parse_dates_ist_naive(work[date_col]).dt.date
        work = work.loc[parsed_dt == trade_date].copy()
        if work.empty:
            return pd.DataFrame(columns=cols)

    isin_col = _find_col(work, ("isin", "isin_code", "isin number", "isin_no"))
    if isin_col is None:
        return pd.DataFrame(columns=cols)

    isin_s = work[isin_col].fillna("").astype(str).str.strip().str.upper()
    valid_isin = (isin_s != "") & (~isin_s.isin({"NAN", "NONE", "NULL", "NA"}))
    work = work.loc[valid_isin].copy()
    if work.empty:
        return pd.DataFrame(columns=cols)
    work["_isin"] = isin_s.loc[valid_isin]

    if exchange == "NSE":
        code_col = _find_col(work, ("nse_symbol", "symbol", "tckrsymb"))
    else:
        code_col = _find_col(work, ("bse_code", "sc_code", "scripcode", "instrumentid", "fininstrmid", "symbol"))

    if code_col is not None:
        code_s = (
            work[code_col]
            .map(lambda v: None if pd.isna(v) else re.sub(r"\.0$", "", str(v).strip()))
            .replace({"": None, "nan": None, "NaN": None, "None": None})
        )
        if exchange == "NSE":
            code_s = code_s.map(lambda v: v.upper() if isinstance(v, str) else None)
        work["_code"] = code_s
    else:
        work["_code"] = None

    high_col = _find_col(work, ("high", "high_price_inr", "hghpric"))
    close_col = _find_col(work, ("close", "close_price_inr", "clspric", "last"))

    work["_high"] = _clean_positive_price(work[high_col]) if high_col is not None else np.nan
    work["_close"] = _clean_positive_price(work[close_col]) if close_col is not None else np.nan
    work["_eff"] = work["_high"].where(work["_high"].notna(), work["_close"])
    work = work.loc[work["_eff"].notna() & (work["_eff"] > 0.0)].copy()
    if work.empty:
        return pd.DataFrame(columns=cols)

    # Prefer EQ series when picking representative symbol for an ISIN with multiple series
    series_col = _find_col(work, ("series",))
    if series_col is not None:
        work["_eq_rank"] = work[series_col].fillna("").astype(str).str.strip().str.upper().ne("EQ").astype(int)
        work = work.sort_values(["_isin", "_eq_rank"], kind="mergesort")

    grouped = (
        work.groupby("_isin", sort=False, as_index=False)
        .agg(
            code=("_code", "first"),
            high=("_high", "max"),
            close=("_close", "max"),
            eff_fmv=("_eff", "max"),
        )
        .rename(columns={"_isin": "isin"})
    )
    return grouped[cols]


def build_sec112a_fmv_2018(
    nse_bhav: pd.DataFrame,
    bse_bhav: pd.DataFrame | None = None,
    *,
    trade_date: date = date(2018, 1, 31),
) -> pd.DataFrame:
    """
    Compute official Indian IT Act Section 55(2)(ac) grandfathering FMV per ISIN as of 31-Jan-2018:
    `fmv_inr = max(nse_high, bse_high)` across NSE and BSE Bhavcopies (falling back to close
    only when high is missing, and never fabricating 0.0 for missing ISINs).
    """
    nse_agg = _extract_sec112a_exchange_frame(nse_bhav, exchange="NSE", trade_date=trade_date)
    bse_agg = _extract_sec112a_exchange_frame(bse_bhav, exchange="BSE", trade_date=trade_date)

    if nse_agg.empty and bse_agg.empty:
        return pd.DataFrame(columns=list(SEC112A_FMV_COLUMNS))

    merged = pd.merge(
        nse_agg.rename(
            columns={
                "code": "nse_symbol",
                "high": "nse_high",
                "close": "nse_close",
                "eff_fmv": "nse_eff",
            }
        ),
        bse_agg.rename(
            columns={
                "code": "bse_code",
                "high": "bse_high",
                "close": "bse_close",
                "eff_fmv": "bse_eff",
            }
        ),
        on="isin",
        how="outer",
    )

    has_nse = merged["nse_eff"].notna()
    has_bse = merged["bse_eff"].notna()

    high_arr = np.fmax(
        merged["nse_high"].to_numpy(dtype="float64"),
        merged["bse_high"].to_numpy(dtype="float64"),
    )
    close_arr = np.fmax(
        merged["nse_close"].to_numpy(dtype="float64"),
        merged["bse_close"].to_numpy(dtype="float64"),
    )
    fmv_arr = np.fmax(
        merged["nse_eff"].to_numpy(dtype="float64"),
        merged["bse_eff"].to_numpy(dtype="float64"),
    )

    exch_source = np.where(
        has_nse & has_bse,
        "NSE_BSE",
        np.where(has_nse, "NSE", "BSE"),
    )

    out = pd.DataFrame(
        {
            "isin": merged["isin"].astype(str),
            "nse_symbol": merged["nse_symbol"].where(merged["nse_symbol"].notna(), None),
            "bse_code": merged["bse_code"].where(merged["bse_code"].notna(), None),
            "trade_date": pd.Timestamp(trade_date),
            "high_price_inr": high_arr,
            "close_price_inr": close_arr,
            "fmv_inr": fmv_arr,
            "exchange_source": exch_source,
        }
    )
    out = out.loc[np.isfinite(out["fmv_inr"]) & (out["fmv_inr"] > 0.0)].copy()
    return out.sort_values("isin").reset_index(drop=True)[list(SEC112A_FMV_COLUMNS)]


def write_sec112a_fmv_2018(lake_root: Path, df: pd.DataFrame) -> Path:
    """Atomically upsert Section 112A 31-Jan-2018 FMV table into `reference/sec112a_fmv_2018.parquet`."""
    target = Path(lake_root) / "reference" / "sec112a_fmv_2018.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    if df is None or df.empty:
        if not target.exists():
            write_parquet_atomic(pd.DataFrame(columns=list(SEC112A_FMV_COLUMNS)), target)
        return target
    upsert_parquet_partition(
        df[list(SEC112A_FMV_COLUMNS)],
        target,
        dedup_cols=["isin"],
        sort_cols=["isin"],
    )
    return target
