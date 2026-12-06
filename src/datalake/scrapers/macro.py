from __future__ import annotations

import asyncio
import inspect
import io
import json
import logging
import math
import re
from collections.abc import Sequence
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import numpy as np
import pandas as pd

from datalake.config import LakeConfig, today_ist
from datalake.http_client import ResilientHTTPClient, SimpleHTTPResponse
from datalake.state import StateStore
from datalake.storage import (
    parse_dates_ist_naive,
    parse_indian_date,
    read_table_safe,
    upsert_parquet_partition,
    write_parquet_atomic,
)

logger = logging.getLogger("datalake.macro")

MACRO_UA = (
    "Mozilla/5.0 (compatible; Google-Agent; "
    "+https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
)

MACRO_HEADERS = {
    "User-Agent": MACRO_UA,
    "Accept": "text/csv,application/json,text/plain,*/*;q=0.8",
}

FRED_CSV_BASE = "https://fred.stlouisfed.org/graph/fredgraph.csv?id="
FRED_STALENESS_DAYS = 180
RBI_CURRENT_RATES_URL = "https://www.rbi.org.in/home.aspx"
_RBI_REPO_HTML_RE = re.compile(
    r"Policy\s+Repo\s+Rate[^0-9]{0,80}(\d{1,2}(?:\.\d{1,4})?)\s*%",
    re.IGNORECASE | re.DOTALL,
)

FRED_MACRO_SERIES: tuple[tuple[str, str, bool], ...] = (
    # (fred_series_id, output_column, require_positive)
    ("INDIRLTLT01STM", "India10Y_Pct", False),
    ("IRSTCI01INM156N", "IndiaShortRate_Pct", False),
    ("INTDSRINM193N", "RBIRepo_Pct", False),
    ("INDCPIALLMINMEI", "IndiaCPI_Index", True),
)

FX_VALUE_COLS = ("USDINR", "EURINR", "GBPINR", "JPYINR")
FX_OUTPUT_COLS = ["Date", "USDINR", "EURINR", "GBPINR", "JPYINR", "Source"]
MACRO_RATE_COLS = ("India10Y_Pct", "IndiaShortRate_Pct", "RBIRepo_Pct", "IndiaCPI_Index")
MACRO_OUTPUT_COLS = [
    "Date",
    "India10Y_Pct",
    "IndiaShortRate_Pct",
    "RBIRepo_Pct",
    "IndiaCPI_Index",
    "Source",
]


def _parse_fred_csv(csv_text: str, col_name: str, require_positive: bool = False) -> pd.DataFrame:
    """Parse a FRED fredgraph CSV (observation_date,<SERIES>) into [Date, col_name]."""
    if not csv_text or csv_text.lstrip().startswith("<"):
        return pd.DataFrame(columns=["Date", col_name])
    try:
        raw = pd.read_csv(io.StringIO(csv_text), on_bad_lines="skip")
    except Exception:  # noqa: BLE001
        return pd.DataFrame(columns=["Date", col_name])
    if raw.empty or raw.shape[1] < 2:
        return pd.DataFrame(columns=["Date", col_name])

    date_col = raw.columns[0]
    val_col = raw.columns[1]
    out = pd.DataFrame({
        "Date": pd.to_datetime(raw[date_col].astype(str).str.strip(), errors="coerce"),
        col_name: pd.to_numeric(raw[val_col], errors="coerce").replace([np.inf, -np.inf], np.nan),
    })
    if require_positive:
        out[col_name] = out[col_name].where(out[col_name] > 0.0, np.nan)
    out = out.dropna(subset=["Date", col_name])
    if out.empty:
        return pd.DataFrame(columns=["Date", col_name])
    return out.drop_duplicates(subset=["Date"], keep="last").sort_values("Date").reset_index(drop=True)


def _parse_frankfurter_fx(payload: dict, source_label: str = "ECB_Frankfurter") -> pd.DataFrame:
    """
    Convert a Frankfurter/ECB JSON payload (base EUR or USD) into clean INR cross-rates:
    Date, USDINR, EURINR, GBPINR, JPYINR, Source.
    """
    if not isinstance(payload, dict):
        return pd.DataFrame(columns=FX_OUTPUT_COLS)
    rates_map = payload.get("rates")
    if not isinstance(rates_map, dict) or not rates_map:
        return pd.DataFrame(columns=FX_OUTPUT_COLS)

    base = str(payload.get("base", "EUR")).upper()

    def _cross(ccy: str, rates: dict, inr_rate: float) -> float:
        if ccy == base:
            return inr_rate
        val = rates.get(ccy)
        if val is None:
            return float("nan")
        try:
            vf = float(val)
        except (TypeError, ValueError):
            return float("nan")
        if not np.isfinite(vf) or vf <= 0.0:
            return float("nan")
        return inr_rate / vf

    rows: list[dict] = []
    for dt_str, r in rates_map.items():
        if not isinstance(r, dict):
            continue
        inr = r.get("INR")
        if inr is None:
            continue
        try:
            inr_f = float(inr)
        except (TypeError, ValueError):
            continue
        if not np.isfinite(inr_f) or inr_f <= 0.0:
            continue

        rows.append({
            "Date": dt_str,
            "USDINR": _cross("USD", r, inr_f),
            "EURINR": _cross("EUR", r, inr_f),
            "GBPINR": _cross("GBP", r, inr_f),
            "JPYINR": _cross("JPY", r, inr_f),
            "Source": source_label,
        })

    if not rows:
        return pd.DataFrame(columns=FX_OUTPUT_COLS)

    df = pd.DataFrame(rows)
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    df = df.dropna(subset=["Date"])
    for col in FX_VALUE_COLS:
        s = pd.to_numeric(df[col], errors="coerce").replace([np.inf, -np.inf], np.nan)
        df[col] = s.where(s > 0.0, np.nan)
    df = df.dropna(subset=list(FX_VALUE_COLS))
    if df.empty:
        return pd.DataFrame(columns=FX_OUTPUT_COLS)
    return (
        df[FX_OUTPUT_COLS]
        .drop_duplicates(subset=["Date"], keep="last")
        .sort_values("Date")
        .reset_index(drop=True)
    )


def check_fred_series_staleness(
    df: pd.DataFrame,
    series_id: str = "INTDSRINM193N",
    max_age_days: int = FRED_STALENESS_DAYS,
    as_of: date | None = None,
) -> bool:
    """Return True and emit a warning when the latest observation in `df` is older than `max_age_days`."""
    if df is None or df.empty or "Date" not in df.columns:
        logger.warning(
            "[Macro FRED %s] Series has no observations (exceeds %d-day freshness threshold).",
            series_id,
            max_age_days,
        )
        return True
    latest_ts = pd.to_datetime(df["Date"], errors="coerce").dropna().max()
    if pd.isna(latest_ts):
        logger.warning("[Macro FRED %s] Series has no valid observation dates.", series_id)
        return True
    ref_date = as_of or today_ist()
    age_days = (ref_date - latest_ts.date()).days
    if age_days > max_age_days:
        logger.warning(
            "[Macro FRED %s] Latest observation %s is %d days old (>%d days); "
            "FRED discount/repo feed may be stale — verifying official RBI policy repo rate.",
            series_id,
            latest_ts.date().isoformat(),
            age_days,
            max_age_days,
        )
        return True
    return False


def parse_rbi_policy_rate(
    payload: str | bytes | dict | list | None,
    as_of: date | None = None,
) -> tuple[date, float] | None:
    """
    Parse the official RBI Policy Repo Rate from an RBI HTML page or JSON payload.
    Returns `(observation_date, rate_pct)` when valid (0 < rate < 50), or `None` gracefully.
    """
    if payload is None:
        return None
    ref_date = as_of or today_ist()

    def _valid_rate(val: object) -> float | None:
        try:
            f = float(str(val).replace("%", "").strip())
        except (TypeError, ValueError):
            return None
        return f if (np.isfinite(f) and 0.0 < f < 50.0) else None

    def _parse_obs_date(val: object) -> date:
        if isinstance(val, date):
            return val
        if val:
            ts = pd.to_datetime(str(val), errors="coerce")
            if pd.notna(ts):
                return ts.date()
        return ref_date

    data_obj: object = payload
    if isinstance(payload, (bytes, bytearray)):
        payload = payload.decode("utf-8", errors="replace")
        data_obj = payload

    if isinstance(payload, str):
        stripped = payload.strip()
        if not stripped:
            return None
        if stripped.startswith(("{", "[")):
            try:
                data_obj = json.loads(stripped)
            except Exception as exc:  # noqa: BLE001
                logger.debug("[Macro RBI] JSON decode fallback to HTML regex: %s", exc)
                data_obj = stripped
        else:
            m = _RBI_REPO_HTML_RE.search(stripped)
            if not m:
                return None
            rate = _valid_rate(m.group(1))
            return (ref_date, rate) if rate is not None else None

    if isinstance(data_obj, dict):
        for key in ("PolicyRepoRate", "policy_repo_rate", "Policy Repo Rate", "repo_rate", "RepoRate"):
            if key in data_obj:
                rate = _valid_rate(data_obj[key])
                if rate is not None:
                    obs_dt = _parse_obs_date(
                        data_obj.get("Date") or data_obj.get("date") or data_obj.get("as_of")
                    )
                    return (obs_dt, rate)
        for nested_key in ("rates", "data", "items"):
            nested = data_obj.get(nested_key)
            if isinstance(nested, (dict, list)):
                res = parse_rbi_policy_rate(nested, as_of=ref_date)
                if res is not None:
                    return res
    elif isinstance(data_obj, list):
        for item in data_obj:
            if not isinstance(item, dict):
                continue
            label = str(item.get("name") or item.get("indicator") or item.get("label") or "").lower()
            if "repo" in label and "reverse" not in label:
                rate = _valid_rate(item.get("value") or item.get("rate"))
                if rate is not None:
                    obs_dt = _parse_obs_date(item.get("date") or item.get("Date") or item.get("as_of"))
                    return (obs_dt, rate)
            res = parse_rbi_policy_rate(item, as_of=ref_date)
            if res is not None:
                return res
    return None


class MacroScraper:
    """
    Zero-auth public macro, FX, and India sovereign/policy rates scraper:
      1. FX INR Cross-Rates (`macro/fx_rates_inr.parquet`):
         ECB/Frankfurter daily USD/INR, EUR/INR, GBP/INR, JPY/INR (2000–Present),
         with FRED `DEXINUS` fallback for USD/INR.
      2. India Macro & Sovereign Rates (`macro/india_macro_rates.parquet`):
         FRED monthly series (`INDIRLTLT01STM`, `IRSTCI01INM156N`, `INTDSRINM193N`, `INDCPIALLMINMEI`).
    """

    def __init__(self, http: ResilientHTTPClient, state: StateStore, cfg: LakeConfig):
        self.http = http
        self.state = state
        self.cfg = cfg

    async def _fetch_public(self, url: str, timeout: float = 30.0) -> SimpleHTTPResponse:
        """
        Fetch a public zero-auth endpoint. Uses httpx directly for FRED (whose CDN resets
        curl_cffi TLS impersonation) while remaining 100% compatible with mocked HTTP stubs.
        """
        httpx_client = getattr(self.http, "client", None)
        prefer_httpx = httpx_client is not None and "fred.stlouisfed.org" in url

        if prefer_httpx:
            try:
                r = await httpx_client.get(url, headers=MACRO_HEADERS, timeout=timeout)
                return SimpleHTTPResponse(r.status_code, r.content, dict(r.headers))
            except Exception as exc:  # noqa: BLE001
                logger.debug("[Macro httpx %s] %s", url, exc)

        try:
            resp = await self.http.get(url, headers=MACRO_HEADERS, timeout=timeout, fallback_proxy=False)
            if resp.status_code == 200:
                return resp
            if httpx_client is not None and not prefer_httpx:
                r = await httpx_client.get(url, headers=MACRO_HEADERS, timeout=timeout)
                return SimpleHTTPResponse(r.status_code, r.content, dict(r.headers))
            return resp
        except Exception:
            if httpx_client is not None and not prefer_httpx:
                r = await httpx_client.get(url, headers=MACRO_HEADERS, timeout=timeout)
                return SimpleHTTPResponse(r.status_code, r.content, dict(r.headers))
            raise

    async def sync_fx_rates(self, start_year: int = 2000) -> pd.DataFrame:
        """Sync daily INR FX cross-rates (USDINR, EURINR, GBPINR, JPYINR) to `macro/fx_rates_inr.parquet`."""
        start_str = f"{int(start_year)}-01-01"
        start_ts = pd.Timestamp(start_str)
        mirrors = (
            f"https://api.frankfurter.app/{start_str}..?from=EUR&to=INR,USD,GBP,JPY",
            f"https://api.frankfurter.dev/v1/{start_str}..?base=EUR&symbols=INR,USD,GBP,JPY",
        )

        df = pd.DataFrame(columns=FX_OUTPUT_COLS)
        used_url = mirrors[0]
        raw_bytes: bytes | None = None

        for url in mirrors:
            try:
                resp = await self._fetch_public(url, timeout=45.0)
                if resp.status_code == 200 and resp.text.lstrip().startswith("{"):
                    payload = json.loads(resp.text)
                    parsed = _parse_frankfurter_fx(payload, source_label="ECB_Frankfurter")
                    if not parsed.empty:
                        df = parsed
                        used_url = url
                        raw_bytes = resp.content
                        break
            except Exception as exc:  # noqa: BLE001
                logger.warning("[Macro FX %s] Fetch failed: %s", url, exc)

        # Fallback to FRED DEXINUS if Frankfurter/ECB is unreachable
        if df.empty:
            fred_url = f"{FRED_CSV_BASE}DEXINUS"
            try:
                resp = await self._fetch_public(fred_url, timeout=45.0)
                if resp.status_code == 200:
                    f_df = _parse_fred_csv(resp.text, "USDINR", require_positive=True)
                    if not f_df.empty:
                        f_df["EURINR"] = np.nan
                        f_df["GBPINR"] = np.nan
                        f_df["JPYINR"] = np.nan
                        f_df["Source"] = "FRED_DEXINUS"
                        df = f_df[FX_OUTPUT_COLS]
                        used_url = fred_url
                        raw_bytes = resp.content
            except Exception as exc:  # noqa: BLE001
                logger.warning("[Macro FX FRED DEXINUS] Fallback failed: %s", exc)

        if df.empty:
            return pd.DataFrame(columns=FX_OUTPUT_COLS)

        df = df[df["Date"] >= start_ts].copy()
        if df.empty:
            return pd.DataFrame(columns=FX_OUTPUT_COLS)

        df = df.drop_duplicates(subset=["Date"], keep="last").sort_values("Date").reset_index(drop=True)
        target = self.cfg.root_dir / "macro" / "fx_rates_inr.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        upsert_parquet_partition(df, target, dedup_cols=["Date"], sort_cols=["Date"])

        max_dt = df["Date"].max().date().isoformat()
        self.state.record("macro_fx_rates", max_dt, "OK", len(df), raw_bytes, used_url)
        logger.info("[Macro FX] Saved %d rows (%s to %s) from %s", len(df), df["Date"].min().date(), max_dt, used_url)
        return df

    async def sync_india_macro_rates(self, start_year: int = 2000) -> pd.DataFrame:
        """
        Sync India 10Y G-Sec yield, short-term/call rate, RBI discount/repo rate, and CPI index
        from FRED public CSV endpoints to `macro/india_macro_rates.parquet`.
        """
        start_ts = pd.Timestamp(f"{int(start_year)}-01-01")

        async def _fetch_series(series_id: str, col_name: str, req_pos: bool) -> pd.DataFrame:
            url = f"{FRED_CSV_BASE}{series_id}"
            try:
                resp = await self._fetch_public(url, timeout=45.0)
                if resp.status_code != 200:
                    logger.warning("[Macro FRED %s] HTTP %s", series_id, resp.status_code)
                    return pd.DataFrame(columns=["Date", col_name])
                return _parse_fred_csv(resp.text, col_name, require_positive=req_pos)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[Macro FRED %s] Failed: %s", series_id, exc)
                return pd.DataFrame(columns=["Date", col_name])

        frames = list(
            await asyncio.gather(
                *[_fetch_series(sid, col, req_pos) for sid, col, req_pos in FRED_MACRO_SERIES]
            )
        )

        for idx, (sid, col, _req_pos) in enumerate(FRED_MACRO_SERIES):
            if sid == "INTDSRINM193N" and check_fred_series_staleness(frames[idx], series_id=sid):
                rbi_obs = await self.fetch_rbi_policy_rate()
                if rbi_obs is not None:
                    rbi_dt, rbi_rate = rbi_obs
                    rbi_ts = pd.Timestamp(rbi_dt)
                    existing = frames[idx]
                    if existing.empty or rbi_ts > pd.to_datetime(existing["Date"], errors="coerce").max():
                        rbi_row = pd.DataFrame({"Date": [rbi_ts], col: [rbi_rate]})
                        frames[idx] = (
                            pd.concat([existing, rbi_row], ignore_index=True)
                            .drop_duplicates(subset=["Date"], keep="last")
                            .sort_values("Date")
                            .reset_index(drop=True)
                        )

        merged: pd.DataFrame | None = None
        for f in frames:
            if f.empty:
                continue
            merged = f if merged is None else pd.merge(merged, f, on="Date", how="outer")

        if merged is None or merged.empty:
            return pd.DataFrame(columns=MACRO_OUTPUT_COLS)

        for col in MACRO_RATE_COLS:
            if col not in merged.columns:
                merged[col] = np.nan
            else:
                merged[col] = pd.to_numeric(merged[col], errors="coerce").replace([np.inf, -np.inf], np.nan)

        merged = merged[merged["Date"] >= start_ts].copy()
        merged = merged.dropna(subset=list(MACRO_RATE_COLS), how="all")
        if merged.empty:
            return pd.DataFrame(columns=MACRO_OUTPUT_COLS)

        merged["Source"] = "FRED"
        merged = (
            merged[MACRO_OUTPUT_COLS]
            .drop_duplicates(subset=["Date"], keep="last")
            .sort_values("Date")
            .reset_index(drop=True)
        )

        target = self.cfg.root_dir / "macro" / "india_macro_rates.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        upsert_parquet_partition(merged, target, dedup_cols=["Date"], sort_cols=["Date"])

        max_dt = merged["Date"].max().date().isoformat()
        self.state.record(
            "macro_india_rates",
            max_dt,
            "OK",
            len(merged),
            source_url=f"{FRED_CSV_BASE}INDIRLTLT01STM",
        )
        logger.info(
            "[Macro India Rates] Saved %d monthly rows (%s to %s)",
            len(merged),
            merged["Date"].min().date(),
            max_dt,
        )
        return merged

    async def fetch_rbi_policy_rate(self, url: str = RBI_CURRENT_RATES_URL) -> tuple[date, float] | None:
        """Fetch and parse the latest official RBI Policy Repo Rate; falls back gracefully to None."""
        try:
            resp = await self._fetch_public(url, timeout=20.0)
            if resp.status_code != 200:
                logger.debug("[Macro RBI] HTTP %s from %s", resp.status_code, url)
                return None
            return parse_rbi_policy_rate(resp.text)
        except Exception as exc:  # noqa: BLE001
            logger.debug("[Macro RBI] Fetch failed for %s: %s", url, exc)
            return None

    async def sync_all(self, start_year: int = 2000) -> dict[str, int]:
        """Convenience wrapper to sync both FX rates and India macro rates."""
        fx_df, rates_df = await asyncio.gather(
            self.sync_fx_rates(start_year=start_year),
            self.sync_india_macro_rates(start_year=start_year),
        )
        return {
            "fx_rows": len(fx_df),
            "macro_rate_rows": len(rates_df),
            "as_of": today_ist().isoformat(),
        }


SOVEREIGN_YIELD_CURVE_COLS: list[str] = [
    "date",
    "tenor",
    "tenor_years",
    "yield_pct",
    "source",
    "as_of_utc",
]

INDIA_CPI_COLS: list[str] = [
    "period_month",
    "cpi_combined",
    "yoy_inflation_pct",
    "provisional",
    "source",
]

_TENOR_RE = re.compile(
    r"^([+-]?\d+(?:\.\d+)?)\s*(D|DAY|DAYS|M|MO|MON|MONTH|MONTHS|Y|YR|YRS|YEAR|YEARS)?$",
    re.IGNORECASE,
)

_PROVISIONAL_MARK_RE = re.compile(r"\(\s*p\s*\)|\*\s*$", re.IGNORECASE)

_MONTH_NAME_MAP: dict[str, int] = {
    "jan": 1, "january": 1,
    "feb": 2, "february": 2,
    "mar": 3, "march": 3,
    "apr": 4, "april": 4,
    "may": 5,
    "jun": 6, "june": 6,
    "jul": 7, "july": 7,
    "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9,
    "oct": 10, "october": 10,
    "nov": 11, "november": 11,
    "dec": 12, "december": 12,
}


def _empty_yield_curve_df() -> pd.DataFrame:
    df = pd.DataFrame(columns=SOVEREIGN_YIELD_CURVE_COLS)
    df["date"] = pd.to_datetime(df["date"])
    df["tenor_years"] = df["tenor_years"].astype("float64")
    df["yield_pct"] = df["yield_pct"].astype("float64")
    return df


def _empty_cpi_df() -> pd.DataFrame:
    df = pd.DataFrame(columns=INDIA_CPI_COLS)
    df["period_month"] = pd.to_datetime(df["period_month"])
    df["cpi_combined"] = df["cpi_combined"].astype("float64")
    df["yoy_inflation_pct"] = df["yoy_inflation_pct"].astype("float64")
    df["provisional"] = df["provisional"].astype(bool)
    return df


def _parse_tenor(raw: object) -> tuple[str, float] | None:
    """Parse a tenor label (e.g. `91D`, `182D`, `364D`, `1Y`, `10Y`, `6M`, `5.0`) -> (canonical_tenor, tenor_years)."""
    if raw is None or raw is pd.NA or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float, np.number)):
        val = float(raw)
        if not math.isfinite(val) or val <= 0.0:
            return None
        label = f"{int(val)}Y" if val.is_integer() else f"{val:g}Y"
        return label, val

    s = re.sub(r"\s+", " ", str(raw)).strip()
    if not s or s.lower() in ("nan", "inf", "-inf", "+inf", "infinity", "-infinity", "none", "na", "n/a", "-"):
        return None
    m = _TENOR_RE.match(s)
    if not m:
        return None
    try:
        val = float(m.group(1))
    except ValueError:
        return None
    if not math.isfinite(val) or val <= 0.0:
        return None

    unit = (m.group(2) or "Y").upper()
    num_str = str(int(val)) if val.is_integer() else f"{val:g}"
    if unit.startswith("D"):
        return f"{num_str}D", val / 365.0
    if unit.startswith("M"):
        return f"{num_str}M", val / 12.0
    return f"{num_str}Y", val


def _clean_float(val: object) -> float:
    if val is None or val is pd.NA or isinstance(val, bool):
        return float("nan")
    if isinstance(val, (int, float, np.number)):
        f = float(val)
        return f if math.isfinite(f) else float("nan")
    s = _PROVISIONAL_MARK_RE.sub("", str(val)).replace("%", "").replace(",", "").strip()
    if not s or s.lower() in ("-", "--", "na", "n/a", "nil", "none", "nan"):
        return float("nan")
    try:
        f = float(s)
        return f if math.isfinite(f) else float("nan")
    except ValueError:
        return float("nan")


def _find_csv_col(columns: list[str], exact_or_sub: tuple[str, ...]) -> str | None:
    norm_map = {re.sub(r"\s+", " ", str(c)).strip().lower(): c for c in columns}
    for cand in exact_or_sub:
        if cand in norm_map:
            return norm_map[cand]
    for cand in exact_or_sub:
        for norm_name, orig in norm_map.items():
            if cand in norm_name:
                return orig
    return None


def parse_fbil_yield_curve_csv(csv_text: str, *, source: str = "FBIL_GSEC") -> pd.DataFrame:
    """
    Parse official FBIL/RBI G-Sec yield curve CSV (long or wide format) into exact columns:
    `date`, `tenor`, `tenor_years`, `yield_pct`, `source`, `as_of_utc`.
    Rejects non-finite and non-positive tenors as well as non-finite yields.
    """
    if not csv_text or csv_text.lstrip().startswith("<"):
        return _empty_yield_curve_df()
    try:
        raw = pd.read_csv(io.StringIO(csv_text), on_bad_lines="skip")
    except (ValueError, pd.errors.ParserError, pd.errors.EmptyDataError):
        return _empty_yield_curve_df()
    if raw.empty or raw.shape[1] < 2:
        return _empty_yield_curve_df()

    raw.columns = [str(c).strip() for c in raw.columns]
    cols = list(raw.columns)

    date_col = _find_csv_col(cols, ("date", "valuation date", "as of date", "trade date", "business date")) or cols[0]
    tenor_col = _find_csv_col(cols, ("tenor", "residual maturity", "maturity", "term", "tenor_years"))
    yield_col = _find_csv_col(
        cols,
        ("yield_pct", "yield (%)", "yield", "par yield (%)", "par yield", "zero coupon yield", "ytm", "rate (%)", "rate"),
    )
    as_of_col = _find_csv_col(cols, ("as_of_utc", "as of utc"))
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    records: list[dict[str, object]] = []

    if tenor_col is not None and yield_col is not None and tenor_col != yield_col:
        # Long format
        for row in raw.itertuples(index=False):
            rd = dict(zip(cols, row))
            dt = parse_indian_date(rd.get(date_col))
            if pd.isna(dt):
                continue
            parsed_tenor = _parse_tenor(rd.get(tenor_col))
            if parsed_tenor is None:
                continue
            tenor_label, tenor_yrs = parsed_tenor
            yld = _clean_float(rd.get(yield_col))
            if not math.isfinite(yld):
                continue
            as_of_val = str(rd.get(as_of_col) or "").strip() if as_of_col else ""
            records.append({
                "date": dt.normalize(),
                "tenor": tenor_label,
                "tenor_years": float(tenor_yrs),
                "yield_pct": float(yld),
                "source": source,
                "as_of_utc": as_of_val or now_utc,
            })
    else:
        # Wide format: columns other than date/source/as_of_utc represent tenors
        skip_cols = {date_col}
        if as_of_col:
            skip_cols.add(as_of_col)
        src_col = _find_csv_col(cols, ("source",))
        if src_col:
            skip_cols.add(src_col)

        tenor_cols: list[tuple[str, str, float]] = []
        for c in cols:
            if c in skip_cols:
                continue
            parsed_tenor = _parse_tenor(c)
            if parsed_tenor is not None:
                tenor_cols.append((c, parsed_tenor[0], parsed_tenor[1]))

        if not tenor_cols:
            return _empty_yield_curve_df()

        for row in raw.itertuples(index=False):
            rd = dict(zip(cols, row))
            dt = parse_indian_date(rd.get(date_col))
            if pd.isna(dt):
                continue
            as_of_val = str(rd.get(as_of_col) or "").strip() if as_of_col else ""
            for orig_col, tenor_label, tenor_yrs in tenor_cols:
                yld = _clean_float(rd.get(orig_col))
                if not math.isfinite(yld):
                    continue
                records.append({
                    "date": dt.normalize(),
                    "tenor": tenor_label,
                    "tenor_years": float(tenor_yrs),
                    "yield_pct": float(yld),
                    "source": source,
                    "as_of_utc": as_of_val or now_utc,
                })

    if not records:
        return _empty_yield_curve_df()

    out = pd.DataFrame(records, columns=SOVEREIGN_YIELD_CURVE_COLS)
    out["date"] = pd.to_datetime(out["date"]).dt.normalize()
    out["tenor_years"] = pd.to_numeric(out["tenor_years"], errors="coerce").astype("float64")
    out["yield_pct"] = pd.to_numeric(out["yield_pct"], errors="coerce").astype("float64")
    out = out[np.isfinite(out["tenor_years"]) & (out["tenor_years"] > 0.0) & np.isfinite(out["yield_pct"])].copy()
    if out.empty:
        return _empty_yield_curve_df()

    return (
        out.drop_duplicates(subset=["date", "tenor"], keep="last")
        .sort_values(["date", "tenor_years", "tenor"])
        .reset_index(drop=True)
    )


def write_sovereign_yield_curve(lake_root: Path, df: pd.DataFrame) -> Path:
    """Atomically upsert sovereign yield curve rows into `macro/sovereign_yield_curve.parquet` keyed on `["date", "tenor"]`."""
    target = Path(lake_root) / "macro" / "sovereign_yield_curve.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    if df is None or df.empty:
        if not target.exists():
            write_parquet_atomic(_empty_yield_curve_df(), target)
        return target

    out = df[SOVEREIGN_YIELD_CURVE_COLS].copy()
    out["date"] = pd.to_datetime(out["date"]).dt.normalize()
    out["tenor_years"] = pd.to_numeric(out["tenor_years"], errors="coerce").astype("float64")
    out["yield_pct"] = pd.to_numeric(out["yield_pct"], errors="coerce").astype("float64")
    out = out[np.isfinite(out["tenor_years"]) & (out["tenor_years"] > 0.0) & np.isfinite(out["yield_pct"])].copy()
    if out.empty:
        if not target.exists():
            write_parquet_atomic(_empty_yield_curve_df(), target)
        return target

    upsert_parquet_partition(
        out,
        target,
        dedup_cols=["date", "tenor"],
        sort_cols=["date", "tenor_years", "tenor"],
    )
    return target


def _parse_month_num(raw: object) -> int | None:
    s = _PROVISIONAL_MARK_RE.sub("", str(raw or "")).strip()
    if not s:
        return None
    low = s.lower()
    if low in _MONTH_NAME_MAP:
        return _MONTH_NAME_MAP[low]
    try:
        m = int(float(s))
        return m if 1 <= m <= 12 else None
    except ValueError:
        return None


def _parse_provisional_flag(raw: object, *text_hints: object) -> bool:
    for hint in text_hints:
        if hint is not None and _PROVISIONAL_MARK_RE.search(str(hint)):
            return True
    if raw is None or raw is pd.NA:
        return False
    if isinstance(raw, bool):
        return raw
    s = str(raw).strip().lower()
    return s in ("p", "prov", "provisional", "true", "1", "yes", "y", "quick", "qe")


def parse_mospi_cpi_csv(csv_text: str, *, source: str = "MOSPI_CPI") -> pd.DataFrame:
    """
    Parse official MoSPI All-India Combined CPI CSV into exact columns:
    `period_month` (first of month), `cpi_combined` (float64), `yoy_inflation_pct` (float64),
    `provisional` (bool), `source`.
    Computes missing `yoy_inflation_pct` via exact calendar 12-month lag lookup and NEVER
    silently forward-fills missing months.
    """
    if not csv_text or csv_text.lstrip().startswith("<"):
        return _empty_cpi_df()
    try:
        raw = pd.read_csv(io.StringIO(csv_text), on_bad_lines="skip")
    except (ValueError, pd.errors.ParserError, pd.errors.EmptyDataError):
        return _empty_cpi_df()
    if raw.empty or raw.shape[1] < 2:
        return _empty_cpi_df()

    raw.columns = [str(c).strip() for c in raw.columns]
    cols = list(raw.columns)

    year_col = _find_csv_col(cols, ("year",))
    month_col = _find_csv_col(cols, ("month",))
    period_col = _find_csv_col(cols, ("period_month", "period", "month-year", "date"))
    cpi_col = _find_csv_col(
        cols,
        ("cpi_combined", "cpi combined", "all india combined", "all-india combined", "combined", "index", "cpi"),
    )
    yoy_col = _find_csv_col(
        cols,
        ("yoy_inflation_pct", "yoy inflation (%)", "yoy inflation", "yoy", "combined inflation", "inflation (%)", "inflation"),
    )
    prov_col = _find_csv_col(cols, ("provisional", "status", "flag"))

    if cpi_col is None:
        return _empty_cpi_df()

    records: list[dict[str, object]] = []
    for row in raw.itertuples(index=False):
        rd = dict(zip(cols, row))
        period_ts: pd.Timestamp | None = None
        hint_period = None

        if year_col is not None and month_col is not None and year_col != month_col:
            hint_period = rd.get(month_col)
            try:
                yr = int(float(str(rd.get(year_col, "")).strip()))
            except ValueError:
                yr = -1
            mo = _parse_month_num(rd.get(month_col))
            if 1900 <= yr <= 2200 and mo is not None:
                period_ts = pd.Timestamp(yr, mo, 1)
        elif period_col is not None:
            hint_period = rd.get(period_col)
            cleaned_p = _PROVISIONAL_MARK_RE.sub("", str(hint_period or "")).strip()
            ts = parse_indian_date(cleaned_p)
            if pd.notna(ts):
                period_ts = pd.Timestamp(ts.year, ts.month, 1)

        if period_ts is None:
            continue

        raw_cpi = rd.get(cpi_col)
        cpi_val = _clean_float(raw_cpi)
        if not math.isfinite(cpi_val) or cpi_val <= 0.0:
            continue

        yoy_val = _clean_float(rd.get(yoy_col)) if yoy_col is not None else float("nan")
        prov_flag = _parse_provisional_flag(rd.get(prov_col) if prov_col else None, raw_cpi, hint_period)

        records.append({
            "period_month": period_ts,
            "cpi_combined": float(cpi_val),
            "yoy_inflation_pct": float(yoy_val),
            "provisional": bool(prov_flag),
            "source": source,
        })

    if not records:
        return _empty_cpi_df()

    out = pd.DataFrame(records, columns=INDIA_CPI_COLS)
    out["period_month"] = pd.to_datetime(out["period_month"]).dt.normalize()
    out["cpi_combined"] = pd.to_numeric(out["cpi_combined"], errors="coerce").astype("float64")
    out["yoy_inflation_pct"] = pd.to_numeric(out["yoy_inflation_pct"], errors="coerce").astype("float64")
    out["provisional"] = out["provisional"].astype(bool)
    out = (
        out.drop_duplicates(subset=["period_month"], keep="last")
        .sort_values("period_month")
        .reset_index(drop=True)
    )

    # Compute YoY inflation strictly from exact calendar t-12m lag (never shift(12) or forward-fill)
    cpi_by_month: dict[tuple[int, int], float] = {
        (int(ts.year), int(ts.month)): float(val)
        for ts, val in zip(out["period_month"], out["cpi_combined"])
    }
    computed_yoy: list[float] = []
    for ts, cpi_val, existing_yoy in zip(out["period_month"], out["cpi_combined"], out["yoy_inflation_pct"]):
        if math.isfinite(existing_yoy):
            computed_yoy.append(float(existing_yoy))
            continue
        prev = cpi_by_month.get((int(ts.year) - 1, int(ts.month)))
        if prev is not None and math.isfinite(prev) and prev > 0.0:
            computed_yoy.append(((float(cpi_val) / prev) - 1.0) * 100.0)
        else:
            computed_yoy.append(float("nan"))

    out["yoy_inflation_pct"] = pd.Series(computed_yoy, dtype="float64")
    return out[INDIA_CPI_COLS]


def write_india_cpi(lake_root: Path, df: pd.DataFrame) -> Path:
    """Atomically upsert MoSPI India CPI rows into `macro/india_cpi.parquet` keyed on `["period_month"]`."""
    target = Path(lake_root) / "macro" / "india_cpi.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    if df is None or df.empty:
        if not target.exists():
            write_parquet_atomic(_empty_cpi_df(), target)
        return target

    out = df[INDIA_CPI_COLS].copy()
    out["period_month"] = parse_dates_ist_naive(out["period_month"]).map(
        lambda ts: pd.Timestamp(ts.year, ts.month, 1) if pd.notna(ts) else pd.NaT
    )
    out = out.dropna(subset=["period_month"]).copy()
    out["cpi_combined"] = pd.to_numeric(out["cpi_combined"], errors="coerce").astype("float64")
    out["yoy_inflation_pct"] = pd.to_numeric(out["yoy_inflation_pct"], errors="coerce").astype("float64")
    out["provisional"] = out["provisional"].astype(bool)

    if out["yoy_inflation_pct"].isna().any() and target.exists():
        try:
            existing = read_table_safe(target)
        except Exception:  # noqa: BLE001
            existing = pd.DataFrame()
        cpi_by_month: dict[tuple[int, int], float] = {}
        if not existing.empty and {"period_month", "cpi_combined"}.issubset(existing.columns):
            ex_pm = pd.to_datetime(existing["period_month"], errors="coerce")
            ex_cpi = pd.to_numeric(existing["cpi_combined"], errors="coerce")
            for ts, val in zip(ex_pm, ex_cpi):
                if pd.notna(ts) and math.isfinite(float(val)) and float(val) > 0.0:
                    cpi_by_month[(int(ts.year), int(ts.month))] = float(val)
        for ts, val in zip(out["period_month"], out["cpi_combined"]):
            if pd.notna(ts) and math.isfinite(float(val)) and float(val) > 0.0:
                cpi_by_month[(int(ts.year), int(ts.month))] = float(val)
        recomputed: list[float] = []
        for ts, cpi_val, cur_yoy in zip(out["period_month"], out["cpi_combined"], out["yoy_inflation_pct"]):
            if math.isfinite(float(cur_yoy)):
                recomputed.append(float(cur_yoy))
            else:
                prev = cpi_by_month.get((int(ts.year) - 1, int(ts.month)))
                if prev is not None and math.isfinite(prev) and prev > 0.0 and math.isfinite(float(cpi_val)):
                    recomputed.append(((float(cpi_val) / prev) - 1.0) * 100.0)
                else:
                    recomputed.append(float("nan"))
        out["yoy_inflation_pct"] = pd.Series(recomputed, index=out.index, dtype="float64")

    upsert_parquet_partition(
        out,
        target,
        dedup_cols=["period_month"],
        sort_cols=["period_month"],
    )
    return target


OFFICIAL_FBIL_OR_RBI_DOMAINS: tuple[str, ...] = ("fbil.org.in", "rbi.org.in")
OFFICIAL_MOSPI_OR_RBI_DOMAINS: tuple[str, ...] = ("mospi.gov.in", "rbi.org.in")


def is_official_fbil_or_rbi_url(url: str) -> bool:
    """Return True strictly when `url` is an https:// URL hosted on an official FBIL (`fbil.org.in`) or RBI (`rbi.org.in`) domain."""
    parsed = urlparse(str(url or "").strip())
    if parsed.scheme.lower() != "https":
        return False
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return False
    return any(host == dom or host.endswith(f".{dom}") for dom in OFFICIAL_FBIL_OR_RBI_DOMAINS)


def is_official_mospi_or_rbi_url(url: str) -> bool:
    """Return True strictly when `url` is an https:// URL hosted on an official MoSPI (`mospi.gov.in`) or RBI (`rbi.org.in`) domain."""
    parsed = urlparse(str(url or "").strip())
    if parsed.scheme.lower() != "https":
        return False
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return False
    return any(host == dom or host.endswith(f".{dom}") for dom in OFFICIAL_MOSPI_OR_RBI_DOMAINS)


FBIL_YIELD_CURVE_URLS: tuple[str, ...] = (
    "https://www.fbil.org.in/uploads/gsec/FBIL_GSec_Par_Yield_Curve.csv",
    "https://www.fbil.org.in/uploads/tbill/FBIL_TBill_Curve.csv",
    "https://data.rbi.org.in/DBIE/gsec_yield_curve.csv",
)

MOSPI_CPI_URLS: tuple[str, ...] = (
    "https://esankhyiki.mospi.gov.in/api/cpi/all-india-combined",
    "https://mospi.gov.in/sites/default/files/publication_reports/CPI_Combined_All_India.csv",
    "https://data.rbi.org.in/DBIE/cpi_combined_all_india.csv",
)

_HTML_PREFIXES: tuple[bytes, ...] = (b"<html", b"<!doctype", b"<head", b"<body", b"<script")


async def _http_get_official(
    http_client: Any,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
) -> Any:
    """Invoke `http_client.get(...)` supporting both async ResilientHTTPClient and test stubs."""
    req_headers = headers or MACRO_HEADERS
    try:
        res = http_client.get(url, headers=req_headers, timeout=timeout, fallback_proxy=False)
    except TypeError:
        try:
            res = http_client.get(url, headers=req_headers, timeout=timeout)
        except TypeError:
            res = http_client.get(url)
    if inspect.isawaitable(res):
        return await res
    return res


def _extract_response_bytes(resp: Any) -> bytes:
    content = getattr(resp, "content", None)
    if isinstance(content, (bytes, bytearray)):
        return bytes(content)
    text = getattr(resp, "text", None)
    if isinstance(text, str):
        return text.encode("utf-8")
    return b""


def _is_html_error_bytes(raw_bytes: bytes) -> bool:
    head = raw_bytes.lstrip()[:64].lower()
    return head.startswith(_HTML_PREFIXES)


def _tabular_bytes_to_csv_text(raw_bytes: bytes) -> str:
    """Convert raw CSV or Excel (.xlsx/.xls) bytes into UTF-8 CSV text."""
    if not raw_bytes or _is_html_error_bytes(raw_bytes):
        return ""
    # OOXML (.xlsx) or OLE2 (.xls)
    if raw_bytes[:4] == b"PK\x03\x04" or raw_bytes[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
        engine = "openpyxl" if raw_bytes[:4] == b"PK\x03\x04" else "xlrd"
        try:
            raw_df = pd.read_excel(io.BytesIO(raw_bytes), engine=engine, header=None)
            if raw_df.empty:
                return ""
            header_idx = 0
            for idx in range(min(15, len(raw_df))):
                row_str = " ".join(("" if pd.isna(v) else str(v).strip().lower()) for v in raw_df.iloc[idx].tolist())
                has_key = any(k in row_str for k in ("date", "period", "year", "month", "series", "indicator", "tenor", "valuation"))
                has_val = any(v in row_str for v in ("yield", "cpi", "combined", "usd", "inr", "91d", "1y", "10y", "yoy"))
                if has_key and has_val:
                    header_idx = idx
                    break
            cols = [("" if pd.isna(v) else str(v).strip()) for v in raw_df.iloc[header_idx].tolist()]
            body = raw_df.iloc[header_idx + 1 :].copy()
            body.columns = cols
            body = body.dropna(how="all")
            if body.empty:
                return ""
            return body.to_csv(index=False)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[Macro Excel] Failed to parse workbook: %s", exc)
            return ""
    try:
        return raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw_bytes.decode("cp1252", errors="replace")


async def fetch_fbil_yield_curve(
    http_client: Any,
    *,
    as_of_date: date | None = None,
    urls: Sequence[str] | None = None,
) -> pd.DataFrame:
    """
    Fetch official FBIL Sovereign Yield Curve / G-Sec Par Yield CSV or XLSX
    (trying official FBIL endpoints with RBI DBIE fallback), parse via
    `parse_fbil_yield_curve_csv()`, and return standardized `SOVEREIGN_YIELD_CURVE_COLS`.
    Fails closed by returning an empty DataFrame on network/HTTP/parse errors without raising.
    """
    if urls is not None:
        candidate_urls = list(urls)
    elif as_of_date is not None:
        dt_slug = as_of_date.strftime("%Y%m%d")
        candidate_urls = [
            f"https://www.fbil.org.in/uploads/gsec/FBIL_GSec_Par_Yield_Curve_{dt_slug}.csv",
            *FBIL_YIELD_CURVE_URLS,
        ]
    else:
        candidate_urls = list(FBIL_YIELD_CURVE_URLS)

    for url in candidate_urls:
        if not is_official_fbil_or_rbi_url(url):
            raise ValueError(
                f"Unofficial FBIL/RBI yield curve URL rejected ({url!r}); only official https:// fbil.org.in / rbi.org.in domains are permitted."
            )

    for url in candidate_urls:
        try:
            resp = await _http_get_official(http_client, url, headers=MACRO_HEADERS, timeout=30.0)
            status = int(getattr(resp, "status_code", 0) or 0)
            if status != 200:
                logger.warning("[FBIL Yield Curve] HTTP %s from %s", status, url)
                continue
            raw_bytes = _extract_response_bytes(resp)
            if not raw_bytes or _is_html_error_bytes(raw_bytes):
                logger.warning("[FBIL Yield Curve] Empty or HTML error payload from %s", url)
                continue
            csv_text = _tabular_bytes_to_csv_text(raw_bytes)
            if not csv_text:
                logger.warning("[FBIL Yield Curve] Unable to decode tabular payload from %s", url)
                continue
            host = (urlparse(url.strip()).hostname or "").strip().lower()
            is_rbi_host = host == "rbi.org.in" or host.endswith(".rbi.org.in")
            source_label = "RBI_DBIE_GSEC" if is_rbi_host else "FBIL_GSEC"
            parsed = parse_fbil_yield_curve_csv(csv_text, source=source_label)
            if not parsed.empty:
                return parsed
            logger.warning("[FBIL Yield Curve] Parsed 0 valid rows from %s", url)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[FBIL Yield Curve] Fetch failed for %s: %s", url, exc)

    return _empty_yield_curve_df()


async def sync_sovereign_yield_curve(
    cfg: LakeConfig | Path,
    http_client: Any,
    *,
    as_of_date: date | None = None,
    urls: Sequence[str] | None = None,
) -> int:
    """
    Fetch official FBIL/RBI sovereign yield curve and upsert atomically into
    `macro/sovereign_yield_curve.parquet`. Returns row count written (0 on failure,
    never wiping existing Parquet).
    """
    root_dir = cfg.root_dir if isinstance(cfg, LakeConfig) else Path(cfg)
    df = await fetch_fbil_yield_curve(http_client, as_of_date=as_of_date, urls=urls)
    if df.empty:
        logger.warning("[FBIL Yield Curve] No rows fetched; existing Parquet preserved.")
        return 0
    write_sovereign_yield_curve(root_dir, df)
    return len(df)


def parse_mospi_cpi_json(
    payload: str | bytes | dict[str, Any] | list[Any],
    *,
    source: str = "MOSPI_CPI",
) -> pd.DataFrame:
    """
    Parse official MoSPI eSankhyiki CPI JSON payload into standardized `INDIA_CPI_COLS`
    by normalizing records and delegating to `parse_mospi_cpi_csv()`.
    """
    obj: Any = payload
    if isinstance(payload, (bytes, bytearray)):
        try:
            obj = json.loads(payload.decode("utf-8-sig"))
        except Exception:  # noqa: BLE001
            return _empty_cpi_df()
    elif isinstance(payload, str):
        stripped = payload.strip()
        if not stripped or not stripped.startswith(("{", "[")):
            return _empty_cpi_df()
        try:
            obj = json.loads(stripped)
        except Exception:  # noqa: BLE001
            return _empty_cpi_df()

    records: list[dict[str, Any]] | None = None
    if isinstance(obj, list):
        records = [r for r in obj if isinstance(r, dict)]
    elif isinstance(obj, dict):
        for key in ("data", "records", "items", "results", "cpi"):
            candidate = obj.get(key)
            if isinstance(candidate, list):
                records = [r for r in candidate if isinstance(r, dict)]
                break

    if not records:
        return _empty_cpi_df()

    df_raw = pd.DataFrame(records)
    if df_raw.empty:
        return _empty_cpi_df()
    return parse_mospi_cpi_csv(df_raw.to_csv(index=False), source=source)


async def fetch_mospi_cpi(
    http_client: Any,
    *,
    urls: Sequence[str] | None = None,
) -> pd.DataFrame:
    """
    Fetch official MoSPI eSankhyiki / RBI DBIE All-India Combined CPI (CSV or JSON),
    parse via `parse_mospi_cpi_csv()` / `parse_mospi_cpi_json()`, and return `INDIA_CPI_COLS`.
    Fails closed by returning an empty DataFrame on network/HTTP/parse errors without raising.
    """
    candidate_urls = list(urls) if urls is not None else list(MOSPI_CPI_URLS)

    for url in candidate_urls:
        if not is_official_mospi_or_rbi_url(url):
            raise ValueError(
                f"Unofficial MoSPI/RBI CPI URL rejected ({url!r}); only official https:// mospi.gov.in / rbi.org.in domains are permitted."
            )

    for url in candidate_urls:
        try:
            resp = await _http_get_official(http_client, url, headers=MACRO_HEADERS, timeout=30.0)
            status = int(getattr(resp, "status_code", 0) or 0)
            if status != 200:
                logger.warning("[MoSPI CPI] HTTP %s from %s", status, url)
                continue
            raw_bytes = _extract_response_bytes(resp)
            if not raw_bytes or _is_html_error_bytes(raw_bytes):
                logger.warning("[MoSPI CPI] Empty or HTML error payload from %s", url)
                continue
            host = (urlparse(url.strip()).hostname or "").strip().lower()
            is_rbi_host = host == "rbi.org.in" or host.endswith(".rbi.org.in")
            source_label = "RBI_DBIE_CPI" if is_rbi_host else "MOSPI_CPI"
            stripped = raw_bytes.lstrip()
            if stripped.startswith((b"{", b"[")):
                parsed = parse_mospi_cpi_json(raw_bytes, source=source_label)
            else:
                csv_text = _tabular_bytes_to_csv_text(raw_bytes)
                parsed = parse_mospi_cpi_csv(csv_text, source=source_label) if csv_text else _empty_cpi_df()
            if not parsed.empty:
                return parsed
            logger.warning("[MoSPI CPI] Parsed 0 valid rows from %s", url)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[MoSPI CPI] Fetch failed for %s: %s", url, exc)

    return _empty_cpi_df()


async def sync_india_cpi(
    cfg: LakeConfig | Path,
    http_client: Any,
    *,
    urls: Sequence[str] | None = None,
) -> int:
    """
    Fetch official MoSPI/RBI India Combined CPI and upsert atomically into
    `macro/india_cpi.parquet`. Returns row count written (0 on failure,
    never wiping existing Parquet).
    """
    root_dir = cfg.root_dir if isinstance(cfg, LakeConfig) else Path(cfg)
    df = await fetch_mospi_cpi(http_client, urls=urls)
    if df.empty:
        logger.warning("[MoSPI CPI] No rows fetched; existing Parquet preserved.")
        return 0
    write_india_cpi(root_dir, df)
    return len(df)


RBI_WSS_MACRO_COLS: list[str] = [
    "as_of_date",
    "series",
    "value_usd_mn",
    "value_inr_cr",
    "yoy_pct",
    "source",
]

OFFICIAL_RBI_DOMAINS: tuple[str, ...] = ("rbi.org.in",)

RBI_WSS_URLS: tuple[str, ...] = (
    "https://data.rbi.org.in/DBIE/wss_forex_reserves_m3.csv",
    "https://www.rbi.org.in/Scripts/WSSViewDetail.aspx?TYPE=Section&PARAM1=2",
    "https://www.rbi.org.in/Scripts/WSSViewDetail.aspx?TYPE=Section&PARAM1=3",
)

_RBI_WSS_SERIES_ALIASES: dict[str, str] = {
    "total foreign exchange reserves": "FOREX_RESERVES",
    "foreign exchange reserves": "FOREX_RESERVES",
    "forex reserves": "FOREX_RESERVES",
    "forex_reserves": "FOREX_RESERVES",
    "total reserves": "FOREX_RESERVES",
    "foreign currency assets": "FCA",
    "fca": "FCA",
    "gold": "GOLD",
    "gold reserves": "GOLD",
    "sdrs": "SDR",
    "sdr": "SDR",
    "special drawing rights": "SDR",
    "reserve position in the imf": "RTP_IMF",
    "reserve tranche position": "RTP_IMF",
    "rtp_imf": "RTP_IMF",
    "m3": "M3",
    "broad money": "M3",
    "broad money (m3)": "M3",
    "money supply (m3)": "M3",
    "m3 money supply": "M3",
    "m3_money_supply": "M3",
    "m0": "M0",
    "reserve money": "M0",
    "reserve money (m0)": "M0",
}


def is_official_rbi_url(url: str) -> bool:
    """Return True strictly when `url` is an https:// URL hosted on an official RBI domain (`rbi.org.in`)."""
    parsed = urlparse(str(url or "").strip())
    if parsed.scheme.lower() != "https":
        return False
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return False
    return any(host == dom or host.endswith(f".{dom}") for dom in OFFICIAL_RBI_DOMAINS)


def _empty_rbi_wss_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "as_of_date": pd.Series(dtype="datetime64[ns]"),
            "series": pd.Series(dtype="object"),
            "value_usd_mn": pd.Series(dtype="float64"),
            "value_inr_cr": pd.Series(dtype="float64"),
            "yoy_pct": pd.Series(dtype="float64"),
            "source": pd.Series(dtype="object"),
        },
        columns=RBI_WSS_MACRO_COLS,
    )


def _normalize_rbi_wss_series(label: Any) -> str:
    raw = re.sub(r"\s+", " ", str(label or "").strip())
    if not raw:
        return ""
    low = raw.lower()
    if low in _RBI_WSS_SERIES_ALIASES:
        return _RBI_WSS_SERIES_ALIASES[low]
    if "foreign exchange reserve" in low or "forex reserve" in low:
        return "FOREX_RESERVES"
    if "broad money" in low or re.search(r"\bm3\b", low):
        return "M3"
    if "reserve money" in low or re.search(r"\bm0\b", low):
        return "M0"
    return raw.upper()


def _parse_wss_float(val: Any) -> float:
    if val is None:
        return float("nan")
    if isinstance(val, (int, float, np.number)):
        fval = float(val)
        return fval if math.isfinite(fval) else float("nan")
    cleaned = str(val).replace(",", "").replace("%", "").strip()
    if not cleaned or cleaned.lower() in {"na", "n/a", "nan", "none", "-", "--", ""}:
        return float("nan")
    try:
        fval = float(cleaned)
        return fval if math.isfinite(fval) else float("nan")
    except ValueError:
        return float("nan")


def _find_wss_col(df: pd.DataFrame, candidates: tuple[str, ...]) -> str | None:
    lookup = {re.sub(r"\s+", " ", str(c).strip().lower()): str(c) for c in df.columns}
    for cand in candidates:
        hit = lookup.get(cand.lower())
        if hit is not None:
            return hit
    return None


def _normalize_rbi_wss_frame(
    df_raw: pd.DataFrame,
    *,
    as_of_date: date | None = None,
    source: str = "RBI_WSS",
) -> pd.DataFrame:
    if df_raw is None or df_raw.empty:
        return _empty_rbi_wss_df()

    date_col = _find_wss_col(
        df_raw,
        ("as_of_date", "date", "week_ended", "week ended", "fortnight_ended", "as on", "as_on_date", "period"),
    )
    series_col = _find_wss_col(
        df_raw,
        ("series", "indicator", "item", "component", "metric", "name", "description"),
    )
    usd_col = _find_wss_col(
        df_raw,
        ("value_usd_mn", "usd_mn", "us_dollar_million", "usd (mn)", "us$ million", "usd_million", "forex_usd_mn"),
    )
    inr_col = _find_wss_col(
        df_raw,
        ("value_inr_cr", "inr_cr", "rs_crore", "inr (cr)", "rupees_crore", "amount_inr_cr", "outstanding_inr_cr"),
    )
    yoy_col = _find_wss_col(
        df_raw,
        ("yoy_pct", "yoy_%", "yoy", "variation_yoy_pct", "yoy_growth_pct", "year_on_year_pct"),
    )
    src_col = _find_wss_col(df_raw, ("source",))

    if series_col is None or (usd_col is None and inr_col is None):
        return _empty_rbi_wss_df()

    records: list[dict[str, Any]] = []
    fallback_ts = pd.Timestamp(as_of_date).normalize() if as_of_date is not None else pd.NaT

    for _, row in df_raw.iterrows():
        series_name = _normalize_rbi_wss_series(row.get(series_col))
        if not series_name:
            continue

        if date_col is not None:
            ts = parse_indian_date(row.get(date_col))
            ts = ts if pd.notna(ts) else fallback_ts
        else:
            ts = fallback_ts
        if pd.isna(ts):
            continue

        usd_val = _parse_wss_float(row.get(usd_col)) if usd_col is not None else float("nan")
        inr_val = _parse_wss_float(row.get(inr_col)) if inr_col is not None else float("nan")
        if not (math.isfinite(usd_val) or math.isfinite(inr_val)):
            continue
        yoy_val = _parse_wss_float(row.get(yoy_col)) if yoy_col is not None else float("nan")

        row_src = str(row.get(src_col) or "").strip() if src_col is not None else ""
        records.append(
            {
                "as_of_date": ts,
                "series": series_name,
                "value_usd_mn": usd_val,
                "value_inr_cr": inr_val,
                "yoy_pct": yoy_val,
                "source": row_src or source,
            }
        )

    if not records:
        return _empty_rbi_wss_df()

    out = pd.DataFrame(records, columns=RBI_WSS_MACRO_COLS)
    out["as_of_date"] = pd.to_datetime(out["as_of_date"]).dt.normalize()
    out["value_usd_mn"] = pd.to_numeric(out["value_usd_mn"], errors="coerce").astype("float64")
    out["value_inr_cr"] = pd.to_numeric(out["value_inr_cr"], errors="coerce").astype("float64")
    out["yoy_pct"] = pd.to_numeric(out["yoy_pct"], errors="coerce").astype("float64")
    return (
        out.drop_duplicates(subset=["as_of_date", "series"], keep="last")
        .sort_values(["as_of_date", "series"])
        .reset_index(drop=True)
    )


def parse_rbi_wss_payload(
    payload: str | bytes | dict[str, Any] | list[Any],
    *,
    as_of_date: date | None = None,
    source: str = "RBI_WSS",
) -> pd.DataFrame:
    """
    Parse official RBI Weekly Statistical Supplement (WSS) payload (JSON, CSV, Excel bytes,
    or HTML table) covering Forex Reserves (`value_usd_mn` / `value_inr_cr`) and M3 money
    supply (`value_inr_cr` / `yoy_pct`) into standardized `RBI_WSS_MACRO_COLS`.
    """
    if payload is None:
        return _empty_rbi_wss_df()

    # 1. Direct JSON-like Python structures
    if isinstance(payload, list):
        recs = [r for r in payload if isinstance(r, dict)]
        return _normalize_rbi_wss_frame(pd.DataFrame(recs), as_of_date=as_of_date, source=source) if recs else _empty_rbi_wss_df()
    if isinstance(payload, dict):
        for key in ("data", "records", "items", "rows", "wss", "series"):
            cand = payload.get(key)
            if isinstance(cand, list):
                recs = [r for r in cand if isinstance(r, dict)]
                if recs:
                    return _normalize_rbi_wss_frame(pd.DataFrame(recs), as_of_date=as_of_date, source=source)
        return _empty_rbi_wss_df()

    raw_bytes: bytes
    if isinstance(payload, (bytes, bytearray)):
        raw_bytes = bytes(payload)
    elif isinstance(payload, str):
        raw_bytes = payload.encode("utf-8")
    else:
        return _empty_rbi_wss_df()

    if not raw_bytes.strip():
        return _empty_rbi_wss_df()

    stripped = raw_bytes.lstrip()
    # 2. JSON string / bytes
    if stripped.startswith((b"{", b"[")):
        try:
            obj = json.loads(raw_bytes.decode("utf-8-sig"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return _empty_rbi_wss_df()
        return parse_rbi_wss_payload(obj, as_of_date=as_of_date, source=source)

    # 3. HTML table payload
    head_low = stripped[:128].lower()
    if head_low.startswith((b"<html", b"<!doctype", b"<table")):
        if b"<table" not in raw_bytes.lower():
            return _empty_rbi_wss_df()
        try:
            tables = pd.read_html(io.BytesIO(raw_bytes))
        except Exception as exc:  # noqa: BLE001
            logger.warning("[RBI WSS] Failed to parse HTML table payload: %s", exc)
            return _empty_rbi_wss_df()
        frames = [
            _normalize_rbi_wss_frame(tbl, as_of_date=as_of_date, source=source)
            for tbl in tables
            if not tbl.empty
        ]
        frames = [f for f in frames if not f.empty]
        if not frames:
            return _empty_rbi_wss_df()
        combined = pd.concat(frames, ignore_index=True)
        return (
            combined.drop_duplicates(subset=["as_of_date", "series"], keep="last")
            .sort_values(["as_of_date", "series"])
            .reset_index(drop=True)
        )

    # 4. Excel or CSV bytes
    csv_text = _tabular_bytes_to_csv_text(raw_bytes)
    if not csv_text.strip():
        return _empty_rbi_wss_df()
    try:
        df_raw = pd.read_csv(io.StringIO(csv_text), on_bad_lines="skip")
    except (pd.errors.EmptyDataError, pd.errors.ParserError, ValueError):
        return _empty_rbi_wss_df()
    return _normalize_rbi_wss_frame(df_raw, as_of_date=as_of_date, source=source)


async def fetch_rbi_wss_official(
    http_client: Any,
    *,
    as_of_date: date | None = None,
    urls: Sequence[str] | None = None,
) -> pd.DataFrame:
    """
    Fetch official RBI Weekly Statistical Supplement (WSS) Forex Reserves & M3 payload
    strictly from official `rbi.org.in` domains.
    Raises `ValueError` immediately if any candidate URL is outside `rbi.org.in`.
    Fails closed by returning an empty DataFrame on network/HTTP/parse errors.
    """
    candidate_urls = list(urls) if urls is not None else list(RBI_WSS_URLS)

    for url in candidate_urls:
        if not is_official_rbi_url(url):
            raise ValueError(
                f"Unofficial RBI WSS URL rejected ({url!r}); only official rbi.org.in domains are permitted."
            )

    for url in candidate_urls:
        try:
            resp = await _http_get_official(http_client, url, headers=MACRO_HEADERS, timeout=30.0)
            status = int(getattr(resp, "status_code", 0) or 0)
            if status != 200:
                logger.warning("[RBI WSS] HTTP %s from %s", status, url)
                continue
            raw_bytes = _extract_response_bytes(resp)
            if not raw_bytes:
                logger.warning("[RBI WSS] Empty payload from %s", url)
                continue
            parsed = parse_rbi_wss_payload(raw_bytes, as_of_date=as_of_date, source="RBI_WSS")
            if not parsed.empty:
                return parsed
            logger.warning("[RBI WSS] Parsed 0 valid rows from %s", url)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[RBI WSS] Fetch failed for %s: %s", url, exc)

    return _empty_rbi_wss_df()


def write_rbi_wss_macro(lake_root: Path, df: pd.DataFrame) -> Path:
    """Atomically upsert RBI WSS Forex Reserves & M3 rows into `macro/rbi_wss_macro.parquet`."""
    target = Path(lake_root) / "macro" / "rbi_wss_macro.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    if df is None or df.empty:
        if not target.exists():
            write_parquet_atomic(_empty_rbi_wss_df(), target)
        return target

    out = df[RBI_WSS_MACRO_COLS].copy()
    out["as_of_date"] = pd.to_datetime(out["as_of_date"], errors="coerce").dt.normalize()
    out = out.dropna(subset=["as_of_date"]).copy()
    out["value_usd_mn"] = pd.to_numeric(out["value_usd_mn"], errors="coerce").astype("float64")
    out["value_inr_cr"] = pd.to_numeric(out["value_inr_cr"], errors="coerce").astype("float64")
    out["yoy_pct"] = pd.to_numeric(out["yoy_pct"], errors="coerce").astype("float64")
    upsert_parquet_partition(
        out,
        target,
        dedup_cols=["as_of_date", "series"],
        sort_cols=["as_of_date", "series"],
    )
    return target


async def sync_rbi_wss_macro(
    cfg: LakeConfig | Path,
    http_client: Any,
    *,
    as_of_date: date | None = None,
    urls: Sequence[str] | None = None,
) -> int:
    """
    Fetch official RBI WSS Forex Reserves & M3 and upsert atomically into
    `macro/rbi_wss_macro.parquet`. Returns row count written (0 on failure,
    never wiping existing Parquet).
    """
    root_dir = cfg.root_dir if isinstance(cfg, LakeConfig) else Path(cfg)
    df = await fetch_rbi_wss_official(http_client, as_of_date=as_of_date, urls=urls)
    if df.empty:
        logger.warning("[RBI WSS] No rows fetched; existing Parquet preserved.")
        return 0
    write_rbi_wss_macro(root_dir, df)
    return len(df)
