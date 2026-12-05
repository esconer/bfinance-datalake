from __future__ import annotations

import asyncio
import io
import json
import logging
import re
from datetime import date

import numpy as np
import pandas as pd

from datalake.config import LakeConfig, today_ist
from datalake.http_client import ResilientHTTPClient, SimpleHTTPResponse
from datalake.state import StateStore
from datalake.storage import upsert_parquet_partition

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
    except Exception:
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
            except Exception as exc:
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
            except Exception as exc:
                logger.debug("[Macro httpx %s] %s", url, exc)

        try:
            resp = await self.http.get(url, headers=MACRO_HEADERS, timeout=timeout, fallback_proxy=False)
            if resp.status_code == 200:
                return resp
            if httpx_client is not None and not prefer_httpx:
                r = await httpx_client.get(url, headers=MACRO_HEADERS, timeout=timeout)
                return SimpleHTTPResponse(r.status_code, r.content, dict(r.headers))
            return resp
        except Exception as exc:
            if httpx_client is not None and not prefer_httpx:
                r = await httpx_client.get(url, headers=MACRO_HEADERS, timeout=timeout)
                return SimpleHTTPResponse(r.status_code, r.content, dict(r.headers))
            raise exc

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
            except Exception as exc:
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
            except Exception as exc:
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
            except Exception as exc:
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
        except Exception as exc:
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
