from __future__ import annotations

import asyncio
import inspect
import io
import logging
import math
import zipfile
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import numpy as np
import pandas as pd

from datalake.config import LakeConfig, today_ist
from datalake.http_client import ARCHIVE_HEADERS, ResilientHTTPClient
from datalake.state import StateStore
from datalake.storage import parse_dates_ist_naive, upsert_parquet_partition, write_parquet_atomic

logger = logging.getLogger("datalake.fo_eod")

_FO_SYMBOL_MAP = {
    "S&P CNX NIFTY": "NIFTY",
    "CNX NIFTY": "NIFTY",
    "CNX BANK": "BANKNIFTY",
    "BANK NIFTY": "BANKNIFTY",
    "CNX IT": "NIFTYIT",
    "CNXIT": "NIFTYIT",
    "NFTYMCAP50": "NIFTYMID50",
}


class DerivativesEODScraper:
    """
    Scrapes full historical NSE (2000–Present) and BSE (2024–Present) F&O Bhavcopies
    (Index/Stock Futures & Option Chains with Strike, Expiry, CE/PE, OHLC, SettlePrice, OI, ChangeInOI).
    """

    FO_UDIFF_CUTOVER = date(2024, 7, 8)
    NSE_FO_START = date(2000, 6, 12)
    BSE_FO_START = date(2024, 7, 8)

    def __init__(self, http: ResilientHTTPClient, state: StateStore, cfg: LakeConfig):
        self.http = http
        self.state = state
        self.cfg = cfg

    async def sync_range(
        self,
        start_date: date,
        end_date: date,
        exchanges: tuple[str, ...] = ("NSE",),
        force: bool = False,
    ) -> None:
        sem = asyncio.Semaphore(self.cfg.archive_concurrency)
        freeze_cutoff = today_ist() - timedelta(days=self.cfg.holiday_freeze_days)

        for exch in exchanges:
            dataset = f"fo_eod_{exch.lower()}"
            done_keys = set() if force else self.state.completed_keys(dataset)
            exch_min_date = self.BSE_FO_START if exch.upper() == "BSE" else self.NSE_FO_START
            eff_start = max(start_date, exch_min_date)
            if eff_start > end_date:
                continue

            for year in range(eff_start.year, end_date.year + 1):
                yr_start = max(eff_start, date(year, 1, 1))
                yr_end = min(end_date, date(year, 12, 31))
                pending = [
                    yr_start + timedelta(days=i)
                    for i in range((yr_end - yr_start).days + 1)
                    if (yr_start + timedelta(days=i)).weekday() < 5
                    and (yr_start + timedelta(days=i)).isoformat() not in done_keys
                ]
                if not pending:
                    continue

                logger.info("[F&O %s %d] Fetching %d pending weekdays in 22-day micro-batches...", exch, year, len(pending))

                async def _worker(d: date, _exch: str = exch):
                    async with sem:
                        try:
                            if _exch == "NSE":
                                df, raw_b, url = await self.fetch_nse_fo_day(d)
                            else:
                                df, raw_b, url = await self.fetch_bse_fo_day(d)
                            await asyncio.sleep(self.cfg.polite_delay_sec)
                            return d, df, raw_b, url, None
                        except Exception as exc:  # noqa: BLE001
                            return d, None, None, None, exc

                for chunk_start in range(0, len(pending), 66):
                    batch = pending[chunk_start : chunk_start + 66]
                    results = await asyncio.gather(*[_worker(d) for d in batch])
                    frames: list[pd.DataFrame] = []
                    ok_records: list[tuple[str, int, bytes | None, str | None]] = []

                    for d, df, raw_b, url, err in results:
                        key = d.isoformat()
                        if err:
                            logger.warning("[F&O %s %s] Failed: %s", exch, key, err)
                            self.state.record(dataset, key, "FAILED", source_url=url)
                        elif df is None or df.empty:
                            if d <= freeze_cutoff:
                                self.state.record(dataset, key, "HOLIDAY", source_url=url)
                        else:
                            frames.append(df)
                            ok_records.append((key, len(df), raw_b, url))

                    if frames:
                        combined = pd.concat(frames, ignore_index=True)
                        for yr, grp in combined.groupby(combined["Date"].dt.year):
                            target = self.cfg.root_dir / "derivatives" / f"{exch.lower()}_fo_{int(yr)}.parquet"
                            upsert_parquet_partition(
                                grp,
                                target,
                                dedup_cols=["Date", "Exchange", "InstrumentType", "Symbol", "ExpiryDate", "StrikePrice", "OptionType"],
                                sort_cols=["Symbol", "Date", "ExpiryDate", "StrikePrice", "OptionType"],
                            )
                        for key, r_cnt, raw_b, s_url in ok_records:
                            self.state.record(dataset, key, "OK", r_cnt, raw_b, s_url)

    async def fetch_nse_fo_day(self, day: date) -> tuple[pd.DataFrame | None, bytes | None, str]:
        if day < self.NSE_FO_START:
            return None, None, ""
        if day >= self.FO_UDIFF_CUTOVER:
            url = f"https://nsearchives.nseindia.com/content/fo/BhavCopy_NSE_FO_0_0_0_{day:%Y%m%d}_F_0000.csv.zip"
            resp = await self.http.get(url, headers=ARCHIVE_HEADERS)
            if resp.status_code in (404, 403) or not resp.content.startswith(b"PK"):
                return None, None, url
            try:
                with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                    names = zf.namelist()
                    if not names:
                        return None, None, url
                    df = pd.read_csv(zf.open(names[0]), on_bad_lines="skip")
            except (zipfile.BadZipFile, OSError, pd.errors.EmptyDataError):
                return None, None, url
            norm = self._normalize_fo_udiff(df, day, "NSE")
            return (norm if not norm.empty else None), resp.content, url

        mon = day.strftime("%b").upper()
        url = f"https://nsearchives.nseindia.com/content/historical/DERIVATIVES/{day:%Y}/{mon}/fo{day:%d}{mon}{day:%Y}bhav.csv.zip"
        resp = await self.http.get(url, headers=ARCHIVE_HEADERS)
        if resp.status_code in (404, 403) or not resp.content.startswith(b"PK"):
            return None, None, url
        try:
            with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                names = zf.namelist()
                if not names:
                    return None, None, url
                raw_csv = zf.open(names[0]).read().decode("utf-8", errors="replace")
        except (zipfile.BadZipFile, OSError):
            return None, None, url

        lines = [
            ln for i, ln in enumerate(raw_csv.splitlines())
            if i == 0 or not ln.strip().upper().startswith("INSTRUMENT,")
        ]
        df = pd.read_csv(io.StringIO("\n".join(lines)), on_bad_lines="skip")
        df.columns = [c.strip().upper() for c in df.columns]
        opt_col = "OPTION_TYP" if "OPTION_TYP" in df.columns else "OPTIONTYPE"

        out = pd.DataFrame({
            "Date": pd.Timestamp(day),
            "Exchange": "NSE",
            "InstrumentType": df["INSTRUMENT"].astype(str).str.strip(),
            "Symbol": df["SYMBOL"].astype(str).str.strip().str.upper().map(lambda s: _FO_SYMBOL_MAP.get(s, s)),
            "ExpiryDate": pd.to_datetime(df["EXPIRY_DT"].astype(str).str.strip(), format="mixed", dayfirst=True, errors="coerce"),
            "StrikePrice": pd.to_numeric(df["STRIKE_PR"], errors="coerce").fillna(0.0).astype("float64"),
            "OptionType": df[opt_col].fillna("XX").astype(str).str.strip().str.upper().replace({"FF": "XX", "": "XX", "NAN": "XX", "NONE": "XX"}),
            "Open": pd.to_numeric(df["OPEN"], errors="coerce").astype("float64"),
            "High": pd.to_numeric(df["HIGH"], errors="coerce").astype("float64"),
            "Low": pd.to_numeric(df["LOW"], errors="coerce").astype("float64"),
            "Close": pd.to_numeric(df["CLOSE"], errors="coerce").astype("float64"),
            "SettlePrice": pd.to_numeric(df["SETTLE_PR"], errors="coerce").astype("float64"),
            "UnderlyingPrice": pd.Series(float("nan"), index=df.index, dtype="float64"),
            "Contracts": pd.to_numeric(df["CONTRACTS"], errors="coerce").astype("float64"),
            "TurnoverValue": (pd.to_numeric(df["VAL_INLAKH"], errors="coerce") * 100_000.0).astype("float64"),
            "OpenInterest": pd.to_numeric(df["OPEN_INT"], errors="coerce").astype("float64"),
            "ChangeInOI": pd.to_numeric(df["CHG_IN_OI"], errors="coerce").astype("float64"),
        })
        out = self._finalize_fo_frame(out)
        return (out if not out.empty else None), resp.content, url

    async def fetch_bse_fo_day(self, day: date) -> tuple[pd.DataFrame | None, bytes | None, str]:
        if day < self.FO_UDIFF_CUTOVER:
            return None, None, ""
        url = f"https://www.bseindia.com/download/BhavCopy/Derivative/BhavCopy_BSE_FO_0_0_0_{day:%Y%m%d}_F_0000.CSV"
        resp = await self.http.get(url, headers=ARCHIVE_HEADERS)
        if resp.status_code in (404, 403):
            return None, None, url
        head_txt = resp.text[:250].lstrip()
        if head_txt.startswith("<") or "TradDt" not in head_txt:
            return None, None, url
        try:
            df = pd.read_csv(io.StringIO(resp.text), on_bad_lines="skip")
        except pd.errors.EmptyDataError:
            return None, None, url
        norm = self._normalize_fo_udiff(df, day, "BSE")
        return (norm if not norm.empty else None), resp.content, url

    @staticmethod
    def _finalize_fo_frame(out: pd.DataFrame) -> pd.DataFrame:
        if out.empty:
            return out
        if "OptionType" in out.columns:
            out["OptionType"] = (
                out["OptionType"]
                .fillna("XX")
                .astype(str)
                .str.strip()
                .str.upper()
                .replace({"FF": "XX", "": "XX", "NAN": "XX", "NONE": "XX"})
            )
        num_cols = (
            "StrikePrice", "Open", "High", "Low", "Close", "SettlePrice",
            "UnderlyingPrice", "Contracts", "TurnoverValue", "OpenInterest", "ChangeInOI",
        )
        for col in num_cols:
            if col in out.columns:
                out[col] = pd.to_numeric(out[col], errors="coerce").replace([np.inf, -np.inf], np.nan).astype("float64")
        for col in ("Contracts", "TurnoverValue", "OpenInterest"):
            if col in out.columns:
                out.loc[out[col] < 0, col] = np.nan
        zc = (out["Close"].isna()) | (out["Close"] <= 0)
        out.loc[zc, "Close"] = out.loc[zc, "SettlePrice"]
        for col in ("Open", "High", "Low"):
            z = (out[col].isna()) | (out[col] <= 0)
            out.loc[z, col] = out.loc[z, "Close"]
        swapped = out["High"] < out["Low"]
        if swapped.any():
            out.loc[swapped, ["High", "Low"]] = out.loc[swapped, ["Low", "High"]].to_numpy()
        oc_max = out[["Open", "Close"]].max(axis=1)
        oc_min = out[["Open", "Close"]].min(axis=1)
        out["High"] = np.maximum(out["High"], oc_max)
        out["Low"] = np.minimum(out["Low"], oc_min)
        out = out[(out["Contracts"] > 0) | (out["OpenInterest"] > 0)]
        return out.drop_duplicates(
            subset=["Date", "InstrumentType", "Symbol", "ExpiryDate", "StrikePrice", "OptionType"]
        ).reset_index(drop=True)

    @classmethod
    def _normalize_fo_udiff(cls, df: pd.DataFrame, day: date, exchange: str) -> pd.DataFrame:
        if df is None or df.empty:
            return pd.DataFrame()
        df.columns = [c.strip() for c in df.columns]
        required = ("FinInstrmTp", "TckrSymb", "XpryDt", "ClsPric")
        if any(c not in df.columns for c in required):
            return pd.DataFrame()
        out = pd.DataFrame({
            "Date": pd.Timestamp(day),
            "Exchange": exchange,
            "InstrumentType": df["FinInstrmTp"].astype(str).str.strip(),
            "Symbol": df["TckrSymb"].astype(str).str.strip().str.upper().map(lambda s: _FO_SYMBOL_MAP.get(s, s)),
            "ExpiryDate": pd.to_datetime(df["XpryDt"], errors="coerce"),
            "StrikePrice": pd.to_numeric(df["StrkPric"], errors="coerce").fillna(0.0).astype("float64"),
            "OptionType": df["OptnTp"].fillna("XX").astype(str).str.strip(),
            "Open": pd.to_numeric(df["OpnPric"], errors="coerce").astype("float64"),
            "High": pd.to_numeric(df["HghPric"], errors="coerce").astype("float64"),
            "Low": pd.to_numeric(df["LwPric"], errors="coerce").astype("float64"),
            "Close": pd.to_numeric(df["ClsPric"], errors="coerce").astype("float64"),
            "SettlePrice": pd.to_numeric(df["SttlmPric"], errors="coerce").astype("float64"),
            "UnderlyingPrice": pd.to_numeric(df["UndrlygPric"], errors="coerce").astype("float64"),
            "Contracts": pd.to_numeric(df["TtlTradgVol"], errors="coerce").astype("float64"),
            "TurnoverValue": pd.to_numeric(df["TtlTrfVal"], errors="coerce").astype("float64"),
            "OpenInterest": pd.to_numeric(df["OpnIntrst"], errors="coerce").astype("float64"),
            "ChangeInOI": pd.to_numeric(df["ChngInOpnIntrst"], errors="coerce").astype("float64"),
        })
        return cls._finalize_fo_frame(out)


IV_SURFACE_COLUMNS: tuple[str, ...] = (
    "trade_date",
    "underlying",
    "expiry_date",
    "dte",
    "spot",
    "atm_strike",
    "atm_iv",
    "skew_25d",
    "pcr_oi",
    "max_pain_strike",
)

_SQRT_2 = math.sqrt(2.0)
_INV_SQRT_2 = 1.0 / _SQRT_2
_INV_SQRT_2PI = 1.0 / math.sqrt(2.0 * math.pi)
_ERF_UFUNC = np.frompyfunc(math.erf, 1, 1)


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x * _INV_SQRT_2))


def _norm_cdf_vec(x: np.ndarray) -> np.ndarray:
    """Vectorized standard normal CDF backed by stdlib `math.erf` (zero scipy dependency)."""
    arr = np.asarray(x, dtype=np.float64)
    if arr.size == 0:
        return np.empty(arr.shape, dtype=np.float64)
    return 0.5 * (1.0 + _ERF_UFUNC(arr * _INV_SQRT_2).astype(np.float64))


def _bs_price(
    spot: float,
    strike: float,
    t_years: float,
    rate: float,
    sigma: float,
    option_type: str,
) -> float:
    sqrt_t = math.sqrt(t_years)
    d1 = (math.log(spot / strike) + (rate + 0.5 * sigma * sigma) * t_years) / (sigma * sqrt_t)
    d2 = d1 - sigma * sqrt_t
    disc_k = strike * math.exp(-rate * t_years)
    if option_type == "CE":
        return spot * _norm_cdf(d1) - disc_k * _norm_cdf(d2)
    return disc_k * _norm_cdf(-d2) - spot * _norm_cdf(-d1)


def _bs_delta(
    spot: float,
    strike: float,
    t_years: float,
    rate: float,
    sigma: float,
    option_type: str,
) -> float:
    sqrt_t = math.sqrt(t_years)
    d1 = (math.log(spot / strike) + (rate + 0.5 * sigma * sigma) * t_years) / (sigma * sqrt_t)
    nd1 = _norm_cdf(d1)
    return nd1 if option_type == "CE" else (nd1 - 1.0)


def _solve_implied_vol(
    price: float,
    spot: float,
    strike: float,
    t_years: float,
    rate: float,
    option_type: str,
    *,
    vol_low: float = 1e-4,
    vol_high: float = 5.0,
) -> float:
    """
    Solve European Black-Scholes implied volatility via Brent's method on `[1e-4, 5.0]`.
    Returns `NaN` cleanly whenever the option price violates no-arbitrage bounds or
    falls outside `[vol_low, vol_high]` (never fabricates IV).
    """
    if not (
        math.isfinite(price)
        and math.isfinite(spot)
        and math.isfinite(strike)
        and math.isfinite(t_years)
        and price > 0.0
        and spot > 0.0
        and strike > 0.0
        and t_years > 0.0
    ):
        return float("nan")

    disc_k = strike * math.exp(-rate * t_years)
    if option_type == "CE":
        lower = max(spot - disc_k, 0.0)
        upper = spot
    elif option_type == "PE":
        lower = max(disc_k - spot, 0.0)
        upper = disc_k
    else:
        return float("nan")

    if price <= lower + 1e-12 or price >= upper - 1e-12:
        return float("nan")

    f_lo = _bs_price(spot, strike, t_years, rate, vol_low, option_type) - price
    f_hi = _bs_price(spot, strike, t_years, rate, vol_high, option_type) - price
    if not (math.isfinite(f_lo) and math.isfinite(f_hi)):
        return float("nan")
    if f_lo == 0.0:
        return vol_low
    if f_hi == 0.0:
        return vol_high
    if f_lo * f_hi > 0.0:
        return float("nan")

    lo = vol_low
    hi = vol_high
    sqrt_t = math.sqrt(t_years)
    log_m = math.log(spot / strike)
    init_sig = math.sqrt(2.0 * abs(log_m + rate * t_years) / t_years)
    sigma = min(max(init_sig if math.isfinite(init_sig) and init_sig > 0.05 else 0.3, vol_low * 2.0), vol_high * 0.5)

    for _ in range(20):
        v_st = sigma * sqrt_t
        d1 = (log_m + (rate + 0.5 * sigma * sigma) * t_years) / v_st
        diff = _bs_price(spot, strike, t_years, rate, sigma, option_type) - price
        if diff < 0.0:
            lo = max(lo, sigma)
        elif diff > 0.0:
            hi = min(hi, sigma)
        else:
            return float(sigma)

        vega = spot * sqrt_t * _INV_SQRT_2PI * math.exp(-0.5 * d1 * d1)
        if (vega > 1e-12 and abs(diff) <= 1e-9 * vega and abs(diff) <= 1e-8 * max(1.0, price)) or (hi - lo) <= 1e-9:
            return float(sigma)

        mid = 0.5 * (lo + hi)
        if vega > 1e-12:
            newton = sigma - diff / vega
            sigma = newton if (lo < newton < hi and math.isfinite(newton)) else mid
        else:
            sigma = mid

    for _ in range(60):
        if (hi - lo) <= 1e-9:
            break
        mid = 0.5 * (lo + hi)
        diff = _bs_price(spot, strike, t_years, rate, mid, option_type) - price
        if diff < 0.0:
            lo = mid
        else:
            hi = mid
    return float(0.5 * (lo + hi))


def _bs_price_vec(
    spot: float,
    strikes: np.ndarray,
    t_years: float,
    rate: float,
    sigma: np.ndarray,
    is_call: np.ndarray,
) -> np.ndarray:
    """Vectorized European Black-Scholes option price."""
    sqrt_t = math.sqrt(t_years)
    vol_sqrt_t = sigma * sqrt_t
    d1 = (np.log(spot / strikes) + (rate + 0.5 * sigma * sigma) * t_years) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    disc_k = strikes * math.exp(-rate * t_years)
    sign = np.where(is_call, 1.0, -1.0)
    cdf1 = _norm_cdf_vec(sign * d1)
    cdf2 = _norm_cdf_vec(sign * d2)
    return np.where(is_call, spot * cdf1 - disc_k * cdf2, disc_k * cdf2 - spot * cdf1)


def _bs_delta_vec(
    spot: float,
    strikes: np.ndarray,
    t_years: float,
    rate: float,
    sigma: np.ndarray,
    is_call: np.ndarray,
) -> np.ndarray:
    """Vectorized European Black-Scholes option delta."""
    sqrt_t = math.sqrt(t_years)
    d1 = (np.log(spot / strikes) + (rate + 0.5 * sigma * sigma) * t_years) / (sigma * sqrt_t)
    nd1 = _norm_cdf_vec(d1)
    return np.where(is_call, nd1, nd1 - 1.0)


def _solve_implied_vol_vec(
    prices: np.ndarray,
    spot: float,
    strikes: np.ndarray,
    t_years: float,
    rate: float,
    is_call: np.ndarray,
    *,
    vol_low: float = 1e-4,
    vol_high: float = 5.0,
) -> np.ndarray:
    """
    Vectorized European Black-Scholes implied volatility solver on `[vol_low, vol_high]`.
    Uses safeguarded Newton-Raphson with bracket maintenance and a vectorized bisection
    fallback for non-convergent or deep-OTM/ITM rows so valid bracketed quotes never
    produce NaN or diverge, while no-arbitrage violations cleanly return NaN.
    """
    n = prices.size
    result = np.full(n, np.nan, dtype=np.float64)
    if n == 0 or not (math.isfinite(spot) and math.isfinite(t_years) and spot > 0.0 and t_years > 0.0):
        return result

    disc = math.exp(-rate * t_years)
    disc_k = strikes * disc
    lower = np.where(is_call, np.maximum(spot - disc_k, 0.0), np.maximum(disc_k - spot, 0.0))
    upper = np.where(is_call, spot, disc_k)

    valid = (
        np.isfinite(prices)
        & np.isfinite(strikes)
        & (prices > 0.0)
        & (strikes > 0.0)
        & (prices > lower + 1e-12)
        & (prices < upper - 1e-12)
    )
    valid_idx = np.flatnonzero(valid)
    if valid_idx.size == 0:
        return result

    p_v = prices[valid_idx]
    k_v = strikes[valid_idx]
    c_v = is_call[valid_idx]

    lo_arr = np.full(valid_idx.size, vol_low, dtype=np.float64)
    hi_arr = np.full(valid_idx.size, vol_high, dtype=np.float64)
    f_lo = _bs_price_vec(spot, k_v, t_years, rate, lo_arr, c_v) - p_v
    f_hi = _bs_price_vec(spot, k_v, t_years, rate, hi_arr, c_v) - p_v

    finite_bounds = np.isfinite(f_lo) & np.isfinite(f_hi)
    eq_lo = finite_bounds & (f_lo == 0.0)
    eq_hi = finite_bounds & (f_hi == 0.0) & (~eq_lo)
    if np.any(eq_lo):
        result[valid_idx[eq_lo]] = vol_low
    if np.any(eq_hi):
        result[valid_idx[eq_hi]] = vol_high

    bracketed = finite_bounds & (f_lo * f_hi < 0.0)
    b_local = np.flatnonzero(bracketed)
    if b_local.size == 0:
        return result

    b_idx = valid_idx[b_local]
    px = p_v[b_local]
    ks = k_v[b_local]
    ic = c_v[b_local]
    dk = ks * disc
    sqrt_t = math.sqrt(t_years)
    log_m = np.log(spot / ks)

    lo = np.full(b_idx.size, vol_low, dtype=np.float64)
    hi = np.full(b_idx.size, vol_high, dtype=np.float64)

    # Manaster-Koehler initial guess clipped strictly inside (vol_low, vol_high)
    init_sig = np.sqrt(2.0 * np.abs(log_m + rate * t_years) / t_years)
    sigma = np.clip(
        np.where(np.isfinite(init_sig) & (init_sig > 0.05), init_sig, 0.3),
        vol_low * 2.0,
        vol_high * 0.5,
    )

    active = np.ones(b_idx.size, dtype=bool)
    for _ in range(12):
        act_pos = np.flatnonzero(active)
        if act_pos.size == 0:
            break

        s_a = sigma[act_pos]
        lm_a = log_m[act_pos]
        dk_a = dk[act_pos]
        ic_a = ic[act_pos]
        px_a = px[act_pos]
        lo_a = lo[act_pos]
        hi_a = hi[act_pos]

        v_st = s_a * sqrt_t
        d1 = (lm_a + (rate + 0.5 * s_a * s_a) * t_years) / v_st
        d2 = d1 - v_st
        sign_a = np.where(ic_a, 1.0, -1.0)
        cdf1 = _norm_cdf_vec(sign_a * d1)
        cdf2 = _norm_cdf_vec(sign_a * d2)
        px_est = np.where(ic_a, spot * cdf1 - dk_a * cdf2, dk_a * cdf2 - spot * cdf1)
        diff = px_est - px_a

        lo_a = np.where(diff < 0.0, np.maximum(lo_a, s_a), lo_a)
        hi_a = np.where(diff > 0.0, np.minimum(hi_a, s_a), hi_a)
        lo[act_pos] = lo_a
        hi[act_pos] = hi_a

        vega = spot * sqrt_t * _INV_SQRT_2PI * np.exp(-0.5 * d1 * d1)
        converged = (
            (diff == 0.0)
            | ((vega > 1e-12) & (np.abs(diff) <= 1e-9 * vega) & (np.abs(diff) <= 1e-8 * np.maximum(1.0, px_a)))
            | ((hi_a - lo_a) <= 1e-9)
        )
        if np.any(converged):
            active[act_pos[converged]] = False

        rem = ~converged
        if np.any(rem):
            rem_pos = act_pos[rem]
            lo_r = lo_a[rem]
            hi_r = hi_a[rem]
            s_r = s_a[rem]
            diff_r = diff[rem]
            vega_r = vega[rem]
            mid = 0.5 * (lo_r + hi_r)
            newton = np.where(vega_r > 1e-12, s_r - diff_r / np.where(vega_r > 1e-12, vega_r, 1.0), mid)
            sigma[rem_pos] = np.where((newton > lo_r) & (newton < hi_r) & np.isfinite(newton), newton, mid)

    # Vectorized bisection fallback for any non-convergent / deep-OTM rows
    rem_pos = np.flatnonzero(active)
    if rem_pos.size > 0:
        lo_r = lo[rem_pos]
        hi_r = hi[rem_pos]
        lm_r = log_m[rem_pos]
        dk_r = dk[rem_pos]
        ic_r = ic[rem_pos]
        px_r = px[rem_pos]
        sign_r = np.where(ic_r, 1.0, -1.0)
        for _ in range(50):
            if not np.any((hi_r - lo_r) > 1e-9):
                break
            mid = 0.5 * (lo_r + hi_r)
            v_st = mid * sqrt_t
            d1 = (lm_r + (rate + 0.5 * mid * mid) * t_years) / v_st
            d2 = d1 - v_st
            cdf1 = _norm_cdf_vec(sign_r * d1)
            cdf2 = _norm_cdf_vec(sign_r * d2)
            px_est = np.where(ic_r, spot * cdf1 - dk_r * cdf2, dk_r * cdf2 - spot * cdf1)
            diff = px_est - px_r
            lo_r = np.where(diff < 0.0, mid, lo_r)
            hi_r = np.where(diff >= 0.0, mid, hi_r)
        sigma[rem_pos] = 0.5 * (lo_r + hi_r)

    result[b_idx] = sigma
    return result


def _find_fo_col(df: pd.DataFrame, candidates: tuple[str, ...]) -> str | None:
    lookup = {str(c).strip().lower(): str(c) for c in df.columns}
    for cand in candidates:
        hit = lookup.get(cand.lower())
        if hit is not None:
            return hit
    return None


def compute_eod_iv_surface(
    fo_df: pd.DataFrame,
    *,
    risk_free_rate: float = 0.065,
) -> pd.DataFrame:
    """
    Compute deterministic EOD ATM IV, 25-delta skew, PCR OI, and Max Pain strike
    per `(trade_date, underlying, expiry_date)` from normalized NSE/BSE F&O option chains.
    """
    if fo_df is None or fo_df.empty:
        return pd.DataFrame(columns=list(IV_SURFACE_COLUMNS))

    date_col = _find_fo_col(fo_df, ("Date", "trade_date", "TradDt"))
    sym_col = _find_fo_col(fo_df, ("Symbol", "underlying", "TckrSymb"))
    exp_col = _find_fo_col(fo_df, ("ExpiryDate", "expiry_date", "XpryDt"))
    opt_col = _find_fo_col(fo_df, ("OptionType", "option_type", "OptnTp"))
    strike_col = _find_fo_col(fo_df, ("StrikePrice", "strike", "strike_price", "StrkPric"))
    spot_col = _find_fo_col(fo_df, ("UnderlyingPrice", "spot", "underlying_price", "UndrlygPric"))
    close_col = _find_fo_col(fo_df, ("Close", "close", "option_price", "price", "ClsPric"))
    settle_col = _find_fo_col(fo_df, ("SettlePrice", "settle_price", "SttlmPric"))
    oi_col = _find_fo_col(fo_df, ("OpenInterest", "open_interest", "oi", "OpnIntrst"))
    exch_col = _find_fo_col(fo_df, ("Exchange", "exchange", "exch", "Src"))

    if any(c is None for c in (date_col, sym_col, exp_col, opt_col, strike_col, spot_col)):
        return pd.DataFrame(columns=list(IV_SURFACE_COLUMNS))
    if close_col is None and settle_col is None:
        return pd.DataFrame(columns=list(IV_SURFACE_COLUMNS))

    work = pd.DataFrame(
        {
            "trade_date": pd.to_datetime(fo_df[date_col], errors="coerce").dt.normalize(),
            "underlying": fo_df[sym_col].fillna("").astype(str).str.strip().str.upper(),
            "expiry_date": pd.to_datetime(fo_df[exp_col], errors="coerce").dt.normalize(),
            "option_type": fo_df[opt_col].fillna("").astype(str).str.strip().str.upper(),
            "strike": pd.to_numeric(fo_df[strike_col], errors="coerce").astype("float64"),
            "spot": pd.to_numeric(fo_df[spot_col], errors="coerce").astype("float64"),
        }
    )
    if exch_col is not None:
        exch_vals = fo_df[exch_col].fillna("").astype(str).str.strip().str.upper()
        work["_exch_rank"] = np.where(exch_vals == "NSE", 0, np.where(exch_vals == "BSE", 1, 2))
    else:
        work["_exch_rank"] = 2

    if close_col is not None:
        opt_price = pd.to_numeric(fo_df[close_col], errors="coerce").astype("float64")
    else:
        opt_price = pd.Series(float("nan"), index=fo_df.index, dtype="float64")
    if settle_col is not None:
        settle_price = pd.to_numeric(fo_df[settle_col], errors="coerce").astype("float64")
        opt_price = opt_price.where(np.isfinite(opt_price) & (opt_price > 0.0), settle_price)
    work["opt_price"] = opt_price.replace([np.inf, -np.inf], np.nan)

    if oi_col is not None:
        oi_s = pd.to_numeric(fo_df[oi_col], errors="coerce").replace([np.inf, -np.inf], np.nan).astype("float64")
        work["oi"] = oi_s.where(oi_s >= 0.0, np.nan)
    else:
        work["oi"] = np.nan

    work = work.loc[
        work["option_type"].isin({"CE", "PE"})
        & work["trade_date"].notna()
        & work["expiry_date"].notna()
        & (work["underlying"] != "")
        & np.isfinite(work["strike"])
        & (work["strike"] > 0.0)
        & np.isfinite(work["spot"])
        & (work["spot"] > 0.0)
    ].copy()
    if work.empty:
        return pd.DataFrame(columns=list(IV_SURFACE_COLUMNS))

    work["dte"] = (work["expiry_date"] - work["trade_date"]).dt.days
    work = work.loc[work["dte"] > 0].copy()
    if work.empty:
        return pd.DataFrame(columns=list(IV_SURFACE_COLUMNS))

    # Deduplicate cross-exchange (or duplicate contract) rows per (trade_date, underlying, expiry_date, strike, option_type),
    # deterministically preferring NSE over BSE so OI, PCR, Max Pain, and ATM IV never double-count.
    work = work.sort_values(
        ["trade_date", "underlying", "expiry_date", "strike", "option_type", "_exch_rank"],
        kind="mergesort",
    ).drop_duplicates(
        subset=["trade_date", "underlying", "expiry_date", "strike", "option_type"],
        keep="first",
    )

    records: list[dict[str, object]] = []
    for (td, und, exp), grp in work.groupby(["trade_date", "underlying", "expiry_date"], sort=True):
        dte = int(grp["dte"].iloc[0])
        t_years = dte / 365.0
        spot = float(grp["spot"].median())
        if not (math.isfinite(spot) and spot > 0.0):
            continue

        strikes_arr = grp["strike"].to_numpy(dtype=np.float64)
        prices_arr = grp["opt_price"].to_numpy(dtype=np.float64)
        is_ce = grp["option_type"].to_numpy() == "CE"
        is_pe = ~is_ce
        ois_arr = grp["oi"].to_numpy(dtype=np.float64)

        unique_strikes = np.unique(strikes_arr)
        atm_strike = float(unique_strikes[int(np.argmin(np.abs(unique_strikes - spot)))])

        oi_clean = np.where(np.isfinite(ois_arr) & (ois_arr > 0.0), ois_arr, 0.0)
        ce_oi_total = float(np.sum(oi_clean[is_ce]))
        pe_oi_total = float(np.sum(oi_clean[is_pe]))
        pcr_oi = float(pe_oi_total / ce_oi_total) if ce_oi_total > 0.0 else float("nan")

        ivs = _solve_implied_vol_vec(prices_arr, spot, strikes_arr, t_years, risk_free_rate, is_ce)
        finite_iv = np.isfinite(ivs)

        atm_mask = finite_iv & (strikes_arr == atm_strike)
        atm_iv = float(np.mean(ivs[atm_mask])) if np.any(atm_mask) else float("nan")

        deltas = np.full(strikes_arr.shape, np.nan, dtype=np.float64)
        if np.any(finite_iv):
            deltas[finite_iv] = _bs_delta_vec(
                spot,
                strikes_arr[finite_iv],
                t_years,
                risk_free_rate,
                ivs[finite_iv],
                is_ce[finite_iv],
            )

        put_mask = finite_iv & is_pe & (strikes_arr < spot) & (deltas >= -0.45) & (deltas <= -0.05)
        call_mask = finite_iv & is_ce & (strikes_arr > spot) & (deltas >= 0.05) & (deltas <= 0.45)
        if np.any(put_mask) and np.any(call_mask):
            put_dists = np.abs(np.abs(deltas[put_mask]) - 0.25)
            call_dists = np.abs(deltas[call_mask] - 0.25)
            put_25_iv = float(ivs[put_mask][int(np.argmin(put_dists))])
            call_25_iv = float(ivs[call_mask][int(np.argmin(call_dists))])
            skew_25d = float(put_25_iv - call_25_iv)
        else:
            skew_25d = float("nan")

        if (ce_oi_total + pe_oi_total) > 0.0:
            strike_idx = np.searchsorted(unique_strikes, strikes_arr)
            ce_oi_by_k = np.bincount(
                strike_idx,
                weights=np.where(is_ce, oi_clean, 0.0),
                minlength=unique_strikes.size,
            )
            pe_oi_by_k = np.bincount(
                strike_idx,
                weights=np.where(is_pe, oi_clean, 0.0),
                minlength=unique_strikes.size,
            )
            ce_pay = np.maximum(unique_strikes[:, None] - unique_strikes[None, :], 0.0) @ ce_oi_by_k
            pe_pay = np.maximum(unique_strikes[None, :] - unique_strikes[:, None], 0.0) @ pe_oi_by_k
            total_pay = ce_pay + pe_pay
            max_pain_strike = float(unique_strikes[int(np.argmin(total_pay))])
        else:
            max_pain_strike = float("nan")

        records.append(
            {
                "trade_date": td,
                "underlying": str(und),
                "expiry_date": exp,
                "dte": dte,
                "spot": spot,
                "atm_strike": atm_strike,
                "atm_iv": atm_iv,
                "skew_25d": skew_25d,
                "pcr_oi": pcr_oi,
                "max_pain_strike": max_pain_strike,
            }
        )

    if not records:
        return pd.DataFrame(columns=list(IV_SURFACE_COLUMNS))
    return (
        pd.DataFrame(records, columns=list(IV_SURFACE_COLUMNS))
        .sort_values(["trade_date", "underlying", "expiry_date"])
        .reset_index(drop=True)
    )


def write_iv_surface(lake_root: Path, df: pd.DataFrame, *, year: int) -> Path:
    """Atomically upsert EOD IV surface into `derivatives/iv_surface_{year}.parquet`."""
    target = Path(lake_root) / "derivatives" / f"iv_surface_{int(year)}.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    if df is None or df.empty:
        if not target.exists():
            write_parquet_atomic(pd.DataFrame(columns=list(IV_SURFACE_COLUMNS)), target)
        return target
    upsert_parquet_partition(
        df[list(IV_SURFACE_COLUMNS)],
        target,
        dedup_cols=["trade_date", "underlying", "expiry_date"],
        sort_cols=["trade_date", "underlying", "expiry_date"],
    )
    return target


FO_MWPL_COLUMNS: tuple[str, ...] = (
    "trade_date",
    "symbol",
    "isin",
    "mwpl",
    "open_interest",
    "mwpl_pct",
    "in_ban",
    "source",
)

OFFICIAL_NSE_DOMAINS: tuple[str, ...] = (
    "nseindia.com",
    "nsearchives.nseindia.com",
)

_MWPL_HTML_PREFIXES: tuple[bytes, ...] = (b"<html", b"<!doctype", b"<head", b"<body", b"<script")
_MWPL_BAN_TRUTHY: frozenset[str] = frozenset({"true", "1", "yes", "y", "ban", "in ban", "in_ban"})


def is_official_nse_url(url: str) -> bool:
    """Return True strictly when `url` is an https:// URL hosted on an official NSE domain."""
    parsed = urlparse(str(url or "").strip())
    if parsed.scheme.lower() != "https":
        return False
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return False
    return any(host == dom or host.endswith(f".{dom}") for dom in OFFICIAL_NSE_DOMAINS)


def _empty_fo_mwpl_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "trade_date": pd.Series(dtype="datetime64[ns]"),
            "symbol": pd.Series(dtype="object"),
            "isin": pd.Series(dtype="object"),
            "mwpl": pd.Series(dtype="float64"),
            "open_interest": pd.Series(dtype="float64"),
            "mwpl_pct": pd.Series(dtype="float64"),
            "in_ban": pd.Series(dtype="bool"),
            "source": pd.Series(dtype="object"),
        },
        columns=list(FO_MWPL_COLUMNS),
    )


_MWPL_MAX_UNCOMPRESSED_BYTES = 50 * 1024 * 1024  # 50 MB zip-bomb safety cap


def _decode_mwpl_payload(payload: str | bytes) -> str:
    """Decode NSE MWPL CSV or ZIP-wrapped CSV payload into UTF-8 text."""
    if isinstance(payload, (bytes, bytearray)):
        raw = bytes(payload)
        if not raw:
            return ""
        if raw.startswith(b"PK"):
            try:
                with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                    csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
                    target_name = csv_names[0] if csv_names else (zf.namelist()[0] if zf.namelist() else None)
                    if not target_name:
                        return ""
                    info = zf.getinfo(target_name)
                    if info.file_size > _MWPL_MAX_UNCOMPRESSED_BYTES:
                        logger.warning(
                            "[NSE MWPL] Rejected oversized ZIP member %s (%d bytes > %d bytes limit)",
                            target_name,
                            info.file_size,
                            _MWPL_MAX_UNCOMPRESSED_BYTES,
                        )
                        return ""
                    raw = zf.read(target_name)
            except (zipfile.BadZipFile, OSError, KeyError):
                return ""
        if raw.lstrip()[:64].lower().startswith(_MWPL_HTML_PREFIXES):
            return ""
        try:
            return raw.decode("utf-8-sig")
        except UnicodeDecodeError:
            return raw.decode("cp1252", errors="replace")
    if isinstance(payload, str):
        stripped = payload.lstrip()
        if not stripped or stripped[:64].lower().encode("utf-8", errors="ignore").startswith(_MWPL_HTML_PREFIXES):
            return ""
        return payload
    return ""


def _parse_numeric_series(series: pd.Series) -> pd.Series:
    cleaned = (
        series.astype(str)
        .str.replace(",", "", regex=False)
        .str.replace("%", "", regex=False)
        .str.strip()
    )
    return pd.to_numeric(cleaned, errors="coerce").replace([np.inf, -np.inf], np.nan).astype("float64")


def parse_nse_mwpl_csv(
    csv_payload: str | bytes,
    *,
    trade_date: date | None = None,
    source: str = "NSE_MWPL",
) -> pd.DataFrame:
    """
    Parse official NSE Combined OI / MWPL CSV (or ZIP-wrapped CSV) into standardized
    `FO_MWPL_COLUMNS`:
    `trade_date`, `symbol`, `isin`, `mwpl`, `open_interest`, `mwpl_pct`, `in_ban`, `source`.
    Flags `in_ban = True` whenever `mwpl_pct >= 95.0` or an explicit ban column is truthy.
    """
    csv_text = _decode_mwpl_payload(csv_payload)
    if not csv_text.strip():
        return _empty_fo_mwpl_df()

    try:
        raw = pd.read_csv(io.StringIO(csv_text), on_bad_lines="skip")
    except (pd.errors.EmptyDataError, pd.errors.ParserError, ValueError):
        return _empty_fo_mwpl_df()
    if raw.empty:
        return _empty_fo_mwpl_df()

    date_col = _find_fo_col(raw, ("Date", "trade_date", "TradeDate", "TradDt", "AsOnDate", "BusinessDate"))
    sym_col = _find_fo_col(raw, ("NSE Symbol", "Symbol", "symbol", "TckrSymb", "Underlying"))
    isin_col = _find_fo_col(raw, ("ISIN", "isin", "ISIN Code", "ISIN No"))
    mwpl_col = _find_fo_col(
        raw,
        ("MWPL", "mwpl", "Market Wide Position Limit", "Market_Wide_Position_Limit", "Limit"),
    )
    oi_col = _find_fo_col(
        raw,
        (
            "Open Interest",
            "open_interest",
            "NSE Open Interest",
            "Combined Open Interest",
            "OI",
            "OpnIntrst",
        ),
    )
    pct_col = _find_fo_col(
        raw,
        ("mwpl_pct", "MWPL %", "% of MWPL", "Percentage of MWPL", "OI as % of MWPL", "Utilization %"),
    )
    ban_col = _find_fo_col(raw, ("in_ban", "In Ban", "Ban", "Ban Period", "BanStatus"))
    src_col = _find_fo_col(raw, ("source", "Source"))

    if sym_col is None or mwpl_col is None or oi_col is None:
        return _empty_fo_mwpl_df()

    if date_col is not None:
        dt_series = parse_dates_ist_naive(raw[date_col])
        if trade_date is not None:
            dt_series = dt_series.fillna(pd.Timestamp(trade_date).normalize())
    elif trade_date is not None:
        dt_series = pd.Series(pd.Timestamp(trade_date).normalize(), index=raw.index, dtype="datetime64[ns]")
    else:
        return _empty_fo_mwpl_df()

    sym_series = (
        raw[sym_col]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.upper()
        .map(lambda s: _FO_SYMBOL_MAP.get(s, s))
    )
    if isin_col is not None:
        isin_series = raw[isin_col].fillna("").astype(str).str.strip().str.upper()
    else:
        isin_series = pd.Series("", index=raw.index, dtype="object")

    mwpl_series = _parse_numeric_series(raw[mwpl_col])
    oi_series = _parse_numeric_series(raw[oi_col])

    computed_pct = pd.Series(
        np.where(mwpl_series > 0.0, (oi_series / mwpl_series) * 100.0, np.nan),
        index=raw.index,
        dtype="float64",
    )
    if pct_col is not None:
        parsed_pct = _parse_numeric_series(raw[pct_col])
        pct_series = parsed_pct.where(np.isfinite(parsed_pct), computed_pct)
    else:
        pct_series = computed_pct

    if ban_col is not None:
        explicit_ban = raw[ban_col].fillna("").astype(str).str.strip().str.lower().isin(_MWPL_BAN_TRUTHY)
    else:
        explicit_ban = pd.Series(False, index=raw.index, dtype="bool")
    in_ban_series = (explicit_ban | (pct_series >= 95.0)).astype(bool)

    if src_col is not None:
        src_series = raw[src_col].fillna(source).astype(str).str.strip()
        src_series = src_series.where(src_series != "", source)
    else:
        src_series = pd.Series(source, index=raw.index, dtype="object")

    out = pd.DataFrame(
        {
            "trade_date": dt_series,
            "symbol": sym_series,
            "isin": isin_series,
            "mwpl": mwpl_series,
            "open_interest": oi_series,
            "mwpl_pct": pct_series,
            "in_ban": in_ban_series,
            "source": src_series,
        },
        columns=list(FO_MWPL_COLUMNS),
    )

    out = out.loc[
        out["trade_date"].notna()
        & (out["symbol"] != "")
        & np.isfinite(out["mwpl"])
        & (out["mwpl"] > 0.0)
        & np.isfinite(out["open_interest"])
        & (out["open_interest"] >= 0.0)
    ].copy()
    if out.empty:
        return _empty_fo_mwpl_df()

    return (
        out.drop_duplicates(subset=["trade_date", "symbol"], keep="last")
        .sort_values(["trade_date", "symbol"])
        .reset_index(drop=True)
    )


async def _http_get_nse_official(
    http_client: Any,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
) -> Any:
    """Invoke `http_client.get(...)` supporting both async ResilientHTTPClient and test stubs."""
    req_headers = headers or ARCHIVE_HEADERS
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


async def fetch_nse_mwpl_official(
    http_client: Any,
    *,
    trade_date: date | None = None,
    urls: Sequence[str] | None = None,
) -> pd.DataFrame:
    """
    Fetch official NSE F&O Combined OI / MWPL CSV (or ZIP) strictly from official
    `nseindia.com` / `nsearchives.nseindia.com` domains.
    Raises `ValueError` immediately if any candidate URL is outside official NSE domains.
    Fails closed by returning an empty DataFrame on network/HTTP/parse errors.
    """
    target_dt = trade_date or today_ist()
    if urls is not None:
        candidate_urls = list(urls)
    else:
        dt_slug = target_dt.strftime("%d%m%Y")
        candidate_urls = [
            f"https://nsearchives.nseindia.com/archives/nsccl/mwpl/combineoi_{dt_slug}.zip",
            f"https://nsearchives.nseindia.com/archives/nsccl/mwpl/nseoi_{dt_slug}.zip",
        ]

    for url in candidate_urls:
        if not is_official_nse_url(url):
            raise ValueError(
                f"Unofficial NSE MWPL URL rejected ({url!r}); only official nseindia.com / nsearchives.nseindia.com domains are permitted."
            )

    for url in candidate_urls:
        try:
            resp = await _http_get_nse_official(http_client, url, headers=ARCHIVE_HEADERS, timeout=30.0)
            status = int(getattr(resp, "status_code", 0) or 0)
            if status != 200:
                logger.warning("[NSE MWPL] HTTP %s from %s", status, url)
                continue
            raw_content = getattr(resp, "content", None)
            if isinstance(raw_content, (bytes, bytearray)):
                payload: str | bytes = bytes(raw_content)
            else:
                text_val = getattr(resp, "text", "")
                payload = text_val if isinstance(text_val, str) else b""
            if not payload:
                logger.warning("[NSE MWPL] Empty payload from %s", url)
                continue
            fallback_td = trade_date if urls is not None else target_dt
            parsed = parse_nse_mwpl_csv(payload, trade_date=fallback_td, source="NSE_MWPL")
            if not parsed.empty:
                return parsed
            logger.warning("[NSE MWPL] Parsed 0 valid rows from %s", url)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[NSE MWPL] Fetch failed for %s: %s", url, exc)

    return _empty_fo_mwpl_df()


def write_fo_mwpl(lake_root: Path, df: pd.DataFrame) -> Path:
    """Atomically upsert NSE F&O MWPL rows into `derivatives/fo_mwpl.parquet`."""
    target = Path(lake_root) / "derivatives" / "fo_mwpl.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    if df is None or df.empty:
        if not target.exists():
            write_parquet_atomic(_empty_fo_mwpl_df(), target)
        return target
    out = df[list(FO_MWPL_COLUMNS)].copy()
    out["trade_date"] = pd.to_datetime(out["trade_date"], errors="coerce").dt.normalize()
    out = out.dropna(subset=["trade_date"]).copy()
    out["mwpl"] = pd.to_numeric(out["mwpl"], errors="coerce").astype("float64")
    out["open_interest"] = pd.to_numeric(out["open_interest"], errors="coerce").astype("float64")
    out["mwpl_pct"] = pd.to_numeric(out["mwpl_pct"], errors="coerce").astype("float64")
    out["in_ban"] = out["in_ban"].astype(bool)
    upsert_parquet_partition(
        out,
        target,
        dedup_cols=["trade_date", "symbol"],
        sort_cols=["trade_date", "symbol"],
    )
    return target


async def sync_fo_mwpl(
    cfg: LakeConfig | Path,
    http_client: Any,
    *,
    trade_date: date | None = None,
    urls: Sequence[str] | None = None,
) -> int:
    """
    Fetch official NSE F&O MWPL and upsert atomically into `derivatives/fo_mwpl.parquet`.
    Returns row count written (0 on failure, never wiping existing Parquet).
    """
    root_dir = cfg.root_dir if isinstance(cfg, LakeConfig) else Path(cfg)
    df = await fetch_nse_mwpl_official(http_client, trade_date=trade_date, urls=urls)
    if df.empty:
        logger.warning("[NSE MWPL] No rows fetched; existing Parquet preserved.")
        return 0
    write_fo_mwpl(root_dir, df)
    return len(df)
