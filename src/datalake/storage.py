from __future__ import annotations

import gc
import io
import logging
import math
import os
import re
import time
import uuid
from pathlib import Path

import numpy as np
import pandas as pd


def _detect_parquet_engine() -> str | None:
    try:
        import pyarrow  # noqa: F401
        return "pyarrow"
    except ImportError:
        try:
            import fastparquet  # noqa: F401
            return "fastparquet"
        except ImportError:
            return None


logger = logging.getLogger("datalake.storage")

SCHEMA_VERSION = "1.0.0"
_SCHEMA_VERSION_KEY = b"bfinance_schema_version"

_PARQUET_ENGINE = _detect_parquet_engine()
HAS_PARQUET = _PARQUET_ENGINE is not None


NUMERIC_FLOAT_COLS: frozenset[str] = frozenset({
    # Corporate Action numeric columns
    "DividendPerShareRs",
    "BonusNew",
    "BonusHeld",
    "SplitFromFV",
    "SplitToFV",
    "ShareMultiplier",
    # Equity & Derivatives OHLCV + Delivery numeric columns
    "Open",
    "High",
    "Low",
    "Close",
    "Last",
    "PrevClose",
    "Volume",
    "TurnoverValue",
    "Trades",
    "DeliverableQty",
    "DeliveryPct",
    "StrikePrice",
    "SettlePrice",
    "UnderlyingPrice",
    "Contracts",
    "OpenInterest",
    "ChangeInOI",
    # Index & Mutual Fund numeric columns
    "TRI",
    "PE",
    "PB",
    "DivYield",
    "TurnoverCr",
    "LastPrice",
    "Variation",
    "Change",
    "PercentChange",
    "PreviousClose",
    "YearHigh",
    "YearLow",
    "Advances",
    "Declines",
    "Unchanged",
    "PerChange30d",
    "PerChange365d",
    "TotalTradedVolume",
    "TotalTradedValue",
    "FFMC",
    "NearWKH",
    "NearWKL",
    "PreOpenVolume",
    "NAV",
    # Shareholding numeric columns
    "PromoterPct",
    "PublicPct",
    "TotalShares",
    "PromoterPledgedShares",
    "PromoterPledgedPct",
    "MutualFundsPct",
    "FPI_Pct",
    "InsurancePct",
    "RetailPct",
    "Shares",
    "PctOfTotal",
    "PledgedShares",
    "PledgedPct",
    # Deals & Flows numeric columns
    "Quantity",
    "Quantity Traded",
    "Trade Price / Wght. Avg. Price",
    "buyValue",
    "sellValue",
    "netValue",
    # F&O Participant OI & Volume numeric contract columns
    "Future Index Long",
    "Future Index Short",
    "Future Stock Long",
    "Future Stock Short",
    "Option Index Call Long",
    "Option Index Put Long",
    "Option Index Call Short",
    "Option Index Put Short",
    "Option Stock Call Long",
    "Option Stock Put Long",
    "Option Stock Call Short",
    "Option Stock Put Short",
    "Total Long Contracts",
    "Total Short Contracts",
})

_NUMERIC_SUFFIXES: tuple[str, ...] = ("_Cr", "_Rs", "_Pct")


def _is_numeric_col(col_name: str) -> bool:
    return col_name in NUMERIC_FLOAT_COLS or col_name.endswith(_NUMERIC_SUFFIXES)


def _clean_object_value(v: object) -> str | None:
    if v is None or v is pd.NA:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", errors="replace")
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        return str(v)
    return str(v)


def _coerce_numeric_series(s: pd.Series, default_val: float | None = None) -> pd.Series:
    if pd.api.types.is_object_dtype(s) or pd.api.types.is_string_dtype(s):
        s = s.map(
            lambda v: v.decode("utf-8", errors="replace").replace(",", "").strip()
            if isinstance(v, (bytes, bytearray))
            else (
                None
                if (v is None or v is pd.NA or (isinstance(v, float) and math.isnan(v)))
                else (v.replace(",", "").strip() if isinstance(v, str) else v)
            )
        )
    res = pd.to_numeric(s, errors="coerce").astype("float64")
    res = res.replace([np.inf, -np.inf], np.nan)
    if default_val is not None:
        res = res.fillna(default_val).astype("float64")
    return res


_ISO_TZ_SUFFIX_RE = re.compile(r"(?<=\d)(?:[Zz]|[+-]\d{2}:?\d{2})$")


def _strip_tz_to_naive(s: pd.Series) -> pd.Series:
    """Convert a datetime/tz-aware/mixed temporal series to tz-naive datetime64[ns]."""
    if isinstance(s.dtype, pd.DatetimeTZDtype):
        return s.dt.tz_localize(None)
    if pd.api.types.is_datetime64_any_dtype(s):
        return s

    # Mixed tz-aware / tz-naive / string timestamps: strip per-element tz preserving wall-clock date
    def _strip_elem(v: object) -> object:
        if v is None or v is pd.NA:
            return pd.NaT
        if isinstance(v, str):
            sv = v.strip()
            return _ISO_TZ_SUFFIX_RE.sub("", sv) if ("T" in sv or ":" in sv) else sv
        if isinstance(v, pd.Timestamp):
            return v.tz_localize(None) if v.tzinfo is not None else v
        if hasattr(v, "tzinfo") and getattr(v, "tzinfo", None) is not None:
            return v.replace(tzinfo=None)
        return v

    cleaned = s.map(_strip_elem)
    res = pd.to_datetime(cleaned, format="mixed", errors="coerce")
    if isinstance(res.dtype, pd.DatetimeTZDtype):
        return res.dt.tz_localize(None)
    if pd.api.types.is_datetime64_any_dtype(res):
        return res
    # Mixed ISO tz-offset strings + naive strings/NaT yield object dtype on pandas 2.2:
    # strip tzinfo from the parsed Timestamp/datetime elements preserving wall-clock date.
    res2 = pd.to_datetime(res.map(_strip_elem), errors="coerce")
    if isinstance(res2.dtype, pd.DatetimeTZDtype):
        return res2.dt.tz_localize(None)
    if pd.api.types.is_datetime64_any_dtype(res2):
        return res2
    return pd.to_datetime(s, errors="coerce", utc=True).dt.tz_localize(None)


_ISO_DATE_PREFIX_RE = re.compile(r"^\d{4}[-/]")


def parse_indian_date(val: object) -> pd.Timestamp:
    """Parse a single ISO, Indian DD-MM-YYYY, or tz-aware/naive date into an IST-naive normalized Timestamp."""
    if val is None or val is pd.NA:
        return pd.NaT
    if isinstance(val, (float, np.floating)) and math.isnan(float(val)):
        return pd.NaT
    if not isinstance(val, str):
        try:
            ts = pd.Timestamp(val)
        except (ValueError, TypeError):
            return pd.NaT
        if pd.isna(ts):
            return pd.NaT
        if ts.tzinfo is not None:
            ts = ts.tz_convert("Asia/Kolkata").tz_localize(None)
        return ts.normalize()

    s = val.strip()
    if not s:
        return pd.NaT
    if _ISO_DATE_PREFIX_RE.match(s):
        ts = pd.to_datetime(s, format="ISO8601", errors="coerce")
        if pd.isna(ts):
            ts = pd.to_datetime(s, format="mixed", yearfirst=True, errors="coerce")
    else:
        ts = pd.to_datetime(s, format="mixed", dayfirst=True, errors="coerce")
    if pd.isna(ts):
        return pd.NaT
    if ts.tzinfo is not None:
        ts = ts.tz_convert("Asia/Kolkata").tz_localize(None)
    return ts.normalize()


def parse_dates_ist_naive(series: pd.Series) -> pd.Series:
    """Parse ISO8601, Indian DD-MM-YYYY, and mixed-timezone date Series into IST-naive normalized datetime64[ns]."""
    if isinstance(series.dtype, pd.DatetimeTZDtype):
        return series.dt.tz_convert("Asia/Kolkata").dt.tz_localize(None).dt.normalize()
    if pd.api.types.is_datetime64_any_dtype(series):
        return series.dt.normalize()
    if series.empty:
        return pd.Series(dtype="datetime64[ns]", index=series.index)

    try:
        parsed = pd.to_datetime(series, format="ISO8601", errors="coerce")
    except (ValueError, TypeError):
        return pd.to_datetime(series.map(parse_indian_date), errors="coerce").dt.normalize()

    if parsed.dtype == object:
        return pd.to_datetime(series.map(parse_indian_date), errors="coerce").dt.normalize()
    if isinstance(parsed.dtype, pd.DatetimeTZDtype):
        parsed = parsed.dt.tz_convert("Asia/Kolkata").dt.tz_localize(None)

    missing = parsed.isna()
    if missing.any():
        try:
            fallback = pd.to_datetime(series[missing].map(parse_indian_date), errors="coerce")
        except (ValueError, TypeError):
            fallback = pd.Series(pd.NaT, index=series[missing].index, dtype="datetime64[ns]")
        parsed = parsed.where(~missing, fallback)

    return parsed.dt.normalize()


def sanitize_for_parquet(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure numeric action columns are float64, scrub +/-Inf to NaN, normalize tz-aware datetimes, and normalize object columns for Parquet serialization."""
    out = df.copy()
    if out.columns.duplicated().any():
        out = out.loc[:, ~out.columns.duplicated()].copy()

    for col in out.columns:
        if _is_numeric_col(str(col)):
            default_v = 1.0 if col == "ShareMultiplier" else None
            out[col] = _coerce_numeric_series(out[col], default_val=default_v)
        elif isinstance(out[col].dtype, pd.DatetimeTZDtype):
            out[col] = out[col].dt.tz_localize(None)
        elif pd.api.types.is_float_dtype(out[col]):
            out[col] = out[col].replace([np.inf, -np.inf], np.nan)
        elif pd.api.types.is_object_dtype(out[col]):
            out[col] = out[col].map(_clean_object_value)
    return out


def read_schema_version(path: Path | str) -> str | None:
    """Read embedded `bfinance_schema_version` from a Parquet file's Arrow schema metadata."""
    p = Path(path)
    if not p.exists() or _PARQUET_ENGINE != "pyarrow":
        return None
    try:
        import pyarrow.parquet as pq

        schema = pq.read_schema(p)
        meta = schema.metadata or {}
        raw = meta.get(_SCHEMA_VERSION_KEY)
        if raw is None:
            return None
        return raw.decode("utf-8", errors="replace")
    except Exception as exc:
        logger.debug("Failed to read Parquet schema version from %s: %s", p, exc)
        return None


def read_table_safe(path: Path) -> pd.DataFrame:
    """
    Read a Parquet partition via an in-memory BytesIO buffer so PyArrow never holds
    a lingering memory-map or OS file handle on Windows.
    """
    raw_bytes = path.read_bytes()
    buf = io.BytesIO(raw_bytes)
    if HAS_PARQUET:
        return pd.read_parquet(buf)
    return pd.read_pickle(buf)


def write_parquet_atomic(
    df: pd.DataFrame,
    target_path: Path,
    row_group_size: int = 10_000,
    already_sanitized: bool = False,
) -> None:
    """
    Write a DataFrame to Zstandard-compressed Parquet atomically via a temporary file with
    `row_group_size=10_000` so remote HTTP Byte-Range queries (DuckDB httpfs / PyArrow)
    only download ~250 KB per stock instead of the whole file.
    """
    row_group_size = max(1, int(row_group_size))
    target_path.parent.mkdir(parents=True, exist_ok=True)
    clean_df = df if already_sanitized else sanitize_for_parquet(df)
    tmp_path = target_path.with_name(f"{target_path.stem}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        if _PARQUET_ENGINE == "pyarrow":
            import pyarrow as pa

            schema = pa.Schema.from_pandas(clean_df, preserve_index=False)
            meta = dict(schema.metadata or {})
            meta[_SCHEMA_VERSION_KEY] = SCHEMA_VERSION.encode("utf-8")
            schema = schema.with_metadata(meta)
            clean_df.to_parquet(
                tmp_path,
                engine="pyarrow",
                compression="zstd",
                index=False,
                schema=schema,
                row_group_size=row_group_size,
                write_page_index=True,
                data_page_size=64 * 1024,
            )
        elif _PARQUET_ENGINE == "fastparquet":
            clean_df.to_parquet(
                tmp_path,
                engine="fastparquet",
                compression="zstd",
                index=False,
                row_group_offsets=row_group_size,
            )
        else:
            clean_df.to_pickle(tmp_path)

        last_err: Exception | None = None
        for attempt in range(8):
            try:
                os.replace(tmp_path, target_path)
                return
            except PermissionError as exc:
                last_err = exc
                gc.collect()
                time.sleep(0.05 * (attempt + 1))
        if last_err is not None:
            raise last_err
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError as exc:
                logger.debug("Failed to remove temporary Parquet file %s: %s", tmp_path, exc)


def upsert_parquet_partition(
    new_df: pd.DataFrame,
    target_path: Path,
    dedup_cols: list[str],
    sort_cols: list[str] | None = None,
    row_group_size: int = 10_000,
) -> int:
    """
    Merge `new_df` into an existing Parquet file (if present), deduplicate by `dedup_cols`
    keeping the newest rows, sort, and write atomically. Returns total rows in partition.
    """
    if new_df is None or new_df.empty:
        return 0

    if target_path.exists():
        existing_df = read_table_safe(target_path)
        if existing_df.columns.duplicated().any():
            existing_df = existing_df.loc[:, ~existing_df.columns.duplicated()].copy()
        new_clean = sanitize_for_parquet(new_df)
        # Harmonize temporal columns when one side is datetime/tz-aware and the other is string/tz-aware
        harmonized_dt_cols: set[str] = set()
        for col in set(existing_df.columns) & set(new_clean.columns):
            ex_dt = pd.api.types.is_datetime64_any_dtype(existing_df[col]) or isinstance(existing_df[col].dtype, pd.DatetimeTZDtype)
            nw_dt = pd.api.types.is_datetime64_any_dtype(new_clean[col]) or isinstance(new_clean[col].dtype, pd.DatetimeTZDtype)
            if ex_dt or nw_dt:
                harmonized_dt_cols.add(col)
                if not pd.api.types.is_datetime64_any_dtype(existing_df[col]) or isinstance(existing_df[col].dtype, pd.DatetimeTZDtype):
                    existing_df[col] = _strip_tz_to_naive(existing_df[col])
                if not pd.api.types.is_datetime64_any_dtype(new_clean[col]) or isinstance(new_clean[col].dtype, pd.DatetimeTZDtype):
                    new_clean[col] = _strip_tz_to_naive(new_clean[col])
        # Fast-check ALL existing_df columns for dirty/legacy dtypes (+/-inf, tz-aware, non-string object, non-float numeric)
        for col in existing_df.columns:
            if col in harmonized_dt_cols:
                continue
            s = existing_df[col]
            if _is_numeric_col(str(col)):
                if pd.api.types.is_float_dtype(s):
                    arr = s.to_numpy(dtype=float, copy=False)
                    if np.isinf(arr).any():
                        existing_df[col] = s.replace([np.inf, -np.inf], np.nan)
                    if col == "ShareMultiplier" and existing_df[col].isna().any():
                        existing_df[col] = existing_df[col].fillna(1.0).astype("float64")
                else:
                    default_v = 1.0 if col == "ShareMultiplier" else None
                    existing_df[col] = _coerce_numeric_series(s, default_val=default_v)
            elif isinstance(s.dtype, pd.DatetimeTZDtype):
                existing_df[col] = s.dt.tz_localize(None)
            elif pd.api.types.is_float_dtype(s):
                arr = s.to_numpy(dtype=float, copy=False)
                if np.isinf(arr).any():
                    existing_df[col] = s.replace([np.inf, -np.inf], np.nan)
            elif pd.api.types.is_object_dtype(s):
                inferred = pd.api.types.infer_dtype(s, skipna=True)
                if inferred not in ("string", "empty"):
                    existing_df[col] = s.map(_clean_object_value)
        combined = pd.concat([existing_df, new_clean], ignore_index=True)
        # If concat promoted a shared non-numeric column to mixed object (e.g. string + float), clean it
        for col in set(existing_df.columns) & set(new_clean.columns):
            if pd.api.types.is_object_dtype(combined[col]) and (
                existing_df[col].dtype != new_clean[col].dtype
            ):
                inferred = pd.api.types.infer_dtype(combined[col], skipna=True)
                if inferred not in ("string", "empty"):
                    combined[col] = combined[col].map(_clean_object_value)
        if "ShareMultiplier" in combined.columns and combined["ShareMultiplier"].isna().any():
            combined["ShareMultiplier"] = combined["ShareMultiplier"].fillna(1.0).astype("float64")
        del existing_df, new_clean
    else:
        combined = sanitize_for_parquet(new_df)

    valid_dedup = [c for c in dedup_cols if c in combined.columns]
    if valid_dedup:
        combined = combined.drop_duplicates(subset=valid_dedup, keep="last")

    if sort_cols is None and "Symbol" in combined.columns and "Date" in combined.columns:
        sort_cols = ["Symbol", "Date"]

    valid_sort = [c for c in (sort_cols or valid_dedup) if c in combined.columns]
    if valid_sort:
        combined = combined.sort_values(valid_sort).reset_index(drop=True)

    write_parquet_atomic(combined, target_path, row_group_size=row_group_size, already_sanitized=True)
    return len(combined)
