from __future__ import annotations

import asyncio
import gc
import hashlib
import io
import json
import logging
import math
import os
import re
import shutil
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from datalake.config import now_ist, today_ist
from datalake.engine import UnifiedLakeEngine
from datalake.http_client import ARCHIVE_HEADERS, ResilientHTTPClient
from datalake.storage import read_table_safe, sanitize_for_parquet, write_parquet_atomic

logger = logging.getLogger("datalake.sync")

CONTRACT_VERSION = "1.0.0"


def _parse_dates_safe(series: pd.Series) -> pd.Series:
    """Parse date/datetime series accurately for both ISO YYYY-MM-DD and Indian DD-MM-YYYY formats."""
    if isinstance(series.dtype, pd.DatetimeTZDtype):
        return series.dt.tz_localize(None)
    if pd.api.types.is_datetime64_any_dtype(series):
        return series
    str_s = series.astype(str).str.strip()
    iso_mask = series.notna() & str_s.str.match(r"^\d{4}-\d{2}-\d{2}(?:[T\s].*)?$")
    out = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns]")
    if iso_mask.any():
        out.loc[iso_mask] = pd.to_datetime(str_s[iso_mask], format="ISO8601", errors="coerce")
    non_iso = series.notna() & ~iso_mask
    if non_iso.any():
        out.loc[non_iso] = pd.to_datetime(series[non_iso], format="mixed", dayfirst=True, errors="coerce")
    return out


def _classify_sync_profile(rel_path: str) -> str:
    """Classify a release file into a sync profile tier.

    Historical F&O chains (`_fo_` under `derivatives/`) are split into the
    current-year yearly file (`derivatives_recent`) and older archives
    (`derivatives_archive`); everything else is durable `core_longterm` data.
    """
    if rel_path.startswith("derivatives/") and "_fo_" in rel_path:
        cur_yr = str(today_ist().year)
        if rel_path.endswith(f"_{cur_yr}.parquet"):
            return "derivatives_recent"
        return "derivatives_archive"
    return "core_longterm"


def _matches_sync_profile(rel_path: str, meta: dict, profile: str | None) -> bool:
    """Return True when `rel_path` belongs in the requested sync profile.

    - `full` keeps everything.
    - `core_longterm` keeps durable data plus the current IST year's F&O file
      (`derivatives_recent`), dropping historical F&O archives.
    - `core_no_fo` keeps only durable `core_longterm` data (no F&O at all).
    - Any other value is rejected so callers cannot silently get a partial lake.

    The tier is read from the manifest entry's ``profile`` field, falling back
    to classifying the path directly for older manifests.
    """
    if not profile or profile == "full":
        return True
    tier = meta.get("profile") or _classify_sync_profile(rel_path)
    if profile == "core_longterm":
        return tier in ("core_longterm", "derivatives_recent")
    if profile == "core_no_fo":
        return tier == "core_longterm"
    raise ValueError(
        f"Unknown sync profile {profile!r}. Use 'full', 'core_longterm', or 'core_no_fo'."
    )


def compute_sha256(path: Path) -> str:
    """Compute SHA-256 hash of a file efficiently in 1MB chunks."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _extract_max_year_date(series: pd.Series) -> str | None:
    """Extract the latest fiscal/calendar year from a `Year` column (e.g. '2024-2025', '2024-25', 2025) as 'YYYY-03-31'."""
    years: list[int] = []
    for raw in series.dropna():
        s = str(raw).strip()
        if not s:
            continue
        m_short = re.search(r"((?:19|20)\d{2})\s*[-/]\s*(\d{2})(?!\d)", s)
        if m_short:
            y1 = int(m_short.group(1))
            y2 = (y1 // 100) * 100 + int(m_short.group(2))
            if y2 < y1:
                y2 += 100
            years.append(y2)
            continue
        found = [int(y) for y in re.findall(r"(?:19|20)\d{2}", s)]
        if found:
            years.append(max(found))
    if not years:
        return None
    return f"{max(years):04d}-03-31"


def build_manifest(data_dir: Path) -> dict:
    """
    Build `data/manifest.json` mapping each relative path (e.g. 'equities/nse_cm_2026.parquet')
    to its release asset filename ('equities__nse_cm_2026.parquet'), size_bytes, sha256, and latest_date watermark.
    """
    files_meta: dict[str, dict] = {}
    latest_dates: dict[str, str] = {}
    for pq in sorted(data_dir.rglob("*.parquet")):
        rel = pq.relative_to(data_dir).as_posix()
        asset_name = rel.replace("/", "__")
        max_dt_str = None
        try:
            import pyarrow.parquet as pq_mod
            pf = pq_mod.ParquetFile(pq)
            date_col = next(
                (
                    c for c in (
                        "Date", "ExDate", "PeriodEnd", "QuarterEnd", "MeetingDate",
                        "SnapshotDate", "FilingTimestamp", "ChangeDate", "date", "Year",
                    )
                    if c in pf.schema.names
                ),
                None,
            )
            if date_col is not None and pf.num_row_groups > 0:
                # Fast path: O(row_groups) max via PyArrow Parquet statistics on temporal columns
                col_idx = pf.schema_arrow.get_field_index(date_col)
                field_type = pf.schema_arrow.field(col_idx).type if col_idx >= 0 else None
                import pyarrow as pa
                if date_col != "Year" and field_type is not None and (
                    pa.types.is_timestamp(field_type) or pa.types.is_date(field_type)
                ):
                    stat_maxes = []
                    for rg_i in range(pf.num_row_groups):
                        col_meta = pf.metadata.row_group(rg_i).column(col_idx)
                        if col_meta.is_stats_set and col_meta.statistics.has_min_max and col_meta.statistics.max is not None:
                            stat_maxes.append(col_meta.statistics.max)
                    if stat_maxes:
                        max_ts = pd.to_datetime(max(stat_maxes), errors="coerce")
                        if pd.notna(max_ts):
                            max_dt_str = max_ts.strftime("%Y-%m-%d")
                if max_dt_str is None:
                    d_df = pd.read_parquet(pq, columns=[date_col])
                    if not d_df.empty:
                        if date_col == "Year":
                            max_dt_str = _extract_max_year_date(d_df[date_col])
                        else:
                            max_ts = pd.to_datetime(d_df[date_col], format="mixed", errors="coerce").max()
                            if pd.notna(max_ts):
                                max_dt_str = max_ts.strftime("%Y-%m-%d")
        except Exception as exc:  # noqa: BLE001
            logger.debug("[Manifest] Date watermark skipped for %s: %s", rel, exc)
        entry = {
            "asset_name": asset_name,
            "size_bytes": pq.stat().st_size,
            "sha256": compute_sha256(pq),
            "profile": _classify_sync_profile(rel),
        }
        if max_dt_str:
            entry["latest_date"] = max_dt_str
            latest_dates[rel] = max_dt_str
        files_meta[rel] = entry

    manifest = {
        "version": 1,
        "contract_version": CONTRACT_VERSION,
        "generated_at": now_ist().isoformat(),
        "file_count": len(files_meta),
        "latest_dates": latest_dates,
        "files": files_meta,
    }
    tmp_manifest = data_dir / "manifest.json.tmp"
    tmp_manifest.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    os.replace(tmp_manifest, data_dir / "manifest.json")
    return manifest


def build_unified_security_master(data_dir: Path) -> Path | None:
    """Build a single deduplicated crosswalk Parquet spanning NSE + BSE identities.

    Identities are deduplicated on ``(symbol, bse_code, isin)`` across both the
    symbol and BSE-code indexes, sorted by ``(primary_exchange, symbol)`` and
    written atomically to ``universe/security_master_unified.parquet``.

    Returns the path to the written Parquet, or ``None`` when there are no rows.
    """
    eng = UnifiedLakeEngine(data_dir)
    try:
        try:
            eng._ensure_crosswalk(use_unified_cache=False)
        except TypeError as exc:
            # Legacy/test engines expose _ensure_crosswalk() without the cache-bypass flag.
            if "use_unified_cache" not in str(exc):
                raise
            eng._ensure_crosswalk()

        seen: set[tuple[str | None, str | None, str | None]] = set()
        identities = []
        for ident in list(eng._by_symbol.values()) + list(eng._by_bse.values()):
            key = (ident.symbol, ident.bse_code, ident.isin)
            if key in seen:
                continue
            seen.add(key)
            identities.append(ident)
    finally:
        if hasattr(eng, "close"):
            eng.close()

    if not identities:
        return None

    rows = [
        {
            "symbol": ident.symbol,
            "bse_code": ident.bse_code,
            "isin": ident.isin,
            "company_name": ident.company_name,
            "industry": ident.industry,
            "face_value": ident.face_value,
            "listing_date": ident.listing_date,
            "primary_exchange": ident.primary_exchange,
            "aliases_json": json.dumps(list(ident.aliases)),
        }
        for ident in identities
    ]
    df = pd.DataFrame(rows).sort_values(["primary_exchange", "symbol"]).reset_index(drop=True)

    out_path = data_dir / "universe" / "security_master_unified.parquet"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(df, out_path, row_group_size=5000)
    return out_path


def build_compacted_equity_bundles(
    data_dir: Path,
    staging_dir: Path,
    manifest: dict,
    old_manifest: dict | None = None,
    remote_sizes: dict[str, int] | None = None,
) -> dict[str, dict]:
    """
    Compacts all completed historical years (< current_year) into a single
    `(Symbol, Date)`-sorted Parquet bundle per exchange (`compacted__nse_cm_hist.parquet`
    and `compacted__bse_cm_hist.parquet`) so multi-decade RemoteLakeClient queries
    only read 2 files (hist + current_year) instead of 32 files.
    """
    eq_dir = data_dir / "equities"
    if not eq_dir.exists():
        return {}

    current_year = today_ist().year
    compacted_meta: dict[str, dict] = {}
    old_files = (old_manifest or {}).get("files", {})
    old_compacted = (old_manifest or {}).get("compacted_files", {})

    for exch in ("nse", "bse"):
        hist_files = []
        for pq in sorted(eq_dir.glob(f"{exch}_cm_*.parquet")):
            yr_str = pq.stem.split("_")[-1]
            if yr_str.isdigit() and int(yr_str) < current_year:
                hist_files.append((int(yr_str), pq))

        if not hist_files:
            continue

        asset_name = f"compacted__{exch}_cm_hist.parquet"
        min_yr, max_yr = hist_files[0][0], hist_files[-1][0]

        # Check if all underlying historical yearly files are unchanged since previous manifest
        hist_unchanged = bool(old_compacted.get(asset_name)) and all(
            old_files.get(p.relative_to(data_dir).as_posix(), {}).get("sha256")
            == manifest["files"].get(p.relative_to(data_dir).as_posix(), {}).get("sha256")
            for _, p in hist_files
        )
        prev_meta = old_compacted.get(asset_name, {})
        on_remote = (
            remote_sizes is not None
            and prev_meta.get("size_bytes") is not None
            and remote_sizes.get(asset_name) == prev_meta.get("size_bytes")
        )

        if hist_unchanged and on_remote:
            compacted_meta[asset_name] = prev_meta
            logger.info("[Release Stage] %s unchanged on remote (%d..%d); skipping rebuild.", asset_name, min_yr, max_yr)
            continue

        logger.info("[Release Stage] Building %s (%d..%d across %d files)...", asset_name, min_yr, max_yr, len(hist_files))
        frames = [read_table_safe(p) for _, p in hist_files]
        frames = [f for f in frames if not f.empty]
        if not frames:
            continue

        combined = sanitize_for_parquet(pd.concat(frames, ignore_index=True))
        del frames
        if "Date" in combined.columns:
            combined["Date"] = pd.to_datetime(combined["Date"], format="mixed", errors="coerce")
            combined = combined.dropna(subset=["Date"])
        id_col = "InstrumentId" if "InstrumentId" in combined.columns else ("Symbol" if "Symbol" in combined.columns else None)
        if id_col is not None:
            dedup_cols = [c for c in ("Date", "Exchange", id_col, "Series") if c in combined.columns]
            if dedup_cols:
                combined = combined.drop_duplicates(subset=dedup_cols, keep="last")
        sort_cols = ["Symbol", "Date"] if exch == "nse" else ["InstrumentId", "Date"]
        valid_sort = [c for c in sort_cols if c in combined.columns]
        if valid_sort:
            combined = combined.sort_values(valid_sort).reset_index(drop=True)

        dst = staging_dir / asset_name
        write_parquet_atomic(combined, dst, row_group_size=5_000, already_sanitized=True)
        del combined
        gc.collect()

        sz = dst.stat().st_size
        if sz >= 1_950_000_000:
            dst.unlink(missing_ok=True)
            continue

        compacted_meta[asset_name] = {
            "asset_name": asset_name,
            "min_year": min_yr,
            "max_year": max_yr,
            "size_bytes": sz,
            "sha256": compute_sha256(dst),
        }

    return compacted_meta


def _serialize_ticker_parquet(df: pd.DataFrame) -> bytes:
    """
    Serialize a single ticker's DataFrame into a compact Zstd Parquet byte slice.
    `write_statistics=False` eliminates ~16 KB/ticker of redundant footer stats,
    shrinking packfiles by 60-80%.
    """
    buf = io.BytesIO()
    df.to_parquet(
        buf,
        compression="zstd",
        index=False,
        write_statistics=False,
    )
    return buf.getvalue()


def _pack_frames_by_symbol(
    frames: list[pd.DataFrame],
    alias_to_canon: dict[str, str],
    target_pack_path: Path,
    exchange: str = "NSE",
    adjuster: Any = None,
) -> dict[str, list[int]]:
    """
    Concatenates `frames`, maps historical renamed symbols (or BSE InstrumentIds) to their
    canonical key, runs OHLCVAdjuster, serializes each ticker into an independent Parquet
    byte slice in parallel, writes `target_pack_path`, and returns `{key: [byte_offset, byte_length]}`.
    """
    if not frames:
        return {}

    combined = sanitize_for_parquet(pd.concat(frames, ignore_index=True))
    del frames
    exch = exchange.upper()
    key_col = "InstrumentId" if (exch == "BSE" and "InstrumentId" in combined.columns) else "Symbol"
    if combined.empty or key_col not in combined.columns:
        return {}

    raw_key = combined[key_col].astype(str).str.replace(r"\.0$", "", regex=True).str.strip().str.upper()
    combined["_CanonSym"] = raw_key.map(lambda s: alias_to_canon.get(s, s))

    grouped: list[tuple[str, pd.DataFrame]] = []
    for sym, grp in combined.groupby("_CanonSym", sort=True):
        clean_grp = grp.drop(columns=["_CanonSym"])
        if exch == "NSE":
            clean_grp = UnifiedLakeEngine._dedup_nse_equity_series(clean_grp)
        else:
            clean_grp = clean_grp.sort_values("Date").drop_duplicates(subset=["Date"], keep="last").reset_index(drop=True)
        if adjuster is not None:
            clean_grp = adjuster.apply_adjustments(
                clean_grp, str(sym), exchange=exch, auto_adjust=False, include_future_splits=True
            )
        grouped.append((str(sym), clean_grp.reset_index(drop=True)))
    del combined

    with ThreadPoolExecutor(max_workers=min(8, (os.cpu_count() or 4))) as pool:
        blobs = list(pool.map(lambda item: _serialize_ticker_parquet(item[1]), grouped))

    offsets: dict[str, list[int]] = {}
    cursor = 0
    target_pack_path.parent.mkdir(parents=True, exist_ok=True)
    with target_pack_path.open("wb") as f:
        for (sym, _), blob in zip(grouped, blobs):
            size = len(blob)
            f.write(blob)
            offsets[sym] = [cursor, size]
            cursor += size
    return offsets


def build_company_dossier_pack(
    data_dir: Path,
    staging_dir: Path,
    alias_to_canon: dict[str, str],
    scrip_to_canon: dict[str, str] | None = None,
) -> dict[str, list[int]]:
    """
    Packs all NSE & BSE non-price datasets (Financials, NSE+BSE Shareholding, >1% Holders,
    NSE+BSE Corporate Actions, Deals, Insider Trades, Concalls, Annual Reports) per canonical
    symbol (or BSE ScripCode for BSE-only companies) into `by_ticker__nse_dossier.pack`.
    """
    import zlib

    scrip_map = scrip_to_canon or {}
    tables = {
        "financials": ("fundamentals/xbrl_financials.parquet", "Symbol", None),
        "shareholding": ("shareholding/nse_shareholding_summary.parquet", "Symbol", None),
        "shareholding_bse": ("shareholding/bse_shareholding_history.parquet", "Symbol", "ScripCode"),
        "named_holders": ("shareholding/named_shareholders.parquet", "Symbol", "ScripCode"),
        "actions": ("actions/nse_corporate_actions.parquet", "symbol", None),
        "actions_bse": ("actions/bse_corporate_actions.parquet", "short_name", "scrip_code"),
        "deals": ("deals/bulk_block_deals.parquet", "Symbol", None),
        "short_selling": ("deals/short_selling.parquet", "Symbol", None),
        "insider_trades": ("deals/insider_trading_pit.parquet", "symbol", None),
        "annual_reports": ("documents/annual_reports.parquet", "Symbol", "ScripCode"),
        "concalls": ("documents/concalls_and_filings.parquet", "Symbol", "ScripCode"),
    }

    by_sym: dict[str, dict[str, list[dict]]] = {}
    for key, (rel_path, sym_col, scrip_col) in tables.items():
        p = data_dir / rel_path
        if not p.exists():
            continue
        df = read_table_safe(p)
        if df.empty:
            continue
        for col in df.select_dtypes(include=["datetime64[ns]", "datetimetz"]).columns:
            df[col] = df[col].dt.strftime("%Y-%m-%d")

        if sym_col and sym_col in df.columns:
            raw_s = df[sym_col].fillna("").astype(str).str.strip().str.upper()
        else:
            raw_s = pd.Series([""] * len(df), index=df.index)

        if scrip_col and scrip_col in df.columns:
            sc_s = df[scrip_col].fillna("").astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
            mapped_sc = sc_s.map(lambda sc: scrip_map.get(sc, ""))
            # Always prefer canonical NSE symbol mapped from ScripCode (fixes '532540' -> 'TCS')
            raw_s = mapped_sc.where(mapped_sc != "", raw_s)
            raw_s = raw_s.where(~raw_s.isin(["", "NAN", "NONE"]), sc_s)

        df["_CanonSym"] = raw_s.map(lambda s: alias_to_canon.get(s, s))
        for sym, grp in df.groupby("_CanonSym"):
            sym_str = str(sym).strip().upper()
            if not sym_str or sym_str in ("", "NAN", "NONE"):
                continue
            by_sym.setdefault(sym_str, {})[key] = grp.drop(columns=["_CanonSym"]).to_dict("records")

    # Also pack the latest trading day's F&O Option Chain per underlying symbol (~3 KB/symbol)
    fo_dir = data_dir / "derivatives"
    if fo_dir.exists():
        fo_files = sorted(fo_dir.glob("nse_fo_*.parquet"))
        if fo_files:
            try:
                fo_df = read_table_safe(fo_files[-1])
                if not fo_df.empty and "Date" in fo_df.columns and "Symbol" in fo_df.columns:
                    fo_dt = _parse_dates_safe(fo_df["Date"])
                    max_fo_dt = fo_dt.max()
                    latest_fo = fo_df[fo_dt == max_fo_dt].copy() if pd.notna(max_fo_dt) else pd.DataFrame()
                    for col in latest_fo.select_dtypes(include=["datetime64[ns]", "datetimetz"]).columns:
                        latest_fo[col] = latest_fo[col].dt.strftime("%Y-%m-%d")
                    latest_fo["_CanonSym"] = (
                        latest_fo["Symbol"].astype(str).str.strip().str.upper().map(lambda s: alias_to_canon.get(s, s))
                    )
                    sort_cols = [c for c in ("ExpiryDate", "StrikePrice", "OptionType") if c in latest_fo.columns]
                    for sym, grp in latest_fo.groupby("_CanonSym"):
                        sym_str = str(sym).strip().upper()
                        if sym_str:
                            clean_sub = grp.drop(columns=["_CanonSym"])
                            if sort_cols:
                                clean_sub = clean_sub.sort_values(sort_cols)
                            by_sym.setdefault(sym_str, {})["option_chain"] = clean_sub.to_dict("records")
            except Exception as exc:  # noqa: BLE001
                logger.debug("[Dossier Pack F&O] %s", exc)

    if not by_sym:
        return {}

    def _clean_json_val(v: Any) -> Any:
        if v is None or v is pd.NA or v is pd.NaT:
            return None
        if isinstance(v, float) and not math.isfinite(v):
            return None
        if isinstance(v, dict):
            return {k: _clean_json_val(val) for k, val in v.items()}
        if isinstance(v, list):
            return [_clean_json_val(item) for item in v]
        try:
            if pd.isna(v):
                return None
        except (TypeError, ValueError):
            pass
        return v

    offsets: dict[str, list[int]] = {}
    cursor = 0
    staging_dir.mkdir(parents=True, exist_ok=True)
    pack_path = staging_dir / "by_ticker__nse_dossier.pack"
    with pack_path.open("wb") as f:
        for sym in sorted(by_sym.keys()):
            cleaned_payload = _clean_json_val(by_sym[sym])
            raw_json = json.dumps(cleaned_payload, separators=(",", ":"), default=str, allow_nan=False).encode("utf-8")
            compressed = zlib.compress(raw_json, level=6)
            f.write(compressed)
            offsets[sym] = [cursor, len(compressed)]
            cursor += len(compressed)
    return offsets


def build_market_screener_snapshot(data_dir: Path, staging_dir: Path) -> dict | None:
    """
    Pre-joins latest EOD technicals with latest Quarterly Financials and Shareholding
    into a single ~400 KB Parquet file (saved both to staging_dir and local data/snapshots/).
    """
    eng = UnifiedLakeEngine(data_dir)
    try:
        df = eng._compute_live_screener_df()
    except Exception as exc:  # noqa: BLE001
        logger.debug("[Screener Snapshot] Note: %s", exc)
        return None
    finally:
        if hasattr(eng, "close"):
            eng.close()

    if df.empty:
        return None

    local_snap = data_dir / "snapshots" / "market_screener_latest.parquet"
    write_parquet_atomic(df, local_snap, row_group_size=5_000)

    asset_name = "snapshots__market_screener_latest.parquet"
    dst = staging_dir / asset_name
    shutil.copy2(local_snap, dst)
    return {
        "asset_name": asset_name,
        "size_bytes": dst.stat().st_size,
        "sha256": compute_sha256(dst),
    }


def build_fo_option_chain_snapshot(data_dir: Path, staging_dir: Path) -> dict | None:
    """
    Extracts the latest trading day's option chain across all F&O underlyings
    into a compact ~850 KB Parquet file (`snapshots/fo_option_chain_latest.parquet`).
    """
    fo_dir = data_dir / "derivatives"
    if not fo_dir.exists():
        return None
    fo_candidates = sorted(fo_dir.glob("nse_fo_*.parquet"), reverse=True)
    if not fo_candidates:
        return None
    try:
        df = pd.DataFrame()
        for cand in fo_candidates:
            try:
                tmp_df = read_table_safe(cand)
            except Exception as exc:  # noqa: BLE001
                logger.debug("[FO Snapshot] Skipping unreadable %s: %s", cand.name, exc)
                continue
            if not tmp_df.empty and "Date" in tmp_df.columns:
                df = tmp_df
                break
        if df.empty or "Date" not in df.columns:
            return None
        dt_s = _parse_dates_safe(df["Date"])
        max_dt = dt_s.max()
        if pd.isna(max_dt):
            return None
        sort_cols = [c for c in ("Symbol", "ExpiryDate", "StrikePrice", "OptionType") if c in df.columns]
        latest_df = df[dt_s == max_dt]
        if sort_cols:
            latest_df = latest_df.sort_values(sort_cols)
        latest_df = latest_df.reset_index(drop=True)
        if latest_df.empty:
            return None

        local_snap = data_dir / "snapshots" / "fo_option_chain_latest.parquet"
        write_parquet_atomic(latest_df, local_snap, row_group_size=5_000)
        staging_dir.mkdir(parents=True, exist_ok=True)
        asset_name = "snapshots__fo_option_chain_latest.parquet"
        dst = staging_dir / asset_name
        shutil.copy2(local_snap, dst)
        return {
            "asset_name": asset_name,
            "size_bytes": dst.stat().st_size,
            "sha256": compute_sha256(dst),
        }
    except Exception as exc:  # noqa: BLE001
        logger.debug("[FO Snapshot] Note: %s", exc)
        return None


def _compute_curr_year_carry_factors(
    curr_frames: list[pd.DataFrame],
    alias_to_canon: dict[str, str],
    exchange: str,
    adjuster: Any,
) -> dict[str, tuple[float, float]]:
    """
    Computes the cumulative (price_factor, split_factor) from all `current_year` corporate actions
    for each symbol so `hist.pack` (< current_year) can be scaled on read without rebuilding `hist.pack`.
    """
    if not curr_frames or adjuster is None:
        return {}
    combined = sanitize_for_parquet(pd.concat(curr_frames, ignore_index=True))
    exch = exchange.upper()
    key_col = "InstrumentId" if (exch == "BSE" and "InstrumentId" in combined.columns) else "Symbol"
    if combined.empty or key_col not in combined.columns:
        return {}

    raw_key = combined[key_col].astype(str).str.replace(r"\.0$", "", regex=True).str.strip().str.upper()
    combined["_CanonSym"] = raw_key.map(lambda s: alias_to_canon.get(s, s))

    if "Date" not in combined.columns:
        return {}
    combined["Date"] = _parse_dates_safe(combined["Date"])
    combined = combined.dropna(subset=["Date"])
    if combined.empty:
        return {}

    carry: dict[str, tuple[float, float]] = {}
    for sym, grp in combined.groupby("_CanonSym"):
        clean_grp = grp.drop(columns=["_CanonSym"])
        if exch == "NSE":
            clean_grp = UnifiedLakeEngine._dedup_nse_equity_series(clean_grp)
        else:
            clean_grp = clean_grp.sort_values("Date").drop_duplicates("Date", keep="last")
        if clean_grp.empty:
            continue
        first_row = clean_grp.iloc[0].copy()
        first_dt = pd.to_datetime(first_row["Date"], errors="coerce")
        if pd.isna(first_dt):
            continue
        anchor_price = 100.0
        for cand_col in ("PrevClose", "Open", "Close"):
            cand_val = pd.to_numeric(first_row.get(cand_col), errors="coerce")
            if pd.notna(cand_val) and math.isfinite(float(cand_val)) and float(cand_val) > 0.0:
                anchor_price = float(cand_val)
                break
        anchor = first_row.copy()
        anchor["Date"] = pd.Timestamp(year=int(first_dt.year) - 1, month=12, day=31)
        anchor["Close"] = anchor_price
        anchor["Open"] = anchor_price
        anchor["High"] = anchor_price
        anchor["Low"] = anchor_price

        test_df = pd.concat([pd.DataFrame([anchor]), clean_grp], ignore_index=True)
        adj_df = adjuster.apply_adjustments(test_df, str(sym), exchange=exch, auto_adjust=False, include_future_splits=True)
        if adj_df.empty or "Adj Close" not in adj_df.columns:
            continue
        adj_val = float(adj_df["Adj Close"].iloc[0])
        p_factor = round(adj_val / anchor_price, 8) if (math.isfinite(adj_val) and anchor_price > 0.0) else 1.0
        raw_splits = adj_df["Stock Splits"].iloc[1:].replace(0.0, 1.0).to_numpy(dtype=float)
        valid_splits = raw_splits[np.isfinite(raw_splits) & (raw_splits > 0.0)]
        split_prod = float(np.prod(valid_splits)) if len(valid_splits) > 0 else 1.0
        s_factor = round(1.0 / split_prod, 8) if (math.isfinite(split_prod) and split_prod > 0.0) else 1.0
        if (math.isfinite(p_factor) and p_factor != 1.0) or (math.isfinite(s_factor) and s_factor != 1.0):
            carry[str(sym)] = (p_factor, s_factor)
    return carry


def build_by_ticker_packs(
    data_dir: Path,
    staging_dir: Path,
    manifest: dict,
    old_manifest: dict | None = None,
    remote_sizes: dict[str, int] | None = None,
) -> dict[str, dict]:
    """
    Builds Two-Tier Per-Ticker Packfiles for BOTH NSE and BSE:
      - `by_ticker__nse_hist.pack`, `by_ticker__nse_curr.pack`, `by_ticker__nse_index.json`
      - `by_ticker__bse_hist.pack`, `by_ticker__bse_curr.pack`, `by_ticker__bse_index.json`
      - `by_ticker__nse_dossier.pack` (unified 8-table company dossiers)
    """
    eq_dir = data_dir / "equities"
    if not eq_dir.exists():
        return {}

    current_year = today_ist().year
    eng = UnifiedLakeEngine(data_dir)
    try:
        return _build_by_ticker_packs_with_engine(
            eng, data_dir, staging_dir, manifest, current_year, old_manifest=old_manifest, remote_sizes=remote_sizes
        )
    finally:
        if hasattr(eng, "close"):
            eng.close()


def _build_by_ticker_packs_with_engine(
    eng: UnifiedLakeEngine,
    data_dir: Path,
    staging_dir: Path,
    manifest: dict,
    current_year: int,
    old_manifest: dict | None = None,
    remote_sizes: dict[str, int] | None = None,
) -> dict[str, dict]:
    eq_dir = data_dir / "equities"
    eng._ensure_crosswalk()
    resolver = eng.resolver

    nse_alias_to_canon: dict[str, str] = {}
    for sym in list(resolver._back_edges.keys()) + list(resolver._fwd_edges.keys()):
        chain = resolver.all_aliases(sym)
        for al in chain:
            nse_alias_to_canon[al] = chain[0]
    for al, ident in eng._by_symbol.items():
        nse_alias_to_canon[al] = ident.symbol

    bse_to_nse_sym = {sc: ident.symbol for sc, ident in eng._by_bse.items()}
    isin_to_nse_sym = {isin: ident.symbol for isin, ident in eng._by_isin.items()}
    nse_sym_to_bse = {ident.symbol: sc for sc, ident in eng._by_bse.items()}
    isin_to_bse = {ident.isin: sc for sc, ident in eng._by_bse.items() if ident.isin}

    old_files = (old_manifest or {}).get("files", {})
    old_packs = (old_manifest or {}).get("by_ticker_packs", {})
    packs_meta: dict[str, dict] = {}

    # Build unified 8-table dossier pack once (mapped to canonical NSE symbol or BSE scrip code)
    dossier_offsets = build_company_dossier_pack(data_dir, staging_dir, nse_alias_to_canon, scrip_to_canon=bse_to_nse_sym)
    dossier_pack_name = "by_ticker__nse_dossier.pack"
    if dossier_offsets and (staging_dir / dossier_pack_name).exists():
        dst_dossier = staging_dir / dossier_pack_name
        packs_meta[dossier_pack_name] = {
            "asset_name": dossier_pack_name,
            "size_bytes": dst_dossier.stat().st_size,
            "sha256": compute_sha256(dst_dossier),
        }

    for exch in ("nse", "bse"):
        hist_files: list[Path] = []
        curr_files: list[Path] = []
        for pq in sorted(eq_dir.glob(f"{exch}_cm_*.parquet")):
            yr_str = pq.stem.split("_")[-1]
            if not yr_str.isdigit():
                continue
            if int(yr_str) < current_year:
                hist_files.append(pq)
            else:
                curr_files.append(pq)

        if not hist_files and not curr_files:
            continue

        alias_map = nse_alias_to_canon if exch == "nse" else {}
        hist_pack_name = f"by_ticker__{exch}_hist.pack"
        curr_pack_name = f"by_ticker__{exch}_curr.pack"
        index_name = f"by_ticker__{exch}_index.json"
        hist_offsets_key = f"{exch}_hist_offsets" if exch == "bse" else "hist_offsets"

        hist_unchanged = (
            bool(old_packs.get(hist_pack_name))
            and bool(old_packs.get(hist_offsets_key))
            and all(
                old_files.get(p.relative_to(data_dir).as_posix(), {}).get("sha256")
                == manifest["files"].get(p.relative_to(data_dir).as_posix(), {}).get("sha256")
                for p in hist_files
            )
        )
        prev_hist_meta = old_packs.get(hist_pack_name, {})
        hist_on_remote = (
            remote_sizes is not None
            and prev_hist_meta.get("size_bytes") is not None
            and remote_sizes.get(hist_pack_name) == prev_hist_meta.get("size_bytes")
        )

        if hist_unchanged and hist_on_remote:
            logger.info("[By-Ticker Pack] %s unchanged on remote; reusing cached offsets.", hist_pack_name)
            hist_offsets: dict[str, list[int]] = old_packs[hist_offsets_key]
            packs_meta[hist_pack_name] = prev_hist_meta
        elif hist_files:
            logger.info("[By-Ticker Pack] Building %s across %d historical years...", hist_pack_name, len(hist_files))
            hist_dst = staging_dir / hist_pack_name
            hist_offsets = _pack_frames_by_symbol(
                [read_table_safe(p) for p in hist_files],
                alias_map,
                hist_dst,
                exchange=exch.upper(),
                adjuster=eng.adjuster,
            )
            if hist_dst.exists():
                packs_meta[hist_pack_name] = {
                    "asset_name": hist_pack_name,
                    "size_bytes": hist_dst.stat().st_size,
                    "sha256": compute_sha256(hist_dst),
                }
        else:
            hist_offsets = {}

        curr_offsets: dict[str, list[int]] = {}
        curr_raw_frames = [read_table_safe(p) for p in curr_files] if curr_files else []
        carry_map = _compute_curr_year_carry_factors(curr_raw_frames, alias_map, exch.upper(), eng.adjuster)
        if curr_raw_frames:
            logger.info("[By-Ticker Pack] Building %s for current year %d...", curr_pack_name, current_year)
            curr_dst = staging_dir / curr_pack_name
            curr_offsets = _pack_frames_by_symbol(
                curr_raw_frames,
                alias_map,
                curr_dst,
                exchange=exch.upper(),
                adjuster=eng.adjuster,
            )
            if curr_dst.exists():
                packs_meta[curr_pack_name] = {
                    "asset_name": curr_pack_name,
                    "size_bytes": curr_dst.stat().st_size,
                    "sha256": compute_sha256(curr_dst),
                }

        all_keys = sorted(set(hist_offsets.keys()) | set(curr_offsets.keys()) | (set(dossier_offsets.keys()) if exch == "nse" else set()))
        tickers_index: dict[str, dict] = {}
        for k in all_keys:
            entry: dict = {}
            if k in hist_offsets:
                entry["hist"] = hist_offsets[k]
            if k in curr_offsets:
                entry["curr"] = curr_offsets[k]
            if k in carry_map:
                entry["hist_carry"] = [carry_map[k][0], carry_map[k][1]]
            d_key = k if exch == "nse" else bse_to_nse_sym.get(k, k)
            if d_key in dossier_offsets:
                entry["dossier"] = dossier_offsets[d_key]
            ident = eng._by_symbol.get(k) if exch == "nse" else eng._by_bse.get(k)
            if ident is not None:
                entry["meta"] = {
                    "symbol": ident.symbol,
                    "bse_code": ident.bse_code,
                    "isin": ident.isin,
                    "company_name": ident.company_name,
                    "face_value": ident.face_value,
                    "industry": ident.industry,
                }
            tickers_index[k] = entry

        index_payload = {
            "version": 1,
            "exchange": exch.upper(),
            "current_year": current_year,
            "aliases": nse_alias_to_canon if exch == "nse" else nse_sym_to_bse,
            "bse_to_symbol": bse_to_nse_sym if exch == "nse" else {sc: sc for sc in tickers_index},
            "isin_to_symbol": isin_to_nse_sym if exch == "nse" else isin_to_bse,
            "tickers": tickers_index,
        }
        index_dst = staging_dir / index_name
        index_dst.write_text(json.dumps(index_payload, separators=(",", ":")), encoding="utf-8")
        packs_meta[index_name] = {
            "asset_name": index_name,
            "size_bytes": index_dst.stat().st_size,
            "sha256": compute_sha256(index_dst),
        }
        packs_meta[hist_offsets_key] = hist_offsets

    return packs_meta


def prepare_release_staging(
    data_dir: Path,
    staging_dir: Path,
    previous_manifest_path: Path | None = None,
    tag: str = "datalake-latest",
    strict: bool = False,
) -> dict:
    """
    Run by GitHub Actions before `gh release upload`:
      1. Clusters Equity Parquet files by `(Symbol, Date)` for sub-5ms predicate pushdown.
      2. Generates `manifest.json`.
      3. Copies `manifest.json`, `state.db`, and all `folder__file.parquet` assets into `staging_dir`
         (staging only new/modified/missing-on-release files if previous_manifest_path is provided).
    """
    import subprocess

    data_dir = data_dir.resolve()
    staging_dir = staging_dir.resolve()

    # Build the unified NSE+BSE crosswalk so it is included in the release manifest.
    build_unified_security_master(data_dir)

    old_m: dict = {}
    old_shas: dict[str, str] = {}
    remote_sizes: dict[str, int] | None = None
    if previous_manifest_path and previous_manifest_path.exists():
        try:
            old_m = json.loads(previous_manifest_path.read_text(encoding="utf-8"))
            old_shas = {k: v.get("sha256", "") for k, v in old_m.get("files", {}).items()}
        except Exception as exc:  # noqa: BLE001
            logger.debug("[Release Stage] Could not read previous manifest: %s", exc)
        if os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN"):
            try:
                out = subprocess.check_output(
                    ["gh", "release", "view", tag, "--json", "assets"],
                    text=True,
                    stderr=subprocess.DEVNULL,
                )
                assets = json.loads(out).get("assets", [])
                remote_sizes = {
                    a["name"]: int(a.get("size", -1))
                    for a in assets
                    if isinstance(a, dict) and a.get("name")
                }
            except Exception as exc:  # noqa: BLE001
                logger.debug("[Release Stage] Could not inspect remote release assets: %s", exc)
                remote_sizes = None

    _opt_eng = UnifiedLakeEngine(data_dir)
    try:
        _opt_eng.optimize_layout()
    finally:
        if hasattr(_opt_eng, "close"):
            _opt_eng.close()

    try:
        from datalake.config import LakeConfig
        from datalake.doctor import LakeDoctor
        q_rep = LakeDoctor(LakeConfig(root_dir=data_dir)).audit_data_quality()
        if q_rep["vwap_unit_anomalies"] > 0:
            logger.warning(
                "[Release Stage] %d equity partition(s) flagged by VWAP turnover-unit audit: %s",
                q_rep["vwap_unit_anomalies"],
                [a["file"] for a in q_rep["vwap_anomaly_details"]],
            )
    except Exception as exc:
        if strict:
            raise RuntimeError(f"Release staging blocked by --strict quality gate audit error: {exc}") from exc
        logger.debug("[Release Stage] Quality audit skipped: %s", exc)
        q_rep = None

    if strict and q_rep is not None and (
        q_rep["vwap_unit_anomalies"] > 0 or q_rep["likely_missing_actions"] > 0
    ):
        raise RuntimeError(
            f"Release staging blocked by --strict quality gate: "
            f"vwap_unit_anomalies={q_rep['vwap_unit_anomalies']}, "
            f"likely_missing_actions={q_rep['likely_missing_actions']}, "
            f"unexplained_price_jumps={q_rep['unexplained_price_jumps']}"
        )

    if staging_dir == data_dir:
        raise ValueError(f"staging_dir must not equal data_dir ({data_dir})")
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
    staging_dir.mkdir(parents=True, exist_ok=True)

    screener_meta = build_market_screener_snapshot(data_dir, staging_dir)
    fo_snap_meta = build_fo_option_chain_snapshot(data_dir, staging_dir)
    manifest = build_manifest(data_dir)
    snapshots_meta = {}
    if screener_meta:
        snapshots_meta["market_screener_latest.parquet"] = screener_meta
    if fo_snap_meta:
        snapshots_meta["fo_option_chain_latest.parquet"] = fo_snap_meta
    if snapshots_meta:
        manifest["snapshots"] = snapshots_meta

    compacted_meta = build_compacted_equity_bundles(
        data_dir, staging_dir, manifest, old_manifest=old_m, remote_sizes=remote_sizes
    )
    if compacted_meta:
        manifest["compacted_files"] = compacted_meta

    packs_meta = build_by_ticker_packs(
        data_dir, staging_dir, manifest, old_manifest=old_m, remote_sizes=remote_sizes
    )
    if packs_meta:
        manifest["by_ticker_packs"] = packs_meta

    if compacted_meta or packs_meta or snapshots_meta:
        tmp_manifest = data_dir / "manifest.json.tmp"
        tmp_manifest.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        os.replace(tmp_manifest, data_dir / "manifest.json")

    shutil.copy2(data_dir / "manifest.json", staging_dir / "manifest.json")
    if (data_dir / "state.db").exists():
        shutil.copy2(data_dir / "state.db", staging_dir / "state.db")

    staged_count = 0
    skipped_count = 0
    for rel_path, meta in manifest["files"].items():
        asset_name = meta["asset_name"]
        same_sha = old_shas.get(rel_path) == meta["sha256"]
        on_remote = remote_sizes is None or remote_sizes.get(asset_name) == meta["size_bytes"]
        if same_sha and on_remote:
            skipped_count += 1
            continue
        src = data_dir / rel_path
        dst = staging_dir / asset_name
        if src.exists() and meta["size_bytes"] < 1_950_000_000:
            shutil.copy2(src, dst)
            staged_count += 1

    logger.info(
        "[Release Stage] Staged %d changed/new Parquet assets (%d unchanged skipped, %d total) in %s",
        staged_count, skipped_count, len(manifest["files"]), staging_dir,
    )
    return manifest


def prune_retired_release_assets(
    data_dir: Path,
    tag: str = "datalake-latest",
    staging_dir: Path | None = None,
) -> list[str]:
    """
    Prune retired Parquet assets and stale archive parts (`datalake_store.tar.zst.part-*`
    when single `datalake_store.tar.zst` is used, or vice versa) from a GitHub Release.
    """
    import subprocess

    manifest_path = Path(data_dir).resolve() / "manifest.json"
    if not manifest_path.exists():
        return []

    deleted: list[str] = []
    try:
        manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))
        valid = {m["asset_name"] for m in manifest_data.get("files", {}).values() if "asset_name" in m}
        valid.update(
            {m["asset_name"] for m in manifest_data.get("compacted_files", {}).values() if "asset_name" in m}
        )
        valid.update(
            {
                v["asset_name"]
                for v in manifest_data.get("by_ticker_packs", {}).values()
                if isinstance(v, dict) and "asset_name" in v
            }
        )
        valid.update(
            {
                v["asset_name"]
                for v in manifest_data.get("snapshots", {}).values()
                if isinstance(v, dict) and "asset_name" in v
            }
        )
        valid.update({"manifest.json", "state.db"})

        if staging_dir and Path(staging_dir).exists():
            stg = Path(staging_dir)
            staged_parts = {p.name for p in stg.glob("datalake_store.tar.zst.part-*")}
            if staged_parts:
                valid.update(staged_parts)
            else:
                valid.add("datalake_store.tar.zst")
        else:
            valid.add("datalake_store.tar.zst")

        out = subprocess.check_output(["gh", "release", "view", tag, "--json", "assets"], text=True)
        assets = json.loads(out).get("assets", [])
        has_single_archive = "datalake_store.tar.zst" in valid

        for a in assets:
            name = a.get("name", "")
            if not name:
                continue
            if name in valid:
                continue
            if name.startswith("datalake_store.tar.zst.part-") and not has_single_archive and staging_dir is None:
                continue
            logger.info("[Release Prune] Deleting retired release asset: %s", name)
            subprocess.run(["gh", "release", "delete-asset", tag, name, "-y"], check=False)
            deleted.append(name)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[Release Prune] Asset pruning note: %s", exc)
    return deleted


async def pull_from_github_release(
    repo: str,
    data_dir: Path | str = "./data",
    tag: str = "datalake-latest",
    token: str | None = None,
    concurrency: int = 4,
    pattern: str | None = None,
    profile: str = "full",
) -> dict[str, int]:
    """
    Smart delta sync from `https://github.com/{repo}/releases/download/{tag}/manifest.json`.
    Only downloads `.parquet` files whose SHA-256 differs from local disk!
    Supports both public repos (zero auth) and private repos (via `GITHUB_TOKEN`).
    Optionally filters downloads by substring `pattern` (e.g. '2026' or 'equities').
    """
    target_root = Path(data_dir).resolve()
    target_root.mkdir(parents=True, exist_ok=True)

    auth_token = token or os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    headers = dict(ARCHIVE_HEADERS)
    if auth_token:
        headers["Authorization"] = f"Bearer {auth_token}"

    base_url = f"https://github.com/{repo.strip('/')}/releases/download/{tag}"
    manifest_url = f"{base_url}/manifest.json"

    async with ResilientHTTPClient() as http:
        resp = await http.get(manifest_url, headers=headers)
        if resp.status_code != 200:
            raise RuntimeError(
                f"Could not fetch manifest from {manifest_url} (HTTP {resp.status_code}). "
                "Ensure the GitHub Action has published the `datalake-latest` release."
            )
        manifest = resp.json()

        files_map: dict[str, dict] = manifest.get("files", {})
        to_download: list[tuple[str, dict]] = []
        skipped = 0

        pattern_re = re.compile(pattern, re.IGNORECASE) if pattern else None
        for rel_path, meta in files_map.items():
            if not _matches_sync_profile(rel_path, meta, profile):
                continue
            if (
                pattern_re is not None
                and not pattern_re.search(rel_path)
                and not pattern_re.search(meta.get("asset_name", ""))
            ):
                continue
            local_file = target_root / rel_path
            if (
                local_file.exists()
                and local_file.stat().st_size == meta["size_bytes"]
                and compute_sha256(local_file) == meta["sha256"]
            ):
                skipped += 1
                continue
            to_download.append((rel_path, meta))

        logger.info(
            "[Lake Pull] %d files up-to-date locally, %d changed/new files to download from %s...",
            skipped, len(to_download), repo,
        )

        sem = asyncio.Semaphore(concurrency)
        downloaded = 0

        async def _dl(rel_path: str, meta: dict):
            nonlocal downloaded
            asset_url = f"{base_url}/{meta['asset_name']}"
            local_path = target_root / rel_path
            local_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = local_path.with_name(f"{local_path.name}.dl.tmp")

            for dl_attempt in range(4):
                try:
                    async with sem:
                        if http.client is not None:
                            async with http.client.stream("GET", asset_url, headers=headers) as r:
                                r.raise_for_status()
                                h = hashlib.sha256()
                                sz = 0
                                with tmp_path.open("wb") as f:
                                    async for chunk in r.aiter_bytes(chunk_size=512 * 1024):
                                        f.write(chunk)
                                        h.update(chunk)
                                        sz += len(chunk)
                                computed_sha = h.hexdigest()
                        else:
                            r = await http.get(asset_url, headers=headers)
                            r.raise_for_status()
                            tmp_path.write_bytes(r.content)
                            computed_sha = compute_sha256(tmp_path)
                            sz = len(r.content)

                        if computed_sha != meta["sha256"]:
                            tmp_path.unlink(missing_ok=True)
                            raise RuntimeError(f"SHA-256 mismatch on downloaded asset {meta['asset_name']}")

                        # Windows-safe atomic replacement with retry
                        for attempt in range(5):
                            try:
                                os.replace(tmp_path, local_path)
                                break
                            except PermissionError:
                                if attempt == 4:
                                    raise
                                gc.collect()
                                await asyncio.sleep(0.1 * (attempt + 1))

                        downloaded += 1
                        logger.info("[Lake Pull] Synced %s (%d KB)", rel_path, sz // 1024)
                        return
                except Exception as exc:
                    tmp_path.unlink(missing_ok=True)
                    if dl_attempt == 3:
                        logger.error("[Lake Pull] Failed to download %s after 4 attempts: %s", rel_path, exc)
                        raise
                    logger.warning("[Lake Pull] Retry %d for %s due to: %s", dl_attempt + 1, rel_path, exc)
                    await asyncio.sleep(1.0 * (2 ** dl_attempt))

        if to_download:
            await asyncio.gather(*[_dl(rp, m) for rp, m in to_download])

        # Only prune retired local partitions after EVERY download has succeeded,
        # and only for a complete `full` sync (never for a filtered/partial pull).
        # Pruning earlier would destroy local state when a network drop aborts the pull.
        if pattern is None and profile == "full" and files_map:
            valid_rel_paths = set(files_map.keys())
            for existing_pq in list(target_root.rglob("*.parquet")):
                rel_existing = existing_pq.relative_to(target_root).as_posix()
                if rel_existing not in valid_rel_paths:
                    logger.info("[Lake Pull] Removing retired local partition: %s", rel_existing)
                    existing_pq.unlink(missing_ok=True)

        # Atomic manifest replace: never leave a truncated/partial manifest.json.
        tmp_manifest = target_root / "manifest.json.tmp"
        tmp_manifest.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        os.replace(tmp_manifest, target_root / "manifest.json")
        return {"up_to_date_skipped": skipped, "downloaded": downloaded, "total_files": len(files_map)}
