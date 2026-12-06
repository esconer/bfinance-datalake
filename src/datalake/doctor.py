from __future__ import annotations

import logging
import sqlite3
from datetime import date, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from datalake.config import IST, LakeConfig, today_ist
from datalake.state import StateStore
from datalake.storage import (
    _is_numeric_col,
    read_table_safe,
    sanitize_for_parquet,
    upsert_parquet_partition,
    write_parquet_atomic,
)
from datalake.symbols import SymbolRenameResolver

logger = logging.getLogger("datalake.doctor")

WAVE6_DATASET_SPECS: dict[str, dict[str, Any]] = {
    "sovereign_yield_curve": {
        "glob": "macro/sovereign_yield_curve.parquet",
        "is_yearly": False,
        "date_cols": ("as_of_date", "date", "Date"),
        "required_col_groups": (
            ("as_of_date", "date", "Date"),
            ("tenor_years", "tenor", "Tenor"),
            ("yield_pct", "yield", "Yield_Pct"),
        ),
        "stale_floor_days": 75,
    },
    "india_cpi": {
        "glob": "macro/india_cpi.parquet",
        "is_yearly": False,
        "date_cols": ("period_month", "month", "date", "Date", "period_date"),
        "required_col_groups": (
            ("period_month", "month", "date", "Date", "period_date"),
            ("cpi_combined", "cpi_index", "index_value", "CPI_Combined"),
        ),
        "stale_floor_days": 75,
    },
    "amfi_ter_map": {
        "glob": "mutual_funds/amfi_ter_map.parquet",
        "is_yearly": False,
        "date_cols": ("as_of_date", "effective_date", "date", "Date"),
        "required_col_groups": (
            ("as_of_date", "effective_date", "date", "Date"),
            ("scheme_code", "SchemeCode", "isin", "ISIN"),
            ("regular_ter_pct", "ter_regular_pct", "ter_pct", "TER_Pct"),
            ("direct_ter_pct", "ter_direct_pct", "ter_pct", "TER_Pct"),
        ),
        "stale_floor_days": 90,
    },
    "scheme_holdings": {
        "glob": "mutual_funds/scheme_holdings_*.parquet",
        "is_yearly": False,
        "date_cols": ("disclosure_month", "as_of_date", "month_end", "date", "Date"),
        "required_col_groups": (
            ("disclosure_month", "as_of_date", "month_end", "date", "Date"),
            ("scheme_code", "SchemeCode", "scheme_name", "SchemeName"),
            ("isin", "ISIN", "instrument_name"),
            ("weight_pct", "pct_to_nav", "Weight_Pct"),
        ),
        "stale_floor_days": 90,
    },
    "sec112a_fmv_2018": {
        "glob": "reference/sec112a_fmv_2018.parquet",
        "is_yearly": False,
        "date_cols": ("trade_date",),
        "required_col_groups": (
            ("isin",),
            ("nse_symbol",),
            ("bse_code",),
            ("trade_date",),
            ("high_price_inr",),
            ("close_price_inr",),
            ("fmv_inr",),
            ("exchange_source",),
        ),
        "stale_floor_days": None,
    },
    "iv_surface": {
        "glob": "derivatives/iv_surface_*.parquet",
        "is_yearly": True,
        "date_cols": ("trade_date",),
        "required_col_groups": (
            ("trade_date",),
            ("underlying",),
            ("expiry_date",),
            ("dte",),
            ("spot",),
            ("atm_strike",),
            ("atm_iv",),
            ("skew_25d",),
            ("pcr_oi",),
            ("max_pain_strike",),
        ),
        "stale_floor_days": 30,
    },
}


def measure_turnover_unit(
    df: pd.DataFrame,
    *,
    allow_lacs_rounding: bool = True,
) -> dict[str, Any]:
    """
    Audit cash-equity VWAP (`TurnoverValue / Volume`) against `[Low, High]` and infer
    the turnover scale (`rupees`, `thousands`, `lakhs`, `crores`, `unknown`).
    """
    required = ("Low", "High", "Volume", "TurnoverValue")
    if df is None or df.empty or not all(c in df.columns for c in required):
        return {
            "rows_checked": 0,
            "bad_rows": 0,
            "violation_rate": 0.0,
            "median_vwap_ratio": None,
            "detected_unit": "empty",
            "is_healthy": True,
        }

    low = pd.to_numeric(df["Low"], errors="coerce").to_numpy(dtype=float)
    high = pd.to_numeric(df["High"], errors="coerce").to_numpy(dtype=float)
    vol = pd.to_numeric(df["Volume"], errors="coerce").to_numpy(dtype=float)
    tval = pd.to_numeric(df["TurnoverValue"], errors="coerce").to_numpy(dtype=float)

    valid = (
        np.isfinite(low) & np.isfinite(high) & np.isfinite(vol) & np.isfinite(tval)
        & (low > 0.0) & (high >= low) & (vol > 0.0) & (tval > 0.0)
    )
    n_valid = int(valid.sum())
    if n_valid == 0:
        return {
            "rows_checked": 0,
            "bad_rows": 0,
            "violation_rate": 0.0,
            "median_vwap_ratio": None,
            "detected_unit": "empty",
            "is_healthy": True,
        }

    vwap = tval[valid] / vol[valid]
    lo_v, hi_v, vol_v = low[valid], high[valid], vol[valid]
    mid_v = 0.5 * (lo_v + hi_v)
    med_ratio = float(np.median(vwap / mid_v))

    if 0.5 <= med_ratio <= 2.0:
        unit = "rupees"
    elif 0.5e-3 <= med_ratio <= 2.0e-3:
        unit = "thousands"
    elif 0.5e-5 <= med_ratio <= 2.0e-5:
        unit = "lakhs"
    elif 0.5e-7 <= med_ratio <= 2.0e-7:
        unit = "crores"
    else:
        unit = "unknown"

    tol = np.maximum(1e-6, (500.0 / vol_v) + 0.01) if allow_lacs_rounding else 1e-6
    in_bounds = (vwap >= (lo_v - tol)) & (vwap <= (hi_v + tol))
    bad_rows = int((~in_bounds).sum())
    viol_rate = round(bad_rows / n_valid, 6)

    return {
        "rows_checked": n_valid,
        "bad_rows": bad_rows,
        "violation_rate": viol_rate,
        "median_vwap_ratio": round(med_ratio, 8),
        "detected_unit": unit,
        "is_healthy": (unit == "rupees") and (viol_rate <= 0.05),
    }


def unexplained_price_jumps(
    eq_df: pd.DataFrame,
    actions_df: pd.DataFrame | None = None,
    *,
    drop_threshold: float = 0.25,
    min_price: float = 5.0,
    max_gap_days: int = 10,
    action_window_days: int = 3,
    resolver: SymbolRenameResolver | None = None,
    exchange: str = "NSE",
) -> pd.DataFrame:
    """
    Identify single-session price drops exceeding `drop_threshold` (default >25%) on a
    symbol with no recorded corporate action within `+-action_window_days`.
    Tags `LikelyMissingAction=True` when the exchange also stepped down `PrevClose` overnight.
    """
    cols = [
        "Exchange", "Symbol", "Date", "PrevDate",
        "PrevCloseRaw", "Close", "PctDrop", "ExchangePrevClose", "LikelyMissingAction",
    ]
    if eq_df is None or eq_df.empty or not {"Symbol", "Date", "Close"}.issubset(eq_df.columns):
        return pd.DataFrame(columns=cols)

    work = eq_df.copy()
    work["Date"] = pd.to_datetime(work["Date"], errors="coerce").dt.normalize()
    work["Close"] = pd.to_numeric(work["Close"], errors="coerce")
    if "PrevClose" in work.columns:
        work["PrevClose"] = pd.to_numeric(work["PrevClose"], errors="coerce")
    work = work.dropna(subset=["Symbol", "Date", "Close"])
    work = work[np.isfinite(work["Close"]) & (work["Close"] > 0.0)]
    if work.empty:
        return pd.DataFrame(columns=cols)

    key_col = "InstrumentId" if (exchange.upper() == "BSE" and "InstrumentId" in work.columns) else "Symbol"
    work["_Key"] = work[key_col].astype(str).str.replace(r"\.0$", "", regex=True).str.strip().str.upper()
    if "Series" in work.columns:
        work["_SeriesNorm"] = work["Series"].fillna("").astype(str).str.strip().str.upper()
        work = (
            work.sort_values(["_Key", "_SeriesNorm", "Date"], kind="mergesort")
            .drop_duplicates(subset=["_Key", "_SeriesNorm", "Date"], keep="last")
            .reset_index(drop=True)
        )
    else:
        work = (
            work.sort_values(["_Key", "Date"], kind="mergesort")
            .drop_duplicates(subset=["_Key", "Date"], keep="last")
            .reset_index(drop=True)
        )

    # Build lookup of recorded corporate action dates per symbol/alias
    act_dates: dict[str, np.ndarray] = {}
    if actions_df is not None and not actions_df.empty and "ExDate" in actions_df.columns:
        adf = actions_df.copy()
        if "ActionType" in adf.columns:
            adf = adf[adf["ActionType"].astype(str).str.upper() != "SKIP_NON_EQUITY"]
        adf["_ExDt"] = pd.to_datetime(adf["ExDate"], errors="coerce").dt.normalize()
        adf = adf.dropna(subset=["_ExDt"])
        sym_col = "symbol" if (exchange.upper() == "NSE" and "symbol" in adf.columns) else (
            "scrip_code" if "scrip_code" in adf.columns else None
        )
        if sym_col:
            adf["_ActKey"] = adf[sym_col].astype(str).str.replace(r"\.0$", "", regex=True).str.strip().str.upper()
            for k, grp in adf.groupby("_ActKey"):
                dts = np.sort(grp["_ExDt"].unique())
                act_dates[str(k)] = dts
                if resolver is not None and exchange.upper() == "NSE":
                    for al in resolver.all_aliases(str(k)):
                        act_dates[al] = np.unique(np.concatenate([act_dates.get(al, np.array([], dtype="datetime64[ns]")), dts]))

    prev_key = work["_Key"].shift(1)
    prev_dt = work["Date"].shift(1)
    prev_close = work["Close"].shift(1)
    days_diff = (work["Date"] - prev_dt).dt.days
    same_series = (
        work["_SeriesNorm"].eq(work["_SeriesNorm"].shift(1))
        if "_SeriesNorm" in work.columns
        else pd.Series(True, index=work.index)
    )

    pct_drop = (work["Close"] / prev_close) - 1.0
    cand_mask = (
        work["_Key"].eq(prev_key)
        & same_series
        & (days_diff > 0)
        & (days_diff <= max_gap_days)
        & (prev_close >= min_price)
        & (pct_drop < -abs(drop_threshold))
    )
    if not cand_mask.any():
        return pd.DataFrame(columns=cols)

    win_ns = np.timedelta64(int(action_window_days), "D")
    hits: list[dict[str, Any]] = []
    for idx in work.index[cand_mask]:
        k = str(work.at[idx, "_Key"])
        dt = work.at[idx, "Date"].to_datetime64()
        known = act_dates.get(k)
        if known is not None and len(known) > 0 and np.any(np.abs(known - dt) <= win_ns):
            continue
        exch_prev = float(work.at[idx, "PrevClose"]) if "PrevClose" in work.columns and pd.notna(work.at[idx, "PrevClose"]) else float("nan")
        p_raw = float(prev_close.at[idx])
        likely_missing = bool(np.isfinite(exch_prev) and exch_prev > 0 and (exch_prev / p_raw) < (1.0 - abs(drop_threshold)))
        hits.append({
            "Exchange": exchange.upper(),
            "Symbol": str(work.at[idx, "Symbol"]),
            "Date": work.at[idx, "Date"],
            "PrevDate": prev_dt.at[idx],
            "PrevCloseRaw": round(p_raw, 4),
            "Close": round(float(work.at[idx, "Close"]), 4),
            "PctDrop": round(float(pct_drop.at[idx]) * 100.0, 2),
            "ExchangePrevClose": round(exch_prev, 4) if np.isfinite(exch_prev) else None,
            "LikelyMissingAction": likely_missing,
        })

    if not hits:
        return pd.DataFrame(columns=cols)
    return pd.DataFrame(hits, columns=cols).sort_values(["LikelyMissingAction", "PctDrop"], ascending=[False, True]).reset_index(drop=True)


class _AuditDatasetsDict(dict):
    """Dict of audited dataset categories with legacy `macro` compatibility lookup."""

    def _legacy_macro_view(self) -> dict[str, Any]:
        siblings = [self[k] for k in ("macro_fx", "macro_rates") if k in self]
        present = [s for s in siblings if s["files"] > 0 and s["row_count"] > 0]
        if not present:
            return {
                "files": 0,
                "earliest_date": None,
                "latest_date": None,
                "missing_years": [],
                "schema_variants": 0,
                "row_count": 0,
                "status": "missing",
                "issues": ["No parquet files found on disk"],
            }
        earliest_vals = [s["earliest_date"] for s in present if s["earliest_date"]]
        latest_vals = [s["latest_date"] for s in present if s["latest_date"]]
        issues = [iss for s in present for iss in s["issues"]]
        status = "degraded" if any(s["status"] == "degraded" for s in present) else "healthy"
        return {
            "files": sum(s["files"] for s in present),
            "earliest_date": min(earliest_vals) if earliest_vals else None,
            "latest_date": max(latest_vals) if latest_vals else None,
            "missing_years": [],
            "schema_variants": 1,
            "row_count": sum(s["row_count"] for s in present),
            "status": status,
            "issues": issues,
        }

    def __contains__(self, key: object) -> bool:
        if key == "macro" and not super().__contains__(key):
            return super().__contains__("macro_fx") or super().__contains__("macro_rates")
        return super().__contains__(key)

    def __getitem__(self, key: Any) -> Any:
        if (
            key == "macro"
            and not super().__contains__(key)
            and (super().__contains__("macro_fx") or super().__contains__("macro_rates"))
        ):
            return self._legacy_macro_view()
        return super().__getitem__(key)

    def get(self, key: Any, default: Any = None) -> Any:
        if (
            key == "macro"
            and not super().__contains__(key)
            and (super().__contains__("macro_fx") or super().__contains__("macro_rates"))
        ):
            return self._legacy_macro_view()
        return super().get(key, default)


class LakeDoctor:
    """
    Self-healing & crash-recovery engine for bfinance-datalake.
    Detects and repairs:
      1. Leftover `.parquet.tmp` / `.part` files from mid-write crashes.
      2. Corrupted or unreadable `.parquet` partitions.
      3. Truncated / half-downloaded days (below minimum row-count sanity thresholds).
      4. Desynchronization between `state.db` watermarks and actual rows on disk.
      5. Corrupted or missing `state.db` (rebuilds watermarks directly from existing Parquet files).
    """

    def __init__(self, cfg: LakeConfig):
        self.cfg = cfg

    def run_full_check_and_repair(self) -> dict[str, int]:
        self.cfg.ensure_dirs()
        self.last_schemas_healed = 0
        stats = {
            "tmp_files_cleaned": 0,
            "corrupt_parquets_removed": 0,
            "truncated_days_purged": 0,
            "stale_watermarks_reset": 0,
            "watermarks_rebuilt_from_disk": 0,
        }

        for tmp_file in list(self.cfg.root_dir.rglob("*.tmp")) + list(self.cfg.root_dir.rglob("*.dl_tmp")) + list(self.cfg.root_dir.rglob("*.dl.tmp")):
            logger.warning("[Doctor] Removing leftover temp file: %s", tmp_file)
            tmp_file.unlink(missing_ok=True)
            stats["tmp_files_cleaned"] += 1

        if self.cfg.state_db_path.exists():
            conn = None
            try:
                conn = sqlite3.connect(self.cfg.state_db_path, timeout=30.0)
                res = conn.execute("PRAGMA integrity_check;").fetchone()
                if not res or res[0] != "ok":
                    raise sqlite3.DatabaseError("PRAGMA integrity_check failed")
            except Exception as exc:  # noqa: BLE001
                logger.error("[Doctor] state.db corrupted (%s). Rebuilding from Parquet files!", exc)
                if conn is not None:
                    conn.close()
                    conn = None
                corrupt_backup = self.cfg.state_db_path.with_suffix(".db.corrupt")
                self.cfg.state_db_path.replace(corrupt_backup)
            finally:
                if conn is not None:
                    conn.close()

        state = StateStore(self.cfg.state_db_path)
        valid_dates_on_disk: dict[str, dict[str, int]] = {
            "equity_eod_nse": {},
            "equity_eod_bse": {},
            "fo_eod_nse": {},
            "fo_eod_bse": {},
            "indices_daily_all": {},
            "nse_participant_oi": {},
            "nse_participant_vol": {},
        }

        # Auto-migrate legacy monthly F&O files (nse_fo_YYYY_MM.parquet -> nse_fo_YYYY.parquet)
        fo_dir = self.cfg.root_dir / "derivatives"
        if fo_dir.exists():
            for pq_mo in sorted(fo_dir.glob("*_fo_*_*.parquet")):
                parts = pq_mo.stem.split("_")
                if len(parts) == 4 and parts[2].isdigit() and parts[3].isdigit():
                    yearly_target = fo_dir / f"{parts[0]}_fo_{parts[2]}.parquet"
                    try:
                        df_mo = read_table_safe(pq_mo)
                        if not df_mo.empty:
                            upsert_parquet_partition(
                                df_mo,
                                yearly_target,
                                dedup_cols=["Date", "Exchange", "InstrumentType", "Symbol", "ExpiryDate", "StrikePrice", "OptionType"],
                                sort_cols=["Symbol", "Date", "ExpiryDate", "StrikePrice", "OptionType"],
                            )
                        pq_mo.unlink(missing_ok=True)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("[Doctor] Failed migrating %s: %s", pq_mo.name, exc)

        _sym_targets = {
            "fundamentals/xbrl_financials.parquet": ("xbrl_financials_symbol", "Symbol"),
            "shareholding/nse_shareholding_summary.parquet": ("nse_shareholding_symbol", "Symbol"),
            "shareholding/bse_shareholding_history.parquet": ("bse_shareholding", "ScripCode"),
        }
        _date_targets = {
            "indices/all_indices_snapshot.parquet": "all_indices_snapshot",
            "indices/index_constituents_live.parquet": "live_index_constituents",
            "deals/short_selling.parquet": "nse_short_selling",
        }
        _month_targets = {
            "mutual_funds/amfi_monthly_aum.parquet": "amfi_monthly_aum",
        }
        cached_sym_counts: dict[str, dict[str, int]] = {}
        cached_date_counts: dict[str, dict[str, int]] = {
            "amfi_monthly_aum": {},
        }

        for pq_path in sorted(self.cfg.root_dir.rglob("*.parquet")):
            try:
                df = read_table_safe(pq_path)
                if not isinstance(df, pd.DataFrame):
                    raise TypeError("Not a DataFrame")
            except Exception as exc:  # noqa: BLE001
                logger.error("[Doctor] Corrupted Parquet file: %s (%s). Deleting for re-fetch.", pq_path, exc)
                pq_path.unlink(missing_ok=True)
                stats["corrupt_parquets_removed"] += 1
                continue

            if not df.empty:
                modified = False
                # 0. Drop junk Unnamed: columns (e.g. trailing CSV commas in legacy fao_participant_oi/vol)
                unnamed_cols = [c for c in df.columns if str(c).strip().startswith("Unnamed:")]
                if unnamed_cols:
                    logger.info("[Doctor] Dropping %d junk Unnamed: column(s) in %s", len(unnamed_cols), pq_path.name)
                    df = df.drop(columns=unnamed_cols)
                    modified = True
                if pq_path.name.startswith(("fao_participant_oi_", "fao_participant_vol_")):
                    stripped_cols = [str(c).strip() for c in df.columns]
                    if stripped_cols != list(df.columns):
                        df = df.copy()
                        df.columns = stripped_cols
                        modified = True
                # 1. Domain Invariant: OHLC Geometry, Positive Finite Close, & Non-Negative Volume/Turnover
                if all(c in df.columns for c in ("Open", "High", "Low", "Close")):
                    close_num = pd.to_numeric(df["Close"], errors="coerce")
                    bad_close = close_num.isna() | ~np.isfinite(close_num) | (close_num <= 0)
                    if bad_close.any():
                        df = df[~bad_close].copy()
                        modified = True
                    if not df.empty:
                        from datalake.scrapers.equity_eod import repair_ohlc
                        repaired = repair_ohlc(df)
                        if not repaired.equals(df):
                            df = repaired
                            modified = True
                        for vol_col in ("Volume", "TurnoverValue"):
                            if vol_col in df.columns:
                                v_num = pd.to_numeric(df[vol_col], errors="coerce")
                                neg_mask = np.isfinite(v_num) & (v_num < 0)
                                if neg_mask.any():
                                    df[vol_col] = v_num.where(~neg_mask, np.nan)
                                    modified = True

                # 2. Domain Invariant: Shareholding percentage bounds (0..100%)
                if "PromoterPct" in df.columns and "PublicPct" in df.columns:
                    p_pct = pd.to_numeric(df["PromoterPct"], errors="coerce").fillna(0.0)
                    pub_pct = pd.to_numeric(df["PublicPct"], errors="coerce").fillna(0.0)
                    invalid_shp = (p_pct < 0) | (p_pct > 100.5) | (pub_pct < 0) | ((p_pct + pub_pct) > 101.0)
                    if invalid_shp.any():
                        df = df[~invalid_shp].copy()
                        modified = True

                has_inf = any(
                    pd.api.types.is_float_dtype(df[col])
                    and bool(np.isinf(df[col].to_numpy(dtype=float, na_value=np.nan)).any())
                    for col in df.columns
                )
                needs_schema_heal = (
                    modified
                    or has_inf
                    or any(
                        _is_numeric_col(str(col)) and not pd.api.types.is_float_dtype(df[col])
                        for col in df.columns
                    )
                    or df.columns.duplicated().any()
                )
                if needs_schema_heal:
                    logger.info("[Doctor] Healing schema/invariants in %s", pq_path.name)
                    df = sanitize_for_parquet(df)
                    write_parquet_atomic(df, pq_path, already_sanitized=True)
                    self.last_schemas_healed += 1

                rel_pq = pq_path.relative_to(self.cfg.root_dir).as_posix()
                if rel_pq in _sym_targets:
                    ds_sym, key_col = _sym_targets[rel_pq]
                    if key_col in df.columns:
                        cached_sym_counts[ds_sym] = (
                            df[key_col].dropna().astype(str).str.strip().value_counts().to_dict()
                        )
                if rel_pq in _date_targets and "Date" in df.columns:
                    ds_dt = _date_targets[rel_pq]
                    iso_s = pd.to_datetime(df["Date"], errors="coerce").dt.strftime("%Y-%m-%d").dropna()
                    cached_date_counts[ds_dt] = iso_s.value_counts().to_dict()
                if rel_pq in _month_targets and "Date" in df.columns:
                    ds_mo = _month_targets[rel_pq]
                    ym_s = pd.to_datetime(df["Date"], format="mixed", errors="coerce").dt.strftime("%Y-%m").dropna()
                    cached_date_counts[ds_mo] = ym_s.value_counts().to_dict()

            if df.empty or "Date" not in df.columns:
                continue

            fname = pq_path.name
            ds_name = None
            min_rows_for_full_day = 200
            purge_below = 1
            if fname.startswith("nse_cm_"):
                ds_name = "equity_eod_nse"
                yr_str = fname.split("_")[-1].split(".")[0]
                if yr_str.isdigit():
                    yr = int(yr_str)
                    min_rows_for_full_day = 200
                    purge_below = 200 if yr >= 2016 else 1
            elif fname.startswith("bse_cm_"):
                ds_name = "equity_eod_bse"
                yr_str = fname.split("_")[-1].split(".")[0]
                if yr_str.isdigit():
                    yr = int(yr_str)
                    min_rows_for_full_day = 200
                    purge_below = 200 if yr >= 2016 else 1
            elif fname.startswith("nse_fo_"):
                ds_name = "fo_eod_nse"
                fo_parts = fname.split("_")
                yr_str = fo_parts[2].split(".")[0] if len(fo_parts) >= 3 else ""
                if yr_str.isdigit():
                    yr = int(yr_str)
                    min_rows_for_full_day = 50 if yr >= 2002 else 1
                    purge_below = 50 if yr >= 2002 else 1
            elif fname.startswith("bse_fo_"):
                ds_name = "fo_eod_bse"
                min_rows_for_full_day = 1
                purge_below = 1
            elif fname.startswith("ind_close_all_"):
                ds_name = "indices_daily_all"
                min_rows_for_full_day = 15
                purge_below = 15
            elif fname.startswith("fao_participant_oi_"):
                ds_name = "nse_participant_oi"
                min_rows_for_full_day = 2
                purge_below = 2
            elif fname.startswith("fao_participant_vol_"):
                ds_name = "nse_participant_vol"
                min_rows_for_full_day = 2
                purge_below = 2

            if ds_name is not None:
                df["_iso_date"] = pd.to_datetime(df["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
                counts = df.groupby("_iso_date").size()
                bad_dates = set(counts[counts < purge_below].index)
                if bad_dates:
                    logger.warning(
                        "[Doctor] %s has %d truncated dates (< %d rows). Purging for re-download.",
                        fname, len(bad_dates), purge_below,
                    )
                    clean_df = df[~df["_iso_date"].isin(bad_dates)].drop(columns=["_iso_date"])
                    if clean_df.empty:
                        pq_path.unlink(missing_ok=True)
                    else:
                        write_parquet_atomic(clean_df, pq_path)
                    stats["truncated_days_purged"] += len(bad_dates)
                for dt_key, cnt in counts[counts >= min_rows_for_full_day].items():
                    valid_dates_on_disk[ds_name][str(dt_key)] = int(cnt)

        now_str = datetime.now(IST).isoformat()
        with state._session() as conn:
            # Purge pre-launch fake HOLIDAY entries recorded before exchange archive start dates
            for ds_bound, min_key in (
                ("equity_eod_bse", "2006-03-01"),
                ("fo_eod_bse", "2024-07-08"),
                ("fo_eod_nse", "2000-06-12"),
            ):
                conn.execute(
                    "DELETE FROM ingestion_log WHERE dataset = ? AND partition_key < ? AND status != 'OK'",
                    (ds_bound, min_key),
                )

            for ds_name, disk_date_counts in valid_dates_on_disk.items():
                disk_dates = set(disk_date_counts.keys())
                rows = conn.execute(
                    "SELECT partition_key FROM ingestion_log WHERE dataset = ? AND status = 'OK'",
                    (ds_name,),
                ).fetchall()
                db_ok_dates = {r[0] for r in rows}

                missing_on_disk = db_ok_dates - disk_dates
                if missing_on_disk:
                    logger.warning(
                        "[Doctor] %s had %d 'OK' dates missing on disk! Resetting watermarks.",
                        ds_name, len(missing_on_disk),
                    )
                    conn.executemany(
                        "DELETE FROM ingestion_log WHERE dataset = ? AND partition_key = ?",
                        [(ds_name, k) for k in missing_on_disk],
                    )
                    stats["stale_watermarks_reset"] += len(missing_on_disk)

                unrecorded_on_disk = disk_dates - db_ok_dates
                if unrecorded_on_disk:
                    conn.executemany(
                        """
                        INSERT INTO ingestion_log (dataset, partition_key, status, row_count, updated_at)
                        VALUES (?, ?, 'OK', ?, ?)
                        ON CONFLICT(dataset, partition_key) DO UPDATE SET
                            status = 'OK', row_count = excluded.row_count, updated_at = excluded.updated_at
                        """,
                        [(ds_name, k, disk_date_counts[k], now_str) for k in unrecorded_on_disk],
                    )
                    stats["watermarks_rebuilt_from_disk"] += len(unrecorded_on_disk)

            for ds_sym, sym_counts in cached_sym_counts.items():
                existing_rows = conn.execute(
                    "SELECT partition_key FROM ingestion_log WHERE dataset = ? AND status = 'OK'",
                    (ds_sym,),
                ).fetchall()
                existing_keys = {r[0] for r in existing_rows}
                missing_syms = [
                    (ds_sym, str(k), int(cnt), now_str)
                    for k, cnt in sym_counts.items()
                    if k and str(k) not in existing_keys
                ]
                if missing_syms:
                    conn.executemany(
                        """
                        INSERT INTO ingestion_log (dataset, partition_key, status, row_count, updated_at)
                        VALUES (?, ?, 'OK', ?, ?)
                        ON CONFLICT(dataset, partition_key) DO UPDATE SET
                            status = 'OK', row_count = excluded.row_count, updated_at = excluded.updated_at
                        """,
                        missing_syms,
                    )
                    stats["watermarks_rebuilt_from_disk"] += len(missing_syms)

            for ds_date, dt_counts in cached_date_counts.items():
                disk_dates = set(dt_counts.keys())
                rows = conn.execute(
                    "SELECT partition_key FROM ingestion_log WHERE dataset = ? AND status = 'OK'",
                    (ds_date,),
                ).fetchall()
                db_ok_dates = {r[0] for r in rows}

                missing_on_disk = db_ok_dates - disk_dates
                if missing_on_disk:
                    conn.executemany(
                        "DELETE FROM ingestion_log WHERE dataset = ? AND partition_key = ?",
                        [(ds_date, k) for k in missing_on_disk],
                    )
                    stats["stale_watermarks_reset"] += len(missing_on_disk)

                unrecorded = [
                    (ds_date, str(k_dt), int(dt_counts[k_dt]), now_str)
                    for k_dt in (disk_dates - db_ok_dates)
                    if k_dt
                ]
                if unrecorded:
                    conn.executemany(
                        """
                        INSERT INTO ingestion_log (dataset, partition_key, status, row_count, updated_at)
                        VALUES (?, ?, 'OK', ?, ?)
                        ON CONFLICT(dataset, partition_key) DO UPDATE SET
                            status = 'OK', row_count = excluded.row_count, updated_at = excluded.updated_at
                        """,
                        unrecorded,
                    )
                    stats["watermarks_rebuilt_from_disk"] += len(unrecorded)

        logger.info("[Doctor] Self-healing check complete: %s", stats)
        return stats

    def rebuild_watermarks_from_disk(self) -> dict[str, int]:
        """Convenience alias for run_full_check_and_repair."""
        return self.run_full_check_and_repair()

    def audit_data_quality(
        self,
        *,
        drop_threshold: float = 0.25,
        max_jump_examples: int = 50,
    ) -> dict[str, Any]:
        """
        Non-fatal quality audit across cash equity partitions:
          1. VWAP turnover-unit invariant (`Low <= TurnoverValue/Volume <= High`).
          2. Unexplained >25% single-day drops without a recorded corporate action.
        """
        eq_dir = self.cfg.root_dir / "equities"
        vwap_anomalies: list[dict[str, Any]] = []
        jump_frames: list[pd.DataFrame] = []
        files_checked = 0

        if eq_dir.exists():
            resolver = SymbolRenameResolver.from_lake(self.cfg.root_dir)
            actions_cache: dict[str, pd.DataFrame] = {}
            for exch, act_name in (("NSE", "nse_corporate_actions.parquet"), ("BSE", "bse_corporate_actions.parquet")):
                ap = self.cfg.root_dir / "actions" / act_name
                if ap.exists():
                    try:
                        actions_cache[exch] = read_table_safe(ap)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("[Doctor Quality] Could not read %s (%s); proceeding without actions.", act_name, exc)
                        actions_cache[exch] = pd.DataFrame()
                else:
                    actions_cache[exch] = pd.DataFrame()

            for exch in ("NSE", "BSE"):
                prefix = f"{exch.lower()}_cm_"
                prev_year_tail: pd.DataFrame | None = None
                for pq_path in sorted(eq_dir.glob(f"{prefix}*.parquet")):
                    yr_str = pq_path.stem.split("_")[-1]
                    if not yr_str.isdigit():
                        continue
                    yr_int = int(yr_str)
                    try:
                        df = read_table_safe(pq_path)
                    except Exception as exc:  # noqa: BLE001
                        logger.debug("[Doctor Quality] Skipping unreadable %s: %s", pq_path.name, exc)
                        continue
                    if df.empty:
                        continue
                    files_checked += 1
                    vwap_res = measure_turnover_unit(df)
                    if not vwap_res["is_healthy"]:
                        vwap_anomalies.append({"file": pq_path.name, **vwap_res})
                        logger.warning(
                            "[Doctor Quality] VWAP turnover anomaly in %s: unit=%s, bad=%d/%d (%.2f%%)",
                            pq_path.name, vwap_res["detected_unit"],
                            vwap_res["bad_rows"], vwap_res["rows_checked"],
                            vwap_res["violation_rate"] * 100.0,
                        )

                    # Stitch previous year's final session per symbol so Dec 31 -> Jan 1-2
                    # corporate-action discontinuities are never missed across yearly partitions.
                    scan_df = (
                        pd.concat([prev_year_tail, df], ignore_index=True)
                        if prev_year_tail is not None and not prev_year_tail.empty
                        else df
                    )
                    jumps = unexplained_price_jumps(
                        scan_df,
                        actions_cache[exch],
                        drop_threshold=drop_threshold,
                        resolver=resolver if exch == "NSE" else None,
                        exchange=exch,
                    )
                    if not jumps.empty and "Date" in jumps.columns:
                        jumps = jumps[pd.to_datetime(jumps["Date"], errors="coerce").dt.year == yr_int]
                    if not jumps.empty:
                        jump_frames.append(jumps)

                    tail_key = "InstrumentId" if (exch == "BSE" and "InstrumentId" in df.columns) else "Symbol"
                    if "Date" in df.columns and tail_key in df.columns:
                        tail_df = df.copy()
                        tail_df["_dt_sort"] = pd.to_datetime(tail_df["Date"], errors="coerce")
                        tail_df["_tail_key"] = (
                            tail_df[tail_key].astype(str).str.replace(r"\.0$", "", regex=True).str.strip().str.upper()
                        )
                        grp_cols = ["_tail_key"]
                        drop_tmp = ["_dt_sort", "_tail_key"]
                        if "Series" in tail_df.columns:
                            tail_df["_tail_series"] = tail_df["Series"].fillna("").astype(str).str.strip().str.upper()
                            grp_cols.append("_tail_series")
                            drop_tmp.append("_tail_series")
                        prev_year_tail = (
                            tail_df.dropna(subset=["_dt_sort", tail_key])
                            .sort_values([*grp_cols, "_dt_sort"])
                            .groupby(grp_cols, as_index=False)
                            .tail(1)
                            .drop(columns=drop_tmp)
                        )

        all_jumps = pd.concat(jump_frames, ignore_index=True) if jump_frames else pd.DataFrame()
        likely_missing = int(all_jumps["LikelyMissingAction"].sum()) if not all_jumps.empty else 0
        if not all_jumps.empty:
            logger.warning(
                "[Doctor Quality] Detected %d unexplained >%.0f%% single-day drops (%d with exchange PrevClose step-down).",
                len(all_jumps), drop_threshold * 100.0, likely_missing,
            )
        return {
            "equity_files_checked": files_checked,
            "vwap_unit_anomalies": len(vwap_anomalies),
            "vwap_anomaly_details": vwap_anomalies,
            "unexplained_price_jumps": len(all_jumps),
            "likely_missing_actions": likely_missing,
            "jump_examples": all_jumps.head(max_jump_examples).to_dict("records") if not all_jumps.empty else [],
        }

    def audit_completeness(
        self,
        start_year: int = 2000,
        end_year: int | None = None,
        *,
        stale_days: int = 30,
    ) -> dict[str, Any]:
        """
        Standalone completeness, freshness, and schema-drift audit across all 22 datalake categories.
        Returns per-category metrics (`files`, `earliest_date`, `latest_date`, `missing_years`,
        `schema_variants`, `row_count`, `status`, `issues`) plus a top-level summary and `p0_issues`.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq_mod

        today = today_ist()
        eff_end_year = int(end_year) if end_year is not None else today.year
        check_staleness = eff_end_year >= today.year

        # (category_key, glob_pattern, is_yearly, inception_year, date_cols, stale_limit)
        specs: list[tuple[str, str, bool, int | None, tuple[str, ...], int | None]] = [
            ("equities_nse", "equities/nse_cm_*.parquet", True, 2000, ("Date",), stale_days),
            ("equities_bse", "equities/bse_cm_*.parquet", True, 2006, ("Date",), stale_days),
            ("fo_nse", "derivatives/nse_fo_*.parquet", True, 2000, ("Date",), stale_days),
            ("fo_bse", "derivatives/bse_fo_*.parquet", True, 2024, ("Date",), stale_days),
            ("fo_ban_list", "derivatives/fo_ban_list.parquet", False, None, ("Date",), stale_days),
            ("indices_30y", "indices/nifty_30y_ohlc_tri_pe.parquet", False, 2000, ("Date",), stale_days),
            ("indices_daily", "indices/ind_close_all_*.parquet", True, 2012, ("Date",), stale_days),
            ("amfi_nav", "mutual_funds/amfi_nav_*.parquet", True, 2006, ("Date",), stale_days),
            ("amfi_monthly_aum", "mutual_funds/amfi_monthly_aum.parquet", False, None, ("Date",), max(stale_days, 65)),
            ("participant_oi", "flows/fao_participant_oi_*.parquet", True, 2012, ("Date",), stale_days),
            ("participant_vol", "flows/fao_participant_vol_*.parquet", True, 2012, ("Date",), stale_days),
            ("cash_fii_dii", "flows/cash_fii_dii_flows.parquet", False, None, ("Date",), stale_days),
            ("fpi_monthly_flows", "flows/fpi_monthly_flows.parquet", False, None, ("Date",), max(stale_days, 65)),
            ("bulk_block_deals", "deals/bulk_block_deals.parquet", False, 2005, ("Date",), stale_days),
            ("insider_pit", "deals/insider_trading_pit.parquet", False, 2018, ("Date", "date", "FilingTimestamp"), stale_days),
            ("short_selling", "deals/short_selling.parquet", False, None, ("Date",), stale_days),
            ("xbrl_financials", "fundamentals/xbrl_financials.parquet", False, None, ("PeriodEnd", "FilingDate", "Date"), max(stale_days, 180)),
            ("shareholding", "shareholding/*.parquet", False, None, ("QuarterEnd", "Date"), max(stale_days, 180)),
            ("corporate_actions", "actions/*.parquet", False, 2000, ("ExDate", "MeetingDate", "Date"), stale_days),
            ("universe_masters", "universe/*.parquet", False, None, ("Date", "ChangeDate", "SnapshotDate"), None),
            ("macro_fx", "macro/fx_rates_inr.parquet", False, None, ("Date",), stale_days),
            ("macro_rates", "macro/india_macro_rates.parquet", False, None, ("Date",), max(stale_days, 75)),
        ]

        datasets: dict[str, dict[str, Any]] = _AuditDatasetsDict()
        p0_issues: list[str] = []

        def _extract_file_dates(
            pq_path: Path,
            pf: Any,
            candidate_cols: tuple[str, ...],
            need_all_years: bool,
        ) -> tuple[date | None, date | None, set[int]]:
            date_col = next((c for c in candidate_cols if c in pf.schema.names), None)
            if date_col is None or pf.metadata.num_rows == 0:
                return None, None, set()

            if not need_all_years and pf.num_row_groups > 0:
                col_idx = pf.schema_arrow.get_field_index(date_col)
                field_type = pf.schema_arrow.field(col_idx).type if col_idx >= 0 else None
                if field_type is not None and (
                    pa.types.is_timestamp(field_type) or pa.types.is_date(field_type)
                ):
                    mins, maxes = [], []
                    for rg_i in range(pf.num_row_groups):
                        col_meta = pf.metadata.row_group(rg_i).column(col_idx)
                        if col_meta.is_stats_set and col_meta.statistics.has_min_max:
                            if col_meta.statistics.min is not None:
                                mins.append(col_meta.statistics.min)
                            if col_meta.statistics.max is not None:
                                maxes.append(col_meta.statistics.max)
                    if mins and maxes:
                        min_ts = pd.to_datetime(min(mins), errors="coerce")
                        max_ts = pd.to_datetime(max(maxes), errors="coerce")
                        if pd.notna(min_ts) and pd.notna(max_ts):
                            return min_ts.date(), max_ts.date(), set()

            d_df = pd.read_parquet(pq_path, columns=[date_col])
            if d_df.empty:
                return None, None, set()
            ts = pd.to_datetime(d_df[date_col], format="mixed", errors="coerce").dropna()
            if ts.empty:
                return None, None, set()
            yrs = {int(y) for y in ts.dt.year.unique()} if need_all_years else set()
            return ts.min().date(), ts.max().date(), yrs

        for cat_name, glob_pat, is_yearly, inception_yr, date_cols, stale_limit in specs:
            matched_files = sorted(self.cfg.root_dir.glob(glob_pat))
            issues: list[str] = []
            row_count = 0
            earliest: date | None = None
            latest: date | None = None
            schema_sigs: set[tuple[tuple[str, str], ...]] = set()
            found_years: set[int] = set()
            need_all_years = (not is_yearly) and (inception_yr is not None)

            for pq_path in matched_files:
                try:
                    pf = pq_mod.ParquetFile(pq_path)
                except Exception as exc:  # noqa: BLE001
                    msg = f"Unreadable/corrupt parquet {pq_path.name}: {exc}"
                    issues.append(msg)
                    p0_issues.append(f"{cat_name}: {msg}")
                    continue

                n_rows = int(pf.metadata.num_rows)
                row_count += n_rows
                arrow_schema = pf.schema_arrow
                sig = tuple((field.name, str(field.type)) for field in arrow_schema)
                schema_sigs.add(sig)

                # Flag junk Unnamed: columns
                unnamed = [f.name for f in arrow_schema if f.name.strip().startswith("Unnamed:")]
                if unnamed:
                    msg = f"Junk Unnamed: columns in {pq_path.name}: {unnamed}"
                    issues.append(msg)
                    p0_issues.append(f"{cat_name}: {msg}")

                # Flag string-typed numeric columns (e.g. legacy fao_participant_oi/vol corruption)
                str_num_cols = [
                    f.name
                    for f in arrow_schema
                    if _is_numeric_col(f.name)
                    and (pa.types.is_string(f.type) or pa.types.is_large_string(f.type))
                ]
                if str_num_cols:
                    msg = f"String-typed numeric columns in {pq_path.name}: {str_num_cols[:5]}"
                    issues.append(msg)
                    p0_issues.append(f"{cat_name}: {msg}")

                if is_yearly:
                    yr_token = pq_path.stem.split("_")[-1]
                    if yr_token.isdigit() and len(yr_token) == 4:
                        found_years.add(int(yr_token))

                try:
                    f_min, f_max, f_yrs = _extract_file_dates(pq_path, pf, date_cols, need_all_years)
                except Exception as exc:  # noqa: BLE001
                    logger.debug("[Audit] Date scan failed for %s: %s", pq_path.name, exc)
                    f_min, f_max, f_yrs = None, None, set()

                if f_min is not None and (earliest is None or f_min < earliest):
                    earliest = f_min
                if f_max is not None and (latest is None or f_max > latest):
                    latest = f_max
                if need_all_years:
                    found_years.update(f_yrs)

            # Compute missing_years relative to dataset inception or start_year
            missing_years: list[int] = []
            if inception_yr is not None:
                eff_start = max(int(start_year), inception_yr)
                if eff_start <= eff_end_year:
                    expected_years = set(range(eff_start, eff_end_year + 1))
                    missing_years = sorted(expected_years - found_years)

            # Schema variants: only flag multi-schema drift across yearly partitions
            schema_variants = len(schema_sigs) if is_yearly else (1 if matched_files else 0)
            if is_yearly and schema_variants > 1:
                msg = f"Multi-schema drift: {schema_variants} distinct schemas across {len(matched_files)} yearly partitions"
                issues.append(msg)
                p0_issues.append(f"{cat_name}: {msg}")

            # Concrete category-specific checks
            if not matched_files:
                msg = "No parquet files found on disk"
                issues.append(msg)
                p0_issues.append(f"{cat_name}: {msg}")
            elif row_count == 0:
                msg = "All parquet files are empty (0 rows)"
                issues.append(msg)
                p0_issues.append(f"{cat_name}: {msg}")
            else:
                if missing_years:
                    preview = missing_years[:10]
                    suffix = "..." if len(missing_years) > 10 else ""
                    msg = f"Missing {len(missing_years)} year(s): {preview}{suffix}"
                    issues.append(msg)
                    p0_issues.append(f"{cat_name}: {msg}")

                if check_staleness and stale_limit is not None and latest is not None:
                    age_days = (today - latest).days
                    if age_days > stale_limit:
                        msg = f"Stale data: latest_date {latest.isoformat()} is {age_days} days old (> {stale_limit}d)"
                        issues.append(msg)
                        p0_issues.append(f"{cat_name}: {msg}")

                if cat_name == "universe_masters":
                    sme_path = self.cfg.root_dir / "universe" / "nse_sme_master.parquet"
                    if sme_path.exists():
                        try:
                            sme_rows = int(pq_mod.ParquetFile(sme_path).metadata.num_rows)
                            if sme_rows < 50:
                                msg = f"nse_sme_master has only {sme_rows} rows (< 50)"
                                issues.append(msg)
                                p0_issues.append(f"{cat_name}: {msg}")
                        except Exception as exc:  # noqa: BLE001
                            msg = f"nse_sme_master unreadable: {exc}"
                            issues.append(msg)
                            p0_issues.append(f"{cat_name}: {msg}")

            if not matched_files or row_count == 0:
                status = "missing"
            elif issues:
                status = "degraded"
            else:
                status = "healthy"

            datasets[cat_name] = {
                "files": len(matched_files),
                "earliest_date": earliest.isoformat() if earliest else None,
                "latest_date": latest.isoformat() if latest else None,
                "missing_years": missing_years,
                "schema_variants": schema_variants,
                "row_count": row_count,
                "status": status,
                "issues": issues,
            }

        # Optional Wave 6 datasets: audit only when present on disk so minimal 22-dataset lakes remain unaffected
        for w6_name, w6_spec in WAVE6_DATASET_SPECS.items():
            if list(self.cfg.root_dir.glob(w6_spec["glob"])):
                w6_entry, w6_p0 = self._audit_wave6_spec(
                    w6_name,
                    w6_spec,
                    stale_days=stale_days,
                    check_staleness=check_staleness,
                    today=today,
                )
                datasets[w6_name] = w6_entry
                p0_issues.extend(w6_p0)

        healthy_cnt = sum(1 for d in datasets.values() if d["status"] == "healthy")
        degraded_cnt = sum(1 for d in datasets.values() if d["status"] == "degraded")
        missing_cnt = sum(1 for d in datasets.values() if d["status"] == "missing")

        return {
            "start_year": int(start_year),
            "end_year": eff_end_year,
            "checked_at": datetime.now(IST).isoformat(),
            "summary": {
                "total_datasets": len(datasets),
                "healthy": healthy_cnt,
                "degraded": degraded_cnt,
                "missing": missing_cnt,
                "p0_issue_count": len(p0_issues),
            },
            "p0_issues": p0_issues,
            "datasets": datasets,
        }

    def _audit_wave6_spec(
        self,
        cat_name: str,
        spec: dict[str, Any],
        *,
        stale_days: int = 30,
        check_staleness: bool = True,
        today: date | None = None,
    ) -> tuple[dict[str, Any], list[str]]:
        import pyarrow.parquet as pq_mod

        ref_today = today or today_ist()
        matched_files = sorted(self.cfg.root_dir.glob(spec["glob"]))
        if not matched_files:
            return (
                {
                    "files": 0,
                    "earliest_date": None,
                    "latest_date": None,
                    "missing_years": [],
                    "schema_variants": 0,
                    "row_count": 0,
                    "status": "absent",
                    "issues": [],
                },
                [],
            )

        issues: list[str] = []
        p0_issues: list[str] = []
        row_count = 0
        earliest: date | None = None
        latest: date | None = None
        schema_sigs: set[tuple[tuple[str, str], ...]] = set()
        date_cols: tuple[str, ...] = spec["date_cols"]
        req_groups: tuple[tuple[str, ...], ...] = spec["required_col_groups"]
        is_yearly = bool(spec.get("is_yearly", False))
        stale_floor = spec.get("stale_floor_days")
        stale_limit = max(int(stale_days), int(stale_floor)) if stale_floor is not None else None

        for pq_path in matched_files:
            try:
                pf = pq_mod.ParquetFile(pq_path)
            except Exception as exc:  # noqa: BLE001
                msg = f"Unreadable/corrupt parquet {pq_path.name}: {exc}"
                issues.append(msg)
                p0_issues.append(f"{cat_name}: {msg}")
                continue

            row_count += int(pf.metadata.num_rows)
            arrow_schema = pf.schema_arrow
            schema_sigs.add(tuple((f.name, str(f.type)) for f in arrow_schema))
            col_names = set(pf.schema.names)

            unnamed = [f.name for f in arrow_schema if f.name.strip().startswith("Unnamed:")]
            if unnamed:
                msg = f"Junk Unnamed: columns in {pq_path.name}: {unnamed}"
                issues.append(msg)
                p0_issues.append(f"{cat_name}: {msg}")

            missing_cols = [grp[0] for grp in req_groups if not any(c in col_names for c in grp)]
            if missing_cols:
                msg = f"Missing required columns in {pq_path.name}: {missing_cols}"
                issues.append(msg)
                p0_issues.append(f"{cat_name}: {msg}")

            date_col = next((c for c in date_cols if c in col_names), None)
            if date_col is not None and pf.metadata.num_rows > 0:
                try:
                    d_df = pd.read_parquet(pq_path, columns=[date_col])
                    ts = pd.to_datetime(d_df[date_col], format="mixed", errors="coerce").dropna()
                    if not ts.empty:
                        f_min = ts.min().date()
                        f_max = ts.max().date()
                        if earliest is None or f_min < earliest:
                            earliest = f_min
                        if latest is None or f_max > latest:
                            latest = f_max
                except Exception as exc:  # noqa: BLE001
                    logger.debug("[Audit Wave6] Date scan failed for %s: %s", pq_path.name, exc)

        schema_variants = len(schema_sigs) if is_yearly else (1 if matched_files else 0)
        if is_yearly and schema_variants > 1:
            msg = f"Multi-schema drift: {schema_variants} distinct schemas across {len(matched_files)} yearly partitions"
            issues.append(msg)
            p0_issues.append(f"{cat_name}: {msg}")

        if row_count == 0:
            msg = "All parquet files are empty (0 rows)"
            issues.append(msg)
            p0_issues.append(f"{cat_name}: {msg}")
        elif check_staleness and stale_limit is not None and latest is not None:
            age_days = (ref_today - latest).days
            if age_days > stale_limit:
                msg = f"Stale data: latest_date {latest.isoformat()} is {age_days} days old (> {stale_limit}d)"
                issues.append(msg)
                p0_issues.append(f"{cat_name}: {msg}")

        status = "degraded" if issues else "healthy"
        return (
            {
                "files": len(matched_files),
                "earliest_date": earliest.isoformat() if earliest else None,
                "latest_date": latest.isoformat() if latest else None,
                "missing_years": [],
                "schema_variants": schema_variants,
                "row_count": row_count,
                "status": status,
                "issues": issues,
            },
            p0_issues,
        )

    def audit_wave6_datasets(self, *, stale_days: int = 30) -> dict[str, Any]:
        """Audit optional Wave 6 Parquet datasets (`absent` when not on disk; never breaks minimal lakes)."""
        today = today_ist()
        datasets: dict[str, dict[str, Any]] = {}
        p0_issues: list[str] = []
        for cat_name, spec in WAVE6_DATASET_SPECS.items():
            entry, cat_p0 = self._audit_wave6_spec(
                cat_name,
                spec,
                stale_days=stale_days,
                check_staleness=True,
                today=today,
            )
            datasets[cat_name] = entry
            p0_issues.extend(cat_p0)
        return {
            "checked_at": datetime.now(IST).isoformat(),
            "summary": {
                "total_datasets": len(datasets),
                "healthy": sum(1 for d in datasets.values() if d["status"] == "healthy"),
                "degraded": sum(1 for d in datasets.values() if d["status"] == "degraded"),
                "absent": sum(1 for d in datasets.values() if d["status"] == "absent"),
                "p0_issue_count": len(p0_issues),
            },
            "p0_issues": p0_issues,
            "datasets": datasets,
        }
