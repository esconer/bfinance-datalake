from __future__ import annotations

from pathlib import Path
import numpy as np
import pandas as pd

from datalake.corporate_actions_seed import get_seed_actions
from datalake.storage import read_table_safe
from datalake.symbols import SymbolRenameResolver


class OHLCVAdjuster:
    """
    Merges parsed NSE & BSE Corporate Actions into raw (`as_traded`) equity OHLCV frames
    (across symbol rename chains) and computes `Dividends`, `Stock Splits`, and backward `Adj Close`.
    """

    def __init__(self, lake_dir: Path | str = "./data"):
        self.lake_dir = Path(lake_dir).resolve()
        self._nse_actions: pd.DataFrame | None = None
        self._bse_actions: pd.DataFrame | None = None
        self._resolver: SymbolRenameResolver | None = None

    @property
    def resolver(self) -> SymbolRenameResolver:
        if self._resolver is None:
            self._resolver = SymbolRenameResolver.from_lake(self.lake_dir)
        return self._resolver

    def _load_actions(self, exchange: str) -> pd.DataFrame:
        exch = exchange.upper()
        if exch == "NSE":
            if self._nse_actions is None:
                p = self.lake_dir / "actions" / "nse_corporate_actions.parquet"
                self._nse_actions = read_table_safe(p) if p.exists() else pd.DataFrame()
            return self._nse_actions
        else:
            if self._bse_actions is None:
                p = self.lake_dir / "actions" / "bse_corporate_actions.parquet"
                self._bse_actions = read_table_safe(p) if p.exists() else pd.DataFrame()
            return self._bse_actions

    @staticmethod
    def _merge_missing_splits(
        primary: pd.DataFrame,
        fallback: pd.DataFrame,
        include_non_adjusting: bool = False,
        tolerance_days: int = 5,
    ) -> pd.DataFrame:
        """Merge missing split/bonus multipliers from fallback (NSE) into primary (BSE) actions."""
        if fallback.empty or "ExDate" not in fallback.columns or "ShareMultiplier" not in fallback.columns:
            return primary
        sm_fb = pd.to_numeric(fallback["ShareMultiplier"], errors="coerce")
        fb_splits = fallback[np.isfinite(sm_fb) & (sm_fb > 0.0) & (sm_fb != 1.0)].copy()
        if fb_splits.empty:
            return primary

        existing_split_dates = pd.DatetimeIndex([])
        if not primary.empty and "ExDate" in primary.columns and "ShareMultiplier" in primary.columns:
            sm_p = pd.to_numeric(primary["ShareMultiplier"], errors="coerce")
            p_splits = primary[np.isfinite(sm_p) & (sm_p > 0.0) & (sm_p != 1.0)]
            if not p_splits.empty:
                existing_split_dates = pd.DatetimeIndex(
                    pd.to_datetime(p_splits["ExDate"], errors="coerce").dropna().dt.normalize()
                )

        tol = pd.Timedelta(days=tolerance_days)
        missing_rows = []
        for _, row in fb_splits.iterrows():
            ex_dt = pd.Timestamp(row["ExDate"]).normalize()
            if len(existing_split_dates) > 0 and (abs(existing_split_dates - ex_dt) <= tol).any():
                continue
            r_copy = row.copy()
            if "DividendPerShareRs" in r_copy.index:
                r_copy["DividendPerShareRs"] = 0.0
            missing_rows.append(r_copy)

        if not missing_rows:
            return primary

        missing_df = pd.DataFrame(missing_rows)
        comb = missing_df.reset_index(drop=True) if primary.empty else pd.concat([primary, missing_df], ignore_index=True)
        if include_non_adjusting:
            return comb.sort_values("ExDate").reset_index(drop=True)
        return (
            comb.groupby("ExDate", as_index=False)
            .agg({"ActionType": "first", "DividendPerShareRs": "sum", "ShareMultiplier": "prod"})
            .sort_values("ExDate")
            .reset_index(drop=True)
        )

    def get_symbol_actions(
        self,
        symbol_or_scrip: str,
        exchange: str = "NSE",
        include_non_adjusting: bool = False,
        fallback_nse_symbol: str | None = None,
    ) -> pd.DataFrame:
        cols = ["ExDate", "ActionType", "DividendPerShareRs", "ShareMultiplier"]
        exch = exchange.upper()
        act_df = self._load_actions(exch)

        primary = pd.DataFrame(columns=cols)
        if not act_df.empty:
            key = str(symbol_or_scrip).strip().upper()
            if key.endswith(".0"):
                key = key[:-2]

            if exch == "NSE" and "symbol" in act_df.columns:
                aliases = set(self.resolver.all_aliases(key))
                sub = act_df[act_df["symbol"].astype(str).str.strip().str.upper().isin(aliases)].copy()
            elif "scrip_code" in act_df.columns:
                sc_series = act_df["scrip_code"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
                mask = sc_series == key
                if "short_name" in act_df.columns:
                    mask = mask | (act_df["short_name"].astype(str).str.strip().str.upper() == key)
                sub = act_df[mask].copy()
            else:
                sub = pd.DataFrame()

            if not sub.empty:
                if "ActionType" in sub.columns:
                    sub = sub[sub["ActionType"] != "SKIP_NON_EQUITY"].copy()
                else:
                    sub["ActionType"] = "OTHER"

                sub["ExDate"] = pd.to_datetime(sub["ExDate"], errors="coerce").dt.normalize()
                div_num = pd.to_numeric(sub["DividendPerShareRs"], errors="coerce").to_numpy(dtype=float)
                sub["DividendPerShareRs"] = np.where(np.isfinite(div_num) & (div_num > 0.0), div_num, 0.0)
                sm_num = pd.to_numeric(sub["ShareMultiplier"], errors="coerce").to_numpy(dtype=float)
                sub["ShareMultiplier"] = np.where(np.isfinite(sm_num) & (sm_num > 0.0), sm_num, 1.0)
                sub = sub.dropna(subset=["ExDate"])
                if include_non_adjusting:
                    keep_cols = [c for c in ("ExDate", "ActionType", "DividendPerShareRs", "ShareMultiplier", "subject", "Purpose") if c in sub.columns]
                    primary = (
                        sub[sub["ActionType"].isin({"DIVIDEND", "SPLIT", "CONSOLIDATION", "BONUS", "DEMERGER", "RIGHTS", "BUYBACK"})][keep_cols]
                        .sort_values("ExDate")
                        .reset_index(drop=True)
                    )
                else:
                    sub = sub[(sub["DividendPerShareRs"] > 0.0) | (sub["ShareMultiplier"] != 1.0)]
                    if not sub.empty:
                        primary = (
                            sub.groupby("ExDate", as_index=False)
                            .agg({"ActionType": "first", "DividendPerShareRs": "sum", "ShareMultiplier": "prod"})
                            .sort_values("ExDate")
                            .reset_index(drop=True)
                        )

        if exch == "BSE" and fallback_nse_symbol:
            nse_act = self.get_symbol_actions(
                fallback_nse_symbol, exchange="NSE", include_non_adjusting=include_non_adjusting
            )
            primary = self._merge_missing_splits(
                primary, nse_act, include_non_adjusting=include_non_adjusting
            )

        seed_df = get_seed_actions(symbol_or_scrip, exchange=exch)
        if seed_df.empty and exch == "NSE":
            for alias in self.resolver.all_aliases(str(symbol_or_scrip).strip().upper()):
                seed_df = get_seed_actions(alias, exchange=exch)
                if not seed_df.empty:
                    break
        elif seed_df.empty and exch == "BSE" and fallback_nse_symbol:
            seed_df = get_seed_actions(fallback_nse_symbol, exchange="BSE")
        if not seed_df.empty:
            if not include_non_adjusting:
                seed_df = seed_df[["ExDate", "ActionType", "DividendPerShareRs", "ShareMultiplier"]]
            primary = self._merge_missing_splits(
                primary, seed_df, include_non_adjusting=include_non_adjusting, tolerance_days=5
            )

        return primary

    def apply_adjustments(
        self,
        df: pd.DataFrame,
        symbol_or_scrip: str,
        exchange: str = "NSE",
        auto_adjust: bool = False,
        include_future_splits: bool = False,
        adjust_dividends: bool = True,
        fallback_nse_symbol: str | None = None,
    ) -> pd.DataFrame:
        if df.empty:
            return df.copy()

        out = df.copy()
        try:
            out["Date"] = pd.to_datetime(out["Date"], errors="coerce")
        except ValueError:
            out["Date"] = pd.to_datetime(out["Date"], errors="coerce", utc=True)
        if getattr(out["Date"].dt, "tz", None) is not None:
            out["Date"] = out["Date"].dt.tz_localize(None)
        out["Date"] = out["Date"].dt.normalize()
        out = out.dropna(subset=["Date"]).sort_values("Date").reset_index(drop=True)
        if out.empty:
            return out
        out["Dividends"] = 0.0
        out["Stock Splits"] = 0.0

        post_window_split_factor = 1.0
        if fallback_nse_symbol:
            actions = self.get_symbol_actions(symbol_or_scrip, exchange=exchange, fallback_nse_symbol=fallback_nse_symbol)
        else:
            actions = self.get_symbol_actions(symbol_or_scrip, exchange=exchange)
        if not actions.empty:
            trading_dates = out["Date"].to_numpy()
            min_dt, max_dt = trading_dates[0], trading_dates[-1]

            in_win = actions[(actions["ExDate"] >= min_dt) & (actions["ExDate"] <= max_dt)]
            if not in_win.empty:
                ex_arr = in_win["ExDate"].to_numpy(dtype=trading_dates.dtype)
                indices = np.searchsorted(trading_dates, ex_arr, side="left")
                for idx_val, (_, row) in zip(indices, in_win.iterrows()):
                    idx = int(idx_val)
                    if 0 <= idx < len(out):
                        if row["DividendPerShareRs"] > 0:
                            out.loc[idx, "Dividends"] += float(row["DividendPerShareRs"])
                        sm_val = float(row["ShareMultiplier"])
                        if np.isfinite(sm_val) and sm_val > 0.0 and sm_val != 1.0:
                            cur_split = out.loc[idx, "Stock Splits"]
                            out.loc[idx, "Stock Splits"] = (
                                sm_val if cur_split == 0.0 else cur_split * sm_val
                            )
            if include_future_splits:
                future_splits = actions[(actions["ExDate"] > max_dt) & (actions["ShareMultiplier"] != 1.0)]
                if not future_splits.empty:
                    valid_mult = future_splits["ShareMultiplier"].to_numpy(dtype=float)
                    valid_mult = valid_mult[np.isfinite(valid_mult) & (valid_mult > 0.0)]
                    if len(valid_mult) > 0:
                        prod_val = float(np.prod(valid_mult))
                        if np.isfinite(prod_val) and prod_val > 0.0:
                            post_window_split_factor = 1.0 / prod_val

        raw_split = out["Stock Splits"].replace(0.0, 1.0).to_numpy(dtype=float)
        split_mult = np.where(np.isfinite(raw_split) & (raw_split > 0.0), raw_split, 1.0)
        rev_cum_splits = np.cumprod(split_mult[::-1])[::-1]
        cum_split_factor = np.ones(len(out), dtype=float)
        if len(out) > 1:
            cum_split_factor[:-1] = 1.0 / rev_cum_splits[1:]
        cum_split_factor *= post_window_split_factor

        # Keep the unmodified split basis: Upstox-seeded rows are already split-adjusted,
        # but NSE corporate-action dividends are still quoted in unadjusted pre-split rupees.
        raw_cum_split_factor = cum_split_factor.copy()
        is_already_split_adj = np.zeros(len(out), dtype=bool)

        # Detect Upstox-seeded historical rows (PrevClose and TurnoverValue are NaN)
        # which are already split-adjusted at the exchange source
        if "PrevClose" in out.columns and "TurnoverValue" in out.columns:
            is_already_split_adj = (out["PrevClose"].isna() & out["TurnoverValue"].isna()).to_numpy()
            cum_split_factor = np.where(is_already_split_adj, 1.0, cum_split_factor)

        close_arr = out["Close"].to_numpy(dtype=float)
        div_arr = out["Dividends"].to_numpy(dtype=float)
        div_step = np.ones(len(out), dtype=float)
        if len(out) > 1:
            prev_close = close_arr[:-1]
            ex_divs = div_arr[1:]
            # Match the dividend's share basis to prev_close before comparing them.
            eff_divs = np.where(
                is_already_split_adj[:-1], ex_divs * raw_cum_split_factor[:-1], ex_divs
            )
            step = np.ones(len(out) - 1, dtype=float)
            if adjust_dividends:
                valid = (eff_divs > 0.0) & (prev_close > 0.0) & (eff_divs < prev_close)
                step[valid] = 1.0 - (eff_divs[valid] / prev_close[valid])

            # Detect demergers / special pre-open discovery where exchange lowered PrevClose on adjacent trading days
            if "PrevClose" in out.columns:
                prev_c_col = pd.to_numeric(out["PrevClose"], errors="coerce").to_numpy(dtype=float)[1:]
                prior_close = close_arr[:-1]
                days_diff = out["Date"].diff().dt.days.to_numpy()[1:]
                if "Series" in out.columns:
                    s_arr = out["Series"].astype(str).str.strip().to_numpy()
                    same_series = s_arr[1:] == s_arr[:-1]
                else:
                    same_series = np.ones(len(out) - 1, dtype=bool)

                with np.errstate(divide="ignore", invalid="ignore"):
                    ratio = np.where(prior_close > 0.0, prev_c_col / prior_close, 1.0)

                unexplained_gap = (
                    (split_mult[1:] == 1.0)
                    & (div_arr[1:] == 0.0)
                    & (prev_c_col > 0.0)
                    & (prior_close > 0.0)
                    & (days_diff <= 7)
                    & same_series
                    & (ratio > 0.10)
                    & (ratio < 0.985)
                )
                if unexplained_gap.any():
                    step[unexplained_gap] *= ratio[unexplained_gap]

            div_step[:-1] = np.cumprod(step[::-1])[::-1]

        total_price_factor = cum_split_factor * div_step
        out["Adj Close"] = np.round(out["Close"] * total_price_factor, 4)

        if auto_adjust:
            for col in ("Open", "High", "Low", "Close", "Last", "PrevClose"):
                if col in out.columns:
                    out[col] = np.round(pd.to_numeric(out[col], errors="coerce") * total_price_factor, 4)
            safe_split = np.where(cum_split_factor > 0.0, cum_split_factor, np.nan)
            for vcol in ("Volume", "DeliverableQty"):
                if vcol in out.columns:
                    out[vcol] = (pd.to_numeric(out[vcol], errors="coerce") / safe_split).round()
            if "Dividends" in out.columns:
                out["Dividends"] = np.round(out["Dividends"] * cum_split_factor, 4)

        return out
