"""Wave 8 tests (W8-DL-DUCK-OPT):
1. All 6 Wave 6 Parquet views registered cleanly in UnifiedLakeEngine DuckDB (`sql()`),
   including resilience when datasets are absent or contain 0-byte files.
2. Vectorized NumPy `compute_eod_iv_surface` numerical parity (< 1e-6 on IV & skew,
   exact on ATM strike, PCR OI, and Max Pain) and edge-case coverage.
3. Performance benchmark proving a realistic 500-strike multi-expiry option chain
   completes in < 0.25s.
"""

from __future__ import annotations

import math
import time
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from datalake.engine import UnifiedLakeEngine
from datalake.scrapers.fo_eod import (
    IV_SURFACE_COLUMNS,
    _bs_delta,
    _bs_delta_vec,
    _bs_price,
    _norm_cdf_vec,
    _solve_implied_vol,
    _solve_implied_vol_vec,
    compute_eod_iv_surface,
)
from datalake.storage import write_parquet_atomic


def _seed_all_wave6_parquets(root: Path) -> None:
    """Seed all 6 frozen Wave 6 Parquet datasets under `root`."""
    write_parquet_atomic(
        pd.DataFrame(
            {
                "as_of_date": [pd.Timestamp("2025-03-03"), pd.Timestamp("2025-03-03")],
                "tenor_years": [1.0, 10.0],
                "yield_pct": [6.45, 6.82],
            }
        ),
        root / "macro" / "sovereign_yield_curve.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "period_month": ["2025-01", "2025-02"],
                "cpi_combined": [191.2, 191.5],
                "yoy_inflation_pct": [4.31, 3.61],
                "provisional": [False, True],
                "source": ["MOSPI", "MOSPI"],
            }
        ),
        root / "macro" / "india_cpi.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "as_of_date": [pd.Timestamp("2025-03-03")],
                "scheme_code": ["119551"],
                "scheme_name": ["Parag Parikh Flexi Cap Fund"],
                "amc": ["PPFAS"],
                "category": ["Flexi Cap"],
                "plan_type": ["Direct"],
                "option_type": ["Growth"],
                "isin_growth": ["INF879O01027"],
                "regular_ter_pct": [1.33],
                "direct_ter_pct": [0.62],
                "paired_scheme_code": ["122639"],
                "ter_spread_pct": [0.71],
            }
        ),
        root / "mutual_funds" / "amfi_ter_map.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "disclosure_month": ["2025-02", "2025-02"],
                "scheme_code": ["119551", "119551"],
                "amc": ["PPFAS", "PPFAS"],
                "isin": ["INE002A01018", "INE040A01034"],
                "instrument_name": ["Reliance Industries Ltd", "HDFC Bank Ltd"],
                "asset_class": ["Equity", "Equity"],
                "sector": ["Energy", "Financial Services"],
                "weight_pct": [8.5, 7.9],
                "market_value_lakhs": [45000.0, 41800.0],
            }
        ),
        root / "mutual_funds" / "scheme_holdings_202502.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "isin": ["INE002A01018", "INE467B01029"],
                "nse_symbol": ["RELIANCE", "TCS"],
                "bse_code": ["500325", "532540"],
                "trade_date": [pd.Timestamp("2018-01-31"), pd.Timestamp("2018-01-31")],
                "high_price_inr": [972.5, 3150.0],
                "close_price_inr": [962.0, 3112.0],
                "fmv_inr": [972.5, 3150.0],
                "exchange_source": ["NSE_BSE", "NSE_BSE"],
            }
        ),
        root / "reference" / "sec112a_fmv_2018.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "trade_date": [pd.Timestamp("2025-03-03")],
                "underlying": ["NIFTY"],
                "expiry_date": [pd.Timestamp("2025-03-27")],
                "dte": [24],
                "spot": [22500.0],
                "atm_strike": [22500.0],
                "atm_iv": [0.22],
                "skew_25d": [0.07],
                "pcr_oi": [1.166667],
                "max_pain_strike": [22500.0],
            }
        ),
        root / "derivatives" / "iv_surface_2025.parquet",
    )


def _reference_scalar_iv_surface(
    fo_df: pd.DataFrame,
    *,
    risk_free_rate: float = 0.065,
) -> pd.DataFrame:
    """Pure-Python scalar reference implementation for numerical parity verification."""
    work = pd.DataFrame(
        {
            "trade_date": pd.to_datetime(fo_df["Date"]).dt.normalize(),
            "underlying": fo_df["Symbol"].astype(str).str.strip().str.upper(),
            "expiry_date": pd.to_datetime(fo_df["ExpiryDate"]).dt.normalize(),
            "option_type": fo_df["OptionType"].astype(str).str.strip().str.upper(),
            "strike": pd.to_numeric(fo_df["StrikePrice"]).astype(float),
            "spot": pd.to_numeric(fo_df["UnderlyingPrice"]).astype(float),
            "opt_price": pd.to_numeric(fo_df["Close"]).astype(float),
            "oi": pd.to_numeric(fo_df["OpenInterest"]).astype(float),
        }
    )
    work = work[work["option_type"].isin({"CE", "PE"})].copy()
    work["dte"] = (work["expiry_date"] - work["trade_date"]).dt.days
    work = work[work["dte"] > 0].copy()

    rows = []
    for (td, und, exp), grp in work.groupby(["trade_date", "underlying", "expiry_date"], sort=True):
        dte = int(grp["dte"].iloc[0])
        t_years = dte / 365.0
        spot = float(grp["spot"].median())
        strikes = grp["strike"].to_numpy(dtype=float)
        prices = grp["opt_price"].to_numpy(dtype=float)
        opts = grp["option_type"].to_numpy(dtype=object)
        ois = grp["oi"].to_numpy(dtype=float)

        unique_strikes = np.unique(strikes)
        atm_strike = float(min(unique_strikes, key=lambda k: (abs(k - spot), k)))

        atm_ivs: list[float] = []
        put_25: tuple[float, float] | None = None
        call_25: tuple[float, float] | None = None
        ce_oi_total = 0.0
        pe_oi_total = 0.0
        ce_map: dict[float, float] = {}
        pe_map: dict[float, float] = {}

        for k, px, otype, oi_val in zip(strikes, prices, opts, ois, strict=True):
            oi_c = float(oi_val) if (math.isfinite(oi_val) and oi_val > 0.0) else 0.0
            if otype == "CE":
                ce_oi_total += oi_c
                ce_map[k] = ce_map.get(k, 0.0) + oi_c
            else:
                pe_oi_total += oi_c
                pe_map[k] = pe_map.get(k, 0.0) + oi_c

            iv = _solve_implied_vol(px, spot, k, t_years, risk_free_rate, str(otype))
            if not math.isfinite(iv):
                continue
            if k == atm_strike:
                atm_ivs.append(iv)
            delta = _bs_delta(spot, k, t_years, risk_free_rate, iv, str(otype))
            if otype == "PE" and k < spot and -0.45 <= delta <= -0.05:
                dist = abs(abs(delta) - 0.25)
                if put_25 is None or dist < put_25[0]:
                    put_25 = (dist, iv)
            elif otype == "CE" and k > spot and 0.05 <= delta <= 0.45:
                dist = abs(delta - 0.25)
                if call_25 is None or dist < call_25[0]:
                    call_25 = (dist, iv)

        atm_iv = float(np.mean(atm_ivs)) if atm_ivs else float("nan")
        skew_25d = float(put_25[1] - call_25[1]) if (put_25 and call_25) else float("nan")
        pcr_oi = float(pe_oi_total / ce_oi_total) if ce_oi_total > 0.0 else float("nan")

        if (ce_oi_total + pe_oi_total) > 0.0:
            ce_k = np.fromiter(ce_map.keys(), dtype=float)
            ce_v = np.fromiter(ce_map.values(), dtype=float)
            pe_k = np.fromiter(pe_map.keys(), dtype=float)
            pe_v = np.fromiter(pe_map.values(), dtype=float)
            best_pain = float("inf")
            max_pain = float("nan")
            for cand_s in unique_strikes:
                ce_pay = float(np.sum(np.maximum(cand_s - ce_k, 0.0) * ce_v)) if ce_k.size else 0.0
                pe_pay = float(np.sum(np.maximum(pe_k - cand_s, 0.0) * pe_v)) if pe_k.size else 0.0
                if (ce_pay + pe_pay) < best_pain:
                    best_pain = ce_pay + pe_pay
                    max_pain = float(cand_s)
        else:
            max_pain = float("nan")

        rows.append(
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
                "max_pain_strike": max_pain,
            }
        )
    return (
        pd.DataFrame(rows, columns=list(IV_SURFACE_COLUMNS))
        .sort_values(["trade_date", "underlying", "expiry_date"])
        .reset_index(drop=True)
    )


# =============================================================================
# 1. DuckDB Wave 6 View Registration Tests
# =============================================================================


class TestWave6DuckDBViews:
    def test_all_six_wave6_views_queryable_via_engine_sql(self, tmp_path: Path) -> None:
        _seed_all_wave6_parquets(tmp_path)
        engine = UnifiedLakeEngine(tmp_path)

        yc = engine.sql("SELECT tenor_years, yield_pct FROM sovereign_yield_curve ORDER BY tenor_years")
        assert len(yc) == 2
        assert yc["yield_pct"].tolist() == pytest.approx([6.45, 6.82])

        cpi = engine.sql("SELECT period_month, cpi_combined, provisional FROM india_cpi ORDER BY period_month")
        assert len(cpi) == 2
        assert cpi["period_month"].tolist() == ["2025-01", "2025-02"]

        ter = engine.sql("SELECT scheme_code, ter_spread_pct FROM amfi_ter_map")
        assert len(ter) == 1
        assert ter.iloc[0]["scheme_code"] == "119551"
        assert float(ter.iloc[0]["ter_spread_pct"]) == pytest.approx(0.71)

        holdings = engine.sql("SELECT isin, weight_pct FROM scheme_holdings ORDER BY weight_pct DESC")
        assert len(holdings) == 2
        assert holdings.iloc[0]["isin"] == "INE002A01018"

        fmv = engine.sql("SELECT isin, nse_symbol, fmv_inr FROM sec112a_fmv_2018 ORDER BY isin")
        assert len(fmv) == 2
        assert fmv.set_index("isin").loc["INE002A01018", "fmv_inr"] == pytest.approx(972.5)

        iv = engine.sql("SELECT underlying, atm_strike, atm_iv, skew_25d, max_pain_strike FROM iv_surface")
        assert len(iv) == 1
        assert iv.iloc[0]["underlying"] == "NIFTY"
        assert float(iv.iloc[0]["atm_iv"]) == pytest.approx(0.22)

        # Cross-view analytical join between scheme_holdings and sec112a_fmv_2018
        joined = engine.sql(
            """
            SELECT h.scheme_code, h.isin, h.weight_pct, f.fmv_inr
            FROM scheme_holdings h
            JOIN sec112a_fmv_2018 f ON h.isin = f.isin
            """
        )
        assert len(joined) == 1
        assert joined.iloc[0]["isin"] == "INE002A01018"
        assert float(joined.iloc[0]["fmv_inr"]) == pytest.approx(972.5)

    def test_missing_and_empty_wave6_files_do_not_crash_duckdb_init(self, tmp_path: Path) -> None:
        # Empty lake: _ensure_duck_locked must initialize cleanly with zero views
        engine_empty = UnifiedLakeEngine(tmp_path)
        res = engine_empty.sql("SELECT 42 AS answer")
        assert int(res.iloc[0]["answer"]) == 42

        # Seed only sovereign_yield_curve + a 0-byte empty file for india_cpi
        write_parquet_atomic(
            pd.DataFrame({"as_of_date": [pd.Timestamp("2025-03-03")], "tenor_years": [10.0], "yield_pct": [6.82]}),
            tmp_path / "macro" / "sovereign_yield_curve.parquet",
        )
        (tmp_path / "macro" / "india_cpi.parquet").write_bytes(b"")

        engine_partial = UnifiedLakeEngine(tmp_path)
        yc = engine_partial.sql("SELECT * FROM sovereign_yield_curve")
        assert len(yc) == 1
        assert float(yc.iloc[0]["yield_pct"]) == pytest.approx(6.82)

    def test_build_wave6_methods_refresh_duckdb_views(self, tmp_path: Path) -> None:
        # Warm up DuckDB before building sec112a_fmv_2018
        engine = UnifiedLakeEngine(tmp_path)
        assert int(engine.sql("SELECT 1 AS ok").iloc[0]["ok"]) == 1

        write_parquet_atomic(
            pd.DataFrame(
                [
                    {
                        "ISIN": "INE002A01018",
                        "SYMBOL": "RELIANCE",
                        "HIGH": 972.5,
                        "CLOSE": 962.0,
                        "TIMESTAMP": "2018-01-31",
                    }
                ]
            ),
            tmp_path / "equities" / "nse_cm_2018.parquet",
        )
        written = engine.build_sec112a_fmv_2018()
        assert written == 1
        fmv = engine.sql("SELECT isin, fmv_inr FROM sec112a_fmv_2018")
        assert len(fmv) == 1
        assert float(fmv.iloc[0]["fmv_inr"]) == pytest.approx(972.5)


# =============================================================================
# 2. Vectorized compute_eod_iv_surface Parity & Edge Cases
# =============================================================================


class TestVectorizedIvSurface:
    def test_vectorized_iv_and_delta_parity_across_moneyness_and_dte(self) -> None:
        spot = 22500.0
        rate = 0.065
        strikes = np.array([16000.0, 18500.0, 20500.0, 22000.0, 22500.0, 23000.0, 25000.0, 28000.0, 32000.0])
        vols = np.array([0.55, 0.35, 0.28, 0.22, 0.18, 0.16, 0.25, 0.45, 0.85])

        for dte in (1, 7, 30, 180, 365):
            t_years = dte / 365.0
            for opt_type in ("CE", "PE"):
                is_call = np.full(strikes.shape, opt_type == "CE", dtype=bool)
                prices = np.array(
                    [_bs_price(spot, float(k), t_years, rate, float(v), opt_type) for k, v in zip(strikes, vols, strict=True)],
                    dtype=np.float64,
                )
                vec_ivs = _solve_implied_vol_vec(prices, spot, strikes, t_years, rate, is_call)
                scalar_ivs = np.array(
                    [_solve_implied_vol(float(p), spot, float(k), t_years, rate, opt_type) for p, k in zip(prices, strikes, strict=True)],
                    dtype=np.float64,
                )

                disc = math.exp(-rate * t_years)
                for i in range(strikes.size):
                    if math.isfinite(scalar_ivs[i]):
                        assert math.isfinite(vec_ivs[i]), f"Unexpected NaN at dte={dte}, K={strikes[i]}, {opt_type}"
                        disc_k = float(strikes[i]) * disc
                        intrinsic = max(spot - disc_k, 0.0) if opt_type == "CE" else max(disc_k - spot, 0.0)
                        time_val = float(prices[i]) - intrinsic
                        tol = 1e-6 if time_val > 1e-6 else 1e-4
                        assert abs(vec_ivs[i] - scalar_ivs[i]) < tol
                        assert abs(vec_ivs[i] - vols[i]) < tol
                    else:
                        assert math.isnan(vec_ivs[i])

                finite = np.isfinite(vec_ivs)
                if np.any(finite):
                    vec_deltas = _bs_delta_vec(spot, strikes[finite], t_years, rate, vec_ivs[finite], is_call[finite])
                    scalar_deltas = np.array(
                        [
                            _bs_delta(spot, float(k), t_years, rate, float(v), opt_type)
                            for k, v in zip(strikes[finite], scalar_ivs[finite], strict=True)
                        ]
                    )
                    assert np.allclose(vec_deltas, scalar_deltas, atol=1e-6, rtol=1e-6)

    def test_full_surface_numerical_parity_and_tie_breaking(self) -> None:
        trade_dt = date(2025, 3, 3)
        expiries = [date(2025, 3, 13), date(2025, 3, 27), date(2025, 4, 24)]
        spot = 22550.0  # Equidistant from 22500 and 22600 -> tie-break MUST pick 22500.0
        rate = 0.065
        strikes = [21000.0 + 100.0 * i for i in range(32)]  # 21000..24100

        rows = []
        for exp in expiries:
            t_years = (exp - trade_dt).days / 365.0
            for idx, k in enumerate(strikes):
                iv_ce = 0.18 + 0.04 * abs(k - spot) / spot + (0.01 if k < spot else 0.0)
                iv_pe = 0.19 + 0.05 * abs(k - spot) / spot + (0.02 if k < spot else 0.0)
                # Symmetric OI around 22500 and 22600 to test max-pain tie-breaking
                oi_ce = 1000.0 if k in (22500.0, 22600.0) else float(100 + (idx % 7) * 50)
                oi_pe = 1000.0 if k in (22500.0, 22600.0) else float(120 + (idx % 5) * 40)
                rows.append(
                    {
                        "Date": pd.Timestamp(trade_dt),
                        "Symbol": "NIFTY",
                        "ExpiryDate": pd.Timestamp(exp),
                        "StrikePrice": k,
                        "OptionType": "CE",
                        "Close": _bs_price(spot, k, t_years, rate, iv_ce, "CE"),
                        "UnderlyingPrice": spot,
                        "OpenInterest": oi_ce,
                    }
                )
                rows.append(
                    {
                        "Date": pd.Timestamp(trade_dt),
                        "Symbol": "NIFTY",
                        "ExpiryDate": pd.Timestamp(exp),
                        "StrikePrice": k,
                        "OptionType": "PE",
                        "Close": _bs_price(spot, k, t_years, rate, iv_pe, "PE"),
                        "UnderlyingPrice": spot,
                        "OpenInterest": oi_pe,
                    }
                )

        df = pd.DataFrame(rows)
        vec_out = compute_eod_iv_surface(df, risk_free_rate=rate)
        ref_out = _reference_scalar_iv_surface(df, risk_free_rate=rate)

        assert tuple(vec_out.columns) == IV_SURFACE_COLUMNS
        assert len(vec_out) == len(ref_out) == len(expiries)

        for i in range(len(ref_out)):
            assert vec_out.iloc[i]["atm_strike"] == ref_out.iloc[i]["atm_strike"] == 22500.0
            assert vec_out.iloc[i]["max_pain_strike"] == ref_out.iloc[i]["max_pain_strike"]
            assert float(vec_out.iloc[i]["pcr_oi"]) == pytest.approx(float(ref_out.iloc[i]["pcr_oi"]), rel=1e-12, abs=1e-12)
            assert abs(float(vec_out.iloc[i]["atm_iv"]) - float(ref_out.iloc[i]["atm_iv"])) < 1e-6
            assert abs(float(vec_out.iloc[i]["skew_25d"]) - float(ref_out.iloc[i]["skew_25d"])) < 1e-6

    def test_edge_cases_empty_single_strike_zero_oi_and_deep_otm(self) -> None:
        # 1. Empty DataFrame
        empty_out = compute_eod_iv_surface(pd.DataFrame())
        assert empty_out.empty
        assert tuple(empty_out.columns) == IV_SURFACE_COLUMNS

        trade_dt = date(2025, 3, 3)
        expiry_dt = date(2025, 3, 27)
        t_years = (expiry_dt - trade_dt).days / 365.0
        spot = 22500.0
        rate = 0.065

        # 2. Single strike with zero OI
        single_zero_oi = pd.DataFrame(
            [
                {
                    "Date": pd.Timestamp(trade_dt),
                    "Symbol": "NIFTY",
                    "ExpiryDate": pd.Timestamp(expiry_dt),
                    "StrikePrice": 22500.0,
                    "OptionType": "CE",
                    "Close": _bs_price(spot, 22500.0, t_years, rate, 0.21, "CE"),
                    "UnderlyingPrice": spot,
                    "OpenInterest": 0.0,
                }
            ]
        )
        out_s = compute_eod_iv_surface(single_zero_oi, risk_free_rate=rate)
        assert len(out_s) == 1
        assert float(out_s.iloc[0]["atm_strike"]) == 22500.0
        assert abs(float(out_s.iloc[0]["atm_iv"]) - 0.21) < 1e-6
        assert pd.isna(out_s.iloc[0]["skew_25d"])
        assert pd.isna(out_s.iloc[0]["pcr_oi"])
        assert pd.isna(out_s.iloc[0]["max_pain_strike"])

        # 3. Deep ITM & Deep OTM (tests bisection fallback where vega ~ 0)
        deep_df = pd.DataFrame(
            [
                {
                    "Date": pd.Timestamp(trade_dt),
                    "Symbol": "NIFTY",
                    "ExpiryDate": pd.Timestamp(expiry_dt),
                    "StrikePrice": 12000.0,  # Deep ITM Call
                    "OptionType": "CE",
                    "Close": _bs_price(spot, 12000.0, t_years, rate, 0.95, "CE"),
                    "UnderlyingPrice": spot,
                    "OpenInterest": 100.0,
                },
                {
                    "Date": pd.Timestamp(trade_dt),
                    "Symbol": "NIFTY",
                    "ExpiryDate": pd.Timestamp(expiry_dt),
                    "StrikePrice": 35000.0,  # Deep OTM Call
                    "OptionType": "CE",
                    "Close": _bs_price(spot, 35000.0, t_years, rate, 0.80, "CE"),
                    "UnderlyingPrice": spot,
                    "OpenInterest": 200.0,
                },
                {
                    "Date": pd.Timestamp(trade_dt),
                    "Symbol": "NIFTY",
                    "ExpiryDate": pd.Timestamp(expiry_dt),
                    "StrikePrice": 22500.0,
                    "OptionType": "CE",
                    "Close": _bs_price(spot, 22500.0, t_years, rate, 0.20, "CE"),
                    "UnderlyingPrice": spot,
                    "OpenInterest": 500.0,
                },
            ]
        )
        out_deep = compute_eod_iv_surface(deep_df, risk_free_rate=rate)
        assert len(out_deep) == 1
        assert abs(float(out_deep.iloc[0]["atm_iv"]) - 0.20) < 1e-6
        assert float(out_deep.iloc[0]["max_pain_strike"]) == 12000.0

    def test_benchmark_500_strike_multi_expiry_under_250ms(self) -> None:
        """Realistic 500-strike multi-expiry option chain must complete in < 0.25s."""
        trade_dt = pd.Timestamp("2025-03-03")
        expiries = [
            pd.Timestamp("2025-03-13"),
            pd.Timestamp("2025-03-20"),
            pd.Timestamp("2025-03-27"),
            pd.Timestamp("2025-04-24"),
            pd.Timestamp("2025-05-29"),
        ]
        spot = 22500.0
        rate = 0.065
        # 500 strikes (100 strikes per expiry x 5 expiries x 2 option types = 1,000 rows,
        # plus we test 500 strikes across 5 expiries = 5,000 option rows to be extra thorough!)
        strikes = np.linspace(17500.0, 27500.0, 500)
        frames = []
        for exp in expiries:
            t_years = (exp - trade_dt).days / 365.0
            vols_ce = 0.18 + 0.15 * np.abs(strikes - spot) / spot
            vols_pe = 0.21 + 0.18 * np.abs(strikes - spot) / spot
            sqrt_t = math.sqrt(t_years)
            disc_k = strikes * math.exp(-rate * t_years)
            log_m = np.log(spot / strikes)

            d1_c = (log_m + (rate + 0.5 * vols_ce * vols_ce) * t_years) / (vols_ce * sqrt_t)
            d2_c = d1_c - vols_ce * sqrt_t
            px_ce = spot * _norm_cdf_vec(d1_c) - disc_k * _norm_cdf_vec(d2_c)

            d1_p = (log_m + (rate + 0.5 * vols_pe * vols_pe) * t_years) / (vols_pe * sqrt_t)
            d2_p = d1_p - vols_pe * sqrt_t
            px_pe = disc_k * _norm_cdf_vec(-d2_p) - spot * _norm_cdf_vec(-d1_p)

            oi_ce = 1000.0 * np.exp(-0.5 * ((strikes - spot) / 1000.0) ** 2)
            oi_pe = 1200.0 * np.exp(-0.5 * ((strikes - spot) / 1000.0) ** 2)

            frames.append(
                pd.DataFrame(
                    {
                        "Date": trade_dt,
                        "Symbol": "NIFTY",
                        "ExpiryDate": exp,
                        "StrikePrice": strikes,
                        "OptionType": "CE",
                        "Close": px_ce,
                        "UnderlyingPrice": spot,
                        "OpenInterest": oi_ce,
                    }
                )
            )
            frames.append(
                pd.DataFrame(
                    {
                        "Date": trade_dt,
                        "Symbol": "NIFTY",
                        "ExpiryDate": exp,
                        "StrikePrice": strikes,
                        "OptionType": "PE",
                        "Close": px_pe,
                        "UnderlyingPrice": spot,
                        "OpenInterest": oi_pe,
                    }
                )
            )

        chain_df = pd.concat(frames, ignore_index=True)
        assert len(chain_df) == 5000  # 5 expiries x 500 strikes x 2 (CE+PE)

        t0 = time.perf_counter()
        surface = compute_eod_iv_surface(chain_df, risk_free_rate=rate)
        elapsed = time.perf_counter() - t0

        assert len(surface) == 5
        assert tuple(surface.columns) == IV_SURFACE_COLUMNS
        assert surface["atm_iv"].notna().all()
        assert surface["skew_25d"].notna().all()
        assert surface["max_pain_strike"].notna().all()
        assert elapsed < 0.25, f"Vectorized compute_eod_iv_surface took {elapsed:.3f}s (>= 0.25s)"
