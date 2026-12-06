"""Wave 6 tests (W6-DL-FMV-IV-DOCTOR):
1. Official Section 112A 31-Jan-2018 grandfathering FMV builder & atomic upsert.
2. Deterministic EOD ATM IV, 25-delta skew, PCR OI & Max Pain surface + no-arbitrage refusal.
3. LakeDoctor optional Wave 6 schema & health checks without breaking minimal 22-dataset lakes.
"""

from __future__ import annotations

import math
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from datalake.config import LakeConfig, today_ist
from datalake.doctor import WAVE6_DATASET_SPECS, LakeDoctor
from datalake.scrapers.fo_eod import (
    IV_SURFACE_COLUMNS,
    compute_eod_iv_surface,
    write_iv_surface,
)
from datalake.scrapers.universe_actions import (
    SEC112A_FMV_COLUMNS,
    build_sec112a_fmv_2018,
    write_sec112a_fmv_2018,
)
from datalake.storage import read_table_safe, write_parquet_atomic


def _bs_price_ref(
    spot: float,
    strike: float,
    t_years: float,
    rate: float,
    sigma: float,
    opt_type: str,
) -> float:
    """Independent reference Black-Scholes European option pricer for test fixtures."""
    sqrt_t = math.sqrt(t_years)
    d1 = (math.log(spot / strike) + (rate + 0.5 * sigma * sigma) * t_years) / (sigma * sqrt_t)
    d2 = d1 - sigma * sqrt_t
    nd1 = 0.5 * (1.0 + math.erf(d1 / math.sqrt(2.0)))
    nd2 = 0.5 * (1.0 + math.erf(d2 / math.sqrt(2.0)))
    disc = math.exp(-rate * t_years)
    if opt_type == "CE":
        return spot * nd1 - strike * disc * nd2
    return strike * disc * (1.0 - nd2) - spot * (1.0 - nd1)


# =============================================================================
# 1. Section 112A 31-Jan-2018 FMV Builder
# =============================================================================


class TestSec112AFmv2018:
    def test_nse_bse_max_high_close_fallback_and_missing_isin_exclusion(self) -> None:
        nse_bhav = pd.DataFrame(
            [
                # Both NSE and BSE present: BSE has higher high -> max(965.0, 972.5) = 972.5
                {"ISIN": "INE002A01018", "SYMBOL": "RELIANCE", "HIGH": 965.0, "CLOSE": 961.2, "TIMESTAMP": "2018-01-31"},
                # Both NSE and BSE present: NSE has higher high -> max(3150.0, 3120.0) = 3150.0
                {"ISIN": "INE467B01029", "SYMBOL": "TCS", "HIGH": 3150.0, "CLOSE": 3112.0, "TIMESTAMP": "2018-01-31"},
                # NSE only with high missing -> fallback to close
                {"ISIN": "INE009A01021", "SYMBOL": "INFY", "HIGH": np.nan, "CLOSE": 1150.4, "TIMESTAMP": "2018-01-31"},
                # Missing ISIN -> MUST be dropped, never fabricated as 0.0
                {"ISIN": None, "SYMBOL": "NOISIN", "HIGH": 100.0, "CLOSE": 99.0, "TIMESTAMP": "2018-01-31"},
                {"ISIN": "   ", "SYMBOL": "BLANKISIN", "HIGH": 50.0, "CLOSE": 49.0, "TIMESTAMP": "2018-01-31"},
                # Zero/invalid prices -> MUST be dropped, never fabricated as 0.0
                {"ISIN": "INE999Z99999", "SYMBOL": "ZERO", "HIGH": 0.0, "CLOSE": 0.0, "TIMESTAMP": "2018-01-31"},
                # Different date row -> filtered out
                {"ISIN": "INE040A01034", "SYMBOL": "HDFCBANK", "HIGH": 2050.0, "CLOSE": 2020.0, "TIMESTAMP": "2018-02-01"},
            ]
        )
        bse_bhav = pd.DataFrame(
            [
                {"ISIN": "INE002A01018", "SC_CODE": "500325", "HIGH": 972.5, "CLOSE": 962.0, "Date": "2018-01-31"},
                {"ISIN": "INE467B01029", "SC_CODE": "532540", "HIGH": 3120.0, "CLOSE": 3110.0, "Date": "2018-01-31"},
                # BSE-only security
                {"ISIN": "INE123A01016", "SC_CODE": "500111", "HIGH": 420.75, "CLOSE": 415.0, "Date": "2018-01-31"},
            ]
        )

        fmv = build_sec112a_fmv_2018(nse_bhav, bse_bhav)
        assert tuple(fmv.columns) == SEC112A_FMV_COLUMNS
        assert list(fmv.columns) == [
            "isin",
            "nse_symbol",
            "bse_code",
            "trade_date",
            "high_price_inr",
            "close_price_inr",
            "fmv_inr",
            "exchange_source",
        ]
        assert set(fmv["isin"]) == {"INE002A01018", "INE467B01029", "INE009A01021", "INE123A01016"}
        assert (fmv["fmv_inr"] > 0.0).all()

        by_isin = fmv.set_index("isin")
        assert by_isin.loc["INE002A01018", "fmv_inr"] == pytest.approx(972.5)
        assert by_isin.loc["INE002A01018", "high_price_inr"] == pytest.approx(972.5)
        assert by_isin.loc["INE002A01018", "exchange_source"] == "NSE_BSE"
        assert by_isin.loc["INE002A01018", "nse_symbol"] == "RELIANCE"
        assert by_isin.loc["INE002A01018", "bse_code"] == "500325"

        assert by_isin.loc["INE467B01029", "fmv_inr"] == pytest.approx(3150.0)
        assert by_isin.loc["INE467B01029", "exchange_source"] == "NSE_BSE"

        # Close fallback when high is missing
        assert by_isin.loc["INE009A01021", "fmv_inr"] == pytest.approx(1150.4)
        assert pd.isna(by_isin.loc["INE009A01021", "high_price_inr"])
        assert by_isin.loc["INE009A01021", "exchange_source"] == "NSE"
        assert pd.isna(by_isin.loc["INE009A01021", "bse_code"])

        # BSE-only
        assert by_isin.loc["INE123A01016", "fmv_inr"] == pytest.approx(420.75)
        assert by_isin.loc["INE123A01016", "exchange_source"] == "BSE"
        assert pd.isna(by_isin.loc["INE123A01016", "nse_symbol"])
        assert by_isin.loc["INE123A01016", "bse_code"] == "500111"

    def test_write_sec112a_fmv_2018_atomic_upsert(self, tmp_path: Path) -> None:
        df1 = build_sec112a_fmv_2018(
            pd.DataFrame([{"ISIN": "INE002A01018", "SYMBOL": "RELIANCE", "HIGH": 965.0, "CLOSE": 961.0}])
        )
        out_path = write_sec112a_fmv_2018(tmp_path, df1)
        assert out_path == tmp_path / "reference" / "sec112a_fmv_2018.parquet"
        assert out_path.exists()

        # Upsert an update for RELIANCE + a new ISIN
        df2 = build_sec112a_fmv_2018(
            pd.DataFrame([
                {"ISIN": "INE002A01018", "SYMBOL": "RELIANCE", "HIGH": 972.5, "CLOSE": 962.0},
                {"ISIN": "INE467B01029", "SYMBOL": "TCS", "HIGH": 3150.0, "CLOSE": 3112.0},
            ])
        )
        write_sec112a_fmv_2018(tmp_path, df2)
        reloaded = read_table_safe(out_path)
        assert len(reloaded) == 2
        assert reloaded.set_index("isin").loc["INE002A01018", "fmv_inr"] == pytest.approx(972.5)


    def test_write_sec112a_fmv_2018_empty_df_preserves_existing_file(self, tmp_path: Path) -> None:
        df1 = build_sec112a_fmv_2018(
            pd.DataFrame([{"ISIN": "INE002A01018", "SYMBOL": "RELIANCE", "HIGH": 965.0, "CLOSE": 961.0}])
        )
        out_path = write_sec112a_fmv_2018(tmp_path, df1)
        assert len(read_table_safe(out_path)) == 1

        # Calling with an empty DataFrame MUST NOT overwrite existing populated Parquet
        write_sec112a_fmv_2018(tmp_path, pd.DataFrame(columns=list(SEC112A_FMV_COLUMNS)))
        reloaded = read_table_safe(out_path)
        assert len(reloaded) == 1
        assert reloaded.iloc[0]["isin"] == "INE002A01018"
        assert float(reloaded.iloc[0]["fmv_inr"]) == pytest.approx(965.0)


# =============================================================================
# 2. Deterministic EOD IV Surface, Skew, PCR OI & Max Pain
# =============================================================================


class TestEodIvSurface:
    def test_black_scholes_iv_roundtrip_skew_pcr_and_max_pain(self) -> None:
        trade_dt = date(2025, 3, 3)
        expiry_dt = date(2025, 3, 27)  # 24 DTE
        dte = (expiry_dt - trade_dt).days
        t_years = dte / 365.0
        spot = 22500.0
        rate = 0.065

        # Construct a synthetic option chain with known vol smile:
        # ATM (22500) IV = 0.22, OTM puts have higher IV (0.26), OTM calls have lower IV (0.19)
        strikes = [21500.0, 22000.0, 22500.0, 23000.0, 23500.0]
        ce_oi = {21500.0: 100.0, 22000.0: 200.0, 22500.0: 5000.0, 23000.0: 300.0, 23500.0: 400.0}
        pe_oi = {21500.0: 400.0, 22000.0: 300.0, 22500.0: 6000.0, 23000.0: 200.0, 23500.0: 100.0}
        # Total CE OI = 6000, Total PE OI = 7000 -> PCR OI = 7000/6000 = 1.1666667
        # Huge OI concentrated at 22500 -> Max Pain strike MUST be 22500.0

        rows = []
        for k in strikes:
            iv_ce = 0.22 if k == 22500.0 else (0.19 if k > 22500.0 else 0.25)
            iv_pe = 0.22 if k == 22500.0 else (0.26 if k < 22500.0 else 0.20)
            rows.append({
                "Date": pd.Timestamp(trade_dt),
                "Symbol": "NIFTY",
                "ExpiryDate": pd.Timestamp(expiry_dt),
                "StrikePrice": k,
                "OptionType": "CE",
                "Close": _bs_price_ref(spot, k, t_years, rate, iv_ce, "CE"),
                "UnderlyingPrice": spot,
                "OpenInterest": ce_oi[k],
            })
            rows.append({
                "Date": pd.Timestamp(trade_dt),
                "Symbol": "NIFTY",
                "ExpiryDate": pd.Timestamp(expiry_dt),
                "StrikePrice": k,
                "OptionType": "PE",
                "Close": _bs_price_ref(spot, k, t_years, rate, iv_pe, "PE"),
                "UnderlyingPrice": spot,
                "OpenInterest": pe_oi[k],
            })

        # Also add a Futures row (OptionType="XX") which must be ignored
        rows.append({
            "Date": pd.Timestamp(trade_dt),
            "Symbol": "NIFTY",
            "ExpiryDate": pd.Timestamp(expiry_dt),
            "StrikePrice": 0.0,
            "OptionType": "XX",
            "Close": 22580.0,
            "UnderlyingPrice": spot,
            "OpenInterest": 99999.0,
        })

        surface = compute_eod_iv_surface(pd.DataFrame(rows), risk_free_rate=rate)
        assert tuple(surface.columns) == IV_SURFACE_COLUMNS
        assert len(surface) == 1

        row = surface.iloc[0]
        assert row["underlying"] == "NIFTY"
        assert int(row["dte"]) == dte
        assert row["spot"] == pytest.approx(spot)
        assert row["atm_strike"] == pytest.approx(22500.0)
        assert abs(float(row["atm_iv"]) - 0.22) < 1e-4
        # OTM put IV (0.26) - OTM call IV (0.19) = +0.07
        assert abs(float(row["skew_25d"]) - 0.07) < 1e-4
        assert float(row["pcr_oi"]) == pytest.approx(7000.0 / 6000.0, rel=1e-6)
        assert float(row["max_pain_strike"]) == pytest.approx(22500.0)

    def test_no_arbitrage_violation_refuses_to_fabricate_iv(self) -> None:
        trade_dt = date(2025, 3, 3)
        expiry_dt = date(2025, 3, 27)
        spot = 22500.0
        # Call priced below intrinsic value (spot - K*exp(-rT)) and Put priced above discounted strike
        bad_df = pd.DataFrame([
            {
                "Date": pd.Timestamp(trade_dt),
                "Symbol": "NIFTY",
                "ExpiryDate": pd.Timestamp(expiry_dt),
                "StrikePrice": 22000.0,
                "OptionType": "CE",
                "Close": 100.0,  # intrinsic is > 500 -> arbitrage violation
                "UnderlyingPrice": spot,
                "OpenInterest": 0.0,
            },
            {
                "Date": pd.Timestamp(trade_dt),
                "Symbol": "NIFTY",
                "ExpiryDate": pd.Timestamp(expiry_dt),
                "StrikePrice": 22000.0,
                "OptionType": "PE",
                "Close": 25000.0,  # exceeds discounted strike -> arbitrage violation
                "UnderlyingPrice": spot,
                "OpenInterest": 500.0,
            },
        ])

        surface = compute_eod_iv_surface(bad_df)
        assert len(surface) == 1
        row = surface.iloc[0]
        assert pd.isna(row["atm_iv"])
        assert pd.isna(row["skew_25d"])
        # CE OI == 0 -> pcr_oi must be NaN, not inf or 0.0
        assert pd.isna(row["pcr_oi"])

    def test_write_iv_surface_atomic_upsert(self, tmp_path: Path) -> None:
        df = pd.DataFrame([
            {
                "trade_date": pd.Timestamp("2025-03-03"),
                "underlying": "NIFTY",
                "expiry_date": pd.Timestamp("2025-03-27"),
                "dte": 24,
                "spot": 22500.0,
                "atm_strike": 22500.0,
                "atm_iv": 0.22,
                "skew_25d": 0.07,
                "pcr_oi": 1.15,
                "max_pain_strike": 22500.0,
            }
        ])
        out = write_iv_surface(tmp_path, df, year=2025)
        assert out == tmp_path / "derivatives" / "iv_surface_2025.parquet"
        assert out.exists()

        # Upsert updated atm_iv for same key
        df_upd = df.assign(atm_iv=0.235)
        write_iv_surface(tmp_path, df_upd, year=2025)
        reloaded = read_table_safe(out)
        assert len(reloaded) == 1
        assert float(reloaded.iloc[0]["atm_iv"]) == pytest.approx(0.235)


    def test_write_iv_surface_empty_df_preserves_existing_file(self, tmp_path: Path) -> None:
        df = pd.DataFrame([
            {
                "trade_date": pd.Timestamp("2025-03-03"),
                "underlying": "NIFTY",
                "expiry_date": pd.Timestamp("2025-03-27"),
                "dte": 24,
                "spot": 22500.0,
                "atm_strike": 22500.0,
                "atm_iv": 0.22,
                "skew_25d": 0.07,
                "pcr_oi": 1.15,
                "max_pain_strike": 22500.0,
            }
        ])
        out = write_iv_surface(tmp_path, df, year=2025)
        assert len(read_table_safe(out)) == 1

        # Calling with an empty DataFrame MUST NOT overwrite existing populated Parquet
        write_iv_surface(tmp_path, pd.DataFrame(columns=list(IV_SURFACE_COLUMNS)), year=2025)
        reloaded = read_table_safe(out)
        assert len(reloaded) == 1
        assert reloaded.iloc[0]["underlying"] == "NIFTY"
        assert float(reloaded.iloc[0]["atm_iv"]) == pytest.approx(0.22)


# =============================================================================
# 3. LakeDoctor Optional Wave 6 Schema & Health Checks
# =============================================================================


class TestDoctorWave6Checks:
    def test_absent_wave6_files_do_not_break_22_dataset_completeness_audit(self, tmp_path: Path) -> None:
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()
        doc = LakeDoctor(cfg)

        rep = doc.audit_completeness(start_year=2025, end_year=2025)
        assert rep["summary"]["total_datasets"] == 22
        for w6_key in WAVE6_DATASET_SPECS:
            assert w6_key not in rep["datasets"]

        w6_rep = doc.audit_wave6_datasets()
        assert set(w6_rep["datasets"].keys()) == {
            "sovereign_yield_curve",
            "india_cpi",
            "amfi_ter_map",
            "scheme_holdings",
            "sec112a_fmv_2018",
            "iv_surface",
        }
        assert all(v["status"] == "absent" for v in w6_rep["datasets"].values())
        assert w6_rep["p0_issues"] == []

    def test_present_wave6_files_healthy_and_missing_required_columns_flagged(self, tmp_path: Path) -> None:
        today = today_ist()
        recent_ts = pd.Timestamp(today - timedelta(days=1))
        cfg = LakeConfig(root_dir=tmp_path)
        cfg.ensure_dirs()

        # Seed all 6 Wave 6 datasets with exact frozen Wave 6 schemas
        recent_month_str = (today - timedelta(days=1)).strftime("%Y-%m")
        write_parquet_atomic(
            pd.DataFrame({"as_of_date": [recent_ts], "tenor_years": [10.0], "yield_pct": [6.82]}),
            tmp_path / "macro" / "sovereign_yield_curve.parquet",
        )
        write_parquet_atomic(
            pd.DataFrame({
                "period_month": [recent_month_str],
                "cpi_combined": [191.5],
                "yoy_inflation_pct": [4.85],
                "provisional": [False],
                "source": ["MOSPI"],
            }),
            tmp_path / "macro" / "india_cpi.parquet",
        )
        write_parquet_atomic(
            pd.DataFrame({
                "as_of_date": [recent_ts],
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
            }),
            tmp_path / "mutual_funds" / "amfi_ter_map.parquet",
        )
        write_parquet_atomic(
            pd.DataFrame({
                "disclosure_month": [recent_month_str],
                "scheme_code": ["119551"],
                "amc": ["PPFAS"],
                "isin": ["INE002A01018"],
                "instrument_name": ["Reliance Industries Ltd"],
                "asset_class": ["Equity"],
                "sector": ["Energy"],
                "weight_pct": [8.5],
                "market_value_lakhs": [45000.0],
            }),
            tmp_path / "mutual_funds" / f"scheme_holdings_{today.year}.parquet",
        )
        fmv_df = build_sec112a_fmv_2018(
            pd.DataFrame([{"ISIN": "INE002A01018", "SYMBOL": "RELIANCE", "HIGH": 965.0, "CLOSE": 961.0}])
        )
        write_sec112a_fmv_2018(tmp_path, fmv_df)
        write_iv_surface(
            tmp_path,
            pd.DataFrame([{
                "trade_date": recent_ts,
                "underlying": "NIFTY",
                "expiry_date": recent_ts + pd.Timedelta(days=14),
                "dte": 14,
                "spot": 22500.0,
                "atm_strike": 22500.0,
                "atm_iv": 0.18,
                "skew_25d": 0.04,
                "pcr_oi": 1.05,
                "max_pain_strike": 22500.0,
            }]),
            year=today.year,
        )

        doc = LakeDoctor(cfg)
        w6_ok = doc.audit_wave6_datasets()
        assert w6_ok["p0_issues"] == []
        for k, entry in w6_ok["datasets"].items():
            assert entry["status"] == "healthy", f"{k} degraded: {entry['issues']}"
            assert entry["latest_date"] is not None, f"{k} missing latest_date"

        # Also verify audit_completeness includes present Wave 6 datasets as healthy
        comp = doc.audit_completeness(start_year=today.year, end_year=today.year)
        for k in WAVE6_DATASET_SPECS:
            assert k in comp["datasets"]
            assert comp["datasets"][k]["status"] == "healthy", f"{k} issues: {comp['datasets'][k]['issues']}"

        # Break schema of sec112a_fmv_2018 (drop required `fmv_inr` column) -> must flag degraded + P0 issue
        write_parquet_atomic(
            pd.DataFrame({"isin": ["INE002A01018"], "trade_date": [pd.Timestamp("2018-01-31")]}),
            tmp_path / "reference" / "sec112a_fmv_2018.parquet",
        )
        w6_bad = doc.audit_wave6_datasets()
        assert w6_bad["datasets"]["sec112a_fmv_2018"]["status"] == "degraded"
        assert any("Missing required columns" in msg for msg in w6_bad["datasets"]["sec112a_fmv_2018"]["issues"])
        assert any("sec112a_fmv_2018" in msg for msg in w6_bad["p0_issues"])
