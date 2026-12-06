from __future__ import annotations

from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from datalake.scrapers.funds_flows import (
    parse_amfi_ter_csv,
    write_amfi_ter_map,
)
from datalake.scrapers.macro import (
    parse_fbil_yield_curve_csv,
    parse_mospi_cpi_csv,
    write_india_cpi,
    write_sovereign_yield_curve,
)
from datalake.scrapers.mf_holdings import (
    parse_amc_holdings_frame,
    write_scheme_holdings,
)
from datalake.storage import read_table_safe


@pytest.fixture(autouse=True)
def _block_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Guarantee zero live network calls in all tests."""
    import socket

    def _forbid(*args, **kwargs):
        raise RuntimeError("Network access is forbidden in offline unit tests")

    monkeypatch.setattr(socket, "create_connection", _forbid)


# ---------------------------------------------------------------------------
# 1. Official FBIL/RBI Sovereign Yield Curve
# ---------------------------------------------------------------------------


def test_parse_fbil_yield_curve_long_and_rejects_bad_tenors() -> None:
    csv_text = (
        "Date,Tenor,Yield (%)\n"
        "2026-03-31,91D,6.52\n"
        "2026-03-31,182D,6.61\n"
        "2026-03-31,364D,6.68\n"
        "2026-03-31,1Y,6.70\n"
        "2026-03-31,5Y,6.85\n"
        "2026-03-31,10Y,7.02\n"
        "2026-03-31,30Y,7.28\n"
        "2026-03-31,-1Y,6.50\n"
        "2026-03-31,0Y,6.40\n"
        "2026-03-31,NaN,6.45\n"
        "2026-03-31,inf,6.55\n"
        "2026-03-31,-inf,6.55\n"
        "2026-03-31,15Y,NaN\n"
    )
    df = parse_fbil_yield_curve_csv(csv_text)

    assert list(df.columns) == [
        "date",
        "tenor",
        "tenor_years",
        "yield_pct",
        "source",
        "as_of_utc",
    ]
    assert len(df) == 7
    assert df["tenor_years"].dtype == np.float64
    assert df["yield_pct"].dtype == np.float64
    assert (df["tenor_years"] > 0).all()
    assert np.isfinite(df["tenor_years"]).all()
    assert np.isfinite(df["yield_pct"]).all()
    assert list(df["tenor"]) == ["91D", "182D", "364D", "1Y", "5Y", "10Y", "30Y"]
    assert df.loc[df["tenor"] == "91D", "tenor_years"].iloc[0] == pytest.approx(91.0 / 365.0)
    assert df.loc[df["tenor"] == "10Y", "yield_pct"].iloc[0] == pytest.approx(7.02)
    assert (df["source"] == "FBIL_GSEC").all()
    assert df["as_of_utc"].notna().all()


def test_parse_fbil_yield_curve_wide_format() -> None:
    csv_text = (
        "Valuation Date,91D,1Y,2Y,3Y,5Y,10Y,15Y,30Y,-5Y\n"
        "31-Mar-2026,6.51,6.71,6.76,6.80,6.86,7.01,7.14,7.25,9.99\n"
    )
    df = parse_fbil_yield_curve_csv(csv_text, source="RBI_DBIE_GSEC")
    assert list(df.columns) == [
        "date",
        "tenor",
        "tenor_years",
        "yield_pct",
        "source",
        "as_of_utc",
    ]
    assert len(df) == 8
    assert "-5Y" not in set(df["tenor"])
    assert (df["source"] == "RBI_DBIE_GSEC").all()
    assert df.loc[df["tenor"] == "15Y", "tenor_years"].iloc[0] == pytest.approx(15.0)


def test_write_sovereign_yield_curve_idempotent_upsert(tmp_path: Path) -> None:
    df1 = parse_fbil_yield_curve_csv(
        "Date,Tenor,Yield (%)\n2026-03-31,1Y,6.70\n2026-03-31,10Y,7.02\n"
    )
    out_path = write_sovereign_yield_curve(tmp_path, df1)
    assert out_path == tmp_path / "macro" / "sovereign_yield_curve.parquet"
    assert out_path.exists()

    # Upsert same key with revised 10Y yield + new 5Y tenor
    df2 = parse_fbil_yield_curve_csv(
        "Date,Tenor,Yield (%)\n2026-03-31,10Y,7.05\n2026-03-31,5Y,6.88\n"
    )
    write_sovereign_yield_curve(tmp_path, df2)
    stored = read_table_safe(out_path)
    assert len(stored) == 3
    assert set(stored["tenor"]) == {"1Y", "5Y", "10Y"}
    assert stored.loc[stored["tenor"] == "10Y", "yield_pct"].iloc[0] == pytest.approx(7.05)


# ---------------------------------------------------------------------------
# 2. Official MoSPI All-India Combined CPI
# ---------------------------------------------------------------------------


def test_parse_mospi_cpi_computes_yoy_without_forward_fill() -> None:
    # Deliberately omit 2025-02 so 2026-02 has no exact t-12m lag;
    # ensure 2025-02 is NOT fabricated and 2026-02 YoY is NaN (not shifted from 2025-01).
    csv_text = (
        "Period,CPI Combined,Provisional\n"
        "2025-01,190.0,Final\n"
        "2025-03,192.0,Final\n"
        "2026-01,199.5,Final\n"
        "2026-02,200.0,Provisional\n"
        "2026-03,201.6,P\n"
    )
    df = parse_mospi_cpi_csv(csv_text)

    assert list(df.columns) == [
        "period_month",
        "cpi_combined",
        "yoy_inflation_pct",
        "provisional",
        "source",
    ]
    assert len(df) == 5  # Missing 2025-02 is NOT forward-filled
    assert df["cpi_combined"].dtype == np.float64
    assert df["yoy_inflation_pct"].dtype == np.float64
    assert df["provisional"].dtype == bool
    assert (df["source"] == "MOSPI_CPI").all()

    # All period_month values normalized to first of month
    assert (pd.to_datetime(df["period_month"]).dt.day == 1).all()

    by_month = df.set_index(pd.to_datetime(df["period_month"]).dt.strftime("%Y-%m"))
    assert "2025-02" not in by_month.index
    assert by_month.loc["2026-01", "yoy_inflation_pct"] == pytest.approx(((199.5 / 190.0) - 1.0) * 100.0)
    assert pd.isna(by_month.loc["2026-02", "yoy_inflation_pct"])
    assert by_month.loc["2026-03", "yoy_inflation_pct"] == pytest.approx(((201.6 / 192.0) - 1.0) * 100.0)
    assert bool(by_month.loc["2026-01", "provisional"]) is False
    assert bool(by_month.loc["2026-02", "provisional"]) is True
    assert bool(by_month.loc["2026-03", "provisional"]) is True


def test_parse_mospi_cpi_year_month_columns_and_upsert(tmp_path: Path) -> None:
    csv_text = (
        "Year,Month,Combined,YoY Inflation,Status\n"
        "2026,January,199.5,5.00,Final\n"
        "2026,February,200.4 (P),5.12,Provisional\n"
    )
    df1 = parse_mospi_cpi_csv(csv_text)
    assert len(df1) == 2
    assert bool(df1.iloc[1]["provisional"]) is True
    assert df1.iloc[0]["yoy_inflation_pct"] == pytest.approx(5.00)

    out_path = write_india_cpi(tmp_path, df1)
    assert out_path == tmp_path / "macro" / "india_cpi.parquet"

    # Revise February from Provisional to Final and upsert
    df2 = parse_mospi_cpi_csv("Year,Month,Combined,YoY Inflation,Status\n2026,February,200.8,5.30,Final\n")
    write_india_cpi(tmp_path, df2)
    stored = read_table_safe(out_path)
    assert len(stored) == 2
    feb = stored[pd.to_datetime(stored["period_month"]).dt.month == 2].iloc[0]
    assert feb["cpi_combined"] == pytest.approx(200.8)
    assert bool(feb["provisional"]) is False


# ---------------------------------------------------------------------------
# 3. Official AMFI TER & Direct<->Regular Scheme Map
# ---------------------------------------------------------------------------


def test_parse_amfi_ter_csv_pairs_direct_regular_and_computes_spread() -> None:
    csv_text = (
        "Scheme Code,Scheme Name,AMC,Category,ISIN Growth,Total TER (%)\n"
        "122639,Parag Parikh Flexi Cap Fund - Direct Plan - Growth,PPFAS Mutual Fund,Flexi Cap,INF879O01027,0.62\n"
        "122640,Parag Parikh Flexi Cap Fund - Regular Plan - Growth,PPFAS Mutual Fund,Flexi Cap,INF879O01019,1.32\n"
        "122641,Parag Parikh Flexi Cap Fund - Direct Plan - IDCW,PPFAS Mutual Fund,Flexi Cap,INF879O01035,0.62\n"
        "122642,Parag Parikh Flexi Cap Fund - Regular Plan - IDCW,PPFAS Mutual Fund,Flexi Cap,INF879O01043,1.33\n"
        "199999,Lonely Quant Fund - Direct Plan - Growth,Quant Mutual Fund,Thematic,INF966L01999,0.55\n"
    )
    df = parse_amfi_ter_csv(csv_text, as_of_date=date(2026, 3, 31))

    assert list(df.columns) == [
        "as_of_date",
        "scheme_code",
        "scheme_name",
        "amc",
        "category",
        "plan_type",
        "option_type",
        "isin_growth",
        "regular_ter_pct",
        "direct_ter_pct",
        "paired_scheme_code",
        "ter_spread_pct",
    ]
    assert len(df) == 5

    by_code = df.set_index("scheme_code")

    # Direct Growth paired with Regular Growth
    assert by_code.loc["122639", "plan_type"] == "DIRECT"
    assert by_code.loc["122639", "option_type"] == "GROWTH"
    assert by_code.loc["122639", "paired_scheme_code"] == "122640"
    assert by_code.loc["122639", "direct_ter_pct"] == pytest.approx(0.62)
    assert by_code.loc["122639", "regular_ter_pct"] == pytest.approx(1.32)
    assert by_code.loc["122639", "ter_spread_pct"] == pytest.approx(0.70)

    # Regular Growth paired back to Direct Growth
    assert by_code.loc["122640", "plan_type"] == "REGULAR"
    assert by_code.loc["122640", "option_type"] == "GROWTH"
    assert by_code.loc["122640", "paired_scheme_code"] == "122639"
    assert by_code.loc["122640", "ter_spread_pct"] == pytest.approx(0.70)

    # IDCW pair stays distinct from Growth pair
    assert by_code.loc["122641", "option_type"] == "IDCW"
    assert by_code.loc["122641", "paired_scheme_code"] == "122642"
    assert by_code.loc["122641", "ter_spread_pct"] == pytest.approx(0.71)

    # Unpaired scheme has NaN spread & None paired_scheme_code
    assert pd.isna(by_code.loc["199999", "paired_scheme_code"])
    assert pd.isna(by_code.loc["199999", "regular_ter_pct"])
    assert by_code.loc["199999", "direct_ter_pct"] == pytest.approx(0.55)
    assert pd.isna(by_code.loc["199999", "ter_spread_pct"])


def test_write_amfi_ter_map_idempotent_upsert(tmp_path: Path) -> None:
    df1 = parse_amfi_ter_csv(
        "Scheme Code,Scheme Name,AMC,Category,ISIN Growth,Total TER (%)\n"
        "122639,Parag Parikh Flexi Cap Fund - Direct Plan - Growth,PPFAS Mutual Fund,Flexi Cap,INF879O01027,0.62\n"
        "122640,Parag Parikh Flexi Cap Fund - Regular Plan - Growth,PPFAS Mutual Fund,Flexi Cap,INF879O01019,1.32\n",
        as_of_date="2026-03-31",
    )
    out_path = write_amfi_ter_map(tmp_path, df1)
    assert out_path == tmp_path / "mutual_funds" / "amfi_ter_map.parquet"
    assert out_path.exists()

    # Upsert updated TER for same as_of_date + scheme_code
    df2 = parse_amfi_ter_csv(
        "Scheme Code,Scheme Name,AMC,Category,ISIN Growth,Total TER (%)\n"
        "122639,Parag Parikh Flexi Cap Fund - Direct Plan - Growth,PPFAS Mutual Fund,Flexi Cap,INF879O01027,0.58\n"
        "122640,Parag Parikh Flexi Cap Fund - Regular Plan - Growth,PPFAS Mutual Fund,Flexi Cap,INF879O01019,1.30\n",
        as_of_date="2026-03-31",
    )
    write_amfi_ter_map(tmp_path, df2)
    stored = read_table_safe(out_path)
    assert len(stored) == 2
    row_dir = stored[stored["scheme_code"] == "122639"].iloc[0]
    assert row_dir["direct_ter_pct"] == pytest.approx(0.58)
    assert row_dir["ter_spread_pct"] == pytest.approx(0.72)


# ---------------------------------------------------------------------------
# 4. Official AMFI / AMC Monthly Scheme Portfolio Holdings
# ---------------------------------------------------------------------------


def test_parse_amc_holdings_frame_normal_weights_no_warning() -> None:
    raw = pd.DataFrame([
        {
            "ISIN": "INE040A01034",
            "Name of the Instrument": "HDFC Bank Ltd.",
            "Asset Class": "Equity",
            "Industry / Rating": "Banks",
            "% to Net Assets": "8.50%",
            "Market/Fair Value (Rs. in Lacs)": "450,000.50",
        },
        {
            "ISIN": "IN0020230085",
            "Name of the Instrument": "7.18% GOI 2033",
            "Asset Class": "Debt",
            "Industry / Rating": "Sovereign",
            "% to Net Assets": 80.0,
            "Market/Fair Value (Rs. in Lacs)": 4235000.0,
        },
        {
            "ISIN": "INE041025011",
            "Name of the Instrument": "Embassy Office Parks REIT",
            "Asset Class": "REIT",
            "Industry / Rating": "Realty",
            "% to Net Assets": 4.5,
            "Market/Fair Value (Rs. in Lacs)": 238000.0,
        },
        {
            "ISIN": "-",
            "Name of the Instrument": "TREPS / Reverse Repo",
            "Asset Class": "Cash",
            "Industry / Rating": "Cash & Equivalents",
            "% to Net Assets": 7.0,
            "Market/Fair Value (Rs. in Lacs)": 370000.0,
        },
    ])

    norm, warnings = parse_amc_holdings_frame(
        raw,
        disclosure_month=date(2026, 3, 31),
        scheme_code="122639",
        amc="PPFAS Mutual Fund",
    )

    assert list(norm.columns) == [
        "disclosure_month",
        "scheme_code",
        "amc",
        "isin",
        "instrument_name",
        "asset_class",
        "sector",
        "weight_pct",
        "market_value_lakhs",
    ]
    assert len(norm) == 4
    assert warnings == []
    assert set(norm["asset_class"]) == {"EQUITY", "DEBT", "REIT_INVIT", "CASH"}
    assert norm["weight_pct"].sum() == pytest.approx(100.0)
    assert norm["isin"].notna().all()
    assert (norm["isin"].str.len() > 0).all()


def test_parse_amc_holdings_frame_weight_anomalies_warn_without_dropping_rows() -> None:
    low_df = pd.DataFrame([
        {
            "ISIN": "INE040A01034",
            "Instrument Name": "HDFC Bank Ltd.",
            "Sector": "Banks",
            "Weight (%)": 40.0,
            "Market Value (Lakhs)": 1000.0,
        },
        {
            "ISIN": "INE002A01018",
            "Instrument Name": "Reliance Industries Ltd.",
            "Sector": "Energy",
            "Weight (%)": 45.0,
            "Market Value (Lakhs)": 1125.0,
        },
    ])
    norm_low, warn_low = parse_amc_holdings_frame(
        low_df, disclosure_month="2026-03", scheme_code="100122", amc="HDFC Mutual Fund"
    )
    assert len(norm_low) == 2  # Never silently drops rows
    assert len(warn_low) == 1
    assert "85.00" in warn_low[0] or "95.0" in warn_low[0]

    high_df = pd.DataFrame([
        {
            "ISIN": "INE040A01034",
            "Instrument Name": "HDFC Bank Ltd.",
            "Sector": "Banks",
            "Weight (%)": 60.0,
            "Market Value (Lakhs)": 1500.0,
        },
        {
            "ISIN": "INE002A01018",
            "Instrument Name": "Reliance Industries Ltd.",
            "Sector": "Energy",
            "Weight (%)": 45.0,
            "Market Value (Lakhs)": 1125.0,
        },
    ])
    norm_high, warn_high = parse_amc_holdings_frame(
        high_df, disclosure_month="2026-03-31", scheme_code="100122", amc="HDFC Mutual Fund"
    )
    assert len(norm_high) == 2
    assert len(warn_high) == 1
    assert "105.00" in warn_high[0] or "102.0" in warn_high[0]


def test_write_scheme_holdings_partition_path_and_idempotent_upsert(tmp_path: Path) -> None:
    raw1 = pd.DataFrame([
        {
            "ISIN": "INE040A01034",
            "Instrument Name": "HDFC Bank Ltd.",
            "Asset Class": "EQUITY",
            "Sector": "Banks",
            "Weight (%)": 50.0,
            "Market Value (Lakhs)": 5000.0,
        },
        {
            "ISIN": "INE002A01018",
            "Instrument Name": "Reliance Industries Ltd.",
            "Asset Class": "EQUITY",
            "Sector": "Energy",
            "Weight (%)": 50.0,
            "Market Value (Lakhs)": 5000.0,
        },
    ])
    df1, w1 = parse_amc_holdings_frame(
        raw1, disclosure_month="2026-03", scheme_code="122639", amc="PPFAS Mutual Fund"
    )
    assert w1 == []

    out_path = write_scheme_holdings(tmp_path, df1, disclosure_month="2026-03")
    assert out_path == tmp_path / "mutual_funds" / "scheme_holdings_202603.parquet"
    assert out_path.exists()

    # Upsert updated weight for HDFC Bank + add TCS
    raw2 = pd.DataFrame([
        {
            "ISIN": "INE040A01034",
            "Instrument Name": "HDFC Bank Ltd.",
            "Asset Class": "EQUITY",
            "Sector": "Banks",
            "Weight (%)": 40.0,
            "Market Value (Lakhs)": 4000.0,
        },
        {
            "ISIN": "INE467B01029",
            "Instrument Name": "Tata Consultancy Services Ltd.",
            "Asset Class": "EQUITY",
            "Sector": "IT",
            "Weight (%)": 10.0,
            "Market Value (Lakhs)": 1000.0,
        },
    ])
    df2, _ = parse_amc_holdings_frame(
        raw2, disclosure_month=date(2026, 3, 31), scheme_code="122639", amc="PPFAS Mutual Fund"
    )
    write_scheme_holdings(tmp_path, df2, disclosure_month=date(2026, 3, 31))

    stored = read_table_safe(out_path)
    assert len(stored) == 3
    hdfc = stored[stored["isin"] == "INE040A01034"].iloc[0]
    assert hdfc["weight_pct"] == pytest.approx(40.0)
