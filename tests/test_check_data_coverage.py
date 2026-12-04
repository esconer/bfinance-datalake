"""Offline unit tests for scripts/check_data_coverage.py (no live data needed)."""
from __future__ import annotations

import importlib.util
import json
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "check_data_coverage.py"


@pytest.fixture(scope="module")
def cov():
    spec = importlib.util.spec_from_file_location("check_data_coverage", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # dataclasses resolves forward annotations via sys.modules[cls.__module__]
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _write(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


def test_scan_dataset_counts_nulls_and_date_range(cov, tmp_path: Path):
    _write(pd.DataFrame({
        "Date": ["2026-11-19", "2026-11-20"],
        "Symbol": ["RELIANCE", "TCS"],
        "Close": [100.0, None],
        "Volume": [1000.0, 2000.0],
    }), tmp_path / "equities/nse_cm_2026.parquet")

    entities = [{"label": "RELIANCE", "symbol": "RELIANCE", "kind": "stock"}]
    spec = next(s for s in cov.DATASETS if s.name == "equity_nse")
    res = cov.scan_dataset(spec, tmp_path, entities)

    assert res["rows"] == 2
    assert res["min_date"] == "2026-11-19"
    assert res["max_date"] == "2026-11-20"
    assert res["null_pct"]["Close"] == 50.0
    assert res["entities"]["RELIANCE"]["rows"] == 1


def test_missing_dataset_is_fail(cov, tmp_path: Path):
    spec = next(s for s in cov.DATASETS if s.name == "short_selling")
    res = cov.scan_dataset(spec, tmp_path, [])
    assert res["status"] == cov.STATUS_FAIL
    assert "no Parquet files" in res["reason"]


def test_judge_global_flags_stale_and_null(cov, tmp_path: Path):
    spec = next(s for s in cov.DATASETS if s.name == "equity_nse")
    res = {
        "name": "equity_nse", "rows": 10, "max_date": "2026-01-01",
        "null_pct": {"Close": 40.0}, "entities": {},
    }
    cov.judge_global([res], {"equity_nse": spec}, datetime(2026, 11, 20),
                     null_threshold=30.0, allow_missing=set())
    assert res["status"] == cov.STATUS_WARN
    assert "stale by" in res["reason"]
    assert "40.0% null" in res["reason"]


def test_etf_structural_na_vs_stock_gap(cov):
    specs = {s.name: s for s in cov.DATASETS}
    fundamentals = specs["fundamentals"]
    global_results = [{"name": "fundamentals", "entities": {
        "NIFTYBEES": {"rows": 0}, "RELIANCE": {"rows": 0}}}]
    entities = [
        {"label": "NIFTYBEES", "kind": "etf"},
        {"label": "RELIANCE", "kind": "stock"},
    ]
    rows = cov.judge_entities(global_results, specs, entities)
    by_key = {(r["entity"], r["dataset"]): r for r in rows}
    assert by_key[("NIFTYBEES", "fundamentals")]["status"] == cov.STATUS_NA
    assert by_key[("RELIANCE", "fundamentals")]["status"] == cov.STATUS_GAP


def test_manifest_missing_file_and_watermark_blind_spot(cov, tmp_path: Path):
    _write(pd.DataFrame({"Date": ["2026-11-20"]}),
           tmp_path / "equities/nse_cm_2026.parquet")
    manifest = {
        "generated_at": "2026-11-23T00:42:11+05:30",
        "files": {
            "equities__nse_cm_2026.parquet": {"size_bytes": 1},
            "deals__short_selling.parquet": {"size_bytes": 1},
        },
        "latest_dates": {"equities__nse_cm_2026.parquet": "2026-11-20"},
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (tmp_path / "state.db").write_bytes(b"")
    res = cov.check_manifest(tmp_path)
    assert res["status"] == cov.STATUS_FAIL
    assert res["missing"] == ["deals__short_selling.parquet"]
    assert res["without_watermark"] == []


def test_manifest_watermark_blind_spot_is_warn(cov, tmp_path: Path):
    _write(pd.DataFrame({"Date": ["2026-11-20"]}),
           tmp_path / "equities/nse_cm_2026.parquet")
    manifest = {
        "files": {"equities__nse_cm_2026.parquet": {"size_bytes": 1}},
        "latest_dates": {},
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (tmp_path / "state.db").write_bytes(b"")
    res = cov.check_manifest(tmp_path)
    assert res["status"] == cov.STATUS_WARN
    assert res["without_watermark"] == ["equities__nse_cm_2026.parquet"]


def test_calendar_weekend_detection(cov, tmp_path: Path):
    # 2026-11-21 is a Saturday.
    _write(pd.DataFrame({
        "Date": ["2026-11-19", "2026-11-20", "2026-11-21"],
        "IndexName": ["NIFTY 50", "NIFTY 50", "NIFTY 50"],
    }), tmp_path / "indices/nifty_30y_ohlc_tri_pe.parquet")
    res = cov.check_calendar(tmp_path)
    assert res["status"] == cov.STATUS_WARN
    assert res["weekend_sessions"] == 1
    assert res["nifty50_weekend_sessions"] == 1
    assert res["examples"] == ["2026-11-21"]
