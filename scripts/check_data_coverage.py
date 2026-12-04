#!/usr/bin/env python3
"""Judge whether any kind of data is missing in a bfinance-datalake snapshot.

Read-only audit. It answers three questions:

1. GLOBAL   - Is every expected dataset present, non-empty, and fresh enough?
2. ENTITY   - For the requested stocks/ETFs, which data types have zero rows?
3. INTEGRITY- Does manifest.json account for the files on disk, and are the
              trading-day/index calendars free of weekend sessions?

Exit codes: 0 = no FAIL, 1 = FAIL found (or WARN with --fail-on-warn), 2 = crash.

Usage:
    PYTHONPATH=src .venv/bin/python scripts/check_data_coverage.py
    PYTHONPATH=src .venv/bin/python scripts/check_data_coverage.py \
        --data-dir ./data --symbols RELIANCE,TCS --etfs NIFTYBEES \
        --out /tmp/coverage.md --json /tmp/coverage.json
"""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

STATUS_OK = "OK"
STATUS_WARN = "WARN"
STATUS_FAIL = "FAIL"
STATUS_NA = "STRUCTURAL_NA"
STATUS_GAP = "GAP"


@dataclass(frozen=True)
class DatasetSpec:
    """Definition of one logical dataset (one or more Parquet files)."""

    name: str
    category: str
    pattern: str
    date_col: str | None = None
    # (parquet column, identifier field on an entity record)
    entity_cols: tuple[tuple[str, str], ...] = ()
    key_cols: tuple[str, ...] = ()
    max_lag_days: int | None = None  # None -> freshness not checked
    required: bool = True
    etf_na: bool = False  # structurally absent for ETFs (not a defect)
    entity_optional: bool = False  # zero rows per entity is informational
    note: str = ""


DATASETS: tuple[DatasetSpec, ...] = (
    # ---- prices -----------------------------------------------------------
    DatasetSpec("equity_nse", "price", "equities/nse_cm_*.parquet", "Date",
                (("Symbol", "symbol"),), ("Close", "Volume"), 7,
                note="Primary NSE cash-market archive"),
    DatasetSpec("equity_bse", "price", "equities/bse_cm_*.parquet", "Date",
                (("InstrumentId", "bse_code"), ("Symbol", "symbol")),
                ("Close", "Volume"), 7),
    # ---- derivatives ------------------------------------------------------
    DatasetSpec("fo_nse", "derivatives", "derivatives/nse_fo_*.parquet", "Date",
                (("Symbol", "symbol"),), ("Close",), 7, etf_na=True),
    DatasetSpec("fo_bse", "derivatives", "derivatives/bse_fo_*.parquet", "Date",
                (("Symbol", "symbol"),), ("Close",), 7, etf_na=True),
    DatasetSpec("fo_ban_list", "derivatives", "derivatives/fo_ban_list.parquet", "Date",
                (("Symbol", "symbol"),), (), 7, entity_optional=True),
    # ---- indices ----------------------------------------------------------
    DatasetSpec("index_30y", "indices", "indices/nifty_30y_ohlc_tri_pe.parquet", "Date",
                (), ("Close",), 7),
    DatasetSpec("index_daily", "indices", "indices/ind_close_all_*.parquet", "Date",
                (), ("Close",), 7),
    DatasetSpec("index_snapshot", "indices", "indices/all_indices_snapshot.parquet", "Date",
                (), ("LastPrice",), 7),
    DatasetSpec("index_constituents", "indices", "indices/index_constituents_live.parquet",
                None, (("Symbol", "symbol"),), (), None, etf_na=True),
    # ---- fundamentals / ownership ----------------------------------------
    DatasetSpec("fundamentals", "fundamentals", "fundamentals/xbrl_financials.parquet",
                "PeriodEnd", (("Symbol", "symbol"),), ("Sales_Cr",), 120, etf_na=True),
    DatasetSpec("shareholding_nse", "ownership",
                "shareholding/nse_shareholding_summary.parquet", "QuarterEnd",
                (("Symbol", "symbol"),), ("PromoterPct",), 120, etf_na=True),
    DatasetSpec("shareholding_bse", "ownership",
                "shareholding/bse_shareholding_history.parquet", "QuarterEnd",
                (("ScripCode", "bse_code"), ("Symbol", "symbol")),
                ("PromoterPct",), 120, etf_na=True),
    DatasetSpec("named_holders", "ownership", "shareholding/named_shareholders.parquet",
                "QuarterEnd", (("Symbol", "symbol"),), ("Shares",), 120, etf_na=True),
    # ---- actions / deals / documents --------------------------------------
    DatasetSpec("actions_nse", "actions", "actions/nse_corporate_actions.parquet",
                "exDate", (("symbol", "symbol"),), (), 30, etf_na=True),
    DatasetSpec("actions_bse", "actions", "actions/bse_corporate_actions.parquet",
                "ExDate", (("scrip_code", "bse_code"),), (), 30, etf_na=True),
    DatasetSpec("board_meetings", "actions", "actions/upcoming_board_meetings.parquet",
                "MeetingDate", (("Symbol", "symbol"),), (), 30,
                entity_optional=True),
    DatasetSpec("deals_bulk", "deals", "deals/bulk_block_deals.parquet", "Date",
                (("Symbol", "symbol"),), (), 30),
    DatasetSpec("insider_trades", "deals", "deals/insider_trading_pit.parquet", "date",
                (("symbol", "symbol"),), (), 30, etf_na=True),
    DatasetSpec("short_selling", "deals", "deals/short_selling.parquet", "Date",
                (("Symbol", "symbol"),), (), 30, etf_na=True,
                note="Known absent in released snapshot; use --allow-missing to suppress"),
    DatasetSpec("annual_reports", "documents", "documents/annual_reports.parquet",
                None, (("Symbol", "symbol"),), (), 400, etf_na=True),
    DatasetSpec("concalls", "documents", "documents/concalls_and_filings.parquet",
                "FilingTimestamp", (("ScripCode", "bse_code"),), (), 30, etf_na=True),
    # ---- funds / flows ----------------------------------------------------
    DatasetSpec("mutual_funds", "mutual_funds", "mutual_funds/amfi_nav_*.parquet",
                "Date", (), ("NAV",), 7),
    DatasetSpec("fii_dii_flows", "flows", "flows/cash_fii_dii_flows.parquet", "Date",
                (), ("netValue",), 7),
    DatasetSpec("participant_oi", "flows", "flows/fao_participant_oi_*.parquet",
                "Date", (), (), 7),
    # ---- universe / snapshots ---------------------------------------------
    DatasetSpec("universe_etf", "universe", "universe/nse_etf_master.parquet",
                None, (("Symbol", "symbol"),), ("ISINNumber",), None,
                entity_optional=True),
    DatasetSpec("universe_nse", "universe", "universe/nse_equity_master.parquet",
                None, (("SYMBOL", "symbol"),), ("ISIN NUMBER",), None,
                entity_optional=True),
    DatasetSpec("universe_bse", "universe", "universe/bse_scrip_master.parquet",
                None, (("SCRIP_CD", "bse_code"),), ("ISIN_NUMBER",), None,
                entity_optional=True),
    DatasetSpec("security_master", "universe", "universe/security_master_unified.parquet",
                None, (("symbol", "symbol"), ("bse_code", "bse_code"), ("isin", "isin")),
                ("isin",), None),
    DatasetSpec("screener", "snapshots", "snapshots/market_screener_latest.parquet",
                "Date", (("Symbol", "symbol"),), ("Close",), 7),
    DatasetSpec("option_chain_snapshot", "snapshots",
                "snapshots/fo_option_chain_latest.parquet", "Date",
                (("Symbol", "symbol"),), (), 7, etf_na=True),
)

STRUCTURAL_NA_NOTE = (
    "No rows in source Parquet for this ETF; structurally inapplicable "
    "(ETF is not an issuer / has no F&O or index membership in this lake)."
)


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def _parse_dates(values: Iterable[Any]) -> tuple[datetime | None, datetime | None]:
    """Parse a small list of unique date-ish values into (min, max) datetimes."""
    vals = [v for v in values if v is not None and str(v).strip() != ""]
    if not vals:
        return None, None
    # pandas handles mixed NSE/BSE/ISO formats.
    parsed = pd.to_datetime(pd.Series(vals), format="mixed", errors="coerce").dropna()
    if parsed.empty:
        return None, None
    return parsed.min().to_pydatetime(), parsed.max().to_pydatetime()


def _norm(value: Any) -> str:
    return str(value).strip().upper() if value is not None else ""


def load_entities(root: Path, symbols: list[str], etfs: list[str]) -> list[dict[str, Any]]:
    """Attach BSE code / ISIN and ETF-membership info to requested symbols."""
    master_path = root / "universe/security_master_unified.parquet"
    lookup: dict[str, dict[str, str]] = {}
    if master_path.exists():
        t = pq.read_table(master_path, columns=["symbol", "bse_code", "isin"])
        for row in t.to_pylist():
            ident = {k: _norm(row.get(k)) for k in ("symbol", "bse_code", "isin")}
            for key in ("symbol", "bse_code", "isin"):
                if ident[key]:
                    lookup.setdefault(ident[key], dict(ident))

    etf_master = root / "universe/nse_etf_master.parquet"
    etf_symbols: set[str] = set()
    if etf_master.exists():
        etf_symbols = {_norm(v) for v in
                       pq.read_table(etf_master, columns=["Symbol"])["Symbol"].to_pylist()}

    entities: list[dict[str, Any]] = []
    for kind, labels in (("stock", symbols), ("etf", etfs)):
        for label in labels:
            key = _norm(label)
            info = lookup.get(key, {})
            entities.append({
                "label": label,
                "symbol": info.get("symbol") or (key if kind == "stock" else key),
                "bse_code": info.get("bse_code", ""),
                "isin": info.get("isin", ""),
                "scheme_code": "",
                "kind": kind,
                "in_etf_master": key in etf_symbols,
            })
    return entities


def scan_dataset(spec: DatasetSpec, root: Path,
                 entities: list[dict[str, Any]]) -> dict[str, Any]:
    """One Parquet pass per dataset: global stats + per-entity row counts."""
    files = sorted(root.glob(spec.pattern))
    result: dict[str, Any] = {
        "name": spec.name,
        "category": spec.category,
        "files": [p.relative_to(root).as_posix() for p in files],
        "rows": 0,
        "min_date": None,
        "max_date": None,
        "null_pct": {},
        "entities": {},
        "note": spec.note,
    }
    if not files:
        result["status"] = STATUS_FAIL
        result["reason"] = "no Parquet files matched pattern"
        for ent in entities:
            result["entities"][ent["label"]] = {"rows": 0, "status": STATUS_FAIL}
        return result

    wanted_cols: set[str] = set(spec.key_cols)
    if spec.date_col:
        wanted_cols.add(spec.date_col)
    for col, _field in spec.entity_cols:
        wanted_cols.add(col)

    all_dates: set[Any] = set()
    null_counts: dict[str, int] = {c: 0 for c in spec.key_cols}
    entity_counts: dict[str, dict[str, int]] = {e["label"]: {} for e in entities}
    rows = 0

    for path in files:
        try:
            pf = pq.ParquetFile(path)
            available = set(pf.schema_arrow.names)
            cols = [c for c in wanted_cols if c in available]
            table = pq.read_table(path, columns=cols)
        except Exception as exc:  # unreadable partition is a hard failure
            result["status"] = STATUS_FAIL
            result["reason"] = f"unreadable {path.name}: {type(exc).__name__}: {exc}"
            for ent in entities:
                result["entities"][ent["label"]] = {"rows": 0, "status": STATUS_FAIL}
            return result

        rows += table.num_rows
        for col in spec.key_cols:
            if col in table.column_names:
                null_counts[col] += table.column(col).null_count

        if spec.date_col and spec.date_col in table.column_names:
            uniq = pc.unique(table[spec.date_col]).to_pylist()
            all_dates.update(u for u in uniq if u is not None)

        if spec.entity_cols:
            for col, field_name in spec.entity_cols:
                if col not in table.column_names:
                    continue
                counts = pc.value_counts(table[col]).to_pylist()
                by_value: dict[str, int] = {}
                for item in counts:
                    by_value[_norm(item.get("values"))] = int(item.get("counts", 0))
                for ent in entities:
                    ident = _norm(ent.get(field_name))
                    if ident and by_value.get(ident, 0):
                        cur = entity_counts[ent["label"]].get(spec.name, 0)
                        entity_counts[ent["label"]][spec.name] = max(cur, by_value[ident])

    result["rows"] = rows
    min_dt, max_dt = _parse_dates(all_dates)
    if min_dt and max_dt:
        result["min_date"] = min_dt.date().isoformat()
        result["max_date"] = max_dt.date().isoformat()
    result["null_pct"] = {
        c: round(null_counts[c] / rows * 100.0, 2) if rows else 100.0
        for c in spec.key_cols
    }
    for ent in entities:
        n = entity_counts[ent["label"]].get(spec.name, 0)
        result["entities"][ent["label"]] = {"rows": n}
    return result


def judge_global(results: list[dict[str, Any]], specs: dict[str, DatasetSpec],
                 watermark: datetime | None, null_threshold: float,
                 allow_missing: set[str]) -> None:
    for res in results:
        spec = specs[res["name"]]
        if res.get("status") == STATUS_FAIL:
            if spec.name in allow_missing:
                res["status"] = STATUS_NA
                res["reason"] = "suppressed by --allow-missing"
            continue

        if res["rows"] == 0:
            res["status"] = STATUS_NA if spec.name in allow_missing else STATUS_FAIL
            res["reason"] = "dataset has zero rows"
            continue

        reasons: list[str] = []
        if spec.max_lag_days is not None and watermark and res["max_date"]:
            lag = (watermark.date() - datetime.fromisoformat(res["max_date"]).date()).days
            res["lag_days"] = max(0, lag)  # future-dated rows are not staleness
            if lag > spec.max_lag_days:
                reasons.append(f"stale by {lag}d (max {spec.max_lag_days}d)")
        for col, pct in res["null_pct"].items():
            if pct >= null_threshold:
                reasons.append(f"{col} is {pct}% null")

        res["status"] = STATUS_WARN if reasons else STATUS_OK
        res["reason"] = "; ".join(reasons) if reasons else ""


def judge_entities(results: list[dict[str, Any]], specs: dict[str, DatasetSpec],
                   entities: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    by_name = {r["name"]: r for r in results}
    for ent in entities:
        for spec in specs.values():
            if not spec.entity_cols or spec.name not in by_name:
                continue
            per_entity = by_name[spec.name]["entities"]
            if ent["label"] not in per_entity:
                continue
            count = per_entity[ent["label"]]["rows"]
            if count > 0:
                status, reason = STATUS_OK, ""
            elif ent["kind"] == "etf" and spec.etf_na:
                status, reason = STATUS_NA, STRUCTURAL_NA_NOTE
            elif spec.entity_optional:
                status, reason = STATUS_NA, "Optional/sparse feed; zero rows per entity is informational"
            else:
                status, reason = STATUS_GAP, "zero rows for this entity in source Parquet"
            rows.append({
                "entity": ent["label"],
                "kind": ent["kind"],
                "dataset": spec.name,
                "category": spec.category,
                "rows": count,
                "status": status,
                "reason": reason,
            })
    return rows


def check_manifest(root: Path) -> dict[str, Any]:
    path = root / "manifest.json"
    out: dict[str, Any] = {"status": STATUS_OK, "declared": 0, "present": 0,
                           "missing": [], "without_watermark": [], "state_db": False,
                           "generated_at": None}
    if not path.exists():
        out.update(status=STATUS_FAIL, reason="manifest.json missing")
        return out
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        out.update(status=STATUS_FAIL, reason=f"manifest unreadable: {exc}")
        return out

    out["generated_at"] = manifest.get("generated_at")
    files = manifest.get("files") or {}
    if isinstance(files, list):
        files = {f.get("asset_name", str(i)): f for i, f in enumerate(files)}
    out["declared"] = len(files)
    missing = [name for name in files if not _dataset_file_exists(root, name)]
    out["missing"] = missing
    out["present"] = len(files) - len(missing)
    latest = set(manifest.get("latest_dates") or {})
    out["without_watermark"] = sorted(set(files) - set(missing) - latest)
    out["state_db"] = (root / "state.db").exists()
    if missing:
        out["status"] = STATUS_FAIL
        out["reason"] = f"{len(missing)} manifest file(s) absent from disk"
    elif out["without_watermark"]:
        out["status"] = STATUS_WARN
        out["reason"] = f"{len(out['without_watermark'])} file(s) have no latest_dates entry"
    elif not out["state_db"]:
        out["status"] = STATUS_WARN
        out["reason"] = "state.db missing"
    return out


def _dataset_file_exists(root: Path, asset_name: str) -> bool:
    """Manifest asset names are flat (folder__file.parquet); map them back."""
    leaf = asset_name.split("__", 1)[-1]
    candidates = list(root.rglob(leaf))
    return bool(candidates)


def check_calendar(root: Path) -> dict[str, Any]:
    path = root / "indices/nifty_30y_ohlc_tri_pe.parquet"
    out: dict[str, Any] = {"status": STATUS_OK, "weekend_sessions": 0, "examples": []}
    if not path.exists():
        out.update(status=STATUS_WARN, reason="index file missing; calendar check skipped")
        return out
    table = pq.read_table(path, columns=["Date", "IndexName"]).to_pandas()
    table["parsed"] = pd.to_datetime(table["Date"], format="mixed", errors="coerce")
    table = table.dropna(subset=["parsed"])
    table["weekend"] = table["parsed"].map(lambda d: d.weekday()) >= 5
    weekends = int(table["weekend"].sum())
    nifty50 = table[table["IndexName"].astype(str).str.upper() == "NIFTY 50"]
    examples = [d.date().isoformat() for d in nifty50.loc[nifty50["weekend"], "parsed"].head(8)]
    out["weekend_sessions"] = weekends
    out["nifty50_weekend_sessions"] = int(nifty50["weekend"].sum())
    out["indices_with_weekends"] = int(table.loc[table["weekend"], "IndexName"].nunique())
    out["examples"] = examples
    if weekends:
        out["status"] = STATUS_WARN
        out["reason"] = (
            f"{weekends} weekend-dated index bars across "
            f"{out['indices_with_weekends']} indices "
            f"({out['nifty50_weekend_sessions']} in NIFTY 50) pollute trading_days()"
        )
    return out


def check_etf_master(root: Path, entities: list[dict[str, Any]]) -> dict[str, Any]:
    requested = [e for e in entities if e["kind"] == "etf"]
    missing = [e["label"] for e in requested if not e["in_etf_master"]]
    if missing:
        return {"status": STATUS_WARN, "missing_from_master": missing,
                "reason": f"{len(missing)} requested ETF(s) absent from nse_etf_master"}
    return {"status": STATUS_OK, "missing_from_master": [], "reason": ""}


# --------------------------------------------------------------------------- #
# reporting
# --------------------------------------------------------------------------- #
def build_markdown(payload: dict[str, Any]) -> str:
    s = payload["summary"]
    lines = [
        "# Data coverage report",
        "",
        f"- **Generated:** {payload['generated_at']}",
        f"- **Data dir:** `{payload['data_dir']}`",
        f"- **Lake watermark:** {payload.get('watermark') or 'unknown'}",
        f"- **Verdict:** **{payload['verdict']}** "
        f"(OK {s['ok']} / WARN {s['warn']} / FAIL {s['fail']} / GAP {s['gap']} / NA {s['na']})",
        f"- **Entities checked:** {s['entities']} "
        f"({s['stocks']} stocks, {s['etfs']} ETFs)",
        "",
        "## 1. Global dataset health",
        "",
        "| dataset | category | rows | max date | lag | null% | status | detail |",
        "|---|---|---:|---|---:|---|---|---|",
    ]
    for r in payload["global"]:
        nulls = ", ".join(f"{k}={v}" for k, v in r["null_pct"].items()) or "-"
        lines.append(
            f"| `{r['name']}` | {r['category']} | {r['rows']:,} | {r.get('max_date') or '-'} | "
            f"{r.get('lag_days', '-')} | {nulls} | **{r['status']}** | {r.get('reason', '')} |"
        )

    lines += ["", "## 2. Per-entity gaps (non-OK only)", ""]
    gaps = [e for e in payload["entities"] if e["status"] in (STATUS_GAP, STATUS_WARN, STATUS_FAIL)]
    if not gaps:
        lines.append("No per-entity gaps found.")
    else:
        lines += [
            "| entity | kind | dataset | rows | status | reason |",
            "|---|---|---|---:|---|---|",
        ]
        for e in gaps:
            lines.append(
                f"| {e['entity']} | {e['kind']} | `{e['dataset']}` | {e['rows']:,} | "
                f"**{e['status']}** | {e['reason']} |"
            )
    na_count = sum(1 for e in payload["entities"] if e["status"] == STATUS_NA)
    lines += ["", f"Structural N/A cells (bench-valid, not defects): **{na_count}**.",
              "", "## 3. Integrity & calendar", ""]
    m = payload["manifest"]
    c = payload["calendar"]
    etf = payload["etf_master"]
    lines += [
        f"- Manifest: **{m['status']}** — {m['present']}/{m['declared']} declared files present; "
        f"{len(m['without_watermark'])} without watermark; state.db="
        f"{'yes' if m['state_db'] else 'no'}; generated_at={m.get('generated_at')}",
        f"- Calendar: **{c['status']}** — weekend bars={c['weekend_sessions']} across "
        f"{c.get('indices_with_weekends', 0)} indices "
        f"({c.get('nifty50_weekend_sessions', 0)} in NIFTY 50); "
        f"examples: {', '.join(c['examples']) or 'none'}",
        f"- ETF master: **{etf['status']}** — {etf.get('reason') or 'all requested ETFs found'}",
        "",
        "## 4. Method & caveats", "",
        "- Read-only: no file under `data/` is written by this script.",
        "- Row counts and null rates come directly from Parquet projection scans "
        "(no engine cache, no live network).",
        "- `STRUCTURAL_NA` means zero rows in source Parquet for an ETF in a feed "
        "that structurally cannot contain ETFs; it is not counted as missing.",
        "- Freshness is measured against the lake watermark (max NSE equity date), "
        "not wall-clock, so weekends/holidays are not false positives.",
        "- Required-but-absent datasets can be suppressed with `--allow-missing NAME`.",
        "",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data-dir", default="./data", help="Lake root (default ./data)")
    ap.add_argument("--symbols", default="RELIANCE,TCS,INFY,HDFCBANK,SBIN",
                    help="Comma-separated stocks")
    ap.add_argument("--etfs", default="NIFTYBEES,GOLDBEES,BANKBEES,CPSEETF,JUNIORBEES",
                    help="Comma-separated ETFs")
    ap.add_argument("--null-threshold", type=float, default=30.0,
                    help="Flag a key column above this null%% (default 30)")
    ap.add_argument("--allow-missing", default="",
                    help="Comma-separated dataset names to treat as structural N/A")
    ap.add_argument("--skip-entities", action="store_true",
                    help="Only run global/integrity checks (faster)")
    ap.add_argument("--out", help="Write Markdown report to this path")
    ap.add_argument("--json", dest="json_path", help="Write JSON results to this path")
    ap.add_argument("--fail-on-warn", action="store_true",
                    help="Exit 1 on WARN as well as FAIL/GAP")
    args = ap.parse_args(argv)

    root = Path(args.data_dir).expanduser().resolve()
    if not root.is_dir():
        print(f"ERROR: data dir not found: {root}", file=sys.stderr)
        return 2

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    etfs = [s.strip() for s in args.etfs.split(",") if s.strip()]
    allow = {s.strip() for s in args.allow_missing.split(",") if s.strip()}
    specs = {spec.name: spec for spec in DATASETS}
    entities = [] if args.skip_entities else load_entities(root, symbols, etfs)

    try:
        global_results = [scan_dataset(spec, root, entities) for spec in DATASETS]
        # watermark = max date in the primary NSE price archive
        nse = next(r for r in global_results if r["name"] == "equity_nse")
        watermark = datetime.fromisoformat(nse["max_date"]) if nse.get("max_date") else None
        judge_global(global_results, specs, watermark, args.null_threshold, allow)
        entity_rows = [] if args.skip_entities else judge_entities(global_results, specs, entities)
        manifest = check_manifest(root)
        calendar = check_calendar(root)
        etf_master = check_etf_master(root, entities)
    except Exception as exc:
        print(f"ERROR: coverage audit crashed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    def _count(status: str) -> int:
        return sum(1 for r in global_results if r["status"] == status) + \
               sum(1 for e in entity_rows if e["status"] == status)

    summary = {
        "ok": _count(STATUS_OK), "warn": _count(STATUS_WARN), "fail": _count(STATUS_FAIL),
        "gap": _count(STATUS_GAP), "na": _count(STATUS_NA),
        "entities": len(entities), "stocks": len(symbols), "etfs": len(etfs),
    }
    fails = summary["fail"] + summary["gap"]
    if manifest["status"] == STATUS_FAIL or calendar["status"] == STATUS_FAIL:
        fails += 1
    verdict = "FAIL" if fails else ("WARN" if summary["warn"] or manifest["status"] == STATUS_WARN
                                    or calendar["status"] == STATUS_WARN or etf_master["status"] == STATUS_WARN
                                    else "HEALTHY")

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "data_dir": str(root),
        "watermark": watermark.date().isoformat() if watermark else None,
        "verdict": verdict,
        "summary": summary,
        "global": global_results,
        "entities": entity_rows,
        "manifest": manifest,
        "calendar": calendar,
        "etf_master": etf_master,
        "method": {
            "null_threshold_pct": args.null_threshold,
            "allow_missing": sorted(allow),
            "symbols": symbols,
            "etfs": etfs,
            "skip_entities": args.skip_entities,
        },
    }

    markdown = build_markdown(payload)
    print(markdown)
    if args.out:
        Path(args.out).expanduser().write_text(markdown, encoding="utf-8")
        print(f"[written] {args.out}", file=sys.stderr)
    if args.json_path:
        Path(args.json_path).expanduser().write_text(
            json.dumps(payload, indent=2, default=str), encoding="utf-8")
        print(f"[written] {args.json_path}", file=sys.stderr)

    if fails:
        return 1
    if args.fail_on_warn and verdict == "WARN":
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
