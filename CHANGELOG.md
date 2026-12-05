# Changelog

All notable changes to `bfinance-datalake` are documented in this file.

## [Unreleased]

### Added
- GitHub Actions CI workflow (`.github/workflows/ci.yml`) running `pytest -q` and `ruff check --select E9,F,B023 src tests` on Python 3.11 and 3.12.
- PEP 561 type marker (`src/datalake/py.typed`).
- Parquet schema versioning (`SCHEMA_VERSION = "1.0.0"`) embedded as `bfinance_schema_version` in Arrow schema metadata via `write_parquet_atomic()` with `read_schema_version()` helper.
- Macro feed staleness guard (`check_fred_series_staleness`) for FRED `INTDSRINM193N` (>180 days warning) and official RBI policy-rate parser helper (`parse_rbi_policy_rate`).
- Explicit opt-in gate (`is_unofficial_fallback_enabled()` via `BFINANCE_ALLOW_UNOFFICIAL_FALLBACK=1`) for automatic non-official fallback paths (`api.upstox.com`, `api.mfapi.in`).

### Changed
- Replaced silent `try/except: pass` blocks in `engine.py` and `storage.py` with structured `logger.debug(...)` diagnostics and normalized regex/import hygiene across `src/datalake/`.

## [0.2.0] - 2026-12-04

### Added
- Incremental official AMFI Monthly AUM ingestion, Parquet/DuckDB engine views, and remote client parity.
- Pass 4 primary-source datasets: promoter pledges, 12-year P&L/BS/CF XBRL financials, ECB/FRED macro & FX rates, BSE bulk/block deals, NSDL FPI daily/monthly flows, and pre-2007 corporate actions seed.

### Changed
- Removed Screener.in fallback to enforce 100% official primary sources across scrapers.
- Optimized OHLCV adjuster, screener snapshots, symbol crosswalks, and atomic Parquet upsert; fixed pandas 2.2 tz-naive harmonization and DuckDB thread safety.
- Eliminated CLI `RuntimeWarning`s and hardened `doctor` coverage checks and strict release gating.
