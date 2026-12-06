from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from datetime import date, timedelta
from pathlib import Path

from datalake.config import LakeConfig, now_ist, today_ist
from datalake.doctor import LakeDoctor
from datalake.http_client import ResilientHTTPClient
from datalake.scrapers.deals_docs import DealsAndDocumentsScraper
from datalake.scrapers.equity_eod import EquityEODScraper
from datalake.scrapers.fo_eod import DerivativesEODScraper
from datalake.scrapers.funds_flows import FundsAndFlowsScraper
from datalake.scrapers.indices import IndicesScraper
from datalake.scrapers.universe_actions import UniverseAndActionsScraper
from datalake.scrapers.xbrl import XBRLScraper
from datalake.state import StateStore
from datalake.sync import (
    prepare_release_staging,
    prune_retired_release_assets,
    pull_from_github_release,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("datalake.cli")


async def _resolve_published_eod_end(http: ResilientHTTPClient, requested_end: date) -> date:
    """
    If `requested_end >= today_ist()`, check `/api/merged-daily-reports?key=CM` (or IST hour < 18)
    so we don't poll EOD archives and 17 Nifty indices for today's unclosed/unpublished session.
    """
    today = today_ist()
    if requested_end < today:
        return requested_end
    try:
        m_resp = await http.get("https://www.nseindia.com/api/merged-daily-reports?key=CM", prime_nse=True, timeout=10.0)
        if m_resp.status_code == 200 and m_resp.text.lstrip().startswith("{"):
            actl_name = m_resp.json().get("CM-UDIFF-BHAVCOPY-CSV", {}).get("fileActlName", "")
            if today.strftime("%Y%m%d") in actl_name or today.strftime("%d%m%Y") in actl_name:
                return today
            logger.info("NSE EOD Bhavcopy for %s is not published yet (~18:30 IST); clamping EOD target to %s.", today, today - timedelta(days=1))
            return today - timedelta(days=1)
    except Exception as exc:  # noqa: BLE001
        logger.debug("Publication check skipped: %s", exc)
    if now_ist().hour < 18:
        return today - timedelta(days=1)
    return requested_end


BACKFILL_DATASETS: frozenset[str] = frozenset({
    "equities",
    "fo",
    "indices",
    "amfi",
    "participant_oi",
    "participant_vol",
    "deals",
    "insider_pit",
    "actions",
    "xbrl",
    "macro",
})


async def run_backfill(
    cfg: LakeConfig,
    start: date,
    end: date,
    include_fo: bool,
    include_amfi_history: bool,
    force: bool = False,
    datasets: set[str] | None = None,
) -> None:
    cfg.ensure_dirs()
    LakeDoctor(cfg).run_full_check_and_repair()
    state = StateStore(cfg.state_db_path)

    def _want(name: str) -> bool:
        return datasets is None or name in datasets

    async with ResilientHTTPClient() as http:
        univ = UniverseAndActionsScraper(http, state, cfg)
        indices = IndicesScraper(http, state, cfg)
        eq = EquityEODScraper(http, state, cfg)
        fo = DerivativesEODScraper(http, state, cfg)
        ff = FundsAndFlowsScraper(http, state, cfg)
        dd = DealsAndDocumentsScraper(http, state, cfg)
        eod_end = await _resolve_published_eod_end(http, end)

        if _want("actions"):
            logger.info("=== Step 1/6: Security Masters, Symbol Renames, PIT Nifty Constituents & 30Y Corporate Actions ===")
            await univ.sync_security_masters()
            await univ.sync_corporate_actions(start_year=max(1995, start.year), end_year=end.year, force=force)

        if _want("indices"):
            logger.info("=== Step 2/6: 30-Year Nifty Indices OHLC + TRI + P/E Bulk Backfill ===")
            await indices.backfill_30y_bulk(start_date=start, end_date=eod_end, force=force)
            await indices.sync_daily_snapshots(start_date=max(date(2012, 1, 2), start), end_date=eod_end)

        if _want("equities"):
            logger.info("=== Step 3/6: NSE & BSE Daily Equity OHLCV + Delivery (%s -> %s) ===", start, eod_end)
            await eq.sync_range(start_date=start, end_date=eod_end, exchanges=("NSE", "BSE"), force=force)

        if (datasets is None and include_fo) or (datasets is not None and "fo" in datasets):
            logger.info("=== Step 4/6: NSE & BSE F&O Futures + Option Chains (%s -> %s) ===", start, eod_end)
            await fo.sync_range(start_date=start, end_date=eod_end, exchanges=("NSE", "BSE"), force=force)

        if any(_want(k) for k in ("participant_oi", "participant_vol", "deals", "insider_pit", "xbrl")):
            logger.info("=== Step 5/6: F&O Participant OI, Cash FII/DII, Bulk/Block Deals, Insider PIT & Concalls ===")
            if _want("participant_oi"):
                await ff.sync_participant_oi(start_date=max(date(2012, 1, 2), start), end_date=eod_end, force=force)
            if _want("participant_vol"):
                await ff.sync_participant_vol(start_date=max(date(2012, 1, 2), start), end_date=eod_end, force=force)
            if _want("deals"):
                await dd.sync_cash_fii_dii_daily()
                if hasattr(dd, "backfill_historical_fii_dii"):
                    await dd.backfill_historical_fii_dii(start_year=max(2002, start.year), end_year=end.year)
                await dd.sync_bulk_and_block_deals()
                if hasattr(dd, "sync_bse_bulk_block_deals"):
                    await dd.sync_bse_bulk_block_deals()
                await dd.backfill_historical_bulk_block_deals(start_year=max(2005, start.year), end_year=end.year, force=force)
                await dd.sync_concalls_and_presentations(start_date=start, end_date=end)
            if _want("insider_pit"):
                await dd.sync_insider_trading_pit(start_date=max(date(2018, 1, 1), start), end_date=end, force=force)
            if _want("xbrl"):
                xbrl = XBRLScraper(http, state, cfg)
                await xbrl.sync_recent_market_financials_nse()

        if _want("amfi"):
            logger.info("=== Step 6/6: AMFI Mutual Fund NAVs & Monthly AUM ===")
            await ff.sync_amfi_daily()
            if include_amfi_history or (datasets is not None and "amfi" in datasets):
                await ff.backfill_amfi_history(start_date=max(date(2006, 4, 1), start), end_date=end, force=force)
            if hasattr(ff, "sync_amfi_monthly_aum"):
                try:
                    await ff.sync_amfi_monthly_aum(start_year=max(2018, start.year), force=force)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("[AMFI Monthly AUM] Backfill skipped: %s", exc)

        if _want("macro"):
            logger.info("=== Macro & FX: RBI Reference FX Rates & India Macro Rates ===")
            try:
                from datalake.scrapers.macro import MacroScraper
            except ImportError as exc:
                logger.warning("MacroScraper unavailable (%s); skipping macro backfill.", exc)
            else:
                import inspect

                macro = MacroScraper(http, state, cfg)

                async def _call_macro_method(meth) -> None:
                    cand_kwargs = {
                        "start_year": start.year,
                        "start_date": start,
                        "end_date": end,
                        "force": force,
                    }
                    try:
                        sig = inspect.signature(meth)
                    except (TypeError, ValueError):
                        await meth(start_year=start.year)
                        return
                    if any(
                        p.kind == inspect.Parameter.VAR_KEYWORD
                        for p in sig.parameters.values()
                    ):
                        await meth(start_year=start.year)
                        return
                    accepted = {k: v for k, v in cand_kwargs.items() if k in sig.parameters}
                    await meth(**accepted)

                if hasattr(macro, "sync_all"):
                    await _call_macro_method(macro.sync_all)
                else:
                    if hasattr(macro, "sync_fx_rates"):
                        await _call_macro_method(macro.sync_fx_rates)
                    if hasattr(macro, "sync_india_macro_rates"):
                        await _call_macro_method(macro.sync_india_macro_rates)
                    elif hasattr(macro, "sync_macro_rates"):
                        await _call_macro_method(macro.sync_macro_rates)

    LakeDoctor(cfg).run_full_check_and_repair()


async def run_daily_update(cfg: LakeConfig, lookback_days: int = 7, include_fo: bool = True) -> None:
    cfg.ensure_dirs()
    LakeDoctor(cfg).run_full_check_and_repair()
    state = StateStore(cfg.state_db_path)
    today = today_ist()
    default_start = today - timedelta(days=lookback_days)

    async with ResilientHTTPClient() as http:
        univ = UniverseAndActionsScraper(http, state, cfg)
        indices = IndicesScraper(http, state, cfg)
        eq = EquityEODScraper(http, state, cfg)
        fo = DerivativesEODScraper(http, state, cfg)
        ff = FundsAndFlowsScraper(http, state, cfg)
        dd = DealsAndDocumentsScraper(http, state, cfg)

        logger.info("=== Daily Update (%s): Masters, PIT Constituents & Parsed Corporate Actions ===", today)
        await univ.sync_security_masters()
        await univ.sync_corporate_actions(start_year=today.year, end_year=today.year)

        nse_start = state.max_ok_date("equity_eod_nse") or default_start
        bse_start = state.max_ok_date("equity_eod_bse") or default_start
        idx_start = state.max_ok_date("indices_daily_all") or default_start
        oi_start = state.max_ok_date("nse_participant_oi") or default_start
        vol_start = state.max_ok_date("nse_participant_vol") or default_start

        eod_end = await _resolve_published_eod_end(http, today)

        # Prefetch daily NSE archive files in 1 bundled /api/zipem call (~4s) if nsearchives is blocked
        await http.prefetch_archives_via_proxy([
            f"https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_{eod_end:%Y%m%d}_F_0000.csv.zip",
            f"https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{eod_end:%d%m%Y}.csv",
            f"https://nsearchives.nseindia.com/content/fo/BhavCopy_NSE_FO_0_0_0_{eod_end:%Y%m%d}_F_0000.csv.zip",
            f"https://nsearchives.nseindia.com/content/indices/ind_close_all_{eod_end:%d%m%Y}.csv",
            f"https://nsearchives.nseindia.com/content/nsccl/fao_participant_oi_{eod_end:%d%m%Y}.csv",
            f"https://nsearchives.nseindia.com/content/nsccl/fao_participant_vol_{eod_end:%d%m%Y}.csv",
            "https://nsearchives.nseindia.com/content/equities/bulk.csv",
            "https://nsearchives.nseindia.com/content/equities/block.csv",
        ])

        await eq.sync_range(nse_start, eod_end, exchanges=("NSE",))
        await eq.sync_range(bse_start, eod_end, exchanges=("BSE",))

        if include_fo:
            fo_nse_start = state.max_ok_date("fo_eod_nse") or default_start
            fo_bse_start = state.max_ok_date("fo_eod_bse") or default_start
            await fo.sync_range(fo_nse_start, eod_end, exchanges=("NSE",))
            await fo.sync_range(fo_bse_start, eod_end, exchanges=("BSE",))

        await indices.sync_daily_snapshots(idx_start, eod_end)
        await indices.backfill_30y_bulk(start_date=default_start, end_date=eod_end)
        indices.sync_vix_and_1d_rate_from_snapshots()
        await ff.sync_participant_oi(oi_start, eod_end)
        await ff.sync_participant_vol(vol_start, eod_end)
        await dd.sync_cash_fii_dii_daily()
        if hasattr(dd, "backfill_historical_fii_dii"):
            try:
                await dd.backfill_historical_fii_dii(start_year=today.year, end_year=today.year)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[NSDL FPI Monthly Flows] Daily sync skipped: %s", exc)
        await dd.sync_bulk_and_block_deals()
        if hasattr(dd, "sync_bse_bulk_block_deals"):
            await dd.sync_bse_bulk_block_deals()
        await dd.sync_short_selling()
        await dd.sync_insider_trading_pit(default_start, today)
        await dd.sync_concalls_and_presentations(default_start, today)
        await indices.sync_all_indices_snapshot()
        await indices.sync_live_index_constituents()
        xbrl_scraper = XBRLScraper(http, state, cfg)
        await xbrl_scraper.sync_recent_market_financials_nse()
        await xbrl_scraper.sync_all_market(max_companies=35, force=False)
        await ff.sync_amfi_daily()
        if hasattr(ff, "sync_amfi_monthly_aum"):
            try:
                await ff.sync_amfi_monthly_aum(start_year=max(2018, today.year - 1), max_months=3)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[AMFI Monthly AUM] Daily sync skipped: %s", exc)
        try:
            from datalake.scrapers.macro import MacroScraper

            macro = MacroScraper(http, state, cfg)
            await macro.sync_all(start_year=max(2000, default_start.year))
        except Exception as exc:  # noqa: BLE001
            logger.warning("[Daily Macro] Macro/FX sync skipped: %s", exc)

    LakeDoctor(cfg).run_full_check_and_repair()


async def run_xbrl_sync(
    cfg: LakeConfig,
    symbols: list[str],
    bse_scrips: list[str],
    all_market: bool,
    limit: int | None,
    force: bool = False,
    upgrade_sparse: bool = False,
    comprehensive: bool = False,
) -> None:
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)
    async with ResilientHTTPClient() as http:
        xbrl = XBRLScraper(http, state, cfg)
        dd = DealsAndDocumentsScraper(http, state, cfg)
        if all_market:
            kwargs_am = {"max_companies": limit, "force": force, "upgrade_sparse": upgrade_sparse}
            if comprehensive:
                kwargs_am["comprehensive"] = True
            synced_syms, synced_scrips = await xbrl.sync_all_market(**kwargs_am)
            if synced_scrips or synced_syms:
                await dd.sync_annual_reports_bse(synced_scrips[:200], symbols=synced_syms[:200])
            return
        for sym in symbols:
            try:
                if comprehensive and hasattr(xbrl, "sync_symbol_financials_comprehensive"):
                    scrip = xbrl._resolve_bse_scrip_for_symbol(sym)
                    await xbrl.sync_symbol_financials_comprehensive(sym, scrip_code=scrip)
                else:
                    await xbrl.sync_symbol_financials_nse(sym)
                await xbrl.sync_symbol_shareholding_nse(sym)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[XBRL CLI] Failed symbol %s: %s", sym, exc)
        if bse_scrips:
            for idx_s, scrip in enumerate(bse_scrips):
                matched_sym = symbols[idx_s] if idx_s < len(symbols) else None
                try:
                    await xbrl.sync_bse_shareholding(scrip, symbol=matched_sym)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("[XBRL CLI] Failed BSE scrip %s: %s", scrip, exc)
            await dd.sync_annual_reports_bse(bse_scrips, symbols=symbols)


async def run_financials(cfg: LakeConfig, symbol: str, comprehensive: bool = False):
    """Pull complete P&L + Balance Sheet + Cash Flow for `symbol` via XBRLScraper."""
    from datalake.engine import UnifiedLakeEngine
    from datalake.scrapers.xbrl import XBRLScraper as _XBRLScraper

    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)
    sym = symbol.strip().upper()
    async with ResilientHTTPClient() as http:
        xbrl = _XBRLScraper(http, state, cfg)
        if comprehensive and hasattr(xbrl, "sync_symbol_financials_comprehensive"):
            scrip = xbrl._resolve_bse_scrip_for_symbol(sym) if hasattr(xbrl, "_resolve_bse_scrip_for_symbol") else None
            await xbrl.sync_symbol_financials_comprehensive(sym, scrip_code=scrip)
        elif comprehensive and hasattr(xbrl, "sync_symbol_comprehensive"):
            await xbrl.sync_symbol_comprehensive(sym)
        else:
            await xbrl.sync_symbol_financials_nse(sym)
            if comprehensive:
                scrip = xbrl._resolve_bse_scrip_for_symbol(sym)
                if scrip:
                    await xbrl.sync_symbol_financials_bse(scrip, sym)
    eng = UnifiedLakeEngine(cfg.root_dir)
    try:
        return eng.financials(sym)
    finally:
        eng.close()


async def run_pre2016_nse(cfg: LakeConfig, symbols: list[str], start_year: int, end_year: int) -> None:
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)
    async with ResilientHTTPClient() as http:
        eq = EquityEODScraper(http, state, cfg)
        for sym in symbols:
            await eq.backfill_nse_symbol_via_historical_or(sym, start_year=start_year, end_year=end_year)


async def run_seed_cloud(cfg: LakeConfig, start_year: int = 2000, end_year: int = 2015, limit: int | None = None) -> None:
    cfg.ensure_dirs()
    state = StateStore(cfg.state_db_path)
    async with ResilientHTTPClient() as http:
        univ = UniverseAndActionsScraper(http, state, cfg)
        eq = EquityEODScraper(http, state, cfg)
        await univ.sync_security_masters()
        await eq.seed_pre2016_via_upstox_cdn(start_year=start_year, end_year=end_year, max_symbols=limit)


def print_status(cfg: LakeConfig) -> None:
    state = StateStore(cfg.state_db_path)
    rows = state.summary()
    if not rows:
        print(f"No datasets recorded yet in {cfg.state_db_path}")
        return
    print(f"\nData Lake Root: {cfg.root_dir}")
    print("-" * 105)
    print(f"{'Dataset':<28} | {'OK Partitions':>13} | {'Holidays':>8} | {'Total Rows':>12} | {'Earliest':<12} | {'Latest':<12}")
    print("-" * 105)
    for r in rows:
        print(
            f"{r['dataset']:<28} | {r['ok_partitions']:>13,} | {r['holidays']:>8,} | "
            f"{r['total_rows']:>12,} | {str(r['min_key'])[:12]:<12} | {str(r['max_key'])[:12]:<12}"
        )
    print("-" * 105)


def print_audit_report(report: dict) -> None:
    summary = report["summary"]
    print(f"\nCompleteness Audit ({report['start_year']}..{report['end_year']}):")
    print("-" * 118)
    print(
        f"{'Dataset':<20} | {'Status':<8} | {'Files':>5} | {'Rows':>12} | "
        f"{'Earliest':<10} | {'Latest':<10} | {'Schemas':>7} | {'Missing Yrs':>11} | Issues"
    )
    print("-" * 118)
    for name, meta in report["datasets"].items():
        issues_str = "; ".join(meta["issues"]) if meta["issues"] else "-"
        print(
            f"{name:<20} | {meta['status']:<8} | {meta['files']:>5} | {meta['row_count']:>12,} | "
            f"{meta['earliest_date'] or '-'!s:<10} | {meta['latest_date'] or '-'!s:<10} | "
            f"{meta['schema_variants']:>7} | {len(meta['missing_years']):>11} | {issues_str}"
        )
    print("-" * 118)
    print(
        f"Summary: {summary['healthy']} healthy, {summary['degraded']} degraded, "
        f"{summary['missing']} missing | P0 issues: {summary['p0_issue_count']}"
    )


async def run_sync_wave6(
    cfg: LakeConfig,
    *,
    as_of_date: date | None = None,
    iv_year: int | None = None,
    risk_free_rate: float = 0.065,
    disclosure_month: str | None = None,
    mf_sources_json: Path | None = None,
) -> dict[str, int]:
    """Run all 6 Wave 6 official live fetchers and derived local builders via LakeEngine."""
    from datalake.engine import UnifiedLakeEngine

    cfg.ensure_dirs()
    mf_sources = None
    if mf_sources_json is not None:
        raw_sources = json.loads(mf_sources_json.read_text(encoding="utf-8"))
        if isinstance(raw_sources, list):
            mf_sources = raw_sources

    eng = UnifiedLakeEngine(cfg.root_dir)
    try:
        return await eng.sync_wave6(
            as_of_date=as_of_date,
            mf_sources=mf_sources,
            disclosure_month=disclosure_month,
            iv_year=iv_year,
            risk_free_rate=risk_free_rate,
        )
    finally:
        eng.close()


async def run_sync_macro_wave6(
    cfg: LakeConfig,
    *,
    as_of_date: date | None = None,
) -> dict[str, int]:
    """Sync official FBIL Sovereign Yield Curve and MoSPI All-India Combined CPI."""
    from datalake.engine import UnifiedLakeEngine

    cfg.ensure_dirs()
    eng = UnifiedLakeEngine(cfg.root_dir)
    try:
        async with ResilientHTTPClient() as http:
            yc_rows = await eng.sync_sovereign_yield_curve(http, as_of_date=as_of_date)
            cpi_rows = await eng.sync_india_cpi(http)
        return {"sovereign_yield_curve": yc_rows, "india_cpi": cpi_rows}
    finally:
        eng.close()


async def run_sync_mf_ter(
    cfg: LakeConfig,
    *,
    as_of_date: date | None = None,
) -> int:
    """Sync official AMFI TER & Direct<->Regular scheme map."""
    from datalake.engine import UnifiedLakeEngine

    cfg.ensure_dirs()
    eng = UnifiedLakeEngine(cfg.root_dir)
    try:
        return await eng.sync_amfi_ter_map(as_of_date=as_of_date)
    finally:
        eng.close()


def run_build_fmv_2018(
    cfg: LakeConfig,
    *,
    trade_date: date = date(2018, 1, 31),
) -> int:
    """Build Section 112A 31-Jan-2018 grandfathering FMV Parquet from local Bhavcopies."""
    from datalake.engine import UnifiedLakeEngine

    cfg.ensure_dirs()
    eng = UnifiedLakeEngine(cfg.root_dir)
    try:
        return eng.build_sec112a_fmv_2018(trade_date=trade_date)
    finally:
        eng.close()


def run_build_iv_surface(
    cfg: LakeConfig,
    *,
    year: int | None = None,
    risk_free_rate: float = 0.065,
) -> int:
    """Build deterministic EOD IV surface Parquets from local NSE/BSE F&O Parquets."""
    from datalake.engine import UnifiedLakeEngine

    cfg.ensure_dirs()
    eng = UnifiedLakeEngine(cfg.root_dir)
    try:
        return eng.build_eod_iv_surface(year=year, risk_free_rate=risk_free_rate)
    finally:
        eng.close()


async def run_sync_mwpl(
    cfg: LakeConfig,
    *,
    trade_date: date | None = None,
) -> int:
    """Sync official NSE F&O Market-Wide Position Limits (MWPL)."""
    from datalake.engine import UnifiedLakeEngine

    cfg.ensure_dirs()
    eng = UnifiedLakeEngine(cfg.root_dir)
    try:
        return await eng.sync_mwpl(trade_date=trade_date)
    finally:
        eng.close()


async def run_sync_rbi_wss(
    cfg: LakeConfig,
    *,
    as_of_date: date | None = None,
) -> int:
    """Sync official RBI Weekly Statistical Supplement (Forex Reserves & M3)."""
    from datalake.engine import UnifiedLakeEngine

    cfg.ensure_dirs()
    eng = UnifiedLakeEngine(cfg.root_dir)
    try:
        return await eng.sync_rbi_wss(as_of_date=as_of_date)
    finally:
        eng.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="datalake", description="Complete Automated Indian Financial Data Lake")
    parser.add_argument("--data-dir", default="./data", help="Root directory for Parquet & SQLite state")
    sub = parser.add_subparsers(dest="cmd", required=True)

    # 1. backfill
    p_bf = sub.add_parser("backfill", help="Download & stitch full historical datasets (resumable)")
    p_bf.add_argument("--start", default="2000-01-01", help="Start date YYYY-MM-DD")
    p_bf.add_argument("--end", default=None, help="End date YYYY-MM-DD (default: today IST)")
    p_bf.add_argument("--include-fo", action="store_true", help="Also backfill daily NSE/BSE F&O Option Chains & Futures")
    p_bf.add_argument("--amfi-history", action="store_true", help="Also backfill 30-day AMFI NAV windows since 2006")
    p_bf.add_argument("--force", action="store_true", help="Force redownload even if partitions/indices are already complete on disk")
    p_bf.add_argument(
        "--datasets",
        default=None,
        help="Optional comma-separated dataset filter (equities,fo,indices,amfi,participant_oi,participant_vol,deals,insider_pit,actions,xbrl,macro)",
    )

    # 2. daily
    p_dy = sub.add_parser("daily", help="Incremental daily update from last watermark to today IST")
    p_dy.add_argument("--lookback-days", type=int, default=7, help="Fallback lookback days if state.db is empty")
    p_dy.add_argument("--no-fo", action="store_true", help="Skip daily F&O Option Chain sync")

    # 3. xbrl
    p_xb = sub.add_parser("xbrl", help="Sync Ind-AS XBRL financials, shareholding/pledge, >1%% holders & Annual Reports")
    p_xb.add_argument("--symbols", default="RELIANCE,TCS,HDFCBANK,INFY,ITC", help="Comma-separated NSE symbols")
    p_xb.add_argument("--bse-scrips", default="500325,532540,500180,500209,500875", help="Comma-separated BSE codes")
    p_xb.add_argument("--all-market", action="store_true", help="Automatically loop through all NSE & BSE companies")
    p_xb.add_argument("--limit", type=int, default=None, help="Optional cap when running --all-market")
    p_xb.add_argument("--force", action="store_true", help="Force re-sync even if symbols already completed in state.db")
    p_xb.add_argument("--upgrade-sparse", action="store_true", help="Re-sync symbols that only have sparse BSE P&L rows (no Balance Sheet)")
    p_xb.add_argument("--comprehensive", action="store_true", help="Sync full official NSE XBRL + BSE filings (P&L, Balance Sheet & Cash Flow)")

    # 3b. financials
    p_fin = sub.add_parser("financials", help="Pull complete P&L, Balance Sheet & Cash Flow for a symbol via XBRL")
    p_fin.add_argument("symbol", help="NSE symbol (e.g. RELIANCE, TCS, INFY)")
    p_fin.add_argument(
        "--comprehensive",
        action="store_true",
        help="Pull comprehensive P&L + Balance Sheet + Cash Flow across NSE & BSE filings",
    )
    p_fin.add_argument("--json", action="store_true", dest="as_json", help="Emit synced financial rows as JSON")

    # 4. pre2016-nse
    p_p16 = sub.add_parser("pre2016-nse", help="Backfill 1995-2015 NSE Equity + Delivery via historicalOR endpoint")
    p_p16.add_argument("--symbols", default="RELIANCE,TCS,INFY,HDFCBANK,SBIN", help="Comma-separated NSE symbols")
    p_p16.add_argument("--start-year", type=int, default=1995)
    p_p16.add_argument("--end-year", type=int, default=2015)

    # 5. seed-cloud
    p_sc = sub.add_parser("seed-cloud", help="Cloud-native 2000-2015 NSE backfill via Upstox public V3 CDN")
    p_sc.add_argument("--start-year", type=int, default=2000)
    p_sc.add_argument("--end-year", type=int, default=2015)
    p_sc.add_argument("--limit", type=int, default=None)

    # 6. doctor
    p_doc_cmd = sub.add_parser("doctor", help="Verify Parquet integrity, purge truncated days, and reconcile state.db")
    p_doc_cmd.add_argument("--strict", action="store_true", help="Exit non-zero if data quality audit flags VWAP anomalies or likely missing corporate actions")

    # 6b. audit
    p_aud = sub.add_parser("audit", help="Run 2000-2026 completeness, freshness, and schema-drift audit across all datasets")
    p_aud.add_argument("--start-year", type=int, default=2000, help="Start year for completeness audit (default: 2000)")
    p_aud.add_argument("--end-year", type=int, default=None, help="End year for completeness audit (default: current IST year)")
    p_aud.add_argument("--strict", action="store_true", help="Exit non-zero if any dataset has P0 issues")
    p_aud.add_argument("--json", action="store_true", dest="as_json", help="Emit full audit report as JSON")

    # 7. status
    sub.add_parser("status", help="Show watermark & row counts across all datasets")

    # 8. pull (Delta sync from GitHub Release to local PC)
    p_pull = sub.add_parser("pull", help="Fast SHA-256 delta sync from GitHub Release to local disk")
    p_pull.add_argument("--repo", required=True, help="GitHub repo 'username/repo-name'")
    p_pull.add_argument("--tag", default="datalake-latest", help="Release tag (default: datalake-latest)")
    p_pull.add_argument("--token", default=None, help="Optional GitHub PAT token for private repositories")
    p_pull.add_argument("--pattern", default=None, help="Optional substring filter to sync matching partitions only (e.g. '2026')")
    p_pull.add_argument(
        "--profile",
        default="full",
        choices=("full", "core_longterm", "core_no_fo"),
        help="Sync tier profile ('core_longterm' skips historical pre-current-year F&O archives)",
    )

    # 9. stage-release (Used by GitHub Actions before gh release upload)
    p_stg = sub.add_parser("stage-release", help="Optimize Parquet layout, build manifest.json, and stage assets")
    p_stg.add_argument("--staging-dir", default="/tmp/release_assets", help="Output folder for flat release assets")
    p_stg.add_argument("--prev-manifest", default=None, help="Optional previous manifest.json to stage only changed files")
    p_stg.add_argument("--tag", default="datalake-latest", help="Release tag (default: datalake-latest)")
    p_stg.add_argument("--strict", action="store_true", help="Fail release staging if LakeDoctor flags VWAP anomalies or likely missing corporate actions")

    # 10. prune-release (Used by GitHub Actions after gh release upload)
    p_prn = sub.add_parser("prune-release", help="Prune retired Parquet assets and stale archive parts from GitHub Release")
    p_prn.add_argument("--tag", default="datalake-latest", help="Release tag (default: datalake-latest)")
    p_prn.add_argument("--staging-dir", default=None, help="Optional staging folder to inspect whether archive is split")

    # 11. sync-wave6
    p_w6 = sub.add_parser(
        "sync-wave6",
        help="Sync all 6 Wave 6 official datasets (FBIL yield curve, MoSPI CPI, AMFI TER, MF holdings, FMV 2018, IV surface)",
    )
    p_w6.add_argument("--as-of-date", default=None, help="Optional ISO date YYYY-MM-DD for FBIL/AMFI endpoints")
    p_w6.add_argument("--iv-year", type=int, default=None, help="Optional F&O year for EOD IV surface build")
    p_w6.add_argument("--risk-free-rate", type=float, default=0.065, help="Risk-free rate for Black-Scholes IV (default: 0.065)")
    p_w6.add_argument("--disclosure-month", default=None, help="Optional disclosure month YYYY-MM for AMC MF holdings")
    p_w6.add_argument("--mf-sources-json", default=None, help="Optional JSON file listing official AMC {amc, url, scheme_code} entries")

    # 12. sync-macro-wave6
    p_mw6 = sub.add_parser(
        "sync-macro-wave6",
        help="Sync official FBIL Sovereign Yield Curve and MoSPI All-India Combined CPI",
    )
    p_mw6.add_argument("--as-of-date", default=None, help="Optional ISO date YYYY-MM-DD for FBIL yield curve")

    # 13. sync-mf-ter
    p_ter = sub.add_parser(
        "sync-mf-ter",
        help="Sync official AMFI Mutual Fund TER & Direct<->Regular scheme map",
    )
    p_ter.add_argument("--as-of-date", default=None, help="Optional ISO date YYYY-MM-DD for AMFI TER snapshot")

    # 14. build-fmv-2018
    p_fmv = sub.add_parser(
        "build-fmv-2018",
        help="Build Section 112A 31-Jan-2018 grandfathering FMV Parquet from local NSE/BSE Bhavcopies",
    )
    p_fmv.add_argument("--trade-date", default="2018-01-31", help="Grandfathering trade date YYYY-MM-DD (default: 2018-01-31)")

    # 15. build-iv-surface
    p_iv = sub.add_parser(
        "build-iv-surface",
        help="Build deterministic EOD IV surface (ATM IV, 25d skew, PCR OI, Max Pain) from local F&O Parquets",
    )
    p_iv.add_argument("--year", type=int, default=None, help="Optional F&O year to build (default: all available years)")
    p_iv.add_argument("--risk-free-rate", type=float, default=0.065, help="Risk-free rate for Black-Scholes IV (default: 0.065)")

    # 16. sync-mwpl
    p_mwpl = sub.add_parser(
        "sync-mwpl",
        help="Sync official NSE F&O Market-Wide Position Limits (MWPL) and ban-list flags",
    )
    p_mwpl.add_argument("--trade-date", default=None, help="Optional ISO trade date YYYY-MM-DD for NSE MWPL")

    # 17. sync-rbi-wss
    p_wss = sub.add_parser(
        "sync-rbi-wss",
        help="Sync official RBI Weekly Statistical Supplement (Forex Reserves & M3 money supply)",
    )
    p_wss.add_argument("--as-of-date", default=None, help="Optional ISO as-of date YYYY-MM-DD for RBI WSS")

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    cfg = LakeConfig(root_dir=Path(args.data_dir).resolve())

    if args.cmd == "backfill":
        try:
            start_dt = date.fromisoformat(args.start)
            end_dt = date.fromisoformat(args.end) if args.end else today_ist()
        except ValueError as exc:
            parser.error(f"Invalid ISO date: {exc}")
        if start_dt > end_dt:
            parser.error(f"--start ({start_dt}) must not be after --end ({end_dt})")
        selected_datasets: set[str] | None = None
        if args.datasets:
            selected_datasets = {d.strip().lower() for d in args.datasets.split(",") if d.strip()}
            unknown = sorted(selected_datasets - BACKFILL_DATASETS)
            if unknown:
                parser.error(
                    f"Unknown --datasets value(s): {', '.join(unknown)}. "
                    f"Valid choices: {', '.join(sorted(BACKFILL_DATASETS))}"
                )
        asyncio.run(
            run_backfill(
                cfg,
                start_dt,
                end_dt,
                args.include_fo,
                args.amfi_history,
                force=args.force,
                datasets=selected_datasets,
            )
        )
        print_status(cfg)
    elif args.cmd == "daily":
        asyncio.run(run_daily_update(cfg, args.lookback_days, include_fo=not args.no_fo))
        print_status(cfg)
    elif args.cmd == "xbrl":
        syms = [s.strip() for s in args.symbols.split(",") if s.strip()]
        scrips = [s.strip() for s in args.bse_scrips.split(",") if s.strip()]
        asyncio.run(
            run_xbrl_sync(
                cfg,
                syms,
                scrips,
                args.all_market,
                args.limit,
                force=args.force,
                upgrade_sparse=args.upgrade_sparse,
                comprehensive=args.comprehensive,
            )
        )
        print_status(cfg)
    elif args.cmd == "financials":
        fin_df = asyncio.run(run_financials(cfg, args.symbol, comprehensive=args.comprehensive))
        if args.as_json:
            print(fin_df.to_json(orient="records", date_format="iso"))
        elif fin_df.empty:
            print(f"No XBRL financial statements found for {args.symbol.strip().upper()}.")
        else:
            preview_cols = [
                c for c in (
                    "Symbol", "PeriodEnd", "PeriodType", "NatureOfReport",
                    "Sales_Cr", "NetProfit_Cr", "BasicEPS_Rs",
                    "EquityCapital_Cr", "Reserves_Cr", "Borrowings_Cr", "TotalAssets_Cr", "CFO_Cr", "OperatingCashFlow_Cr", "FCF_Cr",
                )
                if c in fin_df.columns
            ]
            print(fin_df[preview_cols].to_string(index=False) if preview_cols else fin_df.to_string(index=False))
    elif args.cmd == "pre2016-nse":
        syms = [s.strip() for s in args.symbols.split(",") if s.strip()]
        asyncio.run(run_pre2016_nse(cfg, syms, args.start_year, args.end_year))
        print_status(cfg)
    elif args.cmd == "seed-cloud":
        asyncio.run(run_seed_cloud(cfg, args.start_year, args.end_year, args.limit))
        print_status(cfg)
    elif args.cmd == "doctor":
        doc = LakeDoctor(cfg)
        report = doc.run_full_check_and_repair()
        quality = doc.audit_data_quality()
        print("Doctor Repair Summary:", report)
        print("Doctor Quality Audit:", {k: v for k, v in quality.items() if k != "jump_examples"})
        print_status(cfg)
        if args.strict and (quality["vwap_unit_anomalies"] > 0 or quality["likely_missing_actions"] > 0):
            sys.exit(1)
    elif args.cmd == "audit":
        report = LakeDoctor(cfg).audit_completeness(start_year=args.start_year, end_year=args.end_year)
        if args.as_json:
            print(json.dumps(report, indent=2, default=str))
        else:
            print_audit_report(report)
        if args.strict and report["summary"]["p0_issue_count"] > 0:
            sys.exit(1)
    elif args.cmd == "status":
        print_status(cfg)
    elif args.cmd == "pull":
        stats = asyncio.run(
            pull_from_github_release(
                args.repo, cfg.root_dir, tag=args.tag, token=args.token,
                pattern=args.pattern, profile=args.profile,
            )
        )
        print("Sync Summary:", stats)
    elif args.cmd == "stage-release":
        prev_m = Path(args.prev_manifest).resolve() if args.prev_manifest else None
        prepare_release_staging(
            cfg.root_dir,
            Path(args.staging_dir).resolve(),
            previous_manifest_path=prev_m,
            tag=args.tag,
            strict=args.strict,
        )
    elif args.cmd == "prune-release":
        stg_d = Path(args.staging_dir).resolve() if args.staging_dir else None
        prune_retired_release_assets(cfg.root_dir, tag=args.tag, staging_dir=stg_d)
    elif args.cmd == "sync-wave6":
        try:
            as_of_dt = date.fromisoformat(args.as_of_date) if args.as_of_date else None
        except ValueError as exc:
            parser.error(f"Invalid --as-of-date: {exc}")
        mf_json_p = Path(args.mf_sources_json).resolve() if args.mf_sources_json else None
        summary = asyncio.run(
            run_sync_wave6(
                cfg,
                as_of_date=as_of_dt,
                iv_year=args.iv_year,
                risk_free_rate=args.risk_free_rate,
                disclosure_month=args.disclosure_month,
                mf_sources_json=mf_json_p,
            )
        )
        print("Wave 6 Sync Summary:", json.dumps(summary))
    elif args.cmd == "sync-macro-wave6":
        try:
            as_of_dt = date.fromisoformat(args.as_of_date) if args.as_of_date else None
        except ValueError as exc:
            parser.error(f"Invalid --as-of-date: {exc}")
        summary = asyncio.run(run_sync_macro_wave6(cfg, as_of_date=as_of_dt))
        print("Wave 6 Macro Sync Summary:", json.dumps(summary))
    elif args.cmd == "sync-mf-ter":
        try:
            as_of_dt = date.fromisoformat(args.as_of_date) if args.as_of_date else None
        except ValueError as exc:
            parser.error(f"Invalid --as-of-date: {exc}")
        rows = asyncio.run(run_sync_mf_ter(cfg, as_of_date=as_of_dt))
        print(f"AMFI TER rows synced: {rows}")
    elif args.cmd == "build-fmv-2018":
        try:
            td = date.fromisoformat(args.trade_date)
        except ValueError as exc:
            parser.error(f"Invalid --trade-date: {exc}")
        rows = run_build_fmv_2018(cfg, trade_date=td)
        print(f"Section 112A FMV rows built: {rows}")
    elif args.cmd == "build-iv-surface":
        rows = run_build_iv_surface(cfg, year=args.year, risk_free_rate=args.risk_free_rate)
        print(f"EOD IV Surface rows built: {rows}")
    elif args.cmd == "sync-mwpl":
        try:
            td = date.fromisoformat(args.trade_date) if args.trade_date else None
        except ValueError as exc:
            parser.error(f"Invalid --trade-date: {exc}")
        rows = asyncio.run(run_sync_mwpl(cfg, trade_date=td))
        print(f"NSE F&O MWPL rows synced: {rows}")
    elif args.cmd == "sync-rbi-wss":
        try:
            as_of_dt = date.fromisoformat(args.as_of_date) if args.as_of_date else None
        except ValueError as exc:
            parser.error(f"Invalid --as-of-date: {exc}")
        rows = asyncio.run(run_sync_rbi_wss(cfg, as_of_date=as_of_dt))
        print(f"RBI WSS macro rows synced: {rows}")


if __name__ == "__main__":
    main()
