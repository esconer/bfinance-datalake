from __future__ import annotations

import io
import json
import logging
import os
import threading
import time
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

from datalake.corporate_actions_seed import get_seed_actions
from datalake.engine import (
    UnifiedLakeEngine,
    _canonicalize_fo_instrument_type,
    _escape_sql_literal,
    _sanitize_participant_df,
    _to_naive_timestamp,
)

try:
    import duckdb
    HAS_DUCKDB = True
except ImportError:
    duckdb = None  # type: ignore
    HAS_DUCKDB = False

try:
    import httpx
    HAS_HTTPX = True
except ImportError:
    httpx = None  # type: ignore
    HAS_HTTPX = False

logger = logging.getLogger("datalake.remote")


class RemoteLakeClient:
    """
    Zero-disk (or hybrid-cached) network client that queries GitHub Release Parquet files
    directly over HTTPS using DuckDB `httpfs` HTTP Byte-Range requests.
    """

    def __init__(
        self,
        repo: str,
        tag: str = "datalake-latest",
        token: str | None = None,
        load_httpfs: bool = True,
        cache_dir: Path | str | None = None,
        use_pack: bool = True,
    ):
        if not HAS_DUCKDB:
            raise RuntimeError("Install duckdb (`uv add duckdb`) for zero-disk HTTP Range Parquet queries.")
        self.repo = repo.strip("/")
        self.tag = tag
        self.token = token or os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
        self.base_url = f"https://github.com/{self.repo}/releases/download/{tag}"
        self.con = duckdb.connect(":memory:")
        self._lock = threading.Lock()
        self.cache_dir = Path(cache_dir).expanduser().resolve() if cache_dir else None
        if self.cache_dir:
            self.cache_dir.mkdir(parents=True, exist_ok=True)

        self.use_pack = use_pack
        self._httpfs_loaded = False
        self._cdn_url_cache: dict[str, tuple[float, str]] = {}
        self._compacted_bounds_cache: dict[str, tuple[int, int] | None] | None = None
        self._dossier_cache: dict[str, dict[str, pd.DataFrame]] = {}
        self._slice_mem_cache: dict[tuple[str, int, int], pd.DataFrame] = {}
        self._screener_df_cache: pd.DataFrame | None = None
        self._fo_max_date_cache: dict[str, str] = {}
        self._manifest_cache: dict[str, Any] | None = None
        self._mf_latest_cache: pd.DataFrame | None = None

        # IMPORTANT: Do NOT set Authorization on _http_pool default headers, because
        # objects.githubusercontent.com (Azure CDN) returns 403 if Bearer auth is sent with ?sig= SAS URLs.
        self._http_pool = (
            httpx.Client(
                headers={"User-Agent": "bfinance-datalake/0.2.0"},
                follow_redirects=False,
                timeout=httpx.Timeout(connect=3.0, read=15.0, write=10.0, pool=5.0),
                transport=httpx.HTTPTransport(local_address="0.0.0.0", retries=2),
                limits=httpx.Limits(max_keepalive_connections=16, max_connections=24),
            )
            if HAS_HTTPX
            else None
        )

        if load_httpfs:
            self._ensure_httpfs()

    def close(self) -> None:
        """Close pooled HTTP connections and DuckDB in-memory handle."""
        if self._http_pool is not None:
            try:
                self._http_pool.close()
            except Exception:
                pass
            self._http_pool = None
        if self.con is not None:
            try:
                self.con.close()
            except Exception:
                pass
            self.con = None

    def __enter__(self) -> RemoteLakeClient:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def _ensure_httpfs(self) -> None:
        with self._lock:
            if self._httpfs_loaded:
                return
            self._httpfs_loaded = True
            try:
                self.con.execute("LOAD httpfs;")
            except Exception:
                try:
                    self.con.execute("INSTALL httpfs; LOAD httpfs;")
                except Exception as exc:
                    logger.warning("Could not load DuckDB httpfs extension: %s", exc)

            for stmt in (
                "SET enable_http_metadata_cache=true;",
                "SET parquet_metadata_cache=true;",
                "SET http_keep_alive=true;",
                "SET http_retries=3;",
            ):
                try:
                    self.con.execute(stmt)
                except Exception:
                    pass

            if self.token:
                try:
                    self.con.execute(
                        "CREATE OR REPLACE SECRET gh_token (TYPE HTTP, SCOPE 'https://github.com', EXTRA_HTTP_HEADERS MAP {'Authorization': ?});",
                        [f"Bearer {self.token}"],
                    )
                except Exception:
                    pass

    def _asset_url(self, folder: str, filename: str) -> str:
        return f"{self.base_url}/{folder}__{filename}"

    def _resolve_cdn_url(self, gh_url: str) -> str:
        """
        Resolve GitHub Release 302 redirect to direct CDN URL (cached 10 min).
        Uses GET with `Range: bytes=0-0` (no redirect) so GitHub signs the CDN URL for GET, not HEAD.
        """
        if self.repo == "user/bfinance-datalake":
            return gh_url
        now = time.monotonic()
        cached = self._cdn_url_cache.get(gh_url)
        if cached and (now - cached[0]) < 600.0:
            return cached[1]

        req_headers = {"Range": "bytes=0-0"}
        if self.token:
            req_headers["Authorization"] = f"Bearer {self.token}"

        if self._http_pool is not None:
            try:
                resp = self._http_pool.get(gh_url, headers=req_headers, follow_redirects=False)
                if resp.status_code in (301, 302, 303, 307, 308):
                    cdn_url = resp.headers.get("Location") or resp.headers.get("location")
                    if cdn_url:
                        self._cdn_url_cache[gh_url] = (now, cdn_url)
                        return cdn_url
                if resp.status_code == 404:
                    self._cdn_url_cache[gh_url] = (now, "")
                    return ""
            except Exception:
                pass
            return gh_url

        class _NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):
                return None

        req = urllib.request.Request(gh_url, headers=req_headers, method="GET")
        opener = urllib.request.build_opener(_NoRedirect)
        try:
            opener.open(req, timeout=15.0)
        except urllib.error.HTTPError as e:
            if e.code in (301, 302, 303, 307, 308):
                cdn_url = e.headers.get("Location")
                if cdn_url:
                    self._cdn_url_cache[gh_url] = (now, cdn_url)
                    return cdn_url
            if e.code == 404:
                self._cdn_url_cache[gh_url] = (now, "")
                return ""
        except Exception:
            pass
        return gh_url

    def _resolve_cdn_urls_parallel(self, gh_urls: list[str]) -> list[str]:
        if len(gh_urls) <= 1:
            return [self._resolve_cdn_url(u) for u in gh_urls]
        with ThreadPoolExecutor(max_workers=min(12, len(gh_urls))) as pool:
            return list(pool.map(self._resolve_cdn_url, gh_urls))

    def _load_manifest(self) -> dict | None:
        """Fetch and cache `manifest.json` once per client session."""
        if self._manifest_cache is not None:
            return self._manifest_cache
        manifest_url = f"{self.base_url}/manifest.json"
        try:
            cdn_m_url = self._resolve_cdn_url(manifest_url)
            if cdn_m_url:
                if self._http_pool is not None:
                    r = self._http_pool.get(cdn_m_url, follow_redirects=True)
                    if r.status_code == 200:
                        self._manifest_cache = r.json()
                else:
                    headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
                    req = urllib.request.Request(cdn_m_url, headers=headers)
                    with urllib.request.urlopen(req, timeout=5.0) as resp:
                        if resp.status == 200:
                            self._manifest_cache = json.loads(resp.read().decode("utf-8"))
        except Exception:
            pass
        return self._manifest_cache

    def _get_compacted_bounds(self, exchange: str) -> tuple[int, int] | None:
        """Check manifest.json once per session to see if compacted__{exch}_cm_hist.parquet is published."""
        if self._compacted_bounds_cache is None:
            self._compacted_bounds_cache = {}
            m = self._load_manifest()
            if m:
                comp = m.get("compacted_files", {})
                for k, meta in comp.items():
                    try:
                        self._compacted_bounds_cache[k] = (int(meta["min_year"]), int(meta["max_year"]))
                    except Exception:
                        pass
        asset_name = f"compacted__{exchange.lower()}_cm_hist.parquet"
        return self._compacted_bounds_cache.get(asset_name)

    def _equity_urls_for_range(self, exchange: str, start_year: int, end_year: int) -> list[str]:
        """
        Return minimal set of Parquet URLs for [start_year..end_year].
        If compacted history bundle exists and >1 historical year is requested, uses
        `compacted__{exch}_cm_hist.parquet` + `equities__{exch}_cm_{current_year}.parquet` (2 files instead of 32).
        """
        exch = exchange.lower()
        prefix = f"{exch}_cm_"
        bounds = self._get_compacted_bounds(exch)
        if bounds is not None:
            c_min, c_max = bounds
            hist_years_requested = min(end_year, c_max) - max(start_year, c_min) + 1
            if hist_years_requested >= 2:
                raw_urls = [
                    self._asset_url("equities", f"{prefix}{yr}.parquet")
                    for yr in range(start_year, min(end_year + 1, c_min))
                ]
                raw_urls.append(self._asset_url("compacted", f"{prefix}hist.parquet"))
                for yr in range(max(start_year, c_max + 1), end_year + 1):
                    raw_urls.append(self._asset_url("equities", f"{prefix}{yr}.parquet"))
                return [u for u in self._resolve_cdn_urls_parallel(raw_urls) if u]

        raw_urls = [self._asset_url("equities", f"{prefix}{yr}.parquet") for yr in range(start_year, end_year + 1)]
        return [u for u in self._resolve_cdn_urls_parallel(raw_urls) if u]

    @staticmethod
    def _clean_sym(symbol: str) -> str:
        s = str(symbol).strip().upper()
        for pfx in ("NSE:", "BSE:"):
            if s.startswith(pfx):
                s = s[len(pfx):].strip()
        for sfx in (".NS", ".BO", ".NSE", ".BSE"):
            if s.endswith(sfx):
                s = s[:-len(sfx)].strip()
        return s

    @staticmethod
    def _detect_exchange(symbol: str, default_exchange: str = "NSE") -> str:
        s = str(symbol).strip().upper()
        if s.endswith((".BO", ".BSE")) or s.startswith("BSE:"):
            return "BSE"
        if s.endswith((".NS", ".NSE")) or s.startswith("NSE:"):
            return "NSE"
        if s in ("SENSEX", "BANKEX", "SENSEX50", "^BSESN"):
            return "BSE"
        return default_exchange.upper()

    def _parse_symbol_and_exchange(self, symbol: str, exchange: str | None = None) -> tuple[str, str, bool]:
        """
        Returns `(clean_symbol, target_exchange, is_explicit_exchange)`.
        - 'RELIANCE'       -> ('RELIANCE', 'NSE', False)
        - 'RELIANCE.NS'    -> ('RELIANCE', 'NSE', True)
        - 'RELIANCE.BO'    -> ('RELIANCE', 'BSE', True)
        - '500325.BO'      -> ('500325',   'BSE', True)
        - 'BSE:500325'     -> ('500325',   'BSE', True)
        - '500325'         -> ('500325',   'BSE' if BSE-only or httpfs-only, else 'NSE', False)
        """
        raw = str(symbol).strip().upper()
        clean = self._clean_sym(raw)

        if exchange is not None:
            return clean, exchange.strip().upper(), True
        if raw.endswith((".BO", ".BSE")) or raw.startswith("BSE:"):
            return clean, "BSE", True
        if raw.endswith((".NS", ".NSE")) or raw.startswith("NSE:"):
            return clean, "NSE", True
        if clean in ("SENSEX", "BANKEX", "SENSEX50", "^BSESN"):
            return ("SENSEX" if clean == "^BSESN" else clean), "BSE", True

        if clean.isdigit() and len(clean) == 6:
            nse_idx = self._load_ticker_index("NSE") if self.use_pack else None
            if nse_idx and clean in nse_idx.get("bse_to_symbol", {}):
                return clean, "NSE", False
            return clean, "BSE", False

        if len(clean) == 12 and clean.startswith(("INE", "INF")):
            nse_idx = self._load_ticker_index("NSE") if self.use_pack else None
            if nse_idx and clean not in nse_idx.get("isin_to_symbol", {}):
                bse_idx = self._load_ticker_index("BSE") if self.use_pack else None
                if bse_idx and clean in bse_idx.get("isin_to_symbol", {}):
                    return clean, "BSE", False

        return clean, "NSE", False

    def _resolve_for_exchange(self, symbol: str, exchange: str) -> str:
        """
        Resolves any input (NSE Symbol, old alias, 6-digit BSE ScripCode, or ISIN)
        to the target key for `exchange` ('RELIANCE' for NSE, '500325' for BSE).
        """
        sym = self._clean_sym(symbol)
        exch = exchange.upper()
        idx_data = self._load_ticker_index(exch) or self._load_ticker_index("NSE")
        if not idx_data:
            return sym

        if exch == "NSE":
            return (
                idx_data.get("aliases", {}).get(sym)
                or idx_data.get("bse_to_symbol", {}).get(sym)
                or idx_data.get("isin_to_symbol", {}).get(sym)
                or sym
            )
        bse_idx = self._load_ticker_index("BSE") or {}
        if sym in bse_idx.get("tickers", {}):
            return sym
        if sym in bse_idx.get("aliases", {}):
            return bse_idx["aliases"][sym]
        if sym in bse_idx.get("isin_to_symbol", {}):
            return bse_idx["isin_to_symbol"][sym]
        nse_idx = self._load_ticker_index("NSE") or {}
        canon_nse = nse_idx.get("aliases", {}).get(sym, sym)
        meta = nse_idx.get("tickers", {}).get(canon_nse, {}).get("meta", {})
        if meta.get("bse_code"):
            return str(meta["bse_code"])
        return sym

    def _all_aliases_for_symbol(self, symbol: str, exchange: str = "NSE") -> list[str]:
        """Return canonical symbol plus all historical rename aliases mapping to it."""
        clean = self._clean_sym(symbol)
        exch = exchange.upper()
        canon = self._resolve_for_exchange(clean, exch)
        out: list[str] = [canon]
        if clean not in out:
            out.append(clean)
        idx_data = self._load_ticker_index(exch) if self.use_pack else None
        if not idx_data and exch == "NSE":
            idx_data = getattr(self, "_ticker_index", None)
        if idx_data:
            for alias, target in idx_data.get("aliases", {}).items():
                if target == canon and alias not in out:
                    out.append(alias)
        return out

    def _fo_aliases(self, symbol: str) -> list[str]:
        sym = self._clean_sym(symbol)
        if sym == "NIFTY":
            return ["NIFTY", "S&P CNX NIFTY", "CNX NIFTY"]
        if sym == "BANKNIFTY":
            return ["BANKNIFTY", "CNX BANK", "BANK NIFTY"]
        if sym in ("NIFTYIT", "CNXIT", "CNX IT"):
            return ["NIFTYIT", "CNX IT", "CNXIT"]
        if sym in ("NIFTYMID50", "NFTYMCAP50"):
            return ["NIFTYMID50", "NFTYMCAP50"]
        return self._all_aliases_for_symbol(sym, "NSE")

    @staticmethod
    def _select_clause(columns: list[str] | None) -> str:
        if not columns:
            return "*"
        safe_cols = [f'"{c.replace(chr(34), "")}"' for c in columns]
        return ", ".join(safe_cols)

    def _load_ticker_index(self, exchange: str = "NSE") -> dict | None:
        """Fetch and cache `by_ticker__{exch}_index.json` once per client session (with 1-hour local disk cache)."""
        with self._lock:
            exch = exchange.lower()
            if exch == "nse" and getattr(self, "_ticker_index_loaded", False):
                return getattr(self, "_ticker_index", None)
            cache_attr = f"_ticker_index_{exch}"
            loaded_attr = f"_ticker_index_loaded_{exch}"
            if getattr(self, loaded_attr, False):
                return getattr(self, cache_attr, None)

            setattr(self, loaded_attr, True)
            setattr(self, cache_attr, None)
            if exch == "nse":
                self._ticker_index_loaded = True
                self._ticker_index = None

            # Local disk cache check with 1-hour TTL
            import tempfile
            tmp_cache_dir = self.cache_dir or (Path(tempfile.gettempdir()) / "bfinance_datalake_cache")
            tmp_cache_dir.mkdir(parents=True, exist_ok=True)
            local_idx_file = tmp_cache_dir / f"{self.repo.replace('/', '__')}_{self.tag}_by_ticker__{exch}_index.json"

            if local_idx_file.exists() and (time.time() - local_idx_file.stat().st_mtime) < 3600:
                try:
                    data = json.loads(local_idx_file.read_text(encoding="utf-8"))
                    setattr(self, cache_attr, data)
                    if exch == "nse":
                        self._ticker_index = data
                    return data
                except Exception:
                    pass

            idx_url = self._resolve_cdn_url(f"{self.base_url}/by_ticker__{exch}_index.json")
            try:
                data = None
                if self._http_pool is not None:
                    resp = self._http_pool.get(idx_url, follow_redirects=True)
                    if resp.status_code == 200:
                        data = resp.json()
                else:
                    headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
                    req = urllib.request.Request(idx_url, headers=headers)
                    with urllib.request.urlopen(req, timeout=5.0) as resp:
                        if resp.status == 200:
                            data = json.loads(resp.read().decode("utf-8"))

                if data is not None:
                    setattr(self, cache_attr, data)
                    if exch == "nse":
                        self._ticker_index = data
                    try:
                        local_idx_file.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
                    except Exception:
                        pass
            except Exception as exc:
                logger.debug("Per-ticker %s index not available, falling back to DuckDB httpfs: %s", exch, exc)
            return getattr(self, cache_attr, None)

    def _fetch_pack_slice(self, pack_filename: str, offset: int, length: int) -> pd.DataFrame:
        """Fetch a single ticker's exact byte range (`Range: bytes=start-end`) with in-memory & disk caching."""
        mem_key = (pack_filename, offset, length)
        if mem_key in self._slice_mem_cache:
            return self._slice_mem_cache[mem_key].copy()

        is_immutable_hist = "hist.pack" in pack_filename
        if self.cache_dir and is_immutable_hist:
            cache_file = self.cache_dir / f"{pack_filename}_{offset}_{length}.parquet"
            if cache_file.exists():
                try:
                    df = pd.read_parquet(cache_file)
                    self._slice_mem_cache[mem_key] = df
                    return df.copy()
                except Exception:
                    pass

        cdn_url = self._resolve_cdn_url(f"{self.base_url}/{pack_filename}")
        end_byte = offset + length - 1
        headers = {"Range": f"bytes={offset}-{end_byte}"}
        if self._http_pool is not None:
            resp = self._http_pool.get(cdn_url, headers=headers, follow_redirects=True)
            raw_bytes = resp.content
        else:
            if self.token:
                headers["Authorization"] = f"Bearer {self.token}"
            req = urllib.request.Request(cdn_url, headers=headers)
            with urllib.request.urlopen(req, timeout=15.0) as resp:
                raw_bytes = resp.read()

        df = pd.read_parquet(io.BytesIO(raw_bytes))
        self._slice_mem_cache[mem_key] = df
        if self.cache_dir and is_immutable_hist and not df.empty:
            try:
                cache_file = self.cache_dir / f"{pack_filename}_{offset}_{length}.parquet"
                df.to_parquet(cache_file, compression="zstd", index=False)
            except Exception:
                pass
        return df.copy()

    def _resolve_remote_symbol(self, symbol_or_code: str, exchange: str = "NSE") -> str:
        """Resolve NSE symbol, old alias, BSE 6-digit code, or 12-char ISIN via `by_ticker__{exch}_index.json`."""
        s = self._clean_sym(symbol_or_code)
        idx_data = self._load_ticker_index(exchange)
        if not idx_data:
            return s
        if s in idx_data.get("aliases", {}):
            return idx_data["aliases"][s]
        if s.isdigit() and s in idx_data.get("bse_to_symbol", {}):
            return idx_data["bse_to_symbol"][s]
        if len(s) == 12 and s.startswith(("INE", "INF")) and s in idx_data.get("isin_to_symbol", {}):
            return idx_data["isin_to_symbol"][s]
        return s

    @staticmethod
    def _apply_pack_actions(df: pd.DataFrame, actions_list: list[list], auto_adjust: bool = False) -> pd.DataFrame:
        """Vectorized in-memory OHLCV adjustment using compact action tuples `[ex_date, div, split_mult]`."""
        import numpy as np
        if df.empty:
            return df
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

        post_window_split = 1.0
        if actions_list:
            trading_dates = out["Date"].to_numpy()
            min_dt, max_dt = trading_dates[0], trading_dates[-1]
            for ex_str, div_val, split_val in actions_list:
                ex_dt = _to_naive_timestamp(ex_str).to_datetime64()
                dv = float(div_val) if pd.notna(div_val) else 0.0
                sv = float(split_val) if pd.notna(split_val) else 1.0
                valid_sv = np.isfinite(sv) and sv > 0.0 and sv != 1.0
                if min_dt <= ex_dt <= max_dt:
                    idx = int(np.searchsorted(trading_dates, ex_dt, side="left"))
                    if 0 <= idx < len(out):
                        if np.isfinite(dv) and dv > 0.0:
                            out.loc[idx, "Dividends"] += dv
                        if valid_sv:
                            cur_s = out.loc[idx, "Stock Splits"]
                            out.loc[idx, "Stock Splits"] = sv if cur_s == 0.0 else cur_s * sv
                elif ex_dt > max_dt and valid_sv:
                    post_window_split /= sv

        raw_split = out["Stock Splits"].replace(0.0, 1.0).to_numpy(dtype=float)
        split_mult = np.where(np.isfinite(raw_split) & (raw_split > 0.0), raw_split, 1.0)
        rev_cum_splits = np.cumprod(split_mult[::-1])[::-1]
        cum_split = np.ones(len(out), dtype=float)
        if len(out) > 1:
            cum_split[:-1] = 1.0 / rev_cum_splits[1:]
        cum_split *= post_window_split

        raw_cum_split = cum_split.copy()
        is_already_adj = np.zeros(len(out), dtype=bool)
        if "PrevClose" in out.columns and "TurnoverValue" in out.columns:
            is_already_adj = (out["PrevClose"].isna() & out["TurnoverValue"].isna()).to_numpy()
            cum_split = np.where(is_already_adj, 1.0, cum_split)

        close_arr = pd.to_numeric(out["Close"], errors="coerce").to_numpy(dtype=float)
        div_arr = out["Dividends"].to_numpy(dtype=float)
        div_step = np.ones(len(out), dtype=float)
        if len(out) > 1:
            prev_close = close_arr[:-1]
            ex_divs = div_arr[1:]
            eff_divs = np.where(is_already_adj[:-1], ex_divs * raw_cum_split[:-1], ex_divs)
            valid = (eff_divs > 0.0) & (prev_close > 0.0) & (eff_divs < prev_close)
            step = np.ones(len(out) - 1, dtype=float)
            step[valid] = 1.0 - (eff_divs[valid] / prev_close[valid])

            # Match OHLCVAdjuster demerger / special pre-open PrevClose adjustment
            if "PrevClose" in out.columns:
                prev_c_col = pd.to_numeric(out["PrevClose"], errors="coerce").to_numpy(dtype=float)[1:]
                days_diff = out["Date"].diff().dt.days.to_numpy()[1:]
                if "Series" in out.columns:
                    s_arr = out["Series"].astype(str).str.strip().to_numpy()
                    same_series = s_arr[1:] == s_arr[:-1]
                else:
                    same_series = np.ones(len(out) - 1, dtype=bool)
                with np.errstate(divide="ignore", invalid="ignore"):
                    ratio = np.where(prev_close > 0.0, prev_c_col / prev_close, 1.0)
                unexplained_gap = (
                    (split_mult[1:] == 1.0)
                    & (div_arr[1:] == 0.0)
                    & (prev_c_col > 0.0)
                    & (prev_close > 0.0)
                    & (days_diff <= 7)
                    & same_series
                    & (ratio > 0.10)
                    & (ratio < 0.985)
                )
                if unexplained_gap.any():
                    step[unexplained_gap] *= ratio[unexplained_gap]

            div_step[:-1] = np.cumprod(step[::-1])[::-1]

        total_factor = cum_split * div_step
        out["Adj Close"] = np.round(close_arr * total_factor, 4)
        if auto_adjust:
            for col in ("Open", "High", "Low", "Close", "Last", "PrevClose"):
                if col in out.columns:
                    out[col] = np.round(pd.to_numeric(out[col], errors="coerce") * total_factor, 4)
            safe_split = np.where(cum_split > 0.0, cum_split, np.nan)
            for vcol in ("Volume", "DeliverableQty"):
                if vcol in out.columns:
                    out[vcol] = (pd.to_numeric(out[vcol], errors="coerce") / safe_split).round()
            out["Dividends"] = np.round(out["Dividends"] * cum_split, 4)
        return out

    def _resolve_nse_symbol_for_bse(
        self,
        sym: str,
        bse_canon_key: str | None = None,
        bse_entry: dict | None = None,
        isin: str | None = None,
    ) -> str | None:
        """Resolve the corresponding NSE symbol for a BSE scrip via bse_to_symbol, ISIN, or pack metadata."""
        nse_idx = self._load_ticker_index("NSE")
        if nse_idx:
            b2s = nse_idx.get("bse_to_symbol", {})
            i2s = nse_idx.get("isin_to_symbol", {})
            aliases = nse_idx.get("aliases", {})
            tickers = nse_idx.get("tickers", {})
            for code in (bse_canon_key, sym):
                if code and code in b2s:
                    return str(b2s[code])
            meta = (bse_entry or {}).get("meta", {}) if isinstance(bse_entry, dict) else {}
            cand_isin = isin or meta.get("isin")
            if cand_isin:
                cand_isin_u = str(cand_isin).strip().upper()
                if cand_isin_u in i2s:
                    return str(i2s[cand_isin_u])
            meta_sym = meta.get("symbol")
            if meta_sym:
                ms = str(meta_sym).strip().upper()
                if ms in aliases:
                    return str(aliases[ms])
                if ms in tickers:
                    return ms
            if sym and not sym.isdigit():
                if sym in aliases:
                    return str(aliases[sym])
                if sym in tickers:
                    return sym
        meta = (bse_entry or {}).get("meta", {}) if isinstance(bse_entry, dict) else {}
        if meta.get("symbol"):
            return str(meta["symbol"]).strip().upper()
        if sym and not sym.isdigit():
            return sym
        return None

    @staticmethod
    def _extract_missing_nse_splits(
        nse_act: pd.DataFrame,
        existing_split_dates: pd.DatetimeIndex,
        tolerance_days: int = 5,
    ) -> list[tuple[pd.Timestamp, float]]:
        """Extract NSE split/bonus (ExDate, ShareMultiplier) pairs missing from BSE within +/-tolerance_days."""
        import numpy as np
        if nse_act is None or nse_act.empty:
            return []
        ex_col = "ExDate" if "ExDate" in nse_act.columns else (
            "ExDate_1" if "ExDate_1" in nse_act.columns else (
                "exDate" if "exDate" in nse_act.columns else None
            )
        )
        if not ex_col or "ShareMultiplier" not in nse_act.columns:
            return []
        ex_dts = pd.to_datetime(nse_act[ex_col], errors="coerce").dt.normalize()
        sm_vals = pd.to_numeric(nse_act["ShareMultiplier"], errors="coerce")
        valid = ex_dts.notna() & np.isfinite(sm_vals) & (sm_vals > 0.0) & (sm_vals != 1.0)
        if not valid.any():
            return []
        tol = pd.Timedelta(days=tolerance_days)
        by_date: dict[pd.Timestamp, float] = {}
        for dt, sm in zip(ex_dts[valid], sm_vals[valid]):
            if len(existing_split_dates) > 0 and (abs(existing_split_dates - dt) <= tol).any():
                continue
            by_date[dt] = by_date.get(dt, 1.0) * float(sm)
        return sorted(by_date.items(), key=lambda x: x[0])

    @staticmethod
    def _apply_missing_splits_to_precomputed_df(
        df: pd.DataFrame,
        missing_splits: list[tuple[pd.Timestamp, float]],
    ) -> pd.DataFrame:
        """Back-adjust precomputed Adj Close and populate Stock Splits for missing cross-exchange splits."""
        import numpy as np
        if df.empty or not missing_splits or "Date" not in df.columns:
            return df
        out = df.copy()
        out["Date"] = pd.to_datetime(out["Date"], errors="coerce").dt.normalize()
        out = out.dropna(subset=["Date"]).sort_values("Date").reset_index(drop=True)
        if out.empty:
            return out
        if "Stock Splits" not in out.columns:
            out["Stock Splits"] = 0.0
        trading_dates = out["Date"].to_numpy()
        min_dt, max_dt = trading_dates[0], trading_dates[-1]

        is_already_adj = np.zeros(len(out), dtype=bool)
        if "PrevClose" in out.columns and "TurnoverValue" in out.columns:
            is_already_adj = (out["PrevClose"].isna() & out["TurnoverValue"].isna()).to_numpy()

        adj_factor = np.ones(len(out), dtype=float)
        for ex_dt, sm in missing_splits:
            ex64 = np.array(ex_dt.to_datetime64(), dtype=trading_dates.dtype)
            if min_dt <= ex64 <= max_dt:
                idx = int(np.searchsorted(trading_dates, ex64, side="left"))
                if 0 <= idx < len(out):
                    cur_s = pd.to_numeric(out.loc[idx, "Stock Splits"], errors="coerce")
                    cur_s = 0.0 if pd.isna(cur_s) else float(cur_s)
                    out.loc[idx, "Stock Splits"] = sm if cur_s == 0.0 else cur_s * sm
                    if idx > 0:
                        adj_factor[:idx] /= sm
            elif ex64 > max_dt:
                adj_factor /= sm

        adj_factor = np.where(is_already_adj, 1.0, adj_factor)
        if "Adj Close" in out.columns:
            out["Adj Close"] = np.round(pd.to_numeric(out["Adj Close"], errors="coerce") * adj_factor, 4)
        return out

    def _try_pack_history(
        self,
        sym: str,
        start_year: int,
        end_year: int,
        exchange: str,
        columns: list[str] | None,
        auto_adjust: bool,
    ) -> pd.DataFrame | None:
        exch = exchange.lower()
        idx_data = self._load_ticker_index(exch)
        if idx_data is None:
            return None
        canon_key = (
            idx_data.get("aliases", {}).get(sym)
            or idx_data.get("bse_to_symbol", {}).get(sym)
            or idx_data.get("isin_to_symbol", {}).get(sym)
            or sym
        )
        entry = idx_data.get("tickers", {}).get(canon_key)
        if entry is None:
            return None

        cur_yr = int(idx_data.get("current_year", pd.Timestamp.now().year))
        tasks: list[tuple[str, int, int]] = []
        if start_year < cur_yr and "hist" in entry:
            tasks.append((f"by_ticker__{exch}_hist.pack", entry["hist"][0], entry["hist"][1]))
        if end_year >= cur_yr and "curr" in entry:
            tasks.append((f"by_ticker__{exch}_curr.pack", entry["curr"][0], entry["curr"][1]))
        if not tasks:
            return pd.DataFrame()

        frames = [self._fetch_pack_slice(*t) for t in tasks]

        # Apply current-year corporate action carry-back factor to hist.pack slice so 2025->2026 Adj Close is seamless
        if start_year < cur_yr and "hist" in entry and "hist_carry" in entry and frames:
            p_fac, s_fac = float(entry["hist_carry"][0]), float(entry["hist_carry"][1])
            h_df = frames[0].copy()
            if "Adj Close" in h_df.columns and p_fac != 1.0:
                h_df["Adj Close"] = (h_df["Adj Close"] * p_fac).round(4)
            if s_fac > 0.0 and s_fac != 1.0 and pd.notna(s_fac):
                for vcol in ("Volume", "DeliverableQty"):
                    if vcol in h_df.columns:
                        h_df[vcol] = (pd.to_numeric(h_df[vcol], errors="coerce") / s_fac).round()
            frames[0] = h_df

        df = pd.concat(frames, ignore_index=True)
        if not df.empty and "Date" in df.columns:
            max_dt = pd.to_datetime(df["Date"]).max()
            if pd.notna(max_dt):
                cache = getattr(self, "_fo_max_date_cache", {})
                cache[f"{exch}_{max_dt.year}"] = max_dt.strftime("%Y-%m-%d")
                self._fo_max_date_cache = cache
        if "actions" in entry and ("Adj Close" not in df.columns or df["Adj Close"].isna().all()):
            pack_actions = list(entry.get("actions", []))
            if exch == "bse":
                nse_sym = self._resolve_nse_symbol_for_bse(sym, canon_key, entry)
                if nse_sym:
                    try:
                        dos = self.dossier(nse_sym)
                        nse_act = dos.get("actions", pd.DataFrame())
                        existing_dts = pd.DatetimeIndex(
                            [
                                _to_naive_timestamp(a[0])
                                for a in pack_actions
                                if len(a) >= 3 and pd.notna(a[2]) and float(a[2]) not in (0.0, 1.0)
                            ]
                        )
                        for ex_dt, sm in self._extract_missing_nse_splits(nse_act, existing_dts):
                            pack_actions.append([ex_dt.strftime("%Y-%m-%d"), 0.0, sm])
                    except Exception:
                        pass
            seed_df = get_seed_actions(canon_key, exchange=exch.upper())
            if seed_df.empty and canon_key != sym:
                seed_df = get_seed_actions(sym, exchange=exch.upper())
            if not seed_df.empty:
                existing_dts = pd.DatetimeIndex(
                    [
                        _to_naive_timestamp(a[0])
                        for a in pack_actions
                        if len(a) >= 3 and pd.notna(a[2]) and float(a[2]) not in (0.0, 1.0)
                    ]
                )
                for ex_dt, sm in self._extract_missing_nse_splits(seed_df, existing_dts, tolerance_days=5):
                    pack_actions.append([ex_dt.strftime("%Y-%m-%d"), 0.0, sm])
            df = self._apply_pack_actions(df, pack_actions, auto_adjust=auto_adjust)
        else:
            if exch == "bse" and not df.empty and "Adj Close" in df.columns:
                nse_sym = self._resolve_nse_symbol_for_bse(sym, canon_key, entry)
                if nse_sym:
                    try:
                        dos = self.dossier(nse_sym)
                        nse_act = dos.get("actions", pd.DataFrame())
                        if not nse_act.empty:
                            existing_dts = pd.DatetimeIndex([])
                            if "Stock Splits" in df.columns and "Date" in df.columns:
                                sp_col = pd.to_numeric(df["Stock Splits"], errors="coerce").fillna(0.0)
                                mask_sp = (sp_col > 0.0) & (sp_col != 1.0)
                                if mask_sp.any():
                                    existing_dts = pd.DatetimeIndex(
                                        pd.to_datetime(df.loc[mask_sp, "Date"], errors="coerce").dropna().dt.normalize()
                                    )
                            missing = self._extract_missing_nse_splits(nse_act, existing_dts)
                            if missing:
                                df = self._apply_missing_splits_to_precomputed_df(df, missing)
                    except Exception:
                        pass
            if not df.empty and "Adj Close" in df.columns:
                seed_df = get_seed_actions(canon_key, exchange=exch.upper())
                if seed_df.empty and canon_key != sym:
                    seed_df = get_seed_actions(sym, exchange=exch.upper())
                if not seed_df.empty:
                    existing_dts = pd.DatetimeIndex([])
                    if "Stock Splits" in df.columns and "Date" in df.columns:
                        sp_col = pd.to_numeric(df["Stock Splits"], errors="coerce").fillna(0.0)
                        mask_sp = (sp_col > 0.0) & (sp_col != 1.0)
                        if mask_sp.any():
                            existing_dts = pd.DatetimeIndex(
                                pd.to_datetime(df.loc[mask_sp, "Date"], errors="coerce").dropna().dt.normalize()
                            )
                    missing_seed = self._extract_missing_nse_splits(seed_df, existing_dts, tolerance_days=5)
                    if missing_seed:
                        df = self._apply_missing_splits_to_precomputed_df(df, missing_seed)
            if auto_adjust and "Adj Close" in df.columns and "Close" in df.columns:
                ratio = (df["Adj Close"] / df["Close"].replace(0, float("nan"))).fillna(1.0)
                for c in ("Open", "High", "Low", "Close", "Last", "PrevClose"):
                    if c in df.columns:
                        df[c] = (df[c] * ratio).round(4)
                if "Stock Splits" in df.columns:
                    import numpy as np
                    raw_sp = pd.to_numeric(df["Stock Splits"], errors="coerce").fillna(0.0).replace(0.0, 1.0).to_numpy(dtype=float)
                    sp_arr = np.where(np.isfinite(raw_sp) & (raw_sp > 0.0), raw_sp, 1.0)
                    rev_cum = np.cumprod(sp_arr[::-1])[::-1]
                    cum_sp = np.ones(len(df), dtype=float)
                    if len(df) > 1:
                        cum_sp[:-1] = 1.0 / rev_cum[1:]
                    for vcol in ("Volume", "DeliverableQty"):
                        if vcol in df.columns:
                            df[vcol] = (pd.to_numeric(df[vcol], errors="coerce") / cum_sp).round()
                    if "Dividends" in df.columns:
                        df["Dividends"] = (pd.to_numeric(df["Dividends"], errors="coerce") * cum_sp).round(4)
        years = pd.to_datetime(df["Date"]).dt.year
        out = (
            df[(years >= start_year) & (years <= end_year)]
            .sort_values("Date")
            .reset_index(drop=True)
        )
        if columns:
            valid_cols = [c for c in columns if c in out.columns]
            if valid_cols:
                out = out[valid_cols]
        return out

    def history(
        self,
        symbol: str,
        start_year: int = 2024,
        end_year: int = 2026,
        exchange: str | None = None,
        columns: list[str] | None = None,
        auto_adjust: bool = True,
        use_pack: bool | None = None,
        start: str | date | None = None,
        end: str | date | None = None,
    ) -> pd.DataFrame:
        """
        Stream a single stock's OHLCV + Delivery over HTTPS from NSE or BSE.
        - `use_pack=True` (default): Uses per-ticker `.pack` byte range (~120 ms), with auto-fallback to DuckDB `httpfs`.
        - `use_pack=False`: Queries compacted/yearly `.parquet` files directly via DuckDB `httpfs`.
        """
        s_dt = _to_naive_timestamp(start) if start is not None else None
        e_dt = _to_naive_timestamp(end) if end is not None else None
        if s_dt is not None and e_dt is not None and s_dt > e_dt:
            return pd.DataFrame()
        if s_dt is not None:
            start_year = s_dt.year
        if e_dt is not None:
            end_year = e_dt.year

        sym, exch, is_explicit = self._parse_symbol_and_exchange(symbol, exchange)
        if start_year > end_year:
            start_year, end_year = end_year, start_year

        def _clip_dates(frame: pd.DataFrame) -> pd.DataFrame:
            if frame.empty or (s_dt is None and e_dt is None) or "Date" not in frame.columns:
                return frame
            dts = pd.to_datetime(frame["Date"]).dt.normalize()
            mask = pd.Series(True, index=frame.index)
            if s_dt is not None:
                mask &= dts >= s_dt
            if e_dt is not None:
                mask &= dts <= e_dt
            return frame[mask].reset_index(drop=True)

        should_use_pack = self.use_pack if use_pack is None else use_pack

        # 1. Fast Path: Per-Ticker Packfile (NSE or BSE)
        if should_use_pack:
            pack_df = self._try_pack_history(sym, start_year, end_year, exch, columns, auto_adjust)
            if pack_df is not None and not pack_df.empty:
                return _clip_dates(pack_df)
            # Auto-fallback to other exchange pack if not explicitly locked
            if not is_explicit:
                alt_exch = "BSE" if exch == "NSE" else "NSE"
                alt_df = self._try_pack_history(sym, start_year, end_year, alt_exch, columns, auto_adjust)
                if alt_df is not None and not alt_df.empty:
                    return _clip_dates(alt_df)
            if pack_df is not None:
                return _clip_dates(pack_df)

        # 2. DuckDB httpfs Path (Two-Tier Compacted or Yearly Parquet)
        df = self._httpfs_history(sym, start_year, end_year, exch, columns, auto_adjust)
        if df.empty and not is_explicit:
            alt_exch = "BSE" if exch == "NSE" else "NSE"
            df = self._httpfs_history(sym, start_year, end_year, alt_exch, columns, auto_adjust)
        return _clip_dates(df)

    def _httpfs_history(
        self,
        sym: str,
        start_year: int,
        end_year: int,
        exchange: str,
        columns: list[str] | None = None,
        auto_adjust: bool = False,
    ) -> pd.DataFrame:
        self._ensure_httpfs()
        exch = exchange.upper()
        target_key = self._resolve_for_exchange(sym, exch) if self.use_pack else sym
        sel = self._select_clause(columns if not auto_adjust else None)
        current_yr = pd.Timestamp.now().year

        if self.cache_dir and start_year < current_yr and columns is None and not auto_adjust:
            cache_file = self.cache_dir / f"{exch}_{target_key}_{start_year}_{min(end_year, current_yr - 1)}.parquet"
            if cache_file.exists():
                hist_df = pd.read_parquet(cache_file)
                if end_year >= current_yr:
                    cur_urls = self._equity_urls_for_range(exch, current_yr, end_year)
                    if cur_urls:
                        cur_sql = ", ".join(f"'{u}'" for u in cur_urls)
                        where_clause = "InstrumentId = ? OR Symbol = ?" if exch == "BSE" else "Symbol = ?"
                        params = [target_key, sym] if exch == "BSE" else [target_key]
                        cur_df = self._safe_query(
                            f"SELECT {sel} FROM read_parquet([{cur_sql}]) WHERE ({where_clause}) ORDER BY Date ASC",
                            params,
                        )
                        return pd.concat([hist_df, cur_df], ignore_index=True).sort_values("Date").reset_index(drop=True)
                return hist_df

        urls = self._equity_urls_for_range(exch, start_year, end_year)
        if not urls:
            return pd.DataFrame()
        url_list_sql = ", ".join(f"'{u}'" for u in urls)

        if exch == "BSE":
            query = f"""
                SELECT {sel}
                FROM read_parquet([{url_list_sql}])
                WHERE (InstrumentId = ? OR Symbol = ?)
                  AND EXTRACT(YEAR FROM CAST(Date AS DATE)) BETWEEN ? AND ?
                ORDER BY Date ASC
            """
            df = self._safe_query(query, [target_key, sym, start_year, end_year])
        else:
            aliases = self._all_aliases_for_symbol(sym, "NSE")
            placeholders = ", ".join(["?"] * len(aliases))
            query = f"""
                SELECT {sel}
                FROM read_parquet([{url_list_sql}])
                WHERE Symbol IN ({placeholders})
                  AND EXTRACT(YEAR FROM CAST(Date AS DATE)) BETWEEN ? AND ?
                ORDER BY Date ASC
            """
            df = self._safe_query(query, [*aliases, start_year, end_year])
            if not df.empty:
                df = UnifiedLakeEngine._dedup_nse_equity_series(df)
                df = df.sort_values("Date").drop_duplicates(subset=["Date"], keep="last").reset_index(drop=True)
            # If empty on NSE and user passed a 6-digit BSE code, auto-fallback to BSE httpfs
            if df.empty and sym.isdigit():
                return self._httpfs_history(sym, start_year, end_year, "BSE", columns, auto_adjust)

        if self.cache_dir and not df.empty and start_year < current_yr and columns is None and not auto_adjust:
            hist_end = min(end_year, current_yr - 1)
            cache_file = self.cache_dir / f"{exch}_{target_key}_{start_year}_{hist_end}.parquet"
            if not cache_file.exists():
                hist_slice = df[pd.to_datetime(df["Date"]).dt.year <= hist_end]
                if not hist_slice.empty:
                    hist_slice.to_parquet(cache_file, compression="zstd", index=False)

        if auto_adjust and not df.empty and "Close" in df.columns:
            act_df = self.corporate_actions(sym, exchange=exch, use_pack=False)
            actions_list: list[list] = []
            if not act_df.empty and "ExDate" in act_df.columns:
                for _, r in act_df.iterrows():
                    if pd.isna(r.get("ExDate")):
                        continue
                    div_v = r.get("DividendPerShareRs", 0.0)
                    sp_v = r.get("ShareMultiplier", 1.0)
                    div_v = 0.0 if pd.isna(div_v) else float(div_v)
                    sp_v = 1.0 if pd.isna(sp_v) else float(sp_v)
                    if div_v > 0 or sp_v != 1:
                        actions_list.append([
                            pd.Timestamp(r["ExDate"]).strftime("%Y-%m-%d"),
                            div_v,
                            sp_v,
                        ])
            if exch == "BSE":
                isin_val = None
                if "ISIN" in df.columns:
                    non_null_isins = df["ISIN"].dropna().astype(str).str.strip()
                    if not non_null_isins.empty:
                        isin_val = non_null_isins.iloc[-1]
                nse_sym = self._resolve_nse_symbol_for_bse(sym, target_key, isin=isin_val)
                if nse_sym:
                    try:
                        nse_act = self.corporate_actions(nse_sym, exchange="NSE", use_pack=False)
                        existing_dts = pd.DatetimeIndex(
                            [
                                _to_naive_timestamp(a[0])
                                for a in actions_list
                                if len(a) >= 3 and float(a[2]) not in (0.0, 1.0)
                            ]
                        )
                        for ex_dt, sm in self._extract_missing_nse_splits(nse_act, existing_dts):
                            actions_list.append([ex_dt.strftime("%Y-%m-%d"), 0.0, sm])
                    except Exception:
                        pass
            seed_df = get_seed_actions(target_key, exchange=exch)
            if seed_df.empty and target_key != sym:
                seed_df = get_seed_actions(sym, exchange=exch)
            if not seed_df.empty:
                existing_dts = pd.DatetimeIndex(
                    [
                        _to_naive_timestamp(a[0])
                        for a in actions_list
                        if len(a) >= 3 and float(a[2]) not in (0.0, 1.0)
                    ]
                )
                for ex_dt, sm in self._extract_missing_nse_splits(seed_df, existing_dts, tolerance_days=5):
                    actions_list.append([ex_dt.strftime("%Y-%m-%d"), 0.0, sm])
            df = self._apply_pack_actions(df, actions_list, auto_adjust=True)

        if columns and not df.empty:
            valid_cols = [c for c in columns if c in df.columns]
            if valid_cols:
                df = df[valid_cols]
        return df

    def download(
        self,
        symbols: list[str],
        start_year: int = 2024,
        end_year: int = 2026,
        exchange: str | None = None,
        columns: list[str] | None = None,
        use_pack: bool | None = None,
    ) -> pd.DataFrame:
        """Stream multiple symbols from NSE or BSE via Pack slices (for small lists) or vectorized DuckDB httpfs."""
        if not symbols:
            return pd.DataFrame()
        if start_year > end_year:
            start_year, end_year = end_year, start_year

        if exchange is None:
            nse_syms = [s for s in symbols if self._parse_symbol_and_exchange(s, None)[1] == "NSE"]
            bse_syms = [s for s in symbols if self._parse_symbol_and_exchange(s, None)[1] == "BSE"]
            if nse_syms and bse_syms:
                f_nse = self.download(nse_syms, start_year, end_year, exchange="NSE", columns=columns, use_pack=use_pack)
                f_bse = self.download(bse_syms, start_year, end_year, exchange="BSE", columns=columns, use_pack=use_pack)
                return pd.concat([f for f in (f_nse, f_bse) if not f.empty], ignore_index=True)
            exch = "BSE" if bse_syms else "NSE"
        else:
            exch = exchange.strip().upper()

        should_use_pack = self.use_pack if use_pack is None else use_pack

        if should_use_pack and len(symbols) <= 15 and self._load_ticker_index(exch) is not None:
            with ThreadPoolExecutor(max_workers=min(8, len(symbols))) as pool:
                frames = list(
                    pool.map(
                        lambda s: self.history(s, start_year=start_year, end_year=end_year, exchange=exch, columns=columns, use_pack=True),
                        symbols,
                    )
                )
            non_empty = [f for f in frames if not f.empty]
            return pd.concat(non_empty, ignore_index=True) if non_empty else pd.DataFrame()

        self._ensure_httpfs()
        clean_syms = [self._clean_sym(s) for s in symbols]
        urls = self._equity_urls_for_range(exch, start_year, end_year)
        if not urls:
            return pd.DataFrame()
        url_list_sql = ", ".join(f"'{u}'" for u in urls)
        placeholders = ", ".join(["?"] * len(clean_syms))
        sel = self._select_clause(columns)

        if exch == "BSE":
            return self._safe_query(
                f"""
                SELECT {sel}
                FROM read_parquet([{url_list_sql}])
                WHERE (InstrumentId IN ({placeholders}) OR Symbol IN ({placeholders}))
                  AND EXTRACT(YEAR FROM CAST(Date AS DATE)) BETWEEN ? AND ?
                ORDER BY Symbol, Date ASC
                """,
                [*clean_syms, *clean_syms, start_year, end_year],
            )
        expanded_syms: list[str] = []
        for s in clean_syms:
            for al in self._all_aliases_for_symbol(s, "NSE"):
                if al not in expanded_syms:
                    expanded_syms.append(al)
        exp_placeholders = ", ".join(["?"] * len(expanded_syms))
        df = self._safe_query(
            f"""
            SELECT {sel}
            FROM read_parquet([{url_list_sql}])
            WHERE Symbol IN ({exp_placeholders})
              AND EXTRACT(YEAR FROM CAST(Date AS DATE)) BETWEEN ? AND ?
            ORDER BY Symbol, Date ASC
            """,
            [*expanded_syms, start_year, end_year],
        )
        if not df.empty and "Series" in df.columns and "Symbol" in df.columns:
            deduped = [UnifiedLakeEngine._dedup_nse_equity_series(grp) for _, grp in df.groupby("Symbol", sort=False)]
            df = pd.concat(deduped, ignore_index=True).sort_values(["Symbol", "Date"]).reset_index(drop=True)
        return df

    def _safe_query(self, query: str, params: list[Any] | None = None) -> pd.DataFrame:
        """Execute a DuckDB SQL query, gracefully returning an empty DataFrame if remote asset is not found (HTTP 404)."""
        try:
            cursor = self.con.cursor()
            if params:
                return cursor.execute(query, params).df()
            return cursor.execute(query).df()
        except Exception as exc:
            err_msg = str(exc)
            if "404" in err_msg or "Not Found" in err_msg or "HTTP HEAD error" in err_msg:
                logger.debug("Remote asset not found on %s: %s", self.tag, exc)
                return pd.DataFrame()
            raise

    def dossier(self, symbol: str) -> dict[str, pd.DataFrame]:
        """Fetch Financials, Shareholding, Holders, Actions, Deals, Insider, Concalls & Annual Reports in 1 HTTP Range call."""
        sym = self._clean_sym(symbol)
        if sym in self._dossier_cache:
            return self._dossier_cache[sym]
        idx_data = self._load_ticker_index("NSE") or {}
        canon = (
            idx_data.get("aliases", {}).get(sym)
            or idx_data.get("bse_to_symbol", {}).get(sym)
            or idx_data.get("isin_to_symbol", {}).get(sym)
            or sym
        )
        if canon in self._dossier_cache:
            return self._dossier_cache[canon]

        loc = idx_data.get("tickers", {}).get(canon, {}).get("dossier")
        if not loc:
            bse_idx = self._load_ticker_index("BSE") or {}
            canon_bse = (
                bse_idx.get("aliases", {}).get(sym)
                or bse_idx.get("isin_to_symbol", {}).get(sym)
                or sym
            )
            loc = bse_idx.get("tickers", {}).get(canon_bse, {}).get("dossier")
            if not loc:
                return {}

        offset, length = loc
        cdn_url = self._resolve_cdn_url(f"{self.base_url}/by_ticker__nse_dossier.pack")
        if not cdn_url:
            return {}
        end_byte = offset + length - 1
        headers = {"Range": f"bytes={offset}-{end_byte}"}
        if self._http_pool is not None:
            resp = self._http_pool.get(cdn_url, headers=headers, follow_redirects=True)
            raw_bytes = resp.content
        else:
            req = urllib.request.Request(cdn_url, headers=headers)
            with urllib.request.urlopen(req, timeout=15.0) as resp:
                raw_bytes = resp.read()
        try:
            payload = json.loads(zlib.decompress(raw_bytes).decode("utf-8"))
        except Exception:
            # Self-healing retry: local disk cache might hold stale offsets from a newly published release
            with self._lock:
                self._ticker_index_loaded = False
                self._ticker_index = None
                setattr(self, "_ticker_index_loaded_nse", False)
                setattr(self, "_ticker_index_nse", None)
                try:
                    import tempfile
                    tmp_cache_dir = self.cache_dir or (Path(tempfile.gettempdir()) / "bfinance_datalake_cache")
                    for p in tmp_cache_dir.glob(f"{self.repo.replace('/', '__')}_{self.tag}_by_ticker__*index.json"):
                        p.unlink(missing_ok=True)
                except Exception:
                    pass
            fresh_idx = self._load_ticker_index("NSE") or {}
            new_loc = fresh_idx.get("tickers", {}).get(canon, {}).get("dossier")
            if not new_loc:
                return {}
            n_off, n_len = new_loc
            n_headers = {"Range": f"bytes={n_off}-{n_off + n_len - 1}"}
            if self._http_pool is not None:
                resp = self._http_pool.get(cdn_url, headers=n_headers, follow_redirects=True)
                raw_bytes = resp.content
            else:
                req = urllib.request.Request(cdn_url, headers=n_headers)
                with urllib.request.urlopen(req, timeout=15.0) as resp:
                    raw_bytes = resp.read()
            payload = json.loads(zlib.decompress(raw_bytes).decode("utf-8"))
        res = {k: pd.DataFrame(v) for k, v in payload.items()}
        self._dossier_cache[canon] = res
        return res

    @staticmethod
    def _dedup_and_sort_financials(df: pd.DataFrame, consolidated: bool = True) -> pd.DataFrame:
        """Deduplicate and sort financial statements chronologically by parsed PeriodEnd."""
        if df.empty or "PeriodEnd" not in df.columns:
            return df.reset_index(drop=True)
        out = df.copy()
        pe_iso = pd.to_datetime(out["PeriodEnd"], format="ISO8601", errors="coerce")
        pe_mix = pd.to_datetime(out["PeriodEnd"], format="mixed", dayfirst=True, errors="coerce")
        out["_pe_dt"] = pe_iso.fillna(pe_mix)
        out["_pe_key"] = out["_pe_dt"].dt.strftime("%Y-%m-%d").fillna(
            out["PeriodEnd"].astype(str).str.strip()
        )
        if "FilingDate" in out.columns:
            f_iso = pd.to_datetime(out["FilingDate"], format="ISO8601", errors="coerce")
            f_mix = pd.to_datetime(out["FilingDate"], format="mixed", dayfirst=True, errors="coerce")
            out["_f_dt"] = f_iso.fillna(f_mix).fillna(pd.Timestamp("1900-01-01"))
        else:
            out["_f_dt"] = pd.Timestamp("1900-01-01")

        subset_cols = ["PeriodType", "_pe_key"] if "PeriodType" in out.columns else ["_pe_key"]
        sort_cols = ["_pe_dt", "_pe_key"] + (["PeriodType"] if "PeriodType" in out.columns else [])
        if "NatureOfReport" in out.columns:
            is_cons = out["NatureOfReport"].astype(str).str.lower().str.contains("consolidated")
            out["_nat_prio"] = is_cons if consolidated else ~is_cons
            out = (
                out.sort_values([*sort_cols, "_nat_prio", "_f_dt"])
                .drop_duplicates(subset=subset_cols, keep="last")
                .drop(columns=["_nat_prio", "_f_dt", "_pe_key"])
            )
        else:
            out = (
                out.sort_values([*sort_cols, "_f_dt"])
                .drop_duplicates(subset=subset_cols, keep="last")
                .drop(columns=["_f_dt", "_pe_key"])
            )
        return out.sort_values(["_pe_dt", "PeriodEnd"]).drop(columns=["_pe_dt"]).reset_index(drop=True)

    def financials(
        self,
        symbol: str,
        period_type: str | None = "Quarterly",
        use_pack: bool | None = None,
        consolidated: bool = True,
        as_of: str | date | None = None,
    ) -> pd.DataFrame:
        """Stream a company's Ind-AS XBRL Financials over HTTPS (with PIT `as_of` and `consolidated` dedup)."""
        should_use_pack = self.use_pack if use_pack is None else use_pack
        df: pd.DataFrame | None = None
        if should_use_pack:
            dos = self.dossier(symbol)
            if "financials" in dos:
                df = dos["financials"].copy()
            elif self._load_ticker_index() is not None:
                return pd.DataFrame()
        if df is None:
            self._ensure_httpfs()
            url = self._resolve_cdn_url(self._asset_url("fundamentals", "xbrl_financials.parquet"))
            if not url:
                return pd.DataFrame()
            aliases = self._all_aliases_for_symbol(symbol, "NSE")
            ph = ", ".join(["?"] * len(aliases))
            if period_type:
                df = self._safe_query(
                    f"""
                    SELECT * FROM read_parquet('{url}')
                    WHERE Symbol IN ({ph}) AND LOWER(CAST(PeriodType AS VARCHAR)) = ?
                    ORDER BY COALESCE(TRY_CAST(PeriodEnd AS DATE), CAST(TRY_STRPTIME(CAST(PeriodEnd AS VARCHAR), '%d-%m-%Y') AS DATE)) ASC, PeriodEnd ASC
                    """,
                    [*aliases, period_type.lower()],
                )
            else:
                df = self._safe_query(
                    f"""
                    SELECT * FROM read_parquet('{url}')
                    WHERE Symbol IN ({ph})
                    ORDER BY COALESCE(TRY_CAST(PeriodEnd AS DATE), CAST(TRY_STRPTIME(CAST(PeriodEnd AS VARCHAR), '%d-%m-%Y') AS DATE)) ASC, PeriodEnd ASC
                    """,
                    aliases,
                )
        if df.empty:
            return df
        if period_type and "PeriodType" in df.columns:
            df = df[df["PeriodType"].astype(str).str.lower() == period_type.lower()].copy()
            if df.empty:
                return df.reset_index(drop=True)
        if as_of is not None:
            as_of_ts = pd.Timestamp(as_of).normalize()
            f_dt = (
                pd.to_datetime(df["FilingDate"], format="ISO8601", errors="coerce").fillna(
                    pd.to_datetime(df["FilingDate"], format="mixed", dayfirst=True, errors="coerce")
                )
                if "FilingDate" in df.columns
                else pd.Series(pd.NaT, index=df.index)
            )
            pe_dt = (
                pd.to_datetime(df["PeriodEnd"], format="ISO8601", errors="coerce").fillna(
                    pd.to_datetime(df["PeriodEnd"], format="mixed", dayfirst=True, errors="coerce")
                )
                if "PeriodEnd" in df.columns
                else pd.Series(pd.NaT, index=df.index)
            )
            eff_filing_dt = f_dt.where(f_dt.notna(), pe_dt + pd.Timedelta(days=45))
            df = df[eff_filing_dt.notna() & (eff_filing_dt <= as_of_ts)].copy()
            if df.empty:
                return df.reset_index(drop=True)
        return self._dedup_and_sort_financials(df, consolidated=consolidated)

    fundamentals = financials

    def shareholding(self, symbol: str, exchange: str | None = None, use_pack: bool | None = None) -> pd.DataFrame:
        """Stream a company's Shareholding & Promoter Pledge history from NSE + BSE Dossier or httpfs."""
        sym, exch, _ = self._parse_symbol_and_exchange(symbol, exchange)
        should_use_pack = self.use_pack if use_pack is None else use_pack
        if should_use_pack:
            dos = self.dossier(sym)
            nse_s = dos.get("shareholding", pd.DataFrame())
            bse_s = dos.get("shareholding_bse", pd.DataFrame())
            if exch == "BSE" and not bse_s.empty:
                return bse_s.copy()
            if exch == "NSE" and exchange is not None and not nse_s.empty:
                return nse_s.copy()
            if not nse_s.empty and not bse_s.empty:
                ndf = nse_s.copy()
                ndf["_source_prio"] = 0
                bdf = bse_s.copy()
                bdf["_source_prio"] = 1
                comb = pd.concat([ndf, bdf], ignore_index=True)
                if "QuarterEnd" in comb.columns:
                    comb["QuarterEnd"] = (
                        pd.to_datetime(comb["QuarterEnd"], format="mixed", errors="coerce")
                        .dt.to_period("Q").dt.end_time.dt.date
                    )
                    comb["_has_xbrl"] = comb["MutualFundsPct"].notna() if "MutualFundsPct" in comb.columns else False
                    comb = comb.sort_values(["QuarterEnd", "_has_xbrl", "_source_prio"], ascending=[True, False, True])
                    comb = comb.drop_duplicates(subset=["QuarterEnd"], keep="first")
                    return comb.drop(columns=["_source_prio", "_has_xbrl"], errors="ignore").sort_values("QuarterEnd").reset_index(drop=True)
                return comb
            if not nse_s.empty:
                return nse_s.copy()
            if not bse_s.empty:
                return bse_s.copy()
            if self._load_ticker_index() is not None:
                return pd.DataFrame()

        self._ensure_httpfs()
        if exch == "BSE":
            url = self._resolve_cdn_url(self._asset_url("shareholding", "bse_shareholding_history.parquet"))
            if not url:
                return pd.DataFrame()
            bse_key = self._resolve_for_exchange(sym, "BSE")
            return self._safe_query(
                f"SELECT * FROM read_parquet('{url}') WHERE (ScripCode = ? OR UPPER(Symbol) = ?) ORDER BY TRY_CAST(QuarterId AS BIGINT) ASC",
                [bse_key, sym],
            )
        url = self._resolve_cdn_url(self._asset_url("shareholding", "nse_shareholding_summary.parquet"))
        if not url:
            return pd.DataFrame()
        aliases = self._all_aliases_for_symbol(sym, "NSE")
        ph = ", ".join(["?"] * len(aliases))
        return self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE Symbol IN ({ph}) ORDER BY QuarterEnd ASC",
            aliases,
        )

    def named_holders(self, symbol: str, use_pack: bool | None = None) -> pd.DataFrame:
        """Stream >1% institutional and named shareholders over HTTPS."""
        should_use_pack = self.use_pack if use_pack is None else use_pack
        if should_use_pack:
            dos = self.dossier(symbol)
            if "named_holders" in dos:
                return dos["named_holders"].copy()
            if self._load_ticker_index() is not None:
                return pd.DataFrame()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("shareholding", "named_shareholders.parquet"))
        if not url:
            return pd.DataFrame()
        aliases = self._all_aliases_for_symbol(symbol, "NSE")
        ph = ", ".join(["?"] * len(aliases))
        return self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE Symbol IN ({ph}) ORDER BY QuarterEnd DESC, PctOfTotal DESC",
            aliases,
        )

    def corporate_actions(
        self,
        symbol: str,
        exchange: str | None = None,
        use_pack: bool | None = None,
        include_non_adjusting: bool = True,
    ) -> pd.DataFrame:
        """Stream parsed corporate actions (splits, bonuses, dividends) from NSE or BSE."""
        from datalake.adjuster import OHLCVAdjuster

        def _norm_ca(frame: pd.DataFrame) -> pd.DataFrame:
            if frame.empty:
                return frame
            out = frame.copy()
            if "ExDate_1" in out.columns and "ExDate" not in out.columns:
                out = out.rename(columns={"ExDate_1": "ExDate"})
            elif "ExDate" not in out.columns:
                for cand in ("exDate", "exdate", "Ex_date"):
                    if cand in out.columns:
                        out["ExDate"] = out[cand]
                        break
            if "ExDate" in out.columns:
                out["ExDate"] = pd.to_datetime(out["ExDate"], errors="coerce")
                out = out.sort_values("ExDate").reset_index(drop=True)
            if not include_non_adjusting:
                div = pd.to_numeric(out["DividendPerShareRs"], errors="coerce").fillna(0.0) if "DividendPerShareRs" in out.columns else pd.Series(0.0, index=out.index)
                sm = pd.to_numeric(out["ShareMultiplier"], errors="coerce").fillna(1.0) if "ShareMultiplier" in out.columns else pd.Series(1.0, index=out.index)
                out = out[(div > 0.0) | ((sm > 0.0) & (sm != 1.0))].reset_index(drop=True)
            return out

        def _enrich_actions(
            primary_df: pd.DataFrame,
            sym_key: str,
            exch_name: str,
            can_lookup_idx: bool,
        ) -> pd.DataFrame:
            out_df = primary_df
            nse_sym: str | None = None
            if exch_name == "BSE" and (can_lookup_idx or not sym_key.isdigit()):
                nse_sym = self._resolve_nse_symbol_for_bse(sym_key)
                if nse_sym:
                    nse_act = pd.DataFrame()
                    if should_use_pack:
                        try:
                            nse_act = _norm_ca(self.dossier(nse_sym).get("actions", pd.DataFrame()))
                        except Exception:
                            nse_act = pd.DataFrame()
                    if nse_act.empty and not should_use_pack and not can_lookup_idx:
                        pass
                    elif nse_act.empty:
                        try:
                            nse_act = self.corporate_actions(
                                nse_sym,
                                exchange="NSE",
                                use_pack=use_pack,
                                include_non_adjusting=include_non_adjusting,
                            )
                        except Exception:
                            nse_act = pd.DataFrame()
                    if not nse_act.empty:
                        if not out_df.empty:
                            out_df = out_df.copy()
                            if "DividendPerShareRs" not in out_df.columns:
                                out_df["DividendPerShareRs"] = 0.0
                            if "ShareMultiplier" not in out_df.columns:
                                out_df["ShareMultiplier"] = 1.0
                            if "ActionType" not in out_df.columns:
                                out_df["ActionType"] = "OTHER"
                        out_df = OHLCVAdjuster._merge_missing_splits(
                            out_df,
                            nse_act,
                            include_non_adjusting=include_non_adjusting,
                            tolerance_days=5,
                        )

            seed_key = self._resolve_for_exchange(sym_key, exch_name) if can_lookup_idx else sym_key
            seed_df = get_seed_actions(seed_key, exchange=exch_name)
            if seed_df.empty and seed_key != sym_key:
                seed_df = get_seed_actions(sym_key, exchange=exch_name)
            if seed_df.empty and exch_name == "NSE" and can_lookup_idx:
                for alias in self._all_aliases_for_symbol(sym_key, "NSE"):
                    seed_df = get_seed_actions(alias, exchange="NSE")
                    if not seed_df.empty:
                        break
            elif seed_df.empty and exch_name == "BSE" and nse_sym:
                seed_df = get_seed_actions(nse_sym, exchange="BSE")

            if not seed_df.empty:
                if not include_non_adjusting:
                    seed_df = seed_df[["ExDate", "ActionType", "DividendPerShareRs", "ShareMultiplier"]]
                if not out_df.empty:
                    if "DividendPerShareRs" not in out_df.columns:
                        out_df = out_df.copy()
                        out_df["DividendPerShareRs"] = 0.0
                    if "ShareMultiplier" not in out_df.columns:
                        out_df = out_df.copy()
                        out_df["ShareMultiplier"] = 1.0
                    if "ActionType" not in out_df.columns:
                        out_df = out_df.copy()
                        out_df["ActionType"] = "OTHER"
                out_df = OHLCVAdjuster._merge_missing_splits(
                    out_df,
                    seed_df,
                    include_non_adjusting=include_non_adjusting,
                    tolerance_days=5,
                )
            return _norm_ca(out_df)

        sym, exch, _ = self._parse_symbol_and_exchange(symbol, exchange)
        should_use_pack = self.use_pack if use_pack is None else use_pack
        idx_loaded = bool(
            should_use_pack
            or getattr(self, "_ticker_index_loaded", False)
            or getattr(self, f"_ticker_index_loaded_{exch.lower()}", False)
        )
        if should_use_pack:
            dos = self.dossier(sym)
            key = "actions_bse" if exch == "BSE" and "actions_bse" in dos else "actions"
            if key in dos:
                return _enrich_actions(_norm_ca(dos[key]), sym, exch, idx_loaded)
            if "actions_bse" in dos:
                return _enrich_actions(_norm_ca(dos["actions_bse"]), sym, "BSE", idx_loaded)

        self._ensure_httpfs()
        if exch == "BSE":
            url = self._resolve_cdn_url(self._asset_url("actions", "bse_corporate_actions.parquet"))
            if not url:
                return _enrich_actions(pd.DataFrame(), sym, "BSE", idx_loaded)
            bse_key = self._resolve_for_exchange(sym, "BSE")
            df = self._safe_query(
                f"SELECT * FROM read_parquet('{url}') WHERE (CAST(scrip_code AS VARCHAR) = ? OR UPPER(short_name) = ?)",
                [bse_key, sym],
            )
            return _enrich_actions(_norm_ca(df), sym, "BSE", idx_loaded)
        url = self._resolve_cdn_url(self._asset_url("actions", "nse_corporate_actions.parquet"))
        if not url:
            return _enrich_actions(pd.DataFrame(), sym, "NSE", idx_loaded)
        aliases = self._all_aliases_for_symbol(sym, "NSE")
        ph = ", ".join(["?"] * len(aliases))
        df = self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE symbol IN ({ph})",
            aliases,
        )
        return _enrich_actions(_norm_ca(df), sym, "NSE", idx_loaded)

    def index_history(
        self,
        index_name: str = "NIFTY 50",
        start: str | date | None = None,
        end: str | date | None = None,
    ) -> pd.DataFrame:
        """Stream 30-year Nifty index OHLC, TRI, P/E, P/B, and DivYield over HTTPS."""
        s_dt = _to_naive_timestamp(start) if start is not None else None
        e_dt = _to_naive_timestamp(end) if end is not None else None
        if s_dt is not None and e_dt is not None and s_dt > e_dt:
            return pd.DataFrame()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("indices", "nifty_30y_ohlc_tri_pe.parquet"))
        if not url:
            return pd.DataFrame()
        df = self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE UPPER(IndexName) = ? ORDER BY Date ASC",
            [index_name.strip().upper()],
        )
        if not df.empty and "Date" in df.columns and (s_dt is not None or e_dt is not None):
            dts = pd.to_datetime(df["Date"]).dt.normalize()
            mask = pd.Series(True, index=df.index)
            if s_dt is not None:
                mask &= dts >= s_dt
            if e_dt is not None:
                mask &= dts <= e_dt
            df = df[mask].reset_index(drop=True)
        return df

    def all_indices(self) -> pd.DataFrame:
        """Stream the 139-index master snapshot (`indices__all_indices_snapshot.parquet`) over HTTPS."""
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("indices", "all_indices_snapshot.parquet"))
        if not url:
            return pd.DataFrame()
        df = self._safe_query(f"SELECT * FROM read_parquet('{url}')")
        if not df.empty and "Date" in df.columns:
            max_dt = pd.to_datetime(df["Date"]).max()
            df = df[pd.to_datetime(df["Date"]) == max_dt].reset_index(drop=True)
        return df

    def index_constituents(self, index_name: str = "NIFTY 50") -> pd.DataFrame:
        """Stream live index constituents and compute Free-Float Market Cap `WeightPct` over HTTPS."""
        self._ensure_httpfs()
        clean_idx = index_name.strip().upper()
        url = self._resolve_cdn_url(self._asset_url("indices", "index_constituents_live.parquet"))
        if url:
            df = self._safe_query(
                f"SELECT * FROM read_parquet('{url}') WHERE UPPER(IndexName) = ? OR UPPER(IndexSymbol) = ?",
                [clean_idx, clean_idx],
            )
            if not df.empty:
                if "Date" in df.columns:
                    max_dt = pd.to_datetime(df["Date"]).max()
                    df = df[pd.to_datetime(df["Date"]) == max_dt].copy()
                if "FFMC" in df.columns:
                    ffmc = pd.to_numeric(df["FFMC"], errors="coerce")
                    tot = ffmc.sum()
                    if tot and tot > 0:
                        df["WeightPct"] = ((ffmc / tot) * 100.0).round(4)
                        df = df.sort_values("WeightPct", ascending=False)
                return df.reset_index(drop=True)
        return pd.DataFrame()

    def deals(self, symbol: str | None = None, use_pack: bool | None = None) -> pd.DataFrame:
        """Stream Bulk & Block deals for a symbol (or market-wide if None) over HTTPS."""
        should_use_pack = self.use_pack if use_pack is None else use_pack
        if symbol and should_use_pack:
            dos = self.dossier(symbol)
            if "deals" in dos:
                return dos["deals"].copy()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("deals", "bulk_block_deals.parquet"))
        if not url:
            return pd.DataFrame()
        if symbol is None:
            return self._safe_query(f"SELECT * FROM read_parquet('{url}') ORDER BY Date DESC")
        aliases = self._all_aliases_for_symbol(symbol, "NSE")
        ph = ", ".join(["?"] * len(aliases))
        return self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE Symbol IN ({ph}) ORDER BY Date DESC",
            aliases,
        )

    def short_selling(self, symbol: str | None = None, use_pack: bool | None = None) -> pd.DataFrame:
        """Stream SEBI Short Selling disclosures over HTTPS (or from Dossier Pack)."""
        should_use_pack = self.use_pack if use_pack is None else use_pack
        if symbol and should_use_pack:
            dos = self.dossier(symbol)
            if "short_selling" in dos:
                return dos["short_selling"].copy()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("deals", "short_selling.parquet"))
        if not url:
            return pd.DataFrame()
        if symbol:
            aliases = self._all_aliases_for_symbol(symbol, "NSE")
            ph = ", ".join(["?"] * len(aliases))
            return self._safe_query(
                f"SELECT * FROM read_parquet('{url}') WHERE Symbol IN ({ph}) ORDER BY Date DESC",
                aliases,
            )
        return self._safe_query(f"SELECT * FROM read_parquet('{url}') ORDER BY Date DESC")

    def insider_trades(self, symbol: str | None = None, use_pack: bool | None = None) -> pd.DataFrame:
        """Stream SEBI PIT insider trading disclosures for a symbol (or market-wide if None) over HTTPS."""
        should_use_pack = self.use_pack if use_pack is None else use_pack
        if symbol and should_use_pack:
            dos = self.dossier(symbol)
            if "insider_trades" in dos:
                return dos["insider_trades"].copy()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("deals", "insider_trading_pit.parquet"))
        if not url:
            return pd.DataFrame()
        if symbol is None:
            return self._safe_query(f"SELECT * FROM read_parquet('{url}') ORDER BY date DESC")
        aliases = self._all_aliases_for_symbol(symbol, "NSE")
        ph = ", ".join(["?"] * len(aliases))
        return self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE symbol IN ({ph}) ORDER BY date DESC",
            aliases,
        )

    def annual_reports(self, symbol: str, use_pack: bool | None = None) -> pd.DataFrame:
        """Stream 20-year Annual Report PDF links over HTTPS."""
        should_use_pack = self.use_pack if use_pack is None else use_pack
        if should_use_pack:
            dos = self.dossier(symbol)
            if "annual_reports" in dos:
                return dos["annual_reports"].copy()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("documents", "annual_reports.parquet"))
        if not url:
            return pd.DataFrame()
        aliases = self._all_aliases_for_symbol(symbol, "NSE")
        ph = ", ".join(["?"] * len(aliases))
        return self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE Symbol IN ({ph}) ORDER BY Year DESC",
            aliases,
        )

    def concalls(self, scrip_code_or_symbol: str | None = None, use_pack: bool | None = None) -> pd.DataFrame:
        """Stream Concall Transcripts, Investor Presentations & Credit Ratings over HTTPS."""
        should_use_pack = self.use_pack if use_pack is None else use_pack
        if scrip_code_or_symbol and should_use_pack:
            dos = self.dossier(scrip_code_or_symbol)
            if "concalls" in dos:
                return dos["concalls"].copy()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("documents", "concalls_and_filings.parquet"))
        if not url:
            return pd.DataFrame()
        if scrip_code_or_symbol is None:
            return self._safe_query(f"SELECT * FROM read_parquet('{url}') ORDER BY FilingTimestamp DESC")
        q = str(scrip_code_or_symbol).strip()
        if q.isdigit():
            return self._safe_query(
                f"SELECT * FROM read_parquet('{url}') WHERE CAST(ScripCode AS VARCHAR) = ? ORDER BY FilingTimestamp DESC",
                [q],
            )
        bse_code = self._resolve_for_exchange(q, "BSE")
        if bse_code.isdigit():
            res = self._safe_query(
                f"SELECT * FROM read_parquet('{url}') WHERE CAST(ScripCode AS VARCHAR) = ? ORDER BY FilingTimestamp DESC",
                [bse_code],
            )
            if not res.empty:
                return res
        return self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE UPPER(CompanyName) LIKE ? ORDER BY FilingTimestamp DESC",
            [f"%{self._clean_sym(q)}%"],
        )

    def _read_remote_macro(
        self,
        filename: str,
        start: str | date | None = None,
        end: str | date | None = None,
    ) -> pd.DataFrame:
        s_dt = _to_naive_timestamp(start) if start is not None else None
        e_dt = _to_naive_timestamp(end) if end is not None else None
        if s_dt is not None and e_dt is not None and s_dt > e_dt:
            return pd.DataFrame()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("macro", filename))
        if not url:
            return pd.DataFrame()
        df = self._safe_query(f"SELECT * FROM read_parquet('{url}')")
        if df.empty or "Date" not in df.columns:
            return df
        df["Date"] = pd.to_datetime(df["Date"], errors="coerce").dt.normalize()
        df = df.dropna(subset=["Date"])
        if s_dt is not None:
            df = df[df["Date"] >= s_dt]
        if e_dt is not None:
            df = df[df["Date"] <= e_dt]
        return df.sort_values("Date").reset_index(drop=True)

    def fx_rates(
        self,
        start: str | date | None = None,
        end: str | date | None = None,
    ) -> pd.DataFrame:
        """Stream RBI/reference INR exchange rates (`macro__fx_rates_inr.parquet`) over HTTPS."""
        return self._read_remote_macro("fx_rates_inr.parquet", start=start, end=end)

    def macro_rates(
        self,
        start: str | date | None = None,
        end: str | date | None = None,
    ) -> pd.DataFrame:
        """Stream Indian macro interest rates (`macro__india_macro_rates.parquet`) over HTTPS."""
        return self._read_remote_macro("india_macro_rates.parquet", start=start, end=end)

    def fii_dii_flows(
        self,
        start: str | date | None = None,
        end: str | date | None = None,
    ) -> pd.DataFrame:
        """Stream Cash Market FII/FPI and DII net inflows/outflows over HTTPS."""
        s_dt = _to_naive_timestamp(start) if start is not None else None
        e_dt = _to_naive_timestamp(end) if end is not None else None
        if s_dt is not None and e_dt is not None and s_dt > e_dt:
            return pd.DataFrame()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("flows", "cash_fii_dii_flows.parquet"))
        if not url:
            return pd.DataFrame()
        df = self._safe_query(f"SELECT * FROM read_parquet('{url}')")
        if df.empty:
            return df
        # DuckDB renames case-insensitive duplicate `date`/`Date` columns to `Date_1`
        if "Date_1" in df.columns and "Date" not in df.columns:
            df = df.rename(columns={"Date_1": "Date"})
        elif "Date" not in df.columns and "date" in df.columns:
            df["Date"] = df["date"]
        if "Date" in df.columns:
            df["Date"] = pd.to_datetime(df["Date"], format="mixed", errors="coerce").dt.normalize()
            if s_dt is not None:
                df = df[df["Date"] >= s_dt]
            if e_dt is not None:
                df = df[df["Date"] <= e_dt]
            sort_cols = [c for c in ("Date", "category") if c in df.columns]
            df = df.sort_values(sort_cols, ascending=True).reset_index(drop=True)
        return df

    def fpi_monthly_flows(
        self,
        start: str | date | None = None,
        end: str | date | None = None,
    ) -> pd.DataFrame:
        """Stream NSDL calendar-year monthly FPI net flows (`flows__fpi_monthly_flows.parquet`) over HTTPS."""
        s_dt = _to_naive_timestamp(start) if start is not None else None
        e_dt = _to_naive_timestamp(end) if end is not None else None
        if s_dt is not None and e_dt is not None and s_dt > e_dt:
            return pd.DataFrame()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("flows", "fpi_monthly_flows.parquet"))
        if not url:
            return pd.DataFrame()
        df = self._safe_query(f"SELECT * FROM read_parquet('{url}')")
        if df.empty or "Date" not in df.columns:
            return df
        df["Date"] = pd.to_datetime(df["Date"], format="mixed", errors="coerce").dt.normalize()
        df = df.dropna(subset=["Date"])
        if s_dt is not None:
            df = df[df["Date"] >= s_dt]
        if e_dt is not None:
            df = df[df["Date"] <= e_dt]
        return df.sort_values("Date").reset_index(drop=True)

    def _participant_flow(
        self,
        prefix: str,
        year: int | None = None,
        start: str | date | None = None,
        end: str | date | None = None,
        client_type: str | None = None,
    ) -> pd.DataFrame:
        s_dt = _to_naive_timestamp(start) if start is not None else None
        e_dt = _to_naive_timestamp(end) if end is not None else None
        if s_dt is not None and e_dt is not None and s_dt > e_dt:
            return pd.DataFrame()
        self._ensure_httpfs()
        if year is not None:
            years = [year]
        elif s_dt is not None or e_dt is not None:
            s_yr = s_dt.year if s_dt is not None else 2012
            e_yr = e_dt.year if e_dt is not None else pd.Timestamp.now().year
            years = list(range(s_yr, e_yr + 1))
        else:
            years = [pd.Timestamp.now().year]
        raw_urls = [self._asset_url("flows", f"{prefix}_{yr}.parquet") for yr in years]
        urls = [u for u in self._resolve_cdn_urls_parallel(raw_urls) if u]
        if not urls:
            return pd.DataFrame()
        url_sql = ", ".join(f"'{u}'" for u in urls)
        if client_type:
            df = self._safe_query(
                f'SELECT * FROM read_parquet([{url_sql}], union_by_name=true) WHERE UPPER(TRIM("Client Type")) = ? ORDER BY Date ASC, "Client Type" ASC',
                [client_type.strip().upper()],
            )
        else:
            df = self._safe_query(f'SELECT * FROM read_parquet([{url_sql}], union_by_name=true) ORDER BY Date ASC, "Client Type" ASC')
        df = _sanitize_participant_df(df)
        if not df.empty and "Date" in df.columns:
            df["Date"] = pd.to_datetime(df["Date"], format="mixed", errors="coerce").dt.normalize()
            if s_dt is not None:
                df = df[df["Date"] >= s_dt]
            if e_dt is not None:
                df = df[df["Date"] <= e_dt]
            sort_cols = [c for c in ("Date", "Client Type") if c in df.columns]
            df = df.sort_values(sort_cols, ascending=True).reset_index(drop=True)
        return df

    def participant_oi(
        self,
        year: int | None = None,
        start: str | date | None = None,
        end: str | date | None = None,
        client_type: str | None = None,
    ) -> pd.DataFrame:
        """Stream NSE F&O Participant Open Interest breakdown over HTTPS."""
        return self._participant_flow("fao_participant_oi", year=year, start=start, end=end, client_type=client_type)

    def participant_volume(
        self,
        year: int | None = None,
        start: str | date | None = None,
        end: str | date | None = None,
        client_type: str | None = None,
    ) -> pd.DataFrame:
        """Stream NSE F&O Participant Trading Volume breakdown over HTTPS."""
        return self._participant_flow("fao_participant_vol", year=year, start=start, end=end, client_type=client_type)

    participant_vol = participant_volume

    def screener(self, sql_filter: str | None = None) -> pd.DataFrame:
        """
        Fetch the ~380 KB cross-sectional market screener snapshot in a single HTTP GET (~250 ms cold,
        ~1 ms warm) instead of 20+ per-column DuckDB httpfs range roundtrips.
        """
        if getattr(self, "_screener_df_cache", None) is None:
            cdn_url = self._resolve_cdn_url(f"{self.base_url}/snapshots__market_screener_latest.parquet")
            if not cdn_url:
                return pd.DataFrame()
            try:
                if self._http_pool is not None:
                    resp = self._http_pool.get(cdn_url, follow_redirects=True)
                    if resp.status_code != 200:
                        return pd.DataFrame()
                    raw_bytes = resp.content
                else:
                    headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
                    req = urllib.request.Request(cdn_url, headers=headers)
                    with urllib.request.urlopen(req, timeout=15.0) as resp:
                        raw_bytes = resp.read()
                self._screener_df_cache = pd.read_parquet(io.BytesIO(raw_bytes))
            except Exception as exc:
                logger.debug("Screener snapshot fetch failed: %s", exc)
                return pd.DataFrame()

        base_df = self._screener_df_cache
        if base_df is None or base_df.empty or not sql_filter:
            return base_df.copy() if base_df is not None else pd.DataFrame()

        cur = self.con.cursor()
        cur.register("_remote_screener_snap", base_df)
        return cur.execute(f"SELECT * FROM _remote_screener_snap WHERE {sql_filter}").df()

    def etfs(self) -> pd.DataFrame:
        """Stream the NSE ETF Master catalog (NIFTYBEES, GOLDBEES, LIQUIDBEES, etc.) over HTTPS."""
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("universe", "nse_etf_master.parquet"))
        if not url:
            return pd.DataFrame()
        return self._safe_query(f"SELECT * FROM read_parquet('{url}')")

    def symbol_changes(self) -> pd.DataFrame:
        """Stream the historical NSE Symbol Rename table (`universe__nse_symbol_changes.parquet`) over HTTPS."""
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("universe", "nse_symbol_changes.parquet"))
        if not url:
            return pd.DataFrame()
        return self._safe_query(f"SELECT * FROM read_parquet('{url}')")

    def market_universe(self) -> pd.DataFrame:
        """Stream the NSE Pre-Open Market Universe (`universe__nse_market_universe.parquet`) over HTTPS."""
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("universe", "nse_market_universe.parquet"))
        if not url:
            return pd.DataFrame()
        return self._safe_query(f"SELECT * FROM read_parquet('{url}')")

    def sme_stocks(self) -> pd.DataFrame:
        """Stream the NSE SME Emerge Master catalog (`universe__nse_sme_master.parquet`) over HTTPS."""
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("universe", "nse_sme_master.parquet"))
        if not url:
            return pd.DataFrame()
        return self._safe_query(f"SELECT * FROM read_parquet('{url}')")

    def delisted_stocks(self) -> pd.DataFrame:
        """Stream the NSE Delisted Securities archive (`universe__nse_delisted_master.parquet`) over HTTPS."""
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("universe", "nse_delisted_master.parquet"))
        if not url:
            return pd.DataFrame()
        return self._safe_query(f"SELECT * FROM read_parquet('{url}')")

    def mutual_funds(
        self,
        search: str | None = None,
        category: str | None = None,
        amc: str | None = None,
    ) -> pd.DataFrame:
        """Search or list active AMFI Mutual Fund schemes (latest NAV, SchemeCode, SchemeName, AMC, Category, ISIN)."""
        if self._mf_latest_cache is None:
            self._ensure_httpfs()
            cur_yr = pd.Timestamp.now().year
            url = self._resolve_cdn_url(self._asset_url("mutual_funds", f"amfi_nav_{cur_yr}.parquet"))
            if not url:
                url = self._resolve_cdn_url(self._asset_url("mutual_funds", f"amfi_nav_{cur_yr - 1}.parquet"))
            if not url:
                return pd.DataFrame()
            self._mf_latest_cache = self._safe_query(
                f"""
                SELECT * EXCLUDE (_rn) FROM (
                    SELECT *, ROW_NUMBER() OVER (PARTITION BY SchemeCode ORDER BY Date DESC) AS _rn
                    FROM read_parquet('{url}')
                ) WHERE _rn = 1
                """
            )
        df = self._mf_latest_cache.copy()
        if df.empty:
            return df
        if search:
            q = search.strip()
            mask = df["SchemeName"].astype(str).str.contains(q, case=False, na=False)
            if "ISINGrowth" in df.columns:
                mask = mask | (df["ISINGrowth"].astype(str).str.upper() == q.upper())
            df = df[mask]
        if category and "Category" in df.columns:
            df = df[df["Category"].astype(str).str.contains(category.strip(), case=False, na=False)]
        if amc and "AMC" in df.columns:
            df = df[df["AMC"].astype(str).str.contains(amc.strip(), case=False, na=False)]
        return df.reset_index(drop=True)

    def mutual_fund(self, scheme_code: int | str, start_year: int = 2020, end_year: int | None = None) -> pd.DataFrame:
        """Stream historical AMFI Mutual Fund NAV series by scheme code over HTTPS."""
        self._ensure_httpfs()
        e_yr = end_year or pd.Timestamp.now().year
        code_val = int(scheme_code) if str(scheme_code).isdigit() else scheme_code
        raw_urls = [self._asset_url("mutual_funds", f"amfi_nav_{yr}.parquet") for yr in range(start_year, e_yr + 1)]
        urls = [u for u in self._resolve_cdn_urls_parallel(raw_urls) if u]
        if not urls:
            return pd.DataFrame()
        url_sql = ", ".join(f"'{u}'" for u in urls)
        return self._safe_query(
            f"SELECT * FROM read_parquet([{url_sql}]) WHERE SchemeCode = ? ORDER BY Date ASC",
            [code_val],
        )

    def amfi_monthly_aum(
        self,
        start: str | date | None = None,
        end: str | date | None = None,
        category: str | None = None,
    ) -> pd.DataFrame:
        """Stream official AMFI Monthly Mutual Fund AUM & flows (`mutual_funds__amfi_monthly_aum.parquet`) over HTTPS."""
        s_dt = _to_naive_timestamp(start) if start is not None else None
        e_dt = _to_naive_timestamp(end) if end is not None else None
        if s_dt is not None and e_dt is not None and s_dt > e_dt:
            return pd.DataFrame()
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("mutual_funds", "amfi_monthly_aum.parquet"))
        if not url:
            return pd.DataFrame()
        df = self._safe_query(f"SELECT * FROM read_parquet('{url}')")
        if df.empty or "Date" not in df.columns:
            return df
        df["Date"] = pd.to_datetime(df["Date"], errors="coerce").dt.normalize()
        df = df.dropna(subset=["Date"])
        if s_dt is not None:
            df = df[df["Date"] >= s_dt]
        if e_dt is not None:
            df = df[df["Date"] <= e_dt]
        if category and "Category" in df.columns:
            q = category.strip()
            mask = df["Category"].astype(str).str.contains(q, case=False, na=False, regex=False)
            if "SubCategory" in df.columns:
                mask = mask | df["SubCategory"].astype(str).str.contains(q, case=False, na=False, regex=False)
            df = df[mask]
        sort_cols = [c for c in ("Date", "Category") if c in df.columns]
        return df.sort_values(sort_cols).reset_index(drop=True) if sort_cols else df.reset_index(drop=True)

    def trading_days(
        self,
        start: str | date = "1995-11-03",
        end: str | date | None = None,
        include_weekends: bool = False,
    ) -> pd.DatetimeIndex:
        """Return authoritative NSE trading session dates over HTTPS."""
        idx_df = self.index_history("NIFTY 50")
        if idx_df.empty or "Date" not in idx_df.columns:
            return pd.DatetimeIndex([])
        dts = pd.to_datetime(idx_df["Date"]).dt.normalize()
        if start is not None:
            dts = dts[dts >= _to_naive_timestamp(start)]
        if end is not None:
            dts = dts[dts <= _to_naive_timestamp(end)]
        idx = pd.DatetimeIndex(dts.unique()).sort_values()
        return idx if include_weekends else idx[idx.day_of_week < 5]

    def _get_latest_fo_date(self, exch: str, yr: int, fo_cdn_url: str) -> str | None:
        """Resolve the latest trading date in `{exch}_fo_{yr}.parquet` once per session."""
        key = f"{exch}_{yr}"
        if key in self._fo_max_date_cache:
            return self._fo_max_date_cache[key]

        # 1. Check cached manifest.json latest_dates watermark first (0 network calls!)
        m = self._load_manifest()
        if m:
            rel_key = f"derivatives/{exch}_fo_{yr}.parquet"
            latest_d = m.get("latest_dates", {}).get(rel_key)
            if latest_d:
                self._fo_max_date_cache[key] = str(latest_d)
                return str(latest_d)

        # 2. Check only the Date column (reads 1 column instead of 17!)
        try:
            res = self._safe_query(f"SELECT MAX(Date) AS max_dt FROM read_parquet('{fo_cdn_url}')")
            if not res.empty and pd.notna(res["max_dt"].iloc[0]):
                dt_str = pd.Timestamp(res["max_dt"].iloc[0]).strftime("%Y-%m-%d")
                self._fo_max_date_cache[key] = dt_str
                return dt_str
        except Exception:
            pass
        return None

    def option_chain(
        self,
        symbol: str,
        year: int | None = None,
        month: int | None = None,
        trade_date: str | date | None = None,
        exchange: str | None = None,
        use_pack: bool | None = None,
        expiry: str | date | None = None,
    ) -> pd.DataFrame:
        """Stream an EOD Option Chain from Dossier Pack (~0ms warm) or DuckDB httpfs."""
        def _filter_expiry(frame: pd.DataFrame) -> pd.DataFrame:
            if expiry is None or frame.empty or "ExpiryDate" not in frame.columns:
                return frame
            exp_dt = _to_naive_timestamp(expiry)
            return frame[pd.to_datetime(frame["ExpiryDate"], errors="coerce").dt.normalize() == exp_dt].reset_index(drop=True)

        sym, exch_code, _ = self._parse_symbol_and_exchange(symbol, exchange)
        should_use_pack = self.use_pack if use_pack is None else use_pack
        if should_use_pack and trade_date is None:
            dos = self.dossier(sym)
            if "option_chain" in dos and not dos["option_chain"].empty:
                return _filter_expiry(dos["option_chain"].copy())

        self._ensure_httpfs()
        exch = "bse" if (sym in ("SENSEX", "BANKEX") or exch_code == "BSE") else "nse"
        if trade_date and year is None:
            year = pd.Timestamp(trade_date).year
        yr = year or pd.Timestamp.now().year

        # Check fast path: latest option chain snapshot
        if trade_date is None:
            snap_url = self._resolve_cdn_url(f"{self.base_url}/snapshots__fo_option_chain_latest.parquet")
            if snap_url and exch == "nse":
                res = self._safe_query(
                    f"SELECT * FROM read_parquet('{snap_url}') WHERE Symbol = ? ORDER BY ExpiryDate, StrikePrice, OptionType",
                    [sym],
                )
                if not res.empty:
                    return _filter_expiry(res)

        url = self._resolve_cdn_url(self._asset_url("derivatives", f"{exch}_fo_{yr}.parquet"))
        if not url:
            return pd.DataFrame()

        target_dt = _to_naive_timestamp(trade_date).strftime("%Y-%m-%d") if trade_date else self._get_latest_fo_date(exch, yr, url)
        if target_dt:
            res = self._safe_query(
                f"""SELECT * FROM read_parquet('{url}')
                WHERE Symbol = ?
                  AND Date >= CAST(? AS TIMESTAMP)
                  AND Date < CAST(? AS TIMESTAMP) + INTERVAL 1 DAY
                ORDER BY ExpiryDate, StrikePrice, OptionType""",
                [sym, target_dt, target_dt],
            )
            return _filter_expiry(res)
        res = self._safe_query(
            f"SELECT * FROM read_parquet('{url}') WHERE Symbol = ? ORDER BY Date, ExpiryDate, StrikePrice",
            [sym],
        )
        return _filter_expiry(res)

    def panel(
        self,
        symbols: list[str],
        field: str = "Adj Close",
        start_year: int = 2024,
        end_year: int = 2026,
        exchange: str | None = None,
    ) -> pd.DataFrame:
        """Stream a date-aligned 2D (Date x Symbol) matrix over HTTPS."""
        df = self.download(symbols, start_year=start_year, end_year=end_year, exchange=exchange)
        if df.empty:
            return pd.DataFrame()
        col = field if field in df.columns else "Close"
        df["Date"] = pd.to_datetime(df["Date"]).dt.normalize()
        return df.pivot_table(index="Date", columns="Symbol", values=col, aggfunc="last").sort_index()

    def continuous_futures(
        self,
        symbol: str = "NIFTY",
        contract: int = 1,
        start_year: int = 2024,
        end_year: int = 2026,
        exchange: str | None = None,
    ) -> pd.DataFrame:
        """Stream continuous front-month (1) or next-month (2) futures over HTTPS."""
        if start_year > end_year:
            return pd.DataFrame()
        self._ensure_httpfs()
        sym, exch_code, _ = self._parse_symbol_and_exchange(symbol, exchange)
        exch = "bse" if (sym in ("SENSEX", "BANKEX") or exch_code == "BSE") else "nse"
        raw_urls = [self._asset_url("derivatives", f"{exch}_fo_{yr}.parquet") for yr in range(start_year, end_year + 1)]
        urls = [u for u in self._resolve_cdn_urls_parallel(raw_urls) if u]
        if not urls:
            return pd.DataFrame()
        url_sql = ", ".join(f"'{u}'" for u in urls)
        aliases = self._fo_aliases(sym)
        ph = ", ".join(["?"] * len(aliases))
        df = self._safe_query(
            f"""
            WITH active_fut AS (
                SELECT *,
                    ROW_NUMBER() OVER (PARTITION BY CAST(Date AS DATE) ORDER BY CAST(ExpiryDate AS DATE) ASC) AS rk
                FROM read_parquet([{url_sql}], union_by_name=true)
                WHERE Symbol IN ({ph}) AND OptionType IN ('XX', 'FF') AND CAST(ExpiryDate AS DATE) >= CAST(Date AS DATE)
            )
            SELECT * EXCLUDE (rk) FROM active_fut WHERE rk = ? ORDER BY Date ASC
            """,
            [*aliases, contract],
        )
        return _canonicalize_fo_instrument_type(df)

    def sql(self, query: str, params: list[Any] | None = None) -> pd.DataFrame:
        """Execute arbitrary analytical SQL over remote Parquet datasets via DuckDB."""
        return self._safe_query(query, params)

    def _screener_row_for_symbol(self, symbol: str | int):
        """Return the first screener row for `symbol` using a safely escaped SQL literal."""
        esc = _escape_sql_literal(symbol)
        try:
            scr = self.screener(f"Symbol = '{esc}'")
            if not scr.empty:
                return scr.iloc[0]
        except Exception:
            pass
        return None

    def info(self, symbol: str) -> dict[str, Any]:
        """Return summary dict combining SecurityIdentity metadata, technicals, and valuation."""
        clean = self._clean_sym(symbol)
        sym = self._resolve_for_exchange(clean, "NSE") if self.use_pack else clean
        idx_data = self._load_ticker_index("NSE") if self.use_pack else None
        meta = (idx_data or {}).get("tickers", {}).get(sym, {}).get("meta", {})
        out: dict[str, Any] = {
            "symbol": sym,
            "bseCode": meta.get("bse_code"),
            "isin": meta.get("isin"),
            "longName": meta.get("company_name") or meta.get("name") or sym,
            "industry": meta.get("industry"),
            "faceValue": meta.get("face_value"),
        }
        try:
            row = self._screener_row_for_symbol(sym)
            if row is not None:
                close_p = float(row["Close"]) if pd.notna(row.get("Close")) else None
                out.update({
                    "regularMarketPrice": close_p,
                    "fiftyDayAverage": float(row["SMA_50"]) if pd.notna(row.get("SMA_50")) else None,
                    "twoHundredDayAverage": float(row["SMA_200"]) if pd.notna(row.get("SMA_200")) else None,
                    "fiftyTwoWeekHigh": float(row["High_52W"]) if pd.notna(row.get("High_52W")) else None,
                    "fiftyTwoWeekLow": float(row["Low_52W"]) if pd.notna(row.get("Low_52W")) else None,
                    "volume": int(row["Volume"]) if pd.notna(row.get("Volume")) else None,
                    "trailingPE": float(row["PE"]) if pd.notna(row.get("PE")) else None,
                    "trailingEps": float(row["BasicEPS_Rs"]) if pd.notna(row.get("BasicEPS_Rs")) else None,
                    "totalRevenueCr": float(row["Sales_Cr"]) if pd.notna(row.get("Sales_Cr")) else None,
                    "netIncomeCr": float(row["NetProfit_Cr"]) if pd.notna(row.get("NetProfit_Cr")) else None,
                    "returnOnEquityPct": float(row["ROE_Pct"]) if pd.notna(row.get("ROE_Pct")) else None,
                    "debtToEquity": float(row["DebtToEquity"]) if pd.notna(row.get("DebtToEquity")) else None,
                    "heldPercentPromoters": float(row["PromoterPct"]) if pd.notna(row.get("PromoterPct")) else None,
                    "promoterPledgedPct": float(row["PromoterPledgedPct"]) if pd.notna(row.get("PromoterPledgedPct")) else None,
                    "heldPercentFPI": float(row["FPI_Pct"]) if pd.notna(row.get("FPI_Pct")) else None,
                    "heldPercentMutualFunds": float(row["MutualFundsPct"]) if pd.notna(row.get("MutualFundsPct")) else None,
                })
        except Exception:
            pass
        return out

    def calendar(self, symbol: str | None = None) -> pd.DataFrame:
        """Return upcoming Board Meetings over HTTPS."""
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("actions", "upcoming_board_meetings.parquet"))
        if not url:
            return pd.DataFrame()
        if symbol:
            aliases = self._all_aliases_for_symbol(symbol, "NSE")
            if len(aliases) == 1:
                return self._safe_query(
                    f"SELECT * FROM read_parquet('{url}') WHERE Symbol = ?",
                    aliases,
                )
            ph = ", ".join(["?"] * len(aliases))
            return self._safe_query(
                f"SELECT * FROM read_parquet('{url}') WHERE Symbol IN ({ph})",
                aliases,
            )
        return self._safe_query(f"SELECT * FROM read_parquet('{url}')")

    def fo_ban_list(self) -> pd.DataFrame:
        """Return current F&O security ban list over HTTPS."""
        self._ensure_httpfs()
        url = self._resolve_cdn_url(self._asset_url("derivatives", "fo_ban_list.parquet"))
        if not url:
            return pd.DataFrame()
        return self._safe_query(f"SELECT * FROM read_parquet('{url}')")

    def income_stmt(self, symbol: str, period_type: str = "Quarterly") -> pd.DataFrame:
        """Stream transposed Income Statement (`bfinance`/`yfinance` format) over HTTPS."""
        from datalake.finengine_bridge import transpose_financials_to_statement
        df = self.financials(symbol, period_type=period_type)
        if df.empty and period_type == "Annual":
            df = self.financials(symbol, period_type="Quarterly")
        return transpose_financials_to_statement(df, "income_stmt")

    def balance_sheet(self, symbol: str, period_type: str = "Quarterly") -> pd.DataFrame:
        """Stream transposed Balance Sheet (`bfinance`/`yfinance` format) over HTTPS."""
        from datalake.finengine_bridge import transpose_financials_to_statement
        df = self.financials(symbol, period_type=period_type)
        if df.empty and period_type == "Annual":
            df = self.financials(symbol, period_type="Quarterly")
        return transpose_financials_to_statement(df, "balance_sheet")

    def cashflow(self, symbol: str, period_type: str = "Quarterly") -> pd.DataFrame:
        """Stream transposed Cash Flow Statement (`bfinance`/`yfinance` format) over HTTPS."""
        from datalake.finengine_bridge import transpose_financials_to_statement
        df = self.financials(symbol, period_type=period_type)
        if df.empty and period_type == "Annual":
            df = self.financials(symbol, period_type="Quarterly")
        return transpose_financials_to_statement(df, "cashflow")

    def custom_ratios(self, symbol: str) -> dict[str, Any]:
        """Compute `bfinance` & `finengine` forensic ratios from remote Dossier + Screener."""
        from datalake.finengine_bridge import compute_forensic_ratios

        sym = self._clean_sym(symbol)
        dos = self.dossier(sym)
        fin_df = dos.get("financials", pd.DataFrame())
        if fin_df.empty:
            fin_df = self.financials(sym, period_type="Quarterly")
        scr_row = None
        try:
            row = self._screener_row_for_symbol(sym)
            if row is not None:
                scr_row = row.to_dict()
        except Exception:
            pass
        return compute_forensic_ratios(
            fin_df,
            current_price=scr_row.get("Close") if scr_row else None,
            market_cap_cr=scr_row.get("MarketCap_Cr") if scr_row else None,
            total_shares=scr_row.get("TotalShares") if scr_row else None,
        )

    def shareholding_trends(self, symbol: str) -> dict[str, Any]:
        """Stream FinEngine quarterly/yearly shareholding tables & Recharts series."""
        from datalake.finengine_bridge import format_shareholding_for_finengine
        sym = self._clean_sym(symbol)
        return format_shareholding_for_finengine(self.shareholding(sym), sym)

    def research_profile(self, symbol: str) -> dict[str, Any]:
        """Stream a 360-degree FinEngine EquityResearchService profile in 1 Dossier + 1 Screener call."""
        from datalake.finengine_bridge import build_research_profile

        sym = self._clean_sym(symbol)
        idx_data = self._load_ticker_index("NSE") or {}
        canon = self._resolve_for_exchange(sym, "NSE")
        meta = idx_data.get("tickers", {}).get(canon, {}).get("meta", {})
        dos = self.dossier(canon)
        fin_df = dos.get("financials", pd.DataFrame())
        shp_df = self.shareholding(canon)
        concalls_df = dos.get("concalls", pd.DataFrame())
        scr_row = None
        try:
            row = self._screener_row_for_symbol(canon)
            if row is not None:
                scr_row = row.to_dict()
        except Exception:
            pass
        return build_research_profile(
            symbol=canon,
            company_name=meta.get("company_name") or meta.get("name") or canon,
            bse_code=meta.get("bse_code"),
            isin=meta.get("isin"),
            industry=meta.get("industry"),
            face_value=meta.get("face_value"),
            screener_row=scr_row,
            fin_df=fin_df,
            shp_df=shp_df,
            concalls_df=concalls_df,
            named_holders_df=dos.get("named_holders", pd.DataFrame()),
            annual_reports_df=dos.get("annual_reports", pd.DataFrame()),
        )

    def run_screen(self, strategy: str = "coffee_can") -> pd.DataFrame:
        """Run a pre-built institutional screen (`coffee_can`, `magic_formula`, `debt_free`, etc.) over remote snapshot."""
        from datalake.finengine_bridge import INSTITUTIONAL_SCREENS

        key = strategy.strip().lower()
        spec = INSTITUTIONAL_SCREENS.get(key)
        if not spec:
            raise ValueError(f"Unknown screen strategy '{strategy}'. Available: {list(INSTITUTIONAL_SCREENS.keys())}")
        base = self.screener(spec["sql_filter"])
        if base.empty:
            return base
        order_by = spec.get("order_by")
        if order_by:
            cur = self.con.cursor()
            cur.register("_rem_scr_sub", base)
            return cur.execute(f"SELECT * FROM _rem_scr_sub ORDER BY {order_by}").df()
        return base

    def delivery_anomalies(
        self,
        symbols: list[str] | None = None,
        lookback_sessions: int = 30,
        z_threshold: float = 1.5,
    ) -> dict[str, Any]:
        """Compute symbol-scoped delivery-% z-score anomalies over remote pack slices."""
        from datalake.finengine_bridge import compute_delivery_anomalies_from_frames

        syms = symbols or ["RELIANCE", "TCS", "HDFCBANK", "INFY"]
        cur_yr = pd.Timestamp.now().year
        price_frames = {s: self.history(s, start_year=cur_yr - 1, end_year=cur_yr, auto_adjust=False) for s in syms}
        return compute_delivery_anomalies_from_frames(
            price_frames, lookback_sessions=lookback_sessions, z_threshold=z_threshold
        )

    def liquidity_limits(
        self,
        positions: list[dict[str, Any]],
        lookback_sessions: int = 30,
        base_currency: str = "INR",
    ) -> dict[str, Any]:
        """Compute 30-day ADV, Amihud illiquidity, and days-to-liquidate over remote pack slices."""
        from datalake.finengine_bridge import compute_portfolio_liquidity_limits

        cur_yr = pd.Timestamp.now().year
        syms = [
            self._clean_sym(str(p.get("symbol") or p.get("ticker") or ""))
            for p in positions
            if p.get("symbol") or p.get("ticker")
        ]
        price_frames = {s: self.history(s, start_year=cur_yr - 1, end_year=cur_yr, auto_adjust=False) for s in syms if s}
        return compute_portfolio_liquidity_limits(
            positions=positions,
            price_frames=price_frames,
            lookback_sessions=lookback_sessions,
            base_currency=base_currency,
        )

    def ai_context_india(
        self,
        positions: list[dict[str, Any]] | None = None,
        symbols: list[str] | None = None,
        lookback_sessions: int = 30,
    ) -> dict[str, Any]:
        """Assemble the 3-component `finengine` `ai_context_india` payload from remote data lake."""
        from datalake.finengine_bridge import build_ai_context_india

        pos_list = positions or [
            {"symbol": s, "quantity": 1000, "market_value": 2500000.0}
            for s in (symbols or ["RELIANCE", "TCS", "HDFCBANK", "INFY"])
        ]
        target_syms = symbols or [
            self._clean_sym(str(p.get("symbol") or p.get("ticker") or ""))
            for p in pos_list
        ]
        flows_df = self.fii_dii_flows()
        deliv = self.delivery_anomalies(symbols=target_syms, lookback_sessions=lookback_sessions)
        liq = self.liquidity_limits(positions=pos_list, lookback_sessions=lookback_sessions)
        try:
            poi_df = self.participant_oi()
        except Exception:
            poi_df = pd.DataFrame()
        try:
            bans_df = self.fo_ban_list()
            ban_syms = bans_df["Symbol"].dropna().astype(str).tolist() if not bans_df.empty and "Symbol" in bans_df.columns else []
        except Exception:
            ban_syms = []
        return build_ai_context_india(
            flows_df=flows_df,
            delivery_payload=deliv,
            liquidity_payload=liq,
            participant_oi_df=poi_df,
            fo_ban_symbols=ban_syms,
        )


# Alias for compatibility with UnifiedLakeEngine naming convention
RemoteLakeEngine = RemoteLakeClient
