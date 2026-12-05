from __future__ import annotations

import asyncio
import calendar
import io
import json
import logging
import math
import re
from datetime import date, timedelta

import numpy as np
import pandas as pd

from datalake.config import LakeConfig, is_unofficial_fallback_enabled, today_ist
from datalake.http_client import ARCHIVE_HEADERS, ResilientHTTPClient
from datalake.state import StateStore
from datalake.storage import upsert_parquet_partition

logger = logging.getLogger("datalake.funds_flows")

ISIN_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$")
AMFI_MONTHLY_INDEX_URL = "https://www.amfiindia.com/research-information/amfi-monthly"
_ROMAN_UPPER_RE = re.compile(r"^(?:I|II|III|IV|V|VI|VII|VIII|IX|X)$")

AMFI_DAILY_MIRRORS = (
    "https://portal.amfiindia.com/spages/NAVAll.txt",
    "https://www.amfiindia.com/spages/NAVAll.txt",
    "https://portal.amfiindia.com/spages/NavOpen.txt",
)

# Benchmark flagship schemes (active since 2006) used when AMFI portal is under weekend maintenance
CORE_MFAPI_SCHEMES = (
    119062,  # HDFC Large and Mid Cap Fund
    120503,  # Axis ELSS Tax Saver Fund
    122639,  # Parag Parikh Flexi Cap Fund
    118989,  # HDFC Flexi Cap Fund (2006+ history)
    100122,  # HDFC Balanced Advantage Fund (2006+ history)
)


class FundsAndFlowsScraper:
    """Scrapes AMFI Mutual Fund NAVs (2006–Present, with MFapi.in failover) and NSE F&O Participant OI."""

    AMFI_HIST_URL = "https://portal.amfiindia.com/DownloadNAVHistoryReport_Po.aspx"

    def __init__(self, http: ResilientHTTPClient, state: StateStore, cfg: LakeConfig):
        self.http = http
        self.state = state
        self.cfg = cfg

    async def sync_amfi_daily(self) -> None:
        df = pd.DataFrame()
        used_url = AMFI_DAILY_MIRRORS[0]
        raw_content = None

        for url in AMFI_DAILY_MIRRORS:
            try:
                resp = await self.http.get(url, headers=ARCHIVE_HEADERS, timeout=90.0)
                if resp.status_code == 200 and ";" in resp.text:
                    parsed = self._parse_amfi_text(resp.text)
                    if len(parsed) >= 100:
                        df = parsed
                        used_url = url
                        raw_content = resp.content
                        break
            except Exception as exc:
                logger.debug("[AMFI Mirror %s] %s", url, exc)

        # Weekend maintenance failover: optional api.mfapi.in fallback (strictly opt-in)
        if df.empty:
            if is_unofficial_fallback_enabled():
                logger.info("[AMFI Daily] AMFI text portal unavailable; syncing flagship schemes via api.mfapi.in...")
                df = await self.sync_schemes_via_mfapi(CORE_MFAPI_SCHEMES, auto_fallback=True)
                used_url = "https://api.mfapi.in/mf"
            else:
                logger.warning(
                    "[AMFI Daily] Official AMFI text portal unavailable and unofficial fallback "
                    "(api.mfapi.in) is disabled; set BFINANCE_ALLOW_UNOFFICIAL_FALLBACK=1 to opt in."
                )

        if df.empty:
            return

        for year, grp in df.groupby(df["Date"].dt.year):
            target = self.cfg.root_dir / "mutual_funds" / f"amfi_nav_{int(year)}.parquet"
            upsert_parquet_partition(
                grp, target, dedup_cols=["Date", "SchemeCode"], sort_cols=["SchemeCode", "Date"]
            )
        max_dt = df["Date"].max().date().isoformat()
        self.state.record("amfi_nav_daily", max_dt, "OK", len(df), raw_content, used_url)
        logger.info("[AMFI NAVs] Ingested %d scheme NAV rows (latest date: %s)", len(df), max_dt)

    async def sync_schemes_via_mfapi(
        self,
        scheme_codes: tuple[int, ...] = CORE_MFAPI_SCHEMES,
        year_filter: int | None = None,
        *,
        auto_fallback: bool = False,
    ) -> pd.DataFrame:
        """Fetch historical NAVs from api.mfapi.in (optionally restricted to `year_filter`)."""
        if auto_fallback and not is_unofficial_fallback_enabled():
            logger.warning(
                "[AMFI MFapi] Skipping automatic unofficial fallback (api.mfapi.in); "
                "set BFINANCE_ALLOW_UNOFFICIAL_FALLBACK=1 to enable."
            )
            return pd.DataFrame()
        frames: list[pd.DataFrame] = []
        for code in scheme_codes:
            url = f"https://api.mfapi.in/mf/{code}"
            try:
                resp = await self.http.get(url, headers={"Accept": "application/json"}, timeout=60.0)
                if resp.status_code != 200:
                    continue
                payload = resp.json()
                meta = payload.get("meta") or {}
                data = payload.get("data") or []
                if not data:
                    continue
                sdf = pd.DataFrame(data)
                sdf["Date"] = pd.to_datetime(sdf["date"], format="%d-%m-%Y", errors="coerce")
                sdf["NAV"] = pd.to_numeric(sdf["nav"], errors="coerce")
                sdf = sdf.dropna(subset=["Date", "NAV"])
                sdf = sdf[np.isfinite(sdf["NAV"]) & (sdf["NAV"] > 0.0)].copy()
                if year_filter is not None:
                    sdf = sdf[sdf["Date"].dt.year == year_filter].copy()
                if sdf.empty:
                    continue
                sdf["SchemeCode"] = meta.get("scheme_code", code)
                sdf["SchemeName"] = meta.get("scheme_name", str(code))
                sdf["AMC"] = meta.get("fund_house")
                sdf["Category"] = meta.get("scheme_category")
                sdf["ISINGrowth"] = meta.get("isin_growth")
                sdf["ISINReinvest"] = meta.get("isin_div_reinvestment")
                frames.append(
                    sdf[["SchemeCode", "SchemeName", "AMC", "Category", "ISINGrowth", "ISINReinvest", "NAV", "Date"]]
                )
            except Exception as exc:
                logger.debug("[MFapi %s] %s", code, exc)

        if not frames:
            return pd.DataFrame()

        combined = pd.concat(frames, ignore_index=True)
        for year, grp in combined.groupby(combined["Date"].dt.year):
            target = self.cfg.root_dir / "mutual_funds" / f"amfi_nav_{int(year)}.parquet"
            upsert_parquet_partition(
                grp, target, dedup_cols=["Date", "SchemeCode"], sort_cols=["SchemeCode", "Date"]
            )
        return combined

    async def backfill_amfi_history(
        self, start_date: date = date(2006, 4, 1), end_date: date | None = None, force: bool = False
    ) -> None:
        """Walks AMFI historical NAVs in 30-day windows with bounded concurrency and batch Parquet writes."""
        end = end_date or today_ist()
        cur = start_date
        pending_windows: list[tuple[date, date, str]] = []
        while cur <= end:
            win_end = min(end, cur + timedelta(days=29))
            key = f"{cur.isoformat()}_{win_end.isoformat()}"
            if not force and self.state.is_completed("amfi_nav_window", key):
                cur = win_end + timedelta(days=1)
                continue
            pending_windows.append((cur, win_end, key))
            cur = win_end + timedelta(days=1)

        if not pending_windows:
            return

        sem = asyncio.Semaphore(3)

        async def _fetch_window(w_start: date, w_end: date, key: str):
            params = {"frmdt": w_start.strftime("%d-%b-%Y"), "todt": w_end.strftime("%d-%b-%Y")}
            async with sem:
                try:
                    resp = await self.http.get(
                        self.AMFI_HIST_URL, headers=ARCHIVE_HEADERS, params=params, timeout=120.0
                    )
                    resp.raise_for_status()
                    df = self._parse_amfi_text(resp.text)
                    await asyncio.sleep(0.3)
                    return key, df, resp.content, None
                except Exception as exc:
                    return key, pd.DataFrame(), None, exc

        for chunk_start in range(0, len(pending_windows), 6):
            batch = pending_windows[chunk_start : chunk_start + 6]
            results = await asyncio.gather(*[_fetch_window(ws, we, k) for ws, we, k in batch])
            frames: list[pd.DataFrame] = []
            ok_windows: list[tuple[str, int, bytes | None]] = []

            for key, df, raw_b, err in results:
                if err is not None:
                    logger.warning("[AMFI History %s] Failed: %s", key, err)
                elif not df.empty:
                    frames.append(df)
                    ok_windows.append((key, len(df), raw_b))

            if frames:
                combined = pd.concat(frames, ignore_index=True)
                for year, grp in combined.groupby(combined["Date"].dt.year):
                    target = self.cfg.root_dir / "mutual_funds" / f"amfi_nav_{int(year)}.parquet"
                    upsert_parquet_partition(
                        grp, target, dedup_cols=["Date", "SchemeCode"], sort_cols=["SchemeCode", "Date"]
                    )
                for key, r_cnt, raw_b in ok_windows:
                    self.state.record("amfi_nav_window", key, "OK", r_cnt, raw_b)
                    logger.info("[AMFI History %s] Saved %d rows", key, r_cnt)

    @staticmethod
    def _parse_amfi_text(raw_text: str) -> pd.DataFrame:
        amc = None
        cat = None
        rows = []
        for raw_line in raw_text.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("Scheme Code;"):
                continue
            if ";" not in line:
                if line.startswith(("Open Ended", "Close Ended", "Interval Fund")):
                    cat = line
                else:
                    amc = line
                continue
            parts = [p.strip() for p in line.split(";")]
            if len(parts) == 6:
                code, isin_g, isin_r, name, nav_s, dt_s = parts
            elif len(parts) >= 8:
                if parts[1] == "-" or ISIN_RE.match(parts[1]):
                    # NAVAll.txt: code;ISIN growth;ISIN reinvest;name;plan;option;NAV;date
                    code, isin_g, isin_r, name, plan, option, nav_s, dt_s = parts[:8]
                    name = " - ".join(p for p in (name, plan, option) if p)
                else:
                    # DownloadNAVHistoryReport_Po.aspx current format:
                    # Scheme Code;NAV Name;Plan;Option;ISIN Div Payout/ISIN Growth;ISIN Div Reinvestment;Net Asset Value;Date
                    # Or legacy 8-column format:
                    # Scheme Code;Scheme Name;ISIN Growth;ISIN Reinvest;Net Asset Value;Repurchase Price;Sale Price;Date
                    p6 = parts[6]
                    p4 = parts[4]
                    is_p6_float = False
                    if p6 and p6 != "-":
                        try:
                            float(p6)
                            is_p6_float = True
                        except ValueError:
                            pass
                    if is_p6_float or (not p4 or p4 == "-" or ISIN_RE.match(p4)):
                        code, name, plan, option, isin_g, isin_r, nav_s, dt_s = parts[:8]
                        if plan or option:
                            suffix = " - ".join(p for p in (plan, option) if p and p.lower() not in name.lower())
                            if suffix:
                                name = f"{name} - {suffix}"
                    else:
                        code, name, isin_g, isin_r, nav_s, _, _, dt_s = parts[:8]
            else:
                continue
            try:
                nav = float(nav_s)
            except ValueError:
                continue
            if not math.isfinite(nav) or nav <= 0.0 or not dt_s or not code.isdigit():
                continue
            rows.append({
                "SchemeCode": int(code),
                "SchemeName": name,
                "AMC": amc,
                "Category": cat,
                "ISINGrowth": None if isin_g in ("-", "") else isin_g,
                "ISINReinvest": None if isin_r in ("-", "") else isin_r,
                "NAV": nav,
                "Date": dt_s,
            })
        df = pd.DataFrame(rows)
        if not df.empty:
            df["Date"] = pd.to_datetime(df["Date"], format="mixed", dayfirst=True, errors="coerce")
            df = df.dropna(subset=["Date"])
        return df

    @staticmethod
    def _clean_amfi_label(text: str) -> str:
        s = re.sub(r"\s+", " ", str(text or "")).strip()
        s = re.sub(r"^(?:##|\*+)\s*", "", s)
        s = re.sub(r"\s*(?:\*+|##)$", "", s)
        return s.strip()

    @staticmethod
    def _to_amfi_float(val: object) -> float:
        if val is None:
            return np.nan
        if isinstance(val, bool):
            return np.nan
        if isinstance(val, (int, float)):
            f = float(val)
            return f if math.isfinite(f) else np.nan
        s = str(val).strip()
        if not s:
            return np.nan
        s = re.sub(r"^(?:##|\*+|#)\s*", "", s)
        s = re.sub(r"\s*(?:\*+|##)$", "", s)
        s = s.replace(",", "").strip()
        if not s or s.lower() in ("-", "--", "na", "n/a", "nil", "none", "nan"):
            return np.nan
        try:
            f = float(s)
            return f if math.isfinite(f) else np.nan
        except ValueError:
            return np.nan

    @staticmethod
    def _parse_amfi_monthly_index(raw_html: str) -> list[dict]:
        """Parse AMFI Monthly Report index from Next.js RSC `self.__next_f.push` `monthlyData` array."""
        if not raw_html:
            return []

        chunks = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', raw_html, re.DOTALL)
        decoded_parts: list[str] = []
        for ch in chunks:
            try:
                decoded_parts.append(json.loads(f'"{ch}"'))
            except Exception:
                decoded_parts.append(ch)
        haystack = "".join(decoded_parts) if decoded_parts else raw_html
        if '"monthlyData":' not in haystack and '"monthlyData":' in raw_html:
            haystack = raw_html

        m = re.search(r'"monthlyData"\s*:\s*', haystack)
        if not m:
            return []

        try:
            decoder = json.JSONDecoder()
            monthly_data, _ = decoder.raw_decode(haystack, m.end())
        except Exception as exc:
            logger.warning("[AMFI Monthly AUM] Failed to decode monthlyData JSON: %s", exc)
            return []

        if not isinstance(monthly_data, list):
            return []

        seen: set[str] = set()
        entries: list[dict] = []
        for fy_group in monthly_data:
            if not isinstance(fy_group, dict):
                continue
            fy_label = str(fy_group.get("Year") or "").strip()
            pages = fy_group.get("Pages") or []
            if not isinstance(pages, list):
                continue
            for page in pages:
                if not isinstance(page, dict):
                    continue
                excel_url = str(page.get("excel_url") or "").strip()
                if not excel_url or not re.search(r"\.xlsx?(?:\?.*)?$", excel_url, re.IGNORECASE):
                    continue
                try:
                    yr = int(str(page.get("year") or "").strip())
                    mo = int(str(page.get("month") or "").strip())
                except ValueError:
                    continue
                if not (1999 <= yr <= 2100 and 1 <= mo <= 12):
                    continue
                key = f"{yr:04d}-{mo:02d}"
                if key in seen:
                    continue
                seen.add(key)
                entries.append({
                    "year": yr,
                    "month": mo,
                    "key": key,
                    "title": str(page.get("Title") or key).strip(),
                    "excel_url": excel_url,
                    "financial_year": str(page.get("financial_year") or fy_label).strip(),
                })

        entries.sort(key=lambda e: (e["year"], e["month"]), reverse=True)
        return entries

    @staticmethod
    def _read_amfi_workbook_rows(raw_bytes: bytes) -> list[list[object]]:
        """Read the primary monthly summary sheet from an AMFI `.xls` (OLE2 BIFF8) or `.xlsx` (OOXML) workbook."""
        if not raw_bytes:
            return []

        # OOXML (.xlsx) — some 2018-2019 AMFI .xls links are actually ZIP/XLSX workbooks
        if raw_bytes[:4] == b"PK\x03\x04":
            import openpyxl

            wb = openpyxl.load_workbook(io.BytesIO(raw_bytes), data_only=True, read_only=True)
            try:
                sheet_name = next(
                    (
                        s
                        for s in wb.sheetnames
                        if "mcr" in s.lower() or "monthly" in s.lower()
                    ),
                    next(
                        (s for s in wb.sheetnames if s.strip().lower() not in ("nsr", "new schemes")),
                        wb.sheetnames[0],
                    ),
                )
                ws = wb[sheet_name]
                return [list(row) for row in ws.iter_rows(values_only=True)]
            finally:
                wb.close()

        # Legacy OLE2 BIFF8 (.xls) — standard 2020-2026 AMFI monthly reports
        if raw_bytes[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
            import xlrd

            wb = xlrd.open_workbook(file_contents=raw_bytes)
            sheet_name = next(
                (
                    s
                    for s in wb.sheet_names()
                    if "mcr" in s.lower() or "monthly" in s.lower()
                ),
                next(
                    (s for s in wb.sheet_names() if s.strip().lower() not in ("nsr", "new schemes")),
                    wb.sheet_names()[0],
                ),
            )
            sh = wb.sheet_by_name(sheet_name)
            return [[sh.cell_value(r, c) for c in range(sh.ncols)] for r in range(sh.nrows)]

        # HTML-table-disguised-as-xls fallback
        head = raw_bytes.lstrip()[:64].lower()
        if head.startswith((b"<html", b"<!doctype", b"<table", b"<?xml")):
            tables = pd.read_html(io.BytesIO(raw_bytes))
            if tables:
                t = max(tables, key=len)
                return [list(t.columns)] + t.values.tolist()

        raise ValueError(f"Unsupported AMFI workbook format (magic={raw_bytes[:8].hex()})")

    @classmethod
    def _parse_amfi_monthly_workbook(
        cls,
        raw_bytes: bytes,
        year: int,
        month: int,
        source_url: str,
    ) -> pd.DataFrame:
        """Parse an AMFI Monthly Report workbook into normalized Crores-denominated category rows."""
        rows = cls._read_amfi_workbook_rows(raw_bytes)
        if not rows:
            return pd.DataFrame()

        header_idx: int | None = None
        for idx, row in enumerate(rows[:25]):
            joined = " ".join(str(c or "").lower() for c in row)
            if ("scheme" in joined) and (
                "folio" in joined or "mobilized" in joined or "aum" in joined or "assets under management" in joined
            ):
                header_idx = idx
                break
        if header_idx is None:
            return pd.DataFrame()

        header_cells = [re.sub(r"\s+", " ", str(c or "")).strip().lower() for c in rows[header_idx]]

        def _find_col(predicates: tuple, default: int | None = None) -> int | None:
            for pred in predicates:
                for i, h in enumerate(header_cells):
                    if pred(h):
                        return i
            return default

        sr_col = _find_col((lambda h: h.startswith("sr"),), default=0)
        name_col = _find_col(
            (
                lambda h: "scheme name" in h or "scheme category" in h,
                lambda h: "scheme" in h and "no." not in h and "no " not in h,
            ),
            default=1,
        )
        schemes_col = _find_col((lambda h: "no. of schemes" in h or "no of schemes" in h,), default=2)
        folios_col = _find_col((lambda h: "folio" in h,), default=3)
        mobilized_col = _find_col((lambda h: "mobilized" in h or "mobilised" in h,), default=4)
        repurchase_col = _find_col((lambda h: "repurchase" in h or "redemption" in h,), default=5)
        net_inflow_col = _find_col((lambda h: "net inflow" in h or "inflow" in h,), default=6)
        net_aum_col = _find_col(
            (
                lambda h: "net assets under management" in h and "average" not in h and "segregated" not in h,
                lambda h: h.startswith("aum") or "aum as on" in h,
            ),
            default=7,
        )
        avg_aum_col = _find_col(
            (
                lambda h: "average net assets" in h,
                lambda h: "aaum" in h or "average aum" in h,
            ),
            default=8,
        )

        report_date = pd.Timestamp(year, month, calendar.monthrange(year, month)[1])
        scheme_type: str | None = None
        scheme_group: str | None = None
        parsed_rows: list[dict] = []

        def _cell(row: list[object], col_idx: int | None) -> object:
            if col_idx is None or col_idx >= len(row):
                return None
            return row[col_idx]

        for row in rows[header_idx + 1 :]:
            sr_raw = str(_cell(row, sr_col) or "").strip()
            name_raw = re.sub(r"\s+", " ", str(_cell(row, name_col) or "")).strip()
            if not name_raw:
                continue

            low_name = name_raw.lower()
            if low_name.startswith(("**", "##", "* ", "note:", "source:", "notes:")):
                continue

            schemes = cls._to_amfi_float(_cell(row, schemes_col))
            folios = cls._to_amfi_float(_cell(row, folios_col))
            mobilized = cls._to_amfi_float(_cell(row, mobilized_col))
            repurchase = cls._to_amfi_float(_cell(row, repurchase_col))
            net_inflow = cls._to_amfi_float(_cell(row, net_inflow_col))
            net_aum = cls._to_amfi_float(_cell(row, net_aum_col))
            avg_aum = cls._to_amfi_float(_cell(row, avg_aum_col))

            nums = (schemes, folios, mobilized, repurchase, net_inflow, net_aum, avg_aum)
            if all(pd.isna(v) for v in nums):
                cleaned_hdr = cls._clean_amfi_label(name_raw)
                if re.fullmatch(r"[A-D]", sr_raw) or any(
                    kw in low_name for kw in ("open ended schemes", "close ended schemes", "interval schemes")
                ):
                    if "open ended" in low_name:
                        scheme_type = "Open Ended Schemes"
                    elif "close ended" in low_name:
                        scheme_type = "Close Ended Schemes"
                    elif "interval" in low_name:
                        scheme_type = "Interval Schemes"
                    else:
                        scheme_type = cleaned_hdr
                    scheme_group = None
                elif _ROMAN_UPPER_RE.fullmatch(sr_raw):
                    scheme_group = cleaned_hdr
                continue

            label = cls._clean_amfi_label(name_raw)
            low_label = label.lower()
            if low_label.startswith("grand total"):
                category = "Grand Total"
                sub_category = "Grand Total"
            elif low_label.startswith("total ") or re.match(r"^total\s+[a-z]\b", low_label):
                category = label
                sub_category = "Total"
            elif re.match(r"^sub\s*-?\s*total\b", low_label):
                parts = [p for p in (scheme_type, scheme_group, "Sub Total") if p]
                category = " - ".join(parts) if parts else label
                sub_category = "Sub Total"
            elif "fund of funds" in low_label and "domestic" in low_label:
                category = label
                sub_category = label
            else:
                sub_category = label
                parts = [p for p in (scheme_type, scheme_group, label) if p]
                category = " - ".join(parts) if parts else label

            parsed_rows.append({
                "Date": report_date,
                "Category": category,
                "SubCategory": sub_category,
                "Schemes": schemes,
                "Folios": folios,
                "FundsMobilized_Cr": mobilized,
                "Repurchase_Cr": repurchase,
                "NetInflow_Cr": net_inflow,
                "NetAUM_Cr": net_aum,
                "AvgAUM_Cr": avg_aum,
                "SourceURL": source_url,
            })

        if not parsed_rows:
            return pd.DataFrame()

        df = pd.DataFrame(parsed_rows)
        df["Date"] = pd.to_datetime(df["Date"]).dt.normalize()
        num_cols = [
            "Schemes",
            "Folios",
            "FundsMobilized_Cr",
            "Repurchase_Cr",
            "NetInflow_Cr",
            "NetAUM_Cr",
            "AvgAUM_Cr",
        ]
        for col in num_cols:
            df[col] = pd.to_numeric(df[col], errors="coerce").replace([np.inf, -np.inf], np.nan)
        return df.drop_duplicates(subset=["Date", "Category"], keep="last").reset_index(drop=True)

    async def sync_amfi_monthly_aum(
        self,
        start_year: int = 2018,
        max_months: int | None = None,
        force: bool = False,
    ) -> pd.DataFrame:
        """Discover and ingest official AMFI Monthly AUM reports into `mutual_funds/amfi_monthly_aum.parquet`."""
        resp = await self.http.get(AMFI_MONTHLY_INDEX_URL, headers=ARCHIVE_HEADERS, timeout=60.0)
        resp.raise_for_status()

        entries = [e for e in self._parse_amfi_monthly_index(resp.text) if e["year"] >= start_year]
        if not entries:
            logger.warning("[AMFI Monthly AUM] No monthly entries found from %s", AMFI_MONTHLY_INDEX_URL)
            return pd.DataFrame()

        if max_months is not None:
            entries = entries[: max(0, int(max_months))]

        done_keys = set() if force else self.state.completed_keys("amfi_monthly_aum")
        pending = [e for e in entries if e["key"] not in done_keys]
        if not pending:
            logger.info("[AMFI Monthly AUM] All %d target months already synced.", len(entries))
            return pd.DataFrame()

        sem = asyncio.Semaphore(3)

        async def _fetch_month(entry: dict):
            url = entry["excel_url"]
            async with sem:
                try:
                    wb_resp = await self.http.get(url, headers=ARCHIVE_HEADERS, timeout=60.0)
                    await asyncio.sleep(0.2)
                    if wb_resp.status_code != 200 or not wb_resp.content:
                        return entry, pd.DataFrame(), None, f"HTTP {wb_resp.status_code}"
                    df = self._parse_amfi_monthly_workbook(wb_resp.content, entry["year"], entry["month"], url)
                    return entry, df, wb_resp.content, None
                except Exception as exc:
                    return entry, pd.DataFrame(), None, exc

        results = await asyncio.gather(*[_fetch_month(e) for e in pending])
        frames: list[pd.DataFrame] = []
        ok_records: list[tuple[str, int, bytes | None, str]] = []

        for entry, df, raw_b, err in results:
            key = entry["key"]
            url = entry["excel_url"]
            if err is not None:
                logger.warning("[AMFI Monthly AUM %s] Failed (%s): %s", key, url, err)
                self.state.record("amfi_monthly_aum", key, "FAILED", source_url=url)
            elif not df.empty:
                frames.append(df)
                ok_records.append((key, len(df), raw_b, url))

        if not frames:
            return pd.DataFrame()

        combined = pd.concat(frames, ignore_index=True)
        target = self.cfg.root_dir / "mutual_funds" / "amfi_monthly_aum.parquet"
        upsert_parquet_partition(
            combined,
            target,
            dedup_cols=["Date", "Category"],
            sort_cols=["Date", "Category"],
        )
        for key, row_cnt, raw_b, s_url in ok_records:
            self.state.record("amfi_monthly_aum", key, "OK", row_cnt, raw_b, s_url)
        logger.info(
            "[AMFI Monthly AUM] Synced %d month(s), %d category rows -> %s",
            len(ok_records),
            len(combined),
            target,
        )
        return combined

    async def sync_participant_oi(self, start_date: date, end_date: date, force: bool = False) -> None:
        await self._sync_participant_csv(
            dataset="nse_participant_oi",
            file_prefix="fao_participant_oi",
            start_date=start_date,
            end_date=end_date,
            force=force,
        )

    async def sync_participant_vol(self, start_date: date, end_date: date, force: bool = False) -> None:
        await self._sync_participant_csv(
            dataset="nse_participant_vol",
            file_prefix="fao_participant_vol",
            start_date=start_date,
            end_date=end_date,
            force=force,
        )

    async def _sync_participant_csv(
        self, dataset: str, file_prefix: str, start_date: date, end_date: date, force: bool = False
    ) -> None:
        done_keys = set() if force else self.state.completed_keys(dataset)
        freeze_cutoff = today_ist() - timedelta(days=self.cfg.holiday_freeze_days)
        sem = asyncio.Semaphore(self.cfg.archive_concurrency)

        for year in range(max(2012, start_date.year), end_date.year + 1):
            yr_start = max(start_date, date(year, 1, 1))
            yr_end = min(end_date, date(year, 12, 31))
            pending = [
                yr_start + timedelta(days=i)
                for i in range((yr_end - yr_start).days + 1)
                if (yr_start + timedelta(days=i)).weekday() < 5
                and (yr_start + timedelta(days=i)).isoformat() not in done_keys
            ]
            if not pending:
                continue

            async def _fetch(d: date):
                url = f"https://nsearchives.nseindia.com/content/nsccl/{file_prefix}_{d:%d%m%Y}.csv"
                async with sem:
                    try:
                        resp = await self.http.get(url, headers=ARCHIVE_HEADERS)
                        await asyncio.sleep(self.cfg.polite_delay_sec)
                        if resp.status_code in (404, 403):
                            return d, None, None, url, None
                        head_txt = resp.text[:250].lstrip()
                        if head_txt.startswith("<") or "Client Type" not in head_txt:
                            return d, None, None, url, None
                        lines = [ln for ln in resp.text.splitlines() if ln.strip()]
                        header_idx = next((i for i, ln in enumerate(lines) if "Client Type" in ln), 0)
                        df = pd.read_csv(io.StringIO("\n".join(lines[header_idx:])), on_bad_lines="skip")
                        df.columns = [c.strip() for c in df.columns]
                        df = df.loc[:, [c for c in df.columns if not (c.startswith("Unnamed:") and df[c].isna().all())]]
                        if "Client Type" not in df.columns:
                            return d, None, None, url, None
                        df = df[df["Client Type"].astype(str).str.strip().isin(["Client", "DII", "FII", "Pro"])].copy()
                        df["Client Type"] = df["Client Type"].astype(str).str.strip()
                        for col in df.columns:
                            if col not in ("Client Type", "Date"):
                                df[col] = pd.to_numeric(
                                    df[col].astype(str).str.replace(",", "").str.strip().replace("-", pd.NA),
                                    errors="coerce",
                                ).replace([np.inf, -np.inf], np.nan)
                        df["Date"] = pd.Timestamp(d)
                        return d, df, resp.content, url, None
                    except Exception as exc:
                        return d, None, None, url, exc

            for chunk_start in range(0, len(pending), 22):
                batch = pending[chunk_start : chunk_start + 22]
                results = await asyncio.gather(*[_fetch(d) for d in batch])
                frames = []
                ok_records = []

                for d, df, raw_b, url, err in results:
                    key = d.isoformat()
                    if err:
                        self.state.record(dataset, key, "FAILED", source_url=url)
                    elif df is None or df.empty:
                        if d <= freeze_cutoff:
                            self.state.record(dataset, key, "HOLIDAY", source_url=url)
                    else:
                        frames.append(df)
                        ok_records.append((key, len(df), raw_b, url))

                if frames:
                    target = self.cfg.root_dir / "flows" / f"{file_prefix}_{year}.parquet"
                    upsert_parquet_partition(
                        pd.concat(frames, ignore_index=True),
                        target,
                        dedup_cols=["Date", "Client Type"],
                        sort_cols=["Date", "Client Type"],
                    )
                    for key, r_cnt, raw_b, s_url in ok_records:
                        self.state.record(dataset, key, "OK", r_cnt, raw_b, s_url)
