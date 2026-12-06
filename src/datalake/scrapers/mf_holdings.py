from __future__ import annotations

import inspect
import io
import logging
import math
import re
import urllib.parse
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from datalake.config import LakeConfig
from datalake.http_client import ARCHIVE_HEADERS
from datalake.storage import upsert_parquet_partition, write_parquet_atomic

logger = logging.getLogger("datalake.mf_holdings")

SCHEME_HOLDINGS_COLS: list[str] = [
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

ASSET_CLASSES: frozenset[str] = frozenset({
    "EQUITY",
    "DEBT",
    "CASH",
    "REIT_INVIT",
    "OTHER",
})

WEIGHT_SUM_MIN = 95.0
WEIGHT_SUM_MAX = 102.0

_ISIN_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$")
_YYYYMM_RE = re.compile(r"^(\d{4})[-/]?(\d{2})$")


def _normalize_disclosure_month(disclosure_month: date | str | pd.Timestamp) -> pd.Timestamp:
    """Normalize a disclosure month input (`date`, `YYYY-MM`, `YYYYMM`, `YYYY-MM-DD`) to first-of-month Timestamp."""
    if isinstance(disclosure_month, pd.Timestamp):
        return pd.Timestamp(disclosure_month.year, disclosure_month.month, 1)
    if isinstance(disclosure_month, date):
        return pd.Timestamp(disclosure_month.year, disclosure_month.month, 1)
    s = str(disclosure_month).strip()
    m = _YYYYMM_RE.match(s)
    if m:
        return pd.Timestamp(int(m.group(1)), int(m.group(2)), 1)
    ts = pd.to_datetime(s, errors="coerce")
    if pd.isna(ts):
        raise ValueError(f"Invalid disclosure_month: {disclosure_month!r}")
    return pd.Timestamp(ts.year, ts.month, 1)


def _to_float(val: object) -> float:
    if val is None or val is pd.NA or isinstance(val, bool):
        return float("nan")
    if isinstance(val, (int, float, np.number)):
        f = float(val)
        return f if math.isfinite(f) else float("nan")
    s = str(val).strip().replace("%", "").replace(",", "")
    if not s or s.lower() in ("-", "--", "na", "n/a", "nil", "none", "nan"):
        return float("nan")
    try:
        f = float(s)
        return f if math.isfinite(f) else float("nan")
    except ValueError:
        return float("nan")


def _classify_asset_class(raw_asset: object, instrument_name: str, sector: str) -> str:
    """Map raw AMC statutory disclosure asset class / instrument / sector into canonical enum."""
    raw = str(raw_asset or "").strip().upper()
    if raw in ASSET_CLASSES:
        return raw

    combined = f"{raw} {instrument_name} {sector}".lower()

    if any(kw in combined for kw in ("reit", "invit", "real estate investment trust", "infrastructure investment trust")):
        return "REIT_INVIT"
    if any(
        kw in combined
        for kw in (
            "treps",
            "cblo",
            "reverse repo",
            "tri-party repo",
            "net receivables",
            "net current assets",
            "cash & cash",
            "cash and cash",
            "cash & equivalents",
            "call money",
            "margin deposit",
        )
    ) or raw in ("CASH", "CASH & EQUIVALENTS", "CASH EQUIVALENTS"):
        return "CASH"
    if any(
        kw in combined
        for kw in (
            "debt",
            "bond",
            "ncd",
            "debenture",
            "g-sec",
            "gsec",
            "goi ",
            "government of india",
            "t-bill",
            "tbill",
            "treasury bill",
            "commercial paper",
            "certificate of deposit",
            "sovereign",
            "sdl",
            "state development loan",
            "money market",
            "securitised",
            "ptc",
        )
    ):
        return "DEBT"
    if any(kw in combined for kw in ("equity", "equities", "listed", "shares", "adr", "gdr", "stock")):
        return "EQUITY"
    if (
        raw == ""
        and instrument_name
        and any(kw in instrument_name.lower() for kw in ("ltd", "limited", "inc", "corp", "plc"))
    ):
        return "EQUITY"
    return "OTHER"


def _find_col(columns: list[str], candidates: tuple[str, ...]) -> str | None:
    norm_map = {re.sub(r"\s+", " ", str(c)).strip().lower(): c for c in columns}
    for cand in candidates:
        if cand in norm_map:
            return norm_map[cand]
    for cand in candidates:
        for norm_name, orig in norm_map.items():
            if cand in norm_name:
                return orig
    return None


def _normalize_isin(raw_isin: object, asset_class: str, instrument_name: str, row_idx: int) -> str:
    s = str(raw_isin or "").strip().upper()
    if _ISIN_RE.match(s):
        return s
    if s and s not in ("-", "--", "NA", "N/A", "NIL", "NONE", "NAN"):
        return s
    slug = re.sub(r"[^A-Z0-9]+", "_", instrument_name.upper()).strip("_")[:24]
    if not slug:
        slug = f"ROW{row_idx}"
    return f"NOISIN_{asset_class}_{slug}"


def parse_amc_holdings_frame(
    df: pd.DataFrame,
    *,
    disclosure_month: date | str,
    scheme_code: str,
    amc: str,
) -> tuple[pd.DataFrame, list[str]]:
    """
    Normalize an official AMC monthly statutory scheme portfolio disclosure DataFrame into
    `SCHEME_HOLDINGS_COLS`. Validates `sum(weight_pct)` within `[95.0, 102.0]` and appends
    a clear warning string if outside bounds without silently dropping rows.
    """
    month_ts = _normalize_disclosure_month(disclosure_month)
    scheme_code_s = str(scheme_code).strip()
    amc_s = str(amc).strip()
    warnings_list: list[str] = []

    if df is None or df.empty:
        empty = pd.DataFrame(columns=SCHEME_HOLDINGS_COLS)
        empty["disclosure_month"] = pd.to_datetime(empty["disclosure_month"])
        empty["weight_pct"] = empty["weight_pct"].astype("float64")
        empty["market_value_lakhs"] = empty["market_value_lakhs"].astype("float64")
        warnings_list.append(
            f"Weight sum anomaly for scheme {scheme_code_s} ({month_ts.strftime('%Y-%m')}): "
            f"empty holdings frame (sum(weight_pct)=0.00% outside [{WEIGHT_SUM_MIN}, {WEIGHT_SUM_MAX}])."
        )
        return empty, warnings_list

    cols = list(df.columns)
    isin_col = _find_col(cols, ("isin", "isin code", "isin no"))
    name_col = _find_col(
        cols,
        ("instrument_name", "name of the instrument", "instrument name", "security name", "instrument", "name"),
    )
    asset_col = _find_col(cols, ("asset_class", "asset class", "instrument type", "category"))
    sector_col = _find_col(cols, ("sector", "industry / rating", "industry/rating", "industry", "rating"))
    weight_col = _find_col(cols, ("weight_pct", "% to net assets", "% to nav", "weight (%)", "weight %", "weight"))
    mv_col = _find_col(
        cols,
        (
            "market_value_lakhs",
            "market/fair value (rs. in lacs)",
            "market value (rs. in lakhs)",
            "market value (lakhs)",
            "market value (lacs)",
            "market/fair value",
            "market value",
        ),
    )

    records: list[dict[str, object]] = []
    seen_synthetic_isins: dict[str, int] = {}
    for idx, row in enumerate(df.itertuples(index=False)):
        row_dict = dict(zip(cols, row))
        inst_name = str(row_dict.get(name_col, "") if name_col else "").strip()
        if inst_name.lower() in ("nan", "none"):
            inst_name = ""
        sector_val = str(row_dict.get(sector_col, "") if sector_col else "").strip()
        if sector_val.lower() in ("nan", "none"):
            sector_val = ""
        raw_asset = row_dict.get(asset_col) if asset_col else None
        asset_cls = _classify_asset_class(raw_asset, inst_name, sector_val)
        isin_val = _normalize_isin(row_dict.get(isin_col) if isin_col else None, asset_cls, inst_name, idx)
        if isin_val.startswith("NOISIN_"):
            base_isin = isin_val
            occ = seen_synthetic_isins.get(base_isin, 0) + 1
            seen_synthetic_isins[base_isin] = occ
            if occ > 1:
                candidate = f"{base_isin}_{occ}"
                while candidate in seen_synthetic_isins:
                    occ += 1
                    candidate = f"{base_isin}_{occ}"
                isin_val = candidate
                seen_synthetic_isins[isin_val] = 1
        weight_val = _to_float(row_dict.get(weight_col) if weight_col else None)
        mv_val = _to_float(row_dict.get(mv_col) if mv_col else None)

        records.append({
            "disclosure_month": month_ts,
            "scheme_code": scheme_code_s,
            "amc": amc_s,
            "isin": isin_val,
            "instrument_name": inst_name,
            "asset_class": asset_cls,
            "sector": sector_val,
            "weight_pct": weight_val,
            "market_value_lakhs": mv_val,
        })

    out = pd.DataFrame(records, columns=SCHEME_HOLDINGS_COLS)
    out["disclosure_month"] = pd.to_datetime(out["disclosure_month"]).dt.normalize()
    out["weight_pct"] = pd.to_numeric(out["weight_pct"], errors="coerce").astype("float64")
    out["market_value_lakhs"] = pd.to_numeric(out["market_value_lakhs"], errors="coerce").astype("float64")

    total_weight = float(out["weight_pct"].sum(skipna=True))
    if not math.isfinite(total_weight) or not (WEIGHT_SUM_MIN <= total_weight <= WEIGHT_SUM_MAX):
        msg = (
            f"Weight sum anomaly for scheme {scheme_code_s} ({month_ts.strftime('%Y-%m')}): "
            f"sum(weight_pct)={total_weight:.2f}% outside [{WEIGHT_SUM_MIN}, {WEIGHT_SUM_MAX}]."
        )
        logger.warning("[MF Holdings] %s", msg)
        warnings_list.append(msg)

    return out, warnings_list


def write_scheme_holdings(
    lake_root: Path,
    df: pd.DataFrame,
    *,
    disclosure_month: date | str,
) -> Path:
    """
    Atomically upsert normalized scheme holdings into
    `lake_root / "mutual_funds" / f"scheme_holdings_{YYYYMM}.parquet"` keyed on
    `["disclosure_month", "scheme_code", "isin"]`.
    """
    month_ts = _normalize_disclosure_month(disclosure_month)
    yyyymm = month_ts.strftime("%Y%m")
    target = Path(lake_root) / "mutual_funds" / f"scheme_holdings_{yyyymm}.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)

    if df is None or df.empty:
        if not target.exists():
            empty = pd.DataFrame(columns=SCHEME_HOLDINGS_COLS)
            empty["disclosure_month"] = pd.to_datetime(empty["disclosure_month"])
            empty["weight_pct"] = empty["weight_pct"].astype("float64")
            empty["market_value_lakhs"] = empty["market_value_lakhs"].astype("float64")
            write_parquet_atomic(empty, target)
        return target

    out = df[SCHEME_HOLDINGS_COLS].copy()
    out["disclosure_month"] = pd.to_datetime(out["disclosure_month"]).dt.normalize()
    out["weight_pct"] = pd.to_numeric(out["weight_pct"], errors="coerce").astype("float64")
    out["market_value_lakhs"] = pd.to_numeric(out["market_value_lakhs"], errors="coerce").astype("float64")

    upsert_parquet_partition(
        out,
        target,
        dedup_cols=["disclosure_month", "scheme_code", "isin"],
        sort_cols=["disclosure_month", "scheme_code", "isin"],
    )
    return target


# Strictly official AMC statutory monthly portfolio disclosure endpoints (ZERO third-party aggregators).
AMC_DISCLOSURE_REGISTRY: dict[str, dict[str, Any]] = {
    "SBI_MF": {
        "amc_name": "SBI Mutual Fund",
        "domains": ("sbimf.com", "www.sbimf.com"),
        "disclosure_page": "https://www.sbimf.com/portfolios",
        "url_template": (
            "https://www.sbimf.com/docs/default-source/scheme-portfolios/"
            "all-schemes-monthly-portfolio-as-on-{month_end_ddmmyyyy}.xlsx"
        ),
    },
    "HDFC_MF": {
        "amc_name": "HDFC Mutual Fund",
        "domains": ("hdfcfund.com", "www.hdfcfund.com", "files.hdfcfund.com"),
        "disclosure_page": "https://www.hdfcfund.com/statutory-disclosure/portfolio/monthly-portfolio",
        "url_template": (
            "https://files.hdfcfund.com/s3fs-public/Others/{year}-{month:02d}/"
            "Monthly_Portfolio_{month_name}_{year}.xlsx"
        ),
    },
    "ICICI_PRUDENTIAL": {
        "amc_name": "ICICI Prudential Mutual Fund",
        "domains": ("icicipruamc.com", "www.icicipruamc.com"),
        "disclosure_page": "https://www.icicipruamc.com/media-center/downloads?currentTabFilter=MonthlyPortfolioDisclosures",
        "url_template": (
            "https://www.icicipruamc.com/docs/default-source/default-document-library/"
            "monthly-portfolio-{month_name_lower}-{year}.xlsx"
        ),
    },
    "PPFAS": {
        "amc_name": "PPFAS Mutual Fund",
        "domains": ("amc.ppfas.com", "ppfas.com"),
        "disclosure_page": "https://amc.ppfas.com/downloads/portfolio-disclosure/",
        "url_template": (
            "https://amc.ppfas.com/downloads/portfolio-disclosure/"
            "PPFAS_Monthly_Portfolio_Report_{month_name}_{year}.xls"
        ),
    },
    "NIPPON_INDIA": {
        "amc_name": "Nippon India Mutual Fund",
        "domains": ("mf.nipponindiaim.com", "nipponindiaim.com"),
        "disclosure_page": (
            "https://mf.nipponindiaim.com/investor-service/downloads/"
            "factsheet-portfolio-and-other-disclosures"
        ),
        "url_template": (
            "https://mf.nipponindiaim.com/InvestorServices/FactsheetsDocuments/"
            "NIMF-MONTHLY-PORTFOLIO-{month_end_dd_mon_yy}.xls"
        ),
    },
    "KOTAK_MF": {
        "amc_name": "Kotak Mahindra Mutual Fund",
        "domains": ("kotakmf.com", "www.kotakmf.com", "assetmanagement.kotak.com"),
        "disclosure_page": "https://www.kotakmf.com/Information/statutory-disclosure/information",
        "url_template": (
            "https://www.kotakmf.com/documents/Monthly_Portfolio_{month_name}_{year}.xlsx"
        ),
    },
    "AXIS_MF": {
        "amc_name": "Axis Mutual Fund",
        "domains": ("axismf.com", "www.axismf.com"),
        "disclosure_page": "https://www.axismf.com/statutory-disclosures",
        "url_template": (
            "https://www.axismf.com/cms/sites/default/files/Statutory/"
            "Monthly_Portfolio_{month_name}_{year}.xlsx"
        ),
    },
    "MIRAE_ASSET": {
        "amc_name": "Mirae Asset Mutual Fund",
        "domains": ("miraeassetmf.co.in", "www.miraeassetmf.co.in"),
        "disclosure_page": "https://www.miraeassetmf.co.in/downloads/portfolio",
        "url_template": (
            "https://www.miraeassetmf.co.in/docs/default-source/portfolios/"
            "monthly-portfolio-{month_name_lower}-{year}.xlsx"
        ),
    },
}

OFFICIAL_AMC_DOMAINS: frozenset[str] = frozenset(
    {
        "amfiindia.com",
        "www.amfiindia.com",
        "portal.amfiindia.com",
        *(
            dom.lower()
            for meta in AMC_DISCLOSURE_REGISTRY.values()
            for dom in meta["domains"]
        ),
    }
)


def _empty_scheme_holdings_df() -> pd.DataFrame:
    empty = pd.DataFrame(columns=SCHEME_HOLDINGS_COLS)
    empty["disclosure_month"] = pd.to_datetime(empty["disclosure_month"])
    empty["weight_pct"] = empty["weight_pct"].astype("float64")
    empty["market_value_lakhs"] = empty["market_value_lakhs"].astype("float64")
    return empty


def is_official_amc_url(url: str) -> bool:
    """Return True strictly when `url` is an https:// URL hosted on an official AMC or AMFI domain."""
    if not url or not isinstance(url, str):
        return False
    parsed = urllib.parse.urlsplit(url.strip())
    if parsed.scheme.lower() != "https":
        return False
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return False
    return any(host == dom or host.endswith(f".{dom}") for dom in OFFICIAL_AMC_DOMAINS)


async def _http_get_amc(
    http_client: Any,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 60.0,
) -> Any:
    """Invoke `http_client.get(...)` supporting both async ResilientHTTPClient and test stubs."""
    req_headers = headers or ARCHIVE_HEADERS
    try:
        res = http_client.get(url, headers=req_headers, timeout=timeout, fallback_proxy=False)
    except TypeError:
        try:
            res = http_client.get(url, headers=req_headers, timeout=timeout)
        except TypeError:
            res = http_client.get(url)
    if inspect.isawaitable(res):
        return await res
    return res


def _detect_holdings_header_frame(raw_df: pd.DataFrame) -> pd.DataFrame:
    """Locate header row in an AMC monthly portfolio Excel sheet and return clean DataFrame."""
    if raw_df is None or raw_df.empty:
        return pd.DataFrame()
    header_idx = 0
    for idx in range(min(20, len(raw_df))):
        row_str = " ".join(("" if pd.isna(v) else str(v).strip().lower()) for v in raw_df.iloc[idx].tolist())
        if "isin" in row_str or ("instrument" in row_str and ("net assets" in row_str or "weight" in row_str)):
            header_idx = idx
            break
    cols = [("" if pd.isna(v) else str(v).strip()) for v in raw_df.iloc[header_idx].tolist()]
    body = raw_df.iloc[header_idx + 1 :].copy()
    body.columns = cols
    return body.dropna(how="all").reset_index(drop=True)


def _clean_scheme_code(val: object) -> str:
    if val is None or val is pd.NA:
        return ""
    if isinstance(val, (int, np.integer)):
        return str(int(val))
    if isinstance(val, (float, np.floating)):
        if math.isfinite(float(val)) and float(val).is_integer():
            return str(int(val))
        return ""
    s = str(val).strip()
    if not s or s.lower() in ("nan", "none", "null", "na"):
        return ""
    if s.endswith(".0") and s[:-2].isdigit():
        return s[:-2]
    return s


def _is_holdings_sheet(df: pd.DataFrame) -> bool:
    if df is None or df.empty:
        return False
    cols = list(df.columns)
    has_id = (
        _find_col(
            cols,
            ("isin", "isin code", "isin no", "instrument_name", "name of the instrument", "instrument name", "security name"),
        )
        is not None
    )
    has_wt = (
        _find_col(
            cols,
            (
                "weight_pct",
                "% to net assets",
                "% to nav",
                "weight (%)",
                "weight %",
                "weight",
                "market_value_lakhs",
                "market/fair value",
                "market value",
            ),
        )
        is not None
    )
    return has_id and has_wt


def _decode_excel_holdings(raw_bytes: bytes, engine: str, url: str) -> pd.DataFrame:
    try:
        sheets = pd.read_excel(io.BytesIO(raw_bytes), engine=engine, sheet_name=None, header=None)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[MF Holdings] Failed to decode %s from %s: %s", engine.upper(), url, exc)
        return pd.DataFrame()
    if not isinstance(sheets, dict) or not sheets:
        return pd.DataFrame()

    parsed_sheets: list[pd.DataFrame] = []
    fallback_sheet: pd.DataFrame | None = None
    for raw_sheet in sheets.values():
        parsed = _detect_holdings_header_frame(raw_sheet)
        if parsed.empty:
            continue
        if fallback_sheet is None:
            fallback_sheet = parsed
        if _is_holdings_sheet(parsed):
            parsed_sheets.append(parsed)

    if parsed_sheets:
        if len(parsed_sheets) == 1:
            return parsed_sheets[0]
        deduped = [s.loc[:, ~pd.Index(s.columns).duplicated()] for s in parsed_sheets]
        return pd.concat(deduped, ignore_index=True)
    return fallback_sheet if fallback_sheet is not None else pd.DataFrame()


def _decode_holdings_bytes(raw_bytes: bytes, url: str = "") -> pd.DataFrame:
    """Decode official AMC monthly portfolio disclosure bytes (CSV, .xlsx, or .xls) to a DataFrame."""
    if not raw_bytes:
        return pd.DataFrame()
    head = raw_bytes.lstrip()[:64].lower()
    if head.startswith((b"<html", b"<!doctype", b"<head", b"<body", b"<script")):
        return pd.DataFrame()

    lower_url = url.lower().split("?", 1)[0]
    if raw_bytes[:4] == b"PK\x03\x04" or lower_url.endswith(".xlsx"):
        return _decode_excel_holdings(raw_bytes, engine="openpyxl", url=url)

    if raw_bytes[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" or lower_url.endswith(".xls"):
        return _decode_excel_holdings(raw_bytes, engine="xlrd", url=url)

    try:
        csv_text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        csv_text = raw_bytes.decode("cp1252", errors="replace")
    try:
        return pd.read_csv(io.StringIO(csv_text), on_bad_lines="skip")
    except Exception as exc:  # noqa: BLE001
        logger.warning("[MF Holdings] Failed to decode CSV from %s: %s", url, exc)
        return pd.DataFrame()


async def fetch_amc_holdings(
    http_client: Any,
    *,
    amc: str,
    url: str,
    disclosure_month: date | str,
    scheme_code: str | None = None,
) -> pd.DataFrame:
    """
    Download and normalize an official AMC monthly portfolio disclosure (CSV or Excel)
    into `SCHEME_HOLDINGS_COLS`, delegating parsing to `parse_amc_holdings_frame()`.
    Enforces official AMC/AMFI domains only (raises `ValueError` for unofficial URLs).
    Fails closed by returning an empty DataFrame on HTTP/network/parse errors.
    """
    if not is_official_amc_url(url):
        raise ValueError(
            f"Unofficial MF holdings URL rejected ({url!r}); only official AMC/AMFI domains are permitted."
        )

    try:
        resp = await _http_get_amc(http_client, url, headers=ARCHIVE_HEADERS, timeout=60.0)
        status = int(getattr(resp, "status_code", 0) or 0)
        if status != 200:
            logger.warning("[MF Holdings %s] HTTP %s from %s", amc, status, url)
            return _empty_scheme_holdings_df()
        raw_bytes = getattr(resp, "content", None)
        if not isinstance(raw_bytes, (bytes, bytearray)):
            text = getattr(resp, "text", "")
            raw_bytes = text.encode("utf-8") if isinstance(text, str) else b""
        else:
            raw_bytes = bytes(raw_bytes)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[MF Holdings %s] Fetch failed for %s: %s", amc, url, exc)
        return _empty_scheme_holdings_df()

    raw_df = _decode_holdings_bytes(raw_bytes, url=url)
    if raw_df.empty:
        logger.warning("[MF Holdings %s] Empty or unparseable disclosure from %s", amc, url)
        return _empty_scheme_holdings_df()

    cleaned_explicit_sc = _clean_scheme_code(scheme_code)
    if cleaned_explicit_sc:
        norm_df, _warnings = parse_amc_holdings_frame(
            raw_df,
            disclosure_month=disclosure_month,
            scheme_code=cleaned_explicit_sc,
            amc=amc,
        )
        return norm_df

    sc_col = _find_col(list(raw_df.columns), ("scheme_code", "scheme code", "amfi code"))
    if sc_col is not None:
        sc_series = raw_df[sc_col].map(_clean_scheme_code)
        valid_mask = sc_series != ""
        if valid_mask.any():
            frames: list[pd.DataFrame] = []
            for sc_val, grp in raw_df.loc[valid_mask].groupby(sc_series.loc[valid_mask], sort=False):
                norm_grp, _warnings = parse_amc_holdings_frame(
                    grp,
                    disclosure_month=disclosure_month,
                    scheme_code=str(sc_val),
                    amc=amc,
                )
                if not norm_grp.empty:
                    frames.append(norm_grp)
            if frames:
                return pd.concat(frames, ignore_index=True)[SCHEME_HOLDINGS_COLS]

    fallback_code = re.sub(r"[^A-Z0-9]+", "_", amc.upper()).strip("_") or "UNKNOWN_AMC"
    norm_df, _warnings = parse_amc_holdings_frame(
        raw_df,
        disclosure_month=disclosure_month,
        scheme_code=fallback_code,
        amc=amc,
    )
    return norm_df


async def sync_scheme_holdings(
    cfg: LakeConfig | Path,
    http_client: Any,
    *,
    sources: Sequence[dict[str, Any]],
    disclosure_month: date | str,
) -> int:
    """
    Download and parse each official AMC monthly portfolio disclosure in `sources`
    (each dict: `{"amc": ..., "url": ..., "scheme_code": ...}`) and upsert atomically
    into `mutual_funds/scheme_holdings_{YYYYMM}.parquet`. Returns total row count written
    (0 on failure, never wiping existing Parquet).
    """
    root_dir = cfg.root_dir if isinstance(cfg, LakeConfig) else Path(cfg)
    frames: list[pd.DataFrame] = []

    for src in sources:
        amc = str(src.get("amc") or "").strip()
        url = str(src.get("url") or "").strip()
        sc = src.get("scheme_code")
        if not amc or not url:
            logger.warning("[MF Holdings] Skipping incomplete source entry: %r", src)
            continue
        try:
            df = await fetch_amc_holdings(
                http_client,
                amc=amc,
                url=url,
                disclosure_month=disclosure_month,
                scheme_code=str(sc).strip() if sc is not None else None,
            )
            if not df.empty:
                frames.append(df)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[MF Holdings %s] Source failed (%s): %s", amc, url, exc)

    if not frames:
        logger.warning("[MF Holdings] No holdings rows fetched; existing Parquet preserved.")
        return 0

    combined = pd.concat(frames, ignore_index=True)[SCHEME_HOLDINGS_COLS]
    write_scheme_holdings(root_dir, combined, disclosure_month=disclosure_month)
    return len(combined)
