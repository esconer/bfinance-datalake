from __future__ import annotations

import pandas as pd

SEED_COLUMNS: tuple[str, ...] = (
    "ExDate",
    "ActionType",
    "DividendPerShareRs",
    "ShareMultiplier",
    "Purpose",
)

# Verified pre-2007 flagship Indian splits and bonus issues omitted by NSE/BSE APIs.
# Each entry maps both NSE canonical symbol (+ historical aliases) and BSE 6-digit scrip code.
VERIFIED_PRE2007_CORPORATE_ACTIONS: tuple[dict[str, object], ...] = (
    {
        "nse_symbol": "INFY",
        "nse_aliases": ("INFY", "INFOSYSTCH"),
        "bse_code": "500209",
        "ExDate": "2000-01-27",
        "ActionType": "SPLIT",
        "DividendPerShareRs": 0.0,
        "ShareMultiplier": 2.0,
        "Purpose": "Face Value Split 2:1 (Rs 10 to Rs 5) [verified pre-2007 seed]",
    },
    {
        "nse_symbol": "INFY",
        "nse_aliases": ("INFY", "INFOSYSTCH"),
        "bse_code": "500209",
        "ExDate": "2004-07-01",
        "ActionType": "BONUS",
        "DividendPerShareRs": 0.0,
        "ShareMultiplier": 4.0,
        "Purpose": "Bonus Issue 3:1 [verified pre-2007 seed]",
    },
    {
        "nse_symbol": "M&M",
        "nse_aliases": ("M&M",),
        "bse_code": "500520",
        "ExDate": "2005-09-01",
        "ActionType": "BONUS",
        "DividendPerShareRs": 0.0,
        "ShareMultiplier": 2.0,
        "Purpose": "Bonus Issue 1:1 [verified pre-2007 seed]",
    },
    {
        "nse_symbol": "TCS",
        "nse_aliases": ("TCS",),
        "bse_code": "532540",
        "ExDate": "2006-07-28",
        "ActionType": "BONUS",
        "DividendPerShareRs": 0.0,
        "ShareMultiplier": 2.0,
        "Purpose": "Bonus Issue 1:1 [verified pre-2007 seed]",
    },
)


def _normalize_key(symbol_or_scrip: str | int) -> str:
    key = str(symbol_or_scrip).strip().upper()
    for pfx in ("NSE:", "BSE:"):
        if key.startswith(pfx):
            key = key[len(pfx) :].strip()
    for sfx in (".NS", ".BO", ".NSE", ".BSE"):
        if key.endswith(sfx):
            key = key[: -len(sfx)].strip()
    if key.endswith(".0"):
        key = key[:-2]
    return key


def get_seed_actions(symbol_or_scrip: str | int, exchange: str = "NSE") -> pd.DataFrame:
    """
    Return verified pre-2007 corporate actions (splits/bonuses omitted by NSE/BSE APIs)
    for `symbol_or_scrip` on `exchange` ('NSE' or 'BSE').
    """
    key = _normalize_key(symbol_or_scrip)
    if not key:
        return pd.DataFrame(columns=list(SEED_COLUMNS))

    exch = str(exchange).strip().upper()
    matched: list[dict[str, object]] = []
    for row in VERIFIED_PRE2007_CORPORATE_ACTIONS:
        nse_sym = str(row["nse_symbol"]).upper()
        aliases = {str(a).upper() for a in row["nse_aliases"]}  # type: ignore[union-attr]
        bse_code = str(row["bse_code"]).strip()

        if exch == "BSE":
            is_match = (key == bse_code) or (key == nse_sym) or (key in aliases)
        else:
            is_match = (key == nse_sym) or (key in aliases)

        if is_match:
            matched.append(
                {
                    "ExDate": pd.Timestamp(str(row["ExDate"])).normalize(),
                    "ActionType": str(row["ActionType"]),
                    "DividendPerShareRs": float(row["DividendPerShareRs"]),
                    "ShareMultiplier": float(row["ShareMultiplier"]),
                    "Purpose": str(row["Purpose"]),
                }
            )

    if not matched:
        return pd.DataFrame(columns=list(SEED_COLUMNS))

    return pd.DataFrame(matched, columns=list(SEED_COLUMNS)).sort_values("ExDate").reset_index(drop=True)
