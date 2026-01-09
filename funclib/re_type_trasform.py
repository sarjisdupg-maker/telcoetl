"""
re_types.py ─ A tiny “smart-dtype” helper
=========================================
• Classify individual strings (date, float, IPv4, …)                        → dtype_of()
• Decide the *dominant* semantic type in any iterable                       → infer_dtype()
• Infer dtypes for every column of a DataFrame                              → infer_df_dtypes()
• Coerce / cast DataFrame columns to best-fit pandas dtypes                 → coerce_df_types()

Bonus:
• Robust `is_json()` that validates with json.loads (incl. ```json fences)
"""

from __future__ import annotations

import json
import re
from collections import Counter
from datetime import timezone
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional

# Optional heavy deps
try:
    import pandas as pd  # type: ignore
except ImportError:      # pragma: no cover
    pd = None  # type: ignore

try:
    import numpy as np  # type: ignore
except ImportError:      # pragma: no cover
    np = None  # type: ignore
# --------------------------------------------------------------------------- #
# 1. RAW PATTERNS (regex only, “cheap” validation)                            #
# --------------------------------------------------------------------------- #
_PATTERNS: Dict[str, List[str]] = {
    "epochtime": [
        r"^\d{10}(?:\.\d+)?$",  # seconds (optionally fractional)
        r"^\d{13}$",            # milliseconds
    ],
    "timestamp": [
        r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}"
        r"(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$",
    ],
    "date": [
        r"^\d{4}-\d{2}-\d{2}$",
        r"^\d{2}/\d{2}/\d{4}$",
        r"^\d{1,2}-[A-Za-z]{3}-\d{4}$",
        r"^[A-Za-z]{3}\s+\d{1,2},?\s+\d{4}$",
    ],
    "time": [
        r"^\d{1,2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:\s*(?:AM|PM))?$",
    ],
    "integer": [
        r"^-?\d+$",
    ],
    "float": [
        r"^-?\d*\.\d+$",
        r"^-?\d+\.?\d*[eE][+-]?\d+$",
    ],
    "boolean": [
        r"^(?:true|false|yes|no|y|n|t|f|1|0)$",      # compiled IGNORECASE
    ],
    "uuid": [
        r"^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-"
        r"[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-"
        r"[0-9A-Fa-f]{12}$",
    ],
    "email": [
        r"^[\w._%+-]+@[\w.-]+\.[A-Za-z]{2,}$",
    ],
    "url": [
        r"^https?://[^\s]+$",
    ],
    "json": [                     # *quick* regex – full validation uses json.loads
        r"^\{[\s\S]*\}$",         # looks like {...}
        r"^\[[\s\S]*\]$",         # or [...]
        r"^```json[\s\S]*```$",   # fenced block
    ],
    "hexadecimal": [
        r"^0x[0-9A-Fa-f]+$",
    ],
    "markdown": [
        r"^(?:#{1,6}\s|\*\s|\d+\.\s).+",
    ],
    "ipv4": [
        r"^(?:25[0-5]|2[0-4]\d|[01]?\d?\d)"
        r"(?:\.(?:25[0-5]|2[0-4]\d|[01]?\d?\d)){3}$",
    ],
}

# --------------------------------------------------------------------------- #
# 2. PRE-COMPILE                                                             #
# --------------------------------------------------------------------------- #
_COMPILED: Dict[str, List[re.Pattern]] = {}
for name, pats in _PATTERNS.items():
    flags = re.IGNORECASE if name == "boolean" else 0
    _COMPILED[name] = [re.compile(p, flags) for p in pats]

# Scan order: more specific → more general
_SCAN_ORDER = [
    "epochtime", "timestamp", "date", "time",
    "integer", "float", "boolean",
    "uuid", "email", "url", "json",
    "hexadecimal", "markdown", "ipv4",
]

# --------------------------------------------------------------------------- #
# 3. STRING CLEANING                                                         #
# --------------------------------------------------------------------------- #
_SPACE_RX = re.compile(r"\s+")


def _clean(val: str, collapse_internal: bool = True) -> str:
    s = val.strip()
    if collapse_internal:
        s = _SPACE_RX.sub(" ", s)
    return s


# --------------------------------------------------------------------------- #
# 4. STRICT JSON VALIDATION                                                  #
# --------------------------------------------------------------------------- #
_FENCED_RX = re.compile(
    r"^```(?:json)?\s*\n([\s\S]*?)\n```$", flags=re.IGNORECASE
)


def _strip_fence(s: str) -> str:
    """Remove ```json fences if present."""
    m = _FENCED_RX.match(s.strip())
    return m.group(1) if m else s


def is_json(value: Any) -> bool:
    """Return True iff `value` is a str containing valid JSON."""
    if not isinstance(value, str):
        return False
    raw = _strip_fence(value)
    try:
        json.loads(raw)
        return True
    except (ValueError, TypeError):
        return False


# --------------------------------------------------------------------------- #
# 5. CLASSIFY A SINGLE VALUE                                                 #
# --------------------------------------------------------------------------- #
def dtype_of(value: Any) -> str:
    """
    Non-str → 'other'
    Valid JSON (via json.loads) → 'json'
    Regex match                → that dtype
    Else                       → 'string'
    """
    if not isinstance(value, str):
        return "other"

    # Fast path: real JSON?  (avoid expensive json.loads for obvious misses)
    first = value.lstrip()[:1]
    if first in ("{", "[") and is_json(value):
        return "json"

    s = _clean(value)
    for dtype in _SCAN_ORDER:
        if dtype == "json":     # already handled
            continue
        if any(rx.fullmatch(s) for rx in _COMPILED[dtype]):
            return dtype
    return "string"


# --------------------------------------------------------------------------- #
# 6. INFER TYPE FROM A SEQUENCE                                              #
# --------------------------------------------------------------------------- #
def infer_dtype(values: Iterable[Any]) -> str:
    votes = Counter(dtype_of(v) for v in values)
    return votes.most_common(1)[0][0] if votes else "other"


# --------------------------------------------------------------------------- #
# 7. DATAFRAME HELPER – INFERRING                                            #
# --------------------------------------------------------------------------- #
def infer_df_dtypes(
    df: "pd.DataFrame",
    columns: Optional[List[str]] = None,
) -> Dict[str, str]:
    if pd is None:  # pragma: no cover
        raise ImportError("Pandas not available.")

    cols = list(df.columns) if columns is None else columns
    return {
        col: infer_dtype(df[col].dropna())
        for col in cols
    }


# --------------------------------------------------------------------------- #
# 8. DATAFRAME HELPER – COERCION                                             #
# --------------------------------------------------------------------------- #
# --- column converters ----------------------------------------------------- #
def _to_datetime_from_epoch(s: "pd.Series") -> "pd.Series":
    if pd is None:  # pragma: no cover
        return s
    # Detect unit by string length of *integer* portion
    mask = s.notna()
    tmp = s[mask].astype(str).str.split(".").str[0].str.len()
    unit = tmp.map(lambda n: "s" if n == 10 else "ms")
    out = pd.to_datetime(s, errors="coerce", unit="s")
    if (unit == "ms").any():
        ms_mask = unit == "ms"
        out.loc[ms_mask] = pd.to_datetime(
            s.loc[ms_mask], errors="coerce", unit="ms"
        )
    return out.dt.tz_localize(timezone.utc, ambiguous="NaT", nonexistent="NaT")


def _to_datetime_general(s: "pd.Series") -> "pd.Series":
    if pd is None:  # pragma: no cover
        return s
    return pd.to_datetime(s, errors="coerce", utc=True)


def _to_int(s: "pd.Series") -> "pd.Series":
    if pd is None:  # pragma: no cover
        return s
    return pd.to_numeric(s, errors="coerce").astype("Int64")


def _to_float(s: "pd.Series") -> "pd.Series":
    if pd is None:  # pragma: no cover
        return s
    return pd.to_numeric(s, errors="coerce").astype("Float64")


_BOOL_MAP = {
    "true": True, "t": True, "yes": True, "y": True, "1": True,
    "false": False, "f": False, "no": False, "n": False, "0": False,
}


def _to_bool(s: "pd.Series") -> "pd.Series":
    if pd is None:  # pragma: no cover
        return s
    out = s.astype(str).str.lower().map(_BOOL_MAP).astype("boolean")
    return out


def _to_json_obj(s: "pd.Series") -> "pd.Series":
    def convert(x):
        try:
            return json.loads(_strip_fence(x))
        except Exception:
            return np.nan if np is not None else None

    return s.apply(convert)


# semantic-type → converter
_CONVERTERS: Mapping[str, Callable[["pd.Series"], "pd.Series"]] = {
    "epochtime": _to_datetime_from_epoch,
    "timestamp": _to_datetime_general,
    "date": _to_datetime_general,
    "time": _to_datetime_general,
    "integer": _to_int,
    "float": _to_float,
    "boolean": _to_bool,
    "json": _to_json_obj,
}


def coerce_df_types(
    df: "pd.DataFrame",
    type_map: Mapping[str, str] | None = None,
    *,
    inplace: bool = False,
) -> "pd.DataFrame":
    """
    Cast DataFrame columns according to `type_map`
    (defaults to infer_df_dtypes(df)).

    Unconvertible columns are left untouched.  Returns a *new* DataFrame
    unless `inplace=True`.
    """
    if pd is None:  # pragma: no cover
        raise ImportError("Pandas not available.")

    if type_map is None:
        type_map = infer_df_dtypes(df)

    target = df if inplace else df.copy()

    for col, typ in type_map.items():
        if col not in target.columns:
            continue
        conv = _CONVERTERS.get(typ)
        if conv is None:
            continue
        try:
            target[col] = conv(target[col])
        except Exception as ex:  # pragma: no cover
            print(f"[coerce_df_types] {col!r} → {typ}: {ex!r}")

    return target


# --------------------------------------------------------------------------- #
# 9. DEMO                                                                    #
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    demo_vals = [
        " 2023-08-29 ", "TRUE", "3.14", "foo@bar.com",
        "just text", None, "192.168.1.1", '{"x": 1}',
        "```json\n{\"a\":2}\n```",
    ]
    print("Per-value classification")
    for v in demo_vals:
        print(f"  {v!r:<25} → {dtype_of(v)}")

    if pd is not None:
        df = pd.DataFrame({
            "epoch": ["1693325588", "1693325600123"],
            "stamp": ["2023-01-01T12:00:00Z", "bad"],
            "flag": ["Yes", "no"],
            "payload": ['{"x":1}', '{"y":2}'],
            "misc": ["hello", "world"],
        })
        print("\nInferred column types:")
        inferred = infer_df_dtypes(df)
        print(inferred)

        print("\nCoerced DataFrame:")
        coerced = coerce_df_types(df, inferred)
        print(coerced)
        print("\nDtypes:\n", coerced.dtypes)