import re
import pandas as pd
import numpy as np
from typing import Any, Mapping, Optional, Dict, List
import logging
import pandas as pd
# Optional: use logging instead of print
logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

# -------------------------------------------------------------------- #
# Shared Constants & Helpers
# -------------------------------------------------------------------- #

_BOOL_MAP = {
    'true': True, 'false': False, 'yes': True, 'no': False,
    'y': True, 'n': False, 't': True, 'f': False, '1': True, '0': False
}

_PATTERNS = {
    'boolean': [
        r'^(true|false)$', r'^(yes|no)$', r'^(y|n)$', r'^(t|f)$', r'^[01]$'
    ],
    'timestamp': [
        r'^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[+-]\d{2}:?\d{2})?$',
        r'^\d{2}/\d{2}/\d{4}\s+\d{2}:\d{2}:\d{2}$',
        r'^\d{4}/\d{2}/\d{2}\s+\d{2}:\d{2}:\d{2}$'
    ],
    'date': [
        r'^\d{4}-\d{2}-\d{2}$', r'^\d{2}/\d{2}/\d{4}$',
        r'^\d{4}/\d{2}/\d{2}$', r'^\d{2}-\d{2}-\d{4}$'
    ],
    'time': [
        r'^\d{2}:\d{2}(:\d{2})?(\.\d+)?$'
    ],
    'duration': [
        r'^\d+:\d{2}:\d{2}$',
        r'^\d+\s*(?:hours?|hrs?|h)\s*(?:\d+\s*(?:minutes?|mins?|m))?$',
        r'^\d+\s*days?\s*\d{1,2}:\d{2}:\d{2}$'
    ],
    'integer': [r'^-?\d+$'],
    'float': [r'^-?(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?$']
}

# Pre-compile regex
_COMPILED_PATTERNS = {
    key: [re.compile(p, re.IGNORECASE) for p in patterns]
    for key, patterns in _PATTERNS.items()
}

_DTYPE_PRIORITY = ['timestamp', 'boolean', 'duration', 'date', 'time', 'integer', 'float']

# -------------------------------------------------------------------- #
# Core Helpers
# -------------------------------------------------------------------- #



def try_datetime(series: pd.Series, threshold_percent: float = 10, method='to_datetime') -> pd.Series:
    """Convert to a specified type if new NaNs introduced < threshold percent of total elements."""
    total_elements = len(series)
    threshold = total_elements * (threshold_percent / 100)
    pre_na = series.isna().sum()
    try:
        convert_method = getattr(pd, method)
        converted = convert_method(series, errors='coerce')
    except AttributeError:
        raise ValueError(f"Method '{method}' is not a valid pandas method.")
    post_na = converted.isna().sum()
    loss = abs(post_na - pre_na)
    return converted if loss < threshold else series


def identify_type(values: List[str]) -> str:
    """Identify data type from list of string values."""
    if not values: return 'string'
    values = [v.strip().lower() for v in values]

    for dtype_name in _DTYPE_PRIORITY:
        patterns = _COMPILED_PATTERNS[dtype_name]
        if all(any(pat.fullmatch(v) for pat in patterns) for v in values):
            return dtype_name
    return 'string'


def convert_auto(series: pd.Series, target_type: str) -> pd.Series:
    """Convert series based on auto-detected type."""
    try:
        if target_type == 'timestamp':
            return pd.to_datetime(series, errors='coerce')
        if target_type == 'date':
            dt = pd.to_datetime(series, errors='coerce')
            return pd.Series(dt.dt.date, index=series.index, dtype='object')
        if target_type == 'time':
            dt = pd.to_datetime(series, errors='coerce')
            return pd.Series(dt.dt.time, index=series.index, dtype='object')
        if target_type == 'duration':
            return pd.to_timedelta(series, errors='coerce')
        if target_type == 'boolean':
            mapped = series.astype(str).str.lower().str.strip().map(_BOOL_MAP)
            return mapped.astype('boolean')
        if target_type == 'integer':
            return pd.to_numeric(series, errors='coerce').astype('Int64')
        if target_type == 'float':
            return pd.to_numeric(series, errors='coerce').astype('float64')
    except Exception as e:
        log.warning("[cast_df] Auto conversion to %s failed: %s: %s", target_type, type(e).__name__, e)
    return series


def convert_explicit(series: pd.Series, target_dtype: Any) -> pd.Series:
    """Convert using explicit dtype hint."""
    try:
        tgt = str(target_dtype).lower()
        if 'datetime' in tgt or 'date' in tgt:
            return pd.to_datetime(series, errors='coerce')
        if 'timedelta' in tgt or 'duration' in tgt:
            return pd.to_timedelta(series, errors='coerce')
        if 'bool' in tgt:
            mapped = series.astype(str).str.lower().str.strip().map(_BOOL_MAP)
            return mapped.astype('boolean')
        if 'int' in tgt:
            return pd.to_numeric(series, errors='coerce').astype(target_dtype)
        if 'float' in tgt:
            return pd.to_numeric(series, errors='coerce').astype(target_dtype)
        if 'str' in tgt or 'object' in tgt or 'string' in tgt:
            return series.astype('string')
        return series.astype(target_dtype, errors='ignore')
    except Exception as e:
        log.warning("[cast_df] Explicit conversion to %s failed: %s: %s", target_dtype, type(e).__name__, e)
    return series


def get_sample(series: pd.Series, sample_ratio: float = 0.05, min_sample: int = 5) -> List[str]:
    """Get representative sample from non-null, non-empty strings."""
    clean = series.dropna()
    clean = clean[clean.astype(str).str.strip() != '']
    if clean.empty:
        return []

    n = len(clean)
    seg = max(min_sample, int(n * sample_ratio))

    if n <= 2 * seg:
        return clean.astype(str).tolist()

    head = clean.head(seg)
    tail = clean.tail(seg)
    return head.astype(str).tolist() + tail.astype(str).tolist()

def cast_df(
    df: pd.DataFrame,
    dtype: Optional[Mapping[str, Any]] = None,
    th: int = 50,
    sample_ratio: float = 0.05,
    min_sample: int = 5
) -> pd.DataFrame:
    """
    Robust auto-casting with configurable sampling.
    """
    if not isinstance(df, pd.DataFrame):
        raise ValueError('cast_df expects DataFrame')
    if df.empty:
        return df.copy()

    result = df.copy()
    dtype = dtype or {}

    for col in result.columns:
        series = result[col]

        # Explicit override
        if col in dtype:
            result[col] = convert_explicit(series, dtype[col])
            continue

        # Name hint for datetime
        if any(sub in col.lower() for sub in ('date', 'time')):
            tmp = try_datetime(series, th)
            if pd.api.types.is_datetime64_any_dtype(tmp):
                result[col] = tmp
                continue

        # Skip non-string/object
        if not (series.dtype == 'object' or pd.api.types.is_string_dtype(series)):
            continue

        # Sample and detect
        sample = get_sample(series, sample_ratio, min_sample)
        if not sample:
            continue

        tp = identify_type(sample)
        if tp != 'string':
            result[col] = convert_auto(series, tp)

    return result