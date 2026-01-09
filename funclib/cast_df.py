import re
import pandas as pd
import numpy as np
from typing import Any, Mapping, Optional, Dict, List
import logging

# -------------------------------------------------------------------- #
# Inlined Helpers (removed dependency on outliers.py)
# -------------------------------------------------------------------- #

def replace_outliers_with_zero_safe(df: pd.DataFrame, columns: List[str], method: str = 'iqr', threshold: float = 1.5) -> pd.DataFrame:
    """
    Replace outliers with 0 in specified columns (safe copy).
    Inlined to decouple from legacy outliers.py.
    """
    df_out = df.copy()
    for col in columns:
        if col not in df_out.columns:
            continue
            
        series = pd.to_numeric(df_out[col], errors='coerce')
        if series.notna().sum() < 3:
            continue
            
        if method == 'iqr':
            q1 = series.quantile(0.25)
            q3 = series.quantile(0.75)
            iqr = q3 - q1
            if iqr == 0:
                continue
            lower = q1 - (threshold * iqr)
            upper = q3 + (threshold * iqr)
            mask = (series < lower) | (series > upper)
        else: # zscore
            mean = series.mean()
            std = series.std()
            if std == 0:
                continue
            z = (series - mean) / std
            mask = z.abs() > 3
            
        if mask.any():
            # Replace inferred outliers with 0 (as per original logic for type casting cleanup)
            # using loc to update the original dataframe column (object/mixed safe)
            df_out.loc[mask[mask].index, col] = 0
            
    return df_out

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
_DATETIME_NAME_HINTS = (
    'date',
    'time',
    'timestamp',
    'datetime',
    'created_at',
    'updated_at',
    'inserted_at',
    'modified',
    'last',
    'first',
    'occurrence',
)
_DATETIME_TARGET_KEYWORDS = (
    'timestamp',
    'date',
    'time',
    'datetime'
)
_NUMERIC_OUTLIER_KEYWORDS = (
    'int',
    'integer',
    'float',
    'numeric'
)

# -------------------------------------------------------------------- #
# Core Helpers
# -------------------------------------------------------------------- #

def try_datetime(series: pd.Series, threshold: int = 50, allow_large_loss: bool = False) -> pd.Series:
    """Convert to datetime; optionally allow large NaN increases when some values succeed."""
    pre_na = series.isna().sum()
    converted = pd.to_datetime(series, errors='coerce')
    post_na = converted.isna().sum()
    loss = abs(post_na - pre_na)
    if loss < threshold:
        return converted
    if allow_large_loss and converted.notna().any():
        return converted
    return series


def identify_type(values: List[str]) -> str:
    """Identify data type from list of string values."""
    if not values:
        return 'string'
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


def _has_datetime_hint(name: str) -> bool:
    return any(hint in name for hint in _DATETIME_NAME_HINTS)


def _is_datetime_target(target: Optional[str]) -> bool:
    if not target:
        return False
    lowered = target.lower()
    return any(keyword in lowered for keyword in _DATETIME_TARGET_KEYWORDS)


def _should_attempt_outlier_recovery(name: str, target: Optional[str] = None) -> bool:
    if target:
        lowered = target.lower()
        if any(keyword in lowered for keyword in _NUMERIC_OUTLIER_KEYWORDS):
            return True
        if _is_datetime_target(target):
            return True
    return _has_datetime_hint(name)


def _conversion_failed(original: pd.Series, converted: pd.Series, threshold: int, allow_large_loss: bool = False) -> bool:
    if converted is original:
        return True
    pre_na = original.isna().sum()
    post_na = converted.isna().sum()
    loss = post_na - pre_na
    if loss <= 0:
        return False
    if loss < threshold:
        return False
    if allow_large_loss and (len(converted) - post_na) > 0:
        return False
    return True


def _apply_outlier_cleanup(series: pd.Series) -> pd.Series:
    wrapper = pd.DataFrame({'__tmp__': series})
    cleaned = replace_outliers_with_zero_safe(wrapper, columns=['__tmp__'])
    return cleaned['__tmp__']


# -------------------------------------------------------------------- #
# Main Functions
# -------------------------------------------------------------------- #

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
    col_lower = {col: col.lower() for col in result.columns}

    for col in result.columns:
        series = result[col]

        # Explicit override
        if col in dtype:
            target_dtype = dtype[col]
            target_str = str(target_dtype)
            allow_large_loss = _is_datetime_target(target_str)
            converted = convert_explicit(series, target_dtype)
            if _should_attempt_outlier_recovery(col_lower[col], target_str) and _conversion_failed(series, converted, th, allow_large_loss):
                cleaned = _apply_outlier_cleanup(series)
                converted = convert_explicit(cleaned, target_dtype)
            if not _conversion_failed(series, converted, th, allow_large_loss):
                result[col] = converted
                continue
            continue

        # Name hint for datetime
        if _has_datetime_hint(col_lower[col]):
            tmp = try_datetime(series, th, allow_large_loss=True)
            if pd.api.types.is_datetime64_any_dtype(tmp):
                result[col] = tmp
                continue
            cleaned = _apply_outlier_cleanup(series)
            tmp = try_datetime(cleaned, th, allow_large_loss=True)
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
            allow_large_loss = _is_datetime_target(tp)
            converted = convert_auto(series, tp)
            if _should_attempt_outlier_recovery(col_lower[col], tp) and _conversion_failed(series, converted, th, allow_large_loss):
                cleaned_series = _apply_outlier_cleanup(series)
                converted = convert_auto(cleaned_series, tp)
            if _conversion_failed(series, converted, th, allow_large_loss):
                continue
            result[col] = converted

    return result