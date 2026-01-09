"""
Sanitizer: Unified data-schema interface.
Handles type inference (Data → DDL) and data correction (Schema → Clean Data).
"""
import json
import re
import logging
import numpy as np
import pandas as pd
from decimal import Decimal, ROUND_HALF_UP
from typing import Dict, Any, List, Union, Tuple, Optional, Set
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from sqlalchemy import inspect, MetaData, String, Boolean, TIMESTAMP, LargeBinary, Integer, BigInteger, Float, text
from sqlalchemy import Float as Double
from sqlalchemy.types import TypeEngine
from sqlalchemy.dialects.oracle import NCLOB, NUMBER
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError, DatabaseError, OperationalError
from sqlalchemy.sql import sqltypes as T
import pandas.api.types as pd_types

try:
    from .core import ORACLE_MAX_VARCHAR_LENGTH, ORACLE_NUMBER_MAX_PRECISION, ORACLE_DATE_MAX, BOOL_MAP, get_logger
except ImportError:
    from core import ORACLE_MAX_VARCHAR_LENGTH, ORACLE_NUMBER_MAX_PRECISION, ORACLE_DATE_MAX, BOOL_MAP, get_logger

logger = get_logger(__name__)

# Exceptions
class DataCorrectionError(Exception): pass
class SchemaInspectionError(DataCorrectionError): pass
class DataCoercionError(DataCorrectionError): pass

# Reports
@dataclass
class ColumnReport:
    column: str
    type_name: str
    original_nulls: int
    final_nulls: int
    coercion_failures: int
    coercion_rate: float
    rows_dropped: int
    processing_time_ms: float = 0.0
    samples_failed: List[Any] = field(default_factory=list)

@dataclass
class SanitizationReport:
    table: str
    total_rows: int
    final_rows: int
    rows_dropped: int
    total_processing_time_ms: float
    columns: Dict[str, ColumnReport] = field(default_factory=dict)
    
    def summary(self):
        return {
            'table': self.table, 'total_rows': self.total_rows,
            'final_rows': self.final_rows, 'rows_dropped': self.rows_dropped,
            'drop_rate': self.rows_dropped / self.total_rows if self.total_rows > 0 else 0.0,
            'processing_time_ms': self.total_processing_time_ms,
            'columns_processed': len(self.columns)
        }

# Helpers
EMPTY_PATTERN = re.compile(r'^\s*$')
TRUE_SET = set(v for k, v in BOOL_MAP.items() if v is True) | {"on"}
FALSE_SET = set(v for k, v in BOOL_MAP.items() if v is False) | {"off"}
DEFAULT_DT_PATTERNS = [
    (re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"), "%Y-%m-%d %H:%M:%S"),
    (re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}$"), "%Y-%m-%d %H:%M"),
    (re.compile(r"\d{4}-\d{2}-\d{2}$"), "%Y-%m-%d"),
    (re.compile(r"\d{2}-\d{2}-\d{4} \d{2}:\d{2}:\d{2}$"), "%d-%m-%Y %H:%M:%S"),
    (re.compile(r"\d{2}-\d{2}-\d{4} \d{2}:\d{2}$"), "%d-%m-%Y %H:%M"),
    (re.compile(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}$"), "%d/%m/%Y %H:%M:%S"),
    (re.compile(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"), "%d/%m/%Y %H:%M"),
    (re.compile(r"\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}$"), "%Y/%m/%d %H:%M:%S"),
]

def _round_numeric(val, scale: int):
    if pd.isna(val): return val
    try:
        q = Decimal(10) ** -scale
        return float(Decimal(str(val)).quantize(q, ROUND_HALF_UP))
    except (ValueError, TypeError):
        return pd.NA


class Sanitizer:
    """Unified data sanitization: type inference + data correction."""
    
    def __init__(self, engine: Optional[Engine] = None, db_type: str = 'oracle', 
                 default_str_len: int = 4000, col_map: Optional[Dict] = None,
                 datetime_patterns: Optional[List] = None, strict: bool = False,
                 failure_threshold: float = 0.0, max_bad_samples: int = 5,
                 invalid_date_markers: Optional[Set[str]] = None):
        self.engine = engine
        self.db_type = db_type
        self._is_oracle = db_type == 'oracle'
        self.default_str_len = min(default_str_len, ORACLE_MAX_VARCHAR_LENGTH)
        self.strict = strict
        self.failure_threshold = failure_threshold
        self.max_bad = max_bad_samples
        self.col_map = col_map or {}
        self._schema_cache: Dict[str, Dict[str, Any]] = {}
        self._string_length_cache: Dict[int, Tuple[int, bool]] = {}
        self._precision_scale_cache: Dict[int, Tuple[int, int]] = {}
        patterns = datetime_patterns or DEFAULT_DT_PATTERNS
        self.dt_patterns = [(re.compile(p) if not isinstance(p, re.Pattern) else p, fmt) for p, fmt in patterns]
        self.invalid_date_markers = invalid_date_markers or {'1/0/1900', '1900-01-00', '0000-00-00', '1900-01-01'}
        self._init_type_maps()
    
    def _is_datetime_hint(self, column_name: str):
        name = column_name.lower()
        if name.endswith(('_at', '_on', '_dt')): return True
        return any(token in name for token in ('date', 'time', 'timestamp'))
    
    def _init_type_maps(self):
        self._sa_type_map = {
            'object': String(self.default_str_len), 'string': String(self.default_str_len),
            'bytes': LargeBinary, 'int8': BigInteger, 'int16': BigInteger,
            'int32': Integer, 'int64': BigInteger, 'uint8': BigInteger,
            'uint16': BigInteger, 'uint32': BigInteger, 'uint64': BigInteger,
            'float32': Float, 'float64': Double,
            'bool': Boolean if not self._is_oracle else NUMBER(1),
            'datetime64[ns]': TIMESTAMP, 'category': String(self.default_str_len),
        }
        self._raw_type_map = {
            'oracle': {
                'str': lambda len_: f'NCLOB' if len_ > ORACLE_MAX_VARCHAR_LENGTH else f'VARCHAR2({len_})',
                'int': 'NUMBER', 'float': 'FLOAT', 'bool': 'NUMBER(1)',
                'date': 'TIMESTAMP', 'bytes': 'BLOB',
                'numeric': lambda p, s: f'NUMBER({p},{s})' if s > 0 else f'NUMBER({p})'
            },
            'mssql': {'str': f'VARCHAR({self.default_str_len})', 'int': 'BIGINT', 'float': 'FLOAT', 'bool': 'BIT', 'date': 'DATETIME2', 'bytes': 'VARBINARY(MAX)', 'numeric': lambda p, s: f'NUMERIC({p},{s})'},
            'mysql': {'str': f'VARCHAR({self.default_str_len})', 'int': 'BIGINT', 'float': 'DOUBLE', 'bool': 'TINYINT(1)', 'date': 'DATETIME', 'bytes': 'BLOB', 'numeric': lambda p, s: f'DECIMAL({p},{s})'},
            'postgres': {'str': f'VARCHAR({self.default_str_len})', 'int': 'BIGINT', 'float': 'DOUBLE PRECISION', 'bool': 'BOOLEAN', 'date': 'TIMESTAMP', 'bytes': 'BYTEA', 'numeric': lambda p, s: f'NUMERIC({p},{s})'},
            'sqlite': {'str': 'TEXT', 'int': 'INTEGER', 'float': 'REAL', 'bool': 'INTEGER', 'date': 'TEXT', 'bytes': 'BLOB', 'numeric': lambda p, s: 'REAL'}
        }
        self.map = self._raw_type_map.get(self.db_type, self._raw_type_map['sqlite'])
    
    # ─── Data Cleaning ──────────────────────────────────────────────
    def clean_df(self, df: pd.DataFrame):
        df = df.copy()
        null_like = pd.isna(df) | (df == np.inf) | (df == -np.inf) | (df.astype(str).isin(['nan', 'NaN', 'NULL', 'null']))
        df = df.where(~null_like, None)
        if self._is_oracle:
            mask = df.astype(str) == ''
            df = df.where(~mask, None)
        str_cols = df.select_dtypes(include=['object', 'string']).columns
        for col in str_cols:
            df[col] = df[col].apply(lambda x: x.strip() if isinstance(x, str) else x)
        return df
    
    def ensure_dataframe(self, data: Union[pd.DataFrame, List[Dict], Dict]):
        if isinstance(data, pd.DataFrame): return self.clean_df(data)
        if isinstance(data, dict): return self.clean_df(pd.DataFrame([data]))
        if isinstance(data, list): return self.clean_df(pd.DataFrame(data))
        raise ValueError("Input must be DataFrame, dict, or list of dicts")
    
    @staticmethod
    def _to_df(data):
        if isinstance(data, pd.DataFrame): return data
        if isinstance(data, dict): return pd.DataFrame([data])
        if isinstance(data, list): return pd.DataFrame(data)
        raise ValueError("data must be DataFrame | dict | list[dict]")
    
    # ─── Validation ─────────────────────────────────────────────────
    def validate_not_null(self, df: pd.DataFrame, col_info: Dict[str, Any]):
        for col, info in col_info.items():
            if col in df.columns and info.get('nullable', True) == False:
                null_vals = ['nan', 'NaN', 'NULL']
                if self._is_oracle: null_vals.append('')
                null_mask = pd.isna(df[col]) | (df[col].astype(str).isin(null_vals))
                if null_mask.any():
                    raise ValueError(f"Null values in NOT NULL column '{col}'")
    
    def validate_datetime_range(self, series: pd.Series):
        if series is None: return
        non_null = pd.to_datetime(series.dropna(), errors='coerce').dropna()
        invalid = non_null[non_null > ORACLE_DATE_MAX]
        if len(invalid) > 0:
            raise ValueError(f"Datetimes outside Oracle range: {invalid[:5].tolist()}")
    
    # ─── Type Inference ─────────────────────────────────────────────
    def infer_string_length(self, series: pd.Series):
        if series is None: return self.default_str_len, False
        cache_key = id(series)
        if cache_key in self._string_length_cache:
            return self._string_length_cache[cache_key]
        non_null = series.dropna().astype(str)
        if len(non_null) == 0:
            result = (self.default_str_len, False)
            self._string_length_cache[cache_key] = result
            return result
        max_bytes = max(len(x.encode('utf-8')) for x in non_null)
        is_clob = max_bytes > ORACLE_MAX_VARCHAR_LENGTH
        if is_clob:
            logger.warning(f"String requires CLOB (max bytes: {max_bytes} > {ORACLE_MAX_VARCHAR_LENGTH})")
        result = (min(max_bytes, ORACLE_MAX_VARCHAR_LENGTH) if not is_clob else ORACLE_MAX_VARCHAR_LENGTH, is_clob)
        self._string_length_cache[cache_key] = result
        return result
    
    def infer_numeric_precision_scale(self, series: pd.Series):
        if series is None: return ORACLE_NUMBER_MAX_PRECISION, 0
        cache_key = id(series)
        if cache_key in self._precision_scale_cache:
            return self._precision_scale_cache[cache_key]
        non_null = pd.to_numeric(series.dropna(), errors='coerce').dropna()
        if len(non_null) == 0:
            result = (ORACLE_NUMBER_MAX_PRECISION, 0)
            self._precision_scale_cache[cache_key] = result
            return result
        if any(abs(x) > 1e38 for x in non_null):
            raise ValueError("Numeric value exceeds Oracle NUMBER range (>1e38)")
        precisions = [len(str(int(abs(x)))) for x in non_null if not pd.isna(x)]
        scales = [0 if isinstance(x, (int, np.integer)) else len(str(x).split('.')[-1]) if '.' in str(x) else 0 for x in non_null]
        max_p = max(precisions) if precisions else 0
        max_s = max(scales) if scales else 0
        total_digits = max_p + max_s if max_s > 0 else max_p
        if total_digits > ORACLE_NUMBER_MAX_PRECISION:
            raise ValueError(f"Numeric precision {total_digits} exceeds Oracle limit ({ORACLE_NUMBER_MAX_PRECISION})")
        result = (total_digits, max_s)
        self._precision_scale_cache[cache_key] = result
        return result
    
    def pd_to_sa_dtype(self, pd_dtype: str, col_data: Optional[pd.Series] = None, is_clob: bool = False):
        dtype_key = str(pd_dtype).lower()
        if pd_types.is_integer_dtype(pd_dtype):
            return BigInteger() if not self._is_oracle else NUMBER(precision=ORACLE_NUMBER_MAX_PRECISION, scale=0)
        if pd_types.is_float_dtype(pd_dtype):
            if col_data is not None:
                _, scale = self.infer_numeric_precision_scale(col_data)
                return Double() if not self._is_oracle else NUMBER(precision=ORACLE_NUMBER_MAX_PRECISION, scale=scale)
            return Double()
        if pd_types.is_bool_dtype(pd_dtype):
            return self._sa_type_map['bool']
        if pd_types.is_datetime64_any_dtype(pd_dtype):
            if col_data is not None: self.validate_datetime_range(col_data)
            return TIMESTAMP()
        if pd_types.is_string_dtype(pd_dtype) or pd_types.is_object_dtype(pd_dtype):
            if col_data is not None and len(col_data) > 0:
                max_len, needs_clob = self.infer_string_length(col_data)
                if self._is_oracle and needs_clob: return NCLOB()
                return String(max_len)
            return String(self.default_str_len)
        if 'bytes' in dtype_key: return LargeBinary()
        return self._sa_type_map.get(dtype_key, String(self.default_str_len))
    
    def pd2sql(self, dt: str, col_data: Optional[pd.Series] = None, extra_params: Optional[Dict] = None):
        dt = dt.lower()
        if re.search('int', dt):
            if self._is_oracle and col_data is not None:
                p, s = self.infer_numeric_precision_scale(col_data)
                return self.map['numeric'](p, s)
            return self.map['int']
        if re.search('float|double', dt):
            if self._is_oracle and col_data is not None:
                p, s = self.infer_numeric_precision_scale(col_data)
                return self.map['numeric'](p, s)
            return self.map['float']
        if re.search('bool', dt): return self.map['bool']
        if re.search('datetime|date', dt):
            if self._is_oracle and col_data is not None: self.validate_datetime_range(col_data)
            return self.map['date']
        if re.search('bytes|byte', dt): return self.map['bytes']
        if col_data is not None:
            max_len, needs_clob = self.infer_string_length(col_data)
            if self._is_oracle and needs_clob: return 'NCLOB'
            return self.map['str'](max_len) if callable(self.map['str']) else self.map['str']
        return self.map['str'](self.default_str_len) if callable(self.map['str']) else self.map['str']
    
    def dtype_to_table(self, df: pd.DataFrame):
        df = self.clean_df(df)
        return {c: self.pd_to_sa_dtype(str(df.dtypes[c]), df[c]) for c in df.columns}
    
    def dtype_from_table(self, df: pd.DataFrame, info: List[Dict[str, Any]]):
        tmap = {c['name']: c['type'] for c in info}
        df = self.clean_df(df)
        col_info = {c['name']: c for c in info}
        self.validate_not_null(df, col_info)
        non_nullable_cols = {c['name'] for c in info if not c.get('nullable', True)}
        for col in df.columns:
            if col not in tmap: continue
            sa_type = tmap[col]
            type_str = str(sa_type).lower()
            type_cls = sa_type.__class__.__name__.lower()
            mask = pd.isna(df[col])
            non_null_mask = ~mask
            is_datetime_type = 'date' in type_str or any(x in type_cls for x in ('timestamp', 'datetime', 'date'))
            if not is_datetime_type and self._is_datetime_hint(col): is_datetime_type = True
            if is_datetime_type:
                dayfirst = False
                if non_null_mask.any():
                    sample_value = df.loc[non_null_mask, col].iloc[0]
                    if isinstance(sample_value, str):
                        token = sample_value.strip()
                        if re.match(r'\d{2}[-/]\d{2}[-/]\d{4}', token): dayfirst = True
                df.loc[non_null_mask, col] = pd.to_datetime(df.loc[non_null_mask, col], errors='coerce', dayfirst=dayfirst)
                if self.db_type == 'sqlite':
                    df[col] = df[col].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S') if pd.notnull(x) else None)
                else:
                    df[col] = df[col].astype(object)
                    df[col] = df[col].apply(lambda x: x.to_pydatetime() if pd.notnull(x) and hasattr(x, 'to_pydatetime') else x)
                if self._is_oracle: self.validate_datetime_range(df[col])
            elif 'int' in type_str or any(x in type_cls for x in ('integer', 'bigint', 'smallint', 'number')):
                df.loc[non_null_mask, col] = pd.to_numeric(df.loc[non_null_mask, col], errors='coerce', downcast='integer')
                if self._is_oracle:
                    if any(abs(x) > 1e38 for x in df.loc[non_null_mask, col].dropna()):
                        raise ValueError(f"Numeric out of Oracle range in column '{col}'")
            elif 'float' in type_str or any(x in type_cls for x in ('float', 'double', 'real', 'numeric')):
                df.loc[non_null_mask, col] = pd.to_numeric(df.loc[non_null_mask, col], errors='coerce')
            elif 'bool' in type_str or 'boolean' in type_cls or (self._is_oracle and 'number(1)' in type_str):
                if df[col].dtype == 'bool': df[col] = df[col].astype(object)
                df.loc[non_null_mask, col] = df.loc[non_null_mask, col].astype(bool).astype(int)
                if self._is_oracle: df[col] = df[col].map({True: 1, False: 0, 1: 1, 0: 0}).where(df[col].notna(), None)
            else:
                df.loc[non_null_mask, col] = df.loc[non_null_mask, col].astype(str)
            if df[col].dtype == 'bool': df[col] = df[col].astype(object)
            df.loc[mask, col] = None
        for col in non_nullable_cols:
            if col in df.columns:
                if pd.isna(df[col]).any():
                    raise ValueError(f"Null values in NOT NULL column '{col}'")
        return df
    
    # ─── Data Correction (from corrector.py) ───────────────────────
    def handle_outliers(self, df: pd.DataFrame, columns: List[str]):
        if df.empty or not columns: return df
        dfc = df.copy()
        bad_indices = set()
        initial_len = len(dfc)
        for col in columns:
            if col not in dfc.columns: continue
            coerced = pd.to_numeric(dfc[col], errors='coerce')
            failed = dfc[col].notna() & coerced.isna()
            if failed.any(): bad_indices.update(dfc.index[failed])
        if bad_indices:
            logger.warning(f"Dropping {len(bad_indices)}/{initial_len} rows (outliers in {columns})")
            dfc = dfc.drop(index=list(bad_indices))
        return dfc
    
    def _get_table_meta_robust(self, table_name: str, schema_name: Optional[str] = None):
        """Fetch schema with caching + fallback."""
        cache_key = f"{schema_name}.{table_name}" if schema_name else table_name
        if cache_key in self._schema_cache: return self._schema_cache[cache_key]
        if not self.engine: raise SchemaInspectionError("Engine required for schema inspection")
        try:
            insp = inspect(self.engine)
            if not insp.has_table(table_name, schema=schema_name):
                raise ValueError(f"Table '{table_name}' not found")
            cols = insp.get_columns(table_name, schema=schema_name)
            meta = {c['name']: c for c in cols}
            self._schema_cache[cache_key] = meta
            return meta
        except (DatabaseError, OperationalError) as e:
            logger.error(f"Database error: {e}")
            raise SchemaInspectionError(f"Database error for '{table_name}': {e}") from e
        except ValueError as e:
            logger.error(f"Table not found: {e}")
            raise SchemaInspectionError(f"Table '{table_name}' not found: {e}") from e
        except SQLAlchemyError as e:
            logger.warning(f"Inspect failed ({e}). Trying Reflection")
            try:
                metadata = MetaData()
                with self.engine.connect() as conn:
                    metadata.reflect(bind=conn, only=[table_name], schema=schema_name)
                    tbl = metadata.tables.get(table_name) or metadata.tables.get(cache_key)
                    if not tbl: raise SchemaInspectionError(f"Reflection failed for '{table_name}'")
                    meta = {c.name: {'name': c.name, 'type': c.type, 'nullable': c.nullable, 'default': c.default} for c in tbl.columns}
                    self._schema_cache[cache_key] = meta
                    return meta
            except Exception as e2:
                raise SchemaInspectionError(f"Critical schema failure for '{table_name}': {e2}") from e2
    
    def _map_columns(self, df: pd.DataFrame, meta: Dict[str, Any], logical_name: str):
        """Case-insensitive column mapping."""
        rename_map = {}
        phys_map_lower = {k.lower(): k for k in meta.keys()}
        custom_map = self.col_map.get(logical_name, {})
        custom_map_lower = {k.lower(): v for k, v in custom_map.items()}
        unmapped = []
        for col in df.columns:
            c_low = col.lower()
            if c_low in custom_map_lower:
                rename_map[col] = custom_map_lower[c_low]
            elif c_low in phys_map_lower:
                rename_map[col] = phys_map_lower[c_low]
            else:
                unmapped.append(col)
        if unmapped: logger.debug(f"Unmapped columns for '{logical_name}': {unmapped}")
        return df.rename(columns=rename_map)
    
    def _group_columns_by_type(self, df: pd.DataFrame, meta: Dict[str, Any]):
        cols_by_type = defaultdict(list)
        for col, col_meta in meta.items():
            if col not in df.columns: continue
            col_type = col_meta['type']
            if isinstance(col_type, T.String):
                cols_by_type['string'].append(col)
            elif isinstance(col_type, (T.Numeric, T.DECIMAL, T.Float)):
                cols_by_type['numeric'].append(col)
            elif isinstance(col_type, (T.Integer, T.BigInteger, T.SmallInteger)):
                cols_by_type['integer'].append(col)
            elif isinstance(col_type, T.Boolean):
                cols_by_type['boolean'].append(col)
            elif isinstance(col_type, (T.JSON, T.ARRAY)) or str(col_type).lower() in ('json', 'jsonb'):
                cols_by_type['json'].append(col)
            elif isinstance(col_type, (T.DateTime, T.Date, T.Time, T.TIMESTAMP)):
                cols_by_type['datetime'].append(col)
            else:
                cols_by_type['other'].append(col)
        return dict(cols_by_type)
    
    def _check_failure(self, col: str, bad_mask: pd.Series, series: pd.Series, msg: str, nullable: bool):
        n = int(bad_mask.sum())
        if n == 0: return
        total = len(series)
        ratio = n / total if total > 0 else 0.0
        sample = series[bad_mask].head(self.max_bad).tolist()
        level = logging.ERROR if (self.strict or ratio > self.failure_threshold) else logging.WARNING
        logger.log(level, f"[{col}] {n}/{total} failures ({ratio:.1%}) – {msg}. Samples: {sample}")
        critical = self.strict or (not nullable and n > 0 and ratio > self.failure_threshold) or (ratio > self.failure_threshold)
        if critical:
            raise DataCoercionError(f"[{col}] CRITICAL: {n}/{total} failures ({ratio:.1%}). {msg}. Samples={sample}")
    
    def _fix_string(self, s: pd.Series, max_len: Optional[int], col: str):
        s = s.astype("string").replace({"": pd.NA, " ": pd.NA})
        if max_len:
            too_long = s.str.len() > max_len
            if too_long.sum() > 0:
                logger.info(f"[{col}] Truncating {too_long.sum()} strings > {max_len} chars")
                s = s.str.slice(0, max_len)
        return s
    
    def _fix_numeric(self, s: pd.Series, prec: int, scale: int, col: str, nullable: bool):
        s_clean = s.replace(EMPTY_PATTERN, np.nan, regex=False)
        s_in = pd.to_numeric(s_clean, errors="coerce")
        bad = s_in.isna() & s_clean.notna()
        if bad.any():
            def bool_to_float(val):
                v_str = str(val).strip().lower()
                if v_str in TRUE_SET: return 1.0
                if v_str in FALSE_SET: return 0.0
                return pd.NA
            rescued = s[bad].apply(bool_to_float)
            valid_rescued = rescued.dropna()
            if not valid_rescued.empty:
                s_in.loc[valid_rescued.index] = valid_rescued
                bad = s_in.isna() & s_clean.notna()
        self._check_failure(col, bad, s, "Invalid Numeric", nullable)
        if prec and s_in.notna().any():
            max_val = s_in.abs().max()
            max_allowed = 10 ** (prec - (scale or 0))
            if max_val > max_allowed:
                logger.warning(f"[{col}] Max value {max_val:.2e} exceeds precision({prec},{scale}) limit {max_allowed:.2e}")
        if scale is not None and scale > 0:
            return s_in.apply(_round_numeric, args=(scale,))
        return s_in
    
    def _fix_integer(self, s: pd.Series, col: str, nullable: bool):
        s_clean = s.replace(EMPTY_PATTERN, np.nan, regex=False)
        s_floats = pd.to_numeric(s_clean, errors="coerce")
        failed_mask = s_floats.isna() & s_clean.notna()
        if failed_mask.any():
            def bool_to_int(val):
                v_str = str(val).strip().lower()
                if v_str in TRUE_SET: return 1
                if v_str in FALSE_SET: return 0
                return pd.NA
            repaired = s_clean[failed_mask].apply(bool_to_int)
            valid_repaired = repaired.dropna()
            if not valid_repaired.empty:
                s_floats.loc[valid_repaired.index] = valid_repaired
                failed_mask = s_floats.isna() & s_clean.notna()
        s_ints = s_floats.round().astype("Int64")
        bad = s_ints.isna() & s_clean.notna()
        self._check_failure(col, bad, s, "Invalid Integer", nullable)
        return s_ints
    
    def _fix_boolean(self, s: pd.Series, col: str, nullable: bool):
        def to_bool(val):
            if pd.isna(val): return pd.NA
            if isinstance(val, bool): return val
            v = str(val).strip().lower()
            if v in TRUE_SET: return True
            if v in FALSE_SET: return False
            return pd.NA
        converted = s.apply(to_bool).astype("boolean")
        bad = converted.isna() & s.notna()
        self._check_failure(col, bad, s, "Invalid Boolean", nullable)
        return converted
    
    def _infer_dt_format(self, val: str):
        for rex, fmt in self.dt_patterns:
            if rex.match(val): return fmt
        return None
    
    def _fix_datetime(self, s: pd.Series, col: str, nullable: bool):
        def parse(val):
            if pd.isna(val): return pd.NaT
            val_str = str(val).strip()
            fmt = self._infer_dt_format(val_str)
            if fmt:
                try: return pd.to_datetime(val_str, format=fmt, errors="raise")
                except (ValueError, TypeError): pass
            try: return pd.to_datetime(val_str, errors="raise")
            except (ValueError, TypeError): return pd.NaT
        s_clean = s.replace(EMPTY_PATTERN, np.nan, regex=False)
        s_clean = s_clean.replace(dict.fromkeys(self.invalid_date_markers, np.nan))
        parsed = s_clean.apply(parse)
        bad = parsed.isna() & s_clean.notna()
        self._check_failure(col, bad, s, "Invalid DateTime", nullable)
        return parsed
    
    def _fix_json(self, s: pd.Series, col: str, nullable: bool):
        def to_json(val):
            if pd.isna(val): return None
            if isinstance(val, (dict, list)): return json.dumps(val)
            try:
                json.loads(str(val))
                return str(val)
            except (json.JSONDecodeError, TypeError, ValueError):
                return None
        converted = s.apply(to_json)
        bad = converted.isna() & s.notna()
        self._check_failure(col, bad, s, "Invalid JSON", nullable)
        return converted
    
    def sanitize(self, data: Union[pd.DataFrame, Dict, List[Dict]], table: str, 
                 drop_extra_cols: bool = True, schema: Optional[str] = None,
                 logical_table_name: Optional[str] = None, return_report: bool = False):
        """Main data correction: coerce data to match schema."""
        start_time = datetime.now()
        df = self._to_df(data).copy(deep=False)
        initial_rows = len(df)
        report = SanitizationReport(table=table, total_rows=initial_rows, final_rows=0, rows_dropped=0, total_processing_time_ms=0.0)
        meta = self._get_table_meta_robust(table, schema)
        df = self._map_columns(df, meta, logical_table_name or table)
        original_columns = set(df.columns)
        if drop_extra_cols: df = df[[c for c in df.columns if c in meta]]
        for missing in (set(meta) - set(df.columns)):
            if not meta[missing].get('nullable', True):
                meta_missing = meta[missing]  # Added for debug
                # logger.debug(f"Missing non-nullable column '{missing}'. Filling NA")
            df[missing] = pd.NA
        cols_by_type = self._group_columns_by_type(df, meta)
        for type_family, cols in cols_by_type.items():
            for col in cols:
                if col not in df: continue
                col_m = meta[col]
                col_type = col_m["type"]
                nullable = col_m.get("nullable", True)
                try:
                    if type_family == 'string':
                        len_ = getattr(col_type, 'length', None)
                        df[col] = self._fix_string(df[col], len_, col)
                    elif type_family == 'numeric':
                        prec = getattr(col_type, 'precision', 38)
                        scale = getattr(col_type, 'scale', 0)
                        df[col] = self._fix_numeric(df[col], prec, scale, col, nullable)
                    elif type_family == 'integer':
                        df[col] = self._fix_integer(df[col], col, nullable)
                    elif type_family == 'boolean':
                        df[col] = self._fix_boolean(df[col], col, nullable)
                    elif type_family == 'json':
                        df[col] = self._fix_json(df[col], col, nullable)
                    elif type_family == 'datetime':
                        df[col] = self._fix_datetime(df[col], col, nullable)
                except Exception as e:
                    logger.error(f"Failed to fix column '{col}': {e}")
                    if self.strict: raise
        df = df[[*meta.keys()]]
        df = df.astype(object)
        df = df.where(pd.notnull(df), None)
        for col, m in meta.items():
            if col not in df.columns or col not in original_columns: continue
            if m.get('nullable', True): continue
            null_mask = df[col].isna()
            if null_mask.any():
                dropped_count = int(null_mask.sum())
                logger.warning(f"Dropping {dropped_count} rows with NULL '{col}' (non-nullable)")
                df = df[~null_mask]
        df = df.reset_index(drop=True)
        final_rows = len(df)
        rows_dropped = initial_rows - final_rows
        report.final_rows = final_rows
        report.rows_dropped = rows_dropped
        report.total_processing_time_ms = (datetime.now() - start_time).total_seconds() * 1000
        if return_report:
            df_orig = self._to_df(data)
            for col in df.columns:
                orig_nulls = int(df_orig[col].isna().sum()) if col in df_orig.columns else 0
                final_nulls = int(df[col].isna().sum())
                report.columns[col] = ColumnReport(
                    column=col, type_name=str(meta.get(col, {}).get('type', 'unknown')),
                    original_nulls=orig_nulls, final_nulls=final_nulls,
                    coercion_failures=0, coercion_rate=1.0 if final_nulls == 0 else (1.0 - final_nulls / initial_rows if initial_rows > 0 else 0.0),
                    rows_dropped=0
                )
            return df, report
        return df
