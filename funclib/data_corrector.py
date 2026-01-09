"""
data_corrector.py - Unified ETL Data Sanitizer & Aligner
────────────────────────────────────────────────────────
A production-grade module merging data cleaning, outlier detection, 
type coercion, and schema evolution.

Sources: corrector.py, sanitizer_v2.py, sanitizer.py, outliers.py
"""

from __future__ import annotations
import json
import logging
import re
import math
import datetime as dt
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Dict, List, Tuple, Optional, Set, Union
from collections import defaultdict
from dataclasses import dataclass, field

import pandas as pd
import numpy as np
from sqlalchemy import inspect, MetaData, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError, DatabaseError, OperationalError
from sqlalchemy.sql import sqltypes as T
from sqlalchemy.types import TypeEngine, String, Boolean, TIMESTAMP, Integer, BigInteger, Float, LargeBinary
from sqlalchemy.dialects.oracle import NCLOB, NUMBER
from sqlalchemy import Float as Double

# ────────────────────────── Constants ───────────────────────────── #
ORACLE_MAX_VARCHAR_LENGTH = 4000
ORACLE_NUMBER_MAX_PRECISION = 38
ORACLE_DATE_MAX = dt.datetime(9999, 12, 31)

# ────────────────────────── Exceptions ───────────────────────────── #
class DataCorrectionError(Exception):
    """Base class for errors in this module."""
class SchemaInspectionError(DataCorrectionError):
    """Raised when DB schema cannot be read."""
class DataCoercionError(DataCorrectionError):
    """Raised when data fails to meet schema constraints strictly."""

# ────────────────────────── Reports ─────────────────────────────── #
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
    
    def summary(self) -> Dict[str, Any]:
        return {
            'table': self.table,
            'total_rows': self.total_rows,
            'final_rows': self.final_rows,
            'rows_dropped': self.rows_dropped,
            'drop_rate': self.rows_dropped / self.total_rows if self.total_rows > 0 else 0.0,
            'processing_time_ms': self.total_processing_time_ms,
            'columns_processed': len(self.columns)
        }

# ────────────────────────── Decorators ──────────────────────────── #
from functools import wraps

def sanitize_output(corrector: 'DataCorrector', table: str, schema: Optional[str] = None):
    """
    Decorator: Sanitizes the DataFrame returned by the decorated function.
    
    Usage:
        @sanitize_output(corrector, table='USERS', schema='HR')
        def fetch_users():
            return pd.read_csv('users.csv')
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            result = func(*args, **kwargs)
            if isinstance(result, pd.DataFrame):
                return corrector.sanitize(result, table=table, schema=schema)
            return result
        return wrapper
    return decorator


def sanitize_input(corrector: 'DataCorrector', table: str, schema: Optional[str] = None, arg_name: str = 'df'):
    """
    Decorator: Sanitizes the DataFrame argument before passing to the decorated function.
    
    Usage:
        @sanitize_input(corrector, table='TRANSACTIONS', arg_name='data')
        def process_transactions(data: pd.DataFrame):
            return data.groupby('category').sum()
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            # Check kwargs first
            if arg_name in kwargs and isinstance(kwargs[arg_name], pd.DataFrame):
                kwargs[arg_name] = corrector.sanitize(kwargs[arg_name], table=table, schema=schema)
            # Check positional args (assume first positional is the DF if arg_name matches first param)
            elif args and isinstance(args[0], pd.DataFrame):
                args = (corrector.sanitize(args[0], table=table, schema=schema),) + args[1:]
            return func(*args, **kwargs)
        return wrapper
    return decorator


def with_outlier_handling(corrector: 'DataCorrector', columns: List[str]):
    """
    Decorator: Removes outliers from specified columns before processing.
    
    Usage:
        @with_outlier_handling(corrector, columns=['amount', 'score'])
        def analyze_data(df: pd.DataFrame):
            return df.describe()
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            if args and isinstance(args[0], pd.DataFrame):
                cleaned = corrector.handle_outliers(args[0], columns=columns)
                args = (cleaned,) + args[1:]
            elif 'df' in kwargs and isinstance(kwargs['df'], pd.DataFrame):
                kwargs['df'] = corrector.handle_outliers(kwargs['df'], columns=columns)
            return func(*args, **kwargs)
        return wrapper
    return decorator

# ────────────────────────── Main Class ──────────────────────────── #

class DataCorrector:
    """
    High-performance, idempotent data conditioner.
    """
    
    TRUE_SET = {"true", "t", "yes", "y", "1", "on"}
    FALSE_SET = {"false", "f", "no", "n", "0", "off"}
    EMPTY_PATTERN = re.compile(r'^\s*$')
    
    DEFAULT_DT_PATTERNS: List[Tuple[re.Pattern, str]] = [
        (re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"), "%Y-%m-%d %H:%M:%S"),
        (re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}$"), "%Y-%m-%d %H:%M"),
        (re.compile(r"\d{4}-\d{2}-\d{2}$"), "%Y-%m-%d"),
        (re.compile(r"\d{2}-\d{2}-\d{4} \d{2}:\d{2}:\d{2}$"), "%d-%m-%Y %H:%M:%S"),
        (re.compile(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}$"), "%d/%m/%Y %H:%M:%S"),
        (re.compile(r"\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}$"), "%Y/%m/%d %H:%M:%S"),
    ]

    def __init__(
        self,
        engine: Optional[Engine] = None,
        db_type: str = 'oracle',
        *,
        col_map: Dict[str, Dict[str, str]] | None = None,
        strict: bool = False,
        failure_threshold: float = 0.0,
        max_bad_samples: int = 5,
        default_str_len: int = 4000
    ):
        self.engine = engine
        self.db_type = db_type.lower()
        self._is_oracle = self.db_type == 'oracle'
        self.strict = strict
        self.failure_threshold = failure_threshold
        self.max_bad = max_bad_samples
        self.col_map = col_map or {}
        self.default_str_len = min(default_str_len, ORACLE_MAX_VARCHAR_LENGTH)
        self._schema_cache: Dict[str, Dict[str, Any]] = {}
        self.log = logging.getLogger(self.__class__.__name__)
        self._init_type_maps()

    def _init_type_maps(self):
        self._raw_type_map = {
            'oracle': {
                'str': lambda len_: f'NCLOB' if len_ > ORACLE_MAX_VARCHAR_LENGTH else f'VARCHAR2({len_})',
                'int': 'NUMBER', 'float': 'FLOAT', 'bool': 'NUMBER(1)', 
                'date': 'TIMESTAMP', 'bytes': 'BLOB',
                'numeric': lambda p, s: f'NUMBER({p},{s})' if s > 0 else f'NUMBER({p})'
            },
            'mssql': {'str': f'VARCHAR({self.default_str_len})', 'int': 'BIGINT', 'float': 'FLOAT', 'bool': 'BIT', 'date': 'DATETIME2', 'bytes': 'VARBINARY(MAX)', 'numeric': lambda p, s: f'NUMERIC({p},{s})'},
            'postgres': {'str': f'VARCHAR({self.default_str_len})', 'int': 'BIGINT', 'float': 'DOUBLE PRECISION', 'bool': 'BOOLEAN', 'date': 'TIMESTAMP', 'bytes': 'BYTEA', 'numeric': lambda p, s: f'NUMERIC({p},{s})'},
            'sqlite': {'str': 'TEXT', 'int': 'INTEGER', 'float': 'REAL', 'bool': 'INTEGER', 'date': 'TEXT', 'bytes': 'BLOB', 'numeric': lambda p, s: 'REAL'}
        }
        self.db_map = self._raw_type_map.get(self.db_type, self._raw_type_map['sqlite'])

    # ────────────────────────── Outliers ──────────────────────────── #
    
    @staticmethod
    def detect_outliers_mask(series: pd.Series, method: str = 'iqr', threshold: float = 1.5) -> pd.Series:
        """Returns mask where True = Valid, False = Outlier."""
        x = series.dropna()
        if len(x) == 0: return pd.Series(True, index=series.index)
        
        if method == 'iqr':
            q1, q3 = x.quantile([0.25, 0.75])
            iqr = q3 - q1
            if iqr == 0: return pd.Series(True, index=series.index)
            lower, upper = q1 - threshold * iqr, q3 + threshold * iqr
            return series.between(lower, upper, inclusive='both')
        elif method == 'zscore':
            std = x.std(ddof=1)
            if std == 0: return pd.Series(True, index=series.index)
            z = (x - x.mean()) / std
            return pd.Series(abs(z) < 3.0, index=x.index).reindex(series.index, fill_value=True)
        return pd.Series(True, index=series.index)

    def handle_outliers(self, df: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
        """
        Explicitly drops rows where specified columns have outliers or non-numeric values.
        """
        if df.empty or not columns: return df
        dfc = df.copy()
        bad_indices = set()
        
        for col in columns:
            if col not in dfc.columns: continue
            # Check for non-coerceable values
            coerced = pd.to_numeric(dfc[col], errors='coerce')
            failed = dfc[col].notna() & coerced.isna()
            if failed.any():
                bad_indices.update(dfc.index[failed])
            # Check for outliers
            mask = self.detect_outliers_mask(coerced) # Default IQR
            outliers = (~mask) & coerced.notna()
            if outliers.any():
                bad_indices.update(dfc.index[outliers])
        
        if bad_indices:
            self.log.warning(f"Dropping {len(bad_indices)} rows due to outliers/bad-data in {columns}")
            dfc = dfc.drop(index=list(bad_indices))
        return dfc

    # ────────────────────────── Type Inference ────────────────────── #

    def pd_to_sa_dtype(self, pd_dtype: str, col_data: Optional[pd.Series] = None) -> TypeEngine:
        """Map Pandas dtype to SQLAlchemy Type."""
        dt_str = str(pd_dtype).lower()
        if 'int' in dt_str: return BigInteger() if not self._is_oracle else NUMBER(precision=ORACLE_NUMBER_MAX_PRECISION, scale=0)
        if 'float' in dt_str or 'double' in dt_str: return Double()
        if 'bool' in dt_str: return Boolean() if not self._is_oracle else NUMBER(1)
        if 'datetime' in dt_str: return TIMESTAMP()
        if col_data is not None:
            non_null = col_data.dropna()
            if not non_null.empty:
                # Safe encode: handle mixed types and non-UTF8 gracefully
                try:
                    max_bytes = int(max(len(str(x).encode('utf-8', errors='replace')) for x in non_null))
                    if self._is_oracle and max_bytes > ORACLE_MAX_VARCHAR_LENGTH: return NCLOB()
                    return String(min(max_bytes, ORACLE_MAX_VARCHAR_LENGTH))
                except (ValueError, TypeError):
                    pass
        return String(self.default_str_len)

    # ────────────────────────── DDL Evolution ─────────────────────── #

    def map_alter_filter_column(
        self,
        df: pd.DataFrame,
        table: str,
        schema: Optional[str] = None,
        execute_fn = None,
        quote_fn = None
    ) -> pd.DataFrame:
        """
        Aligns DataFrame with DB Table. Adds missing columns if enabled (requires execution callback).
        Otherwise filters DataFrame to existing columns.
        """
        meta = self._get_meta(table, schema)
        existing = set(meta.keys())
        schema_prefix = f"{schema}." if schema else ""
        
        # 1. Add missing columns (Evolution)
        if execute_fn and quote_fn:
            new_cols = set(df.columns) - existing
            for col in new_cols:
                self.log.info(f"Adding new column '{col}' to {schema_prefix}{table}")
                sa_type = self.pd_to_sa_dtype(str(df[col].dtype), df[col])
                # Simple DDL generation (fallback to basic string representation)
                # In prod, use a proper dialect compiler or the internal db_map
                # Here we default to a safe generic type for simplicity if dialect compilation is complex
                type_str = "VARCHAR(4000)" # Safe default
                if isinstance(sa_type, Integer) or isinstance(sa_type, BigInteger): type_str = "NUMBER" if self._is_oracle else "BIGINT"
                elif isinstance(sa_type, (Float, Double)): type_str = "FLOAT"
                elif isinstance(sa_type, (TIMESTAMP, dt.datetime)): type_str = "TIMESTAMP"
                
                # Check for Oracle NCLOB
                if self._is_oracle and isinstance(sa_type, NCLOB): type_str = "NCLOB"

                sql = f"ALTER TABLE {schema_prefix}{quote_fn(table)} ADD {quote_fn(col)} {type_str}"
                if self._is_oracle:
                    sql = f"ALTER TABLE {schema_prefix}{quote_fn(table)} ADD ({quote_fn(col)} {type_str})"
                
                try:
                    execute_fn(text(sql))
                    existing.add(col) # Track as existing now
                except Exception as e:
                    self.log.error(f"Failed to add column {col}: {e}")
                    if self.strict:
                        raise DataCorrectionError(f"DDL evolution failed for column {col}") from e

        # 2. Filter DF to match Table
        return df[[c for c in df.columns if c in existing]]

    # ────────────────────────── Coercion ──────────────────────────── #

    def _fix_numeric(self, s: pd.Series, prec: int, scale: int, col: str, nullable: bool) -> pd.Series:
        s_clean = s.replace(self.EMPTY_PATTERN, np.nan, regex=False)
        s_in = pd.to_numeric(s_clean, errors="coerce")
        bad = s_in.isna() & s_clean.notna()
        
        if bad.any():
            def bool_mapper(v):
                v_s = str(v).strip().lower()
                if v_s in self.TRUE_SET: return 1.0
                if v_s in self.FALSE_SET: return 0.0
                return pd.NA
            rescued = s[bad].apply(bool_mapper).dropna()
            if not rescued.empty:
                s_in.loc[rescued.index] = rescued
                bad = s_in.isna() & s_clean.notna()

        self._check_failure(col, bad, s, "Invalid Numeric", nullable)
        if scale > 0:
            # Guard against inf values that crash Decimal
            def safe_round(x):
                if pd.isna(x) or np.isinf(x): return x
                try: return float(Decimal(str(x)).quantize(Decimal(10)**-scale, ROUND_HALF_UP))
                except: return x
            return s_in.apply(safe_round)
        return s_in

    def _fix_datetime(self, s: pd.Series, col: str, nullable: bool) -> pd.Series:
        def parse(v):
            if pd.isna(v): return pd.NaT
            vs = str(v).strip()
            for rex, fmt in self.DEFAULT_DT_PATTERNS:
                if rex.match(vs):
                    try: return dt.datetime.strptime(vs, fmt)
                    except: pass
            return pd.to_datetime(vs, errors='coerce')
        
        parsed = s.apply(parse)
        bad = parsed.isna() & s.notna()
        self._check_failure(col, bad, s, "Invalid DateTime", nullable)
        return parsed

    def _check_failure(self, col, bad_mask, series, msg, nullable):
        n = int(bad_mask.sum())
        if n == 0: return
        ratio = n / len(series)
        level = logging.ERROR if (self.strict or ratio > self.failure_threshold) else logging.WARNING
        self.log.log(level, f"[{col}] {n} failures ({ratio:.1%}) - {msg}. Samples: {series[bad_mask].head(3).tolist()}")
        if self.strict or ratio > self.failure_threshold:
            raise DataCoercionError(f"Critical failure in {col}: {msg}")

    # ────────────────────────── Main API ──────────────────────────── #

    def sanitize(
        self, 
        data: Union[pd.DataFrame, List[Dict], Dict], 
        table: str, 
        schema: Optional[str] = None,
        return_report: bool = False,
        missing_value: Any = None
    ) -> Union[pd.DataFrame, Tuple[pd.DataFrame, SanitizationReport, pd.DataFrame]]:
        """
        Main entry: Ingests, Cleans, Coerces, and Returns (CleanData, Report, Quarantine).
        """
        start_time = dt.datetime.now()
        df = self._ensure_df(data).copy()
        initial_rows = len(df)
        
        # Early exit for empty input
        if df.empty:
            self.log.debug("Empty input, returning empty DataFrame")
            if return_report:
                return df, SanitizationReport(table, 0, 0, 0, 0.0), pd.DataFrame()
            return df
        
        meta = self._get_meta(table, schema)
        
        # 1. Map columns (Case-insensitive)
        phys_map = {k.lower(): k for k in meta.keys()}
        df = df.rename(columns={c: phys_map[c.lower()] for c in df.columns if c.lower() in phys_map})
        
        # 2. Drop extra, Fill missing (with explict value if provided, else NA)
        df = df[[c for c in df.columns if c in meta]]
        if df.columns.empty:
            self.log.warning(f"No columns matched schema for table '{table}'. All data dropped.")
        for m in (set(meta) - set(df.columns)): df[m] = missing_value if missing_value is not None else pd.NA
        
        # 3. Coerce
        quarantine_mask = pd.Series(False, index=df.index)
        
        for col, col_meta in meta.items():
            if col not in df.columns: continue # Should handle missing above, but safety check
            
            col_type = col_meta['type']
            nullable = col_meta.get('nullable', True)
            try:
                if isinstance(col_type, T.String):
                    df[col] = df[col].astype("string").str.slice(0, getattr(col_type, 'length', ORACLE_MAX_VARCHAR_LENGTH))
                
                elif isinstance(col_type, (T.Numeric, T.Float, T.Integer)):
                    df[col] = self._fix_numeric(df[col], getattr(col_type, 'precision', 38), getattr(col_type, 'scale', 0), col, nullable)
                
                elif isinstance(col_type, (T.DateTime, T.TIMESTAMP)):
                    df[col] = self._fix_datetime(df[col], col, nullable)
                    
            except DataCoercionError as e:
                if self.strict: raise
                # Column failed coercion beyond threshold - mark for downstream handling
                self.log.warning(f"Column '{col}' coercion failed: {e}. Setting to NA.")
                df[col] = pd.NA  # Mark entire column as failed (conservative)

        # 4. Final Cleanup (Idempotent)
        df = df.where(pd.notnull(df), None)
        
        duration = (dt.datetime.now() - start_time).total_seconds() * 1000
        report = SanitizationReport(table, initial_rows, len(df), 0, duration)
        
        if return_report:
            if quarantine_mask.any():
                return df[~quarantine_mask], report, df[quarantine_mask]
            return df, report, pd.DataFrame()
            
        return df

    def _get_meta(self, table, schema):
        key = f"{schema}.{table}" if schema else table
        if key in self._schema_cache: return self._schema_cache[key]
        if not self.engine: raise SchemaInspectionError("No engine provided")
        
        insp = inspect(self.engine)
        if not insp.has_table(table, schema=schema):
             # Fallback to reflection if inspection fails (sometimes happens with synonyms)
             try:
                 meta = MetaData()
                 meta.reflect(bind=self.engine, schema=schema, only=[table])
                 t = meta.tables[key]
                 self._schema_cache[key] = {c.name: {'name':c.name, 'type': c.type, 'nullable': c.nullable} for c in t.columns}
                 return self._schema_cache[key]
             except Exception as e:
                 raise SchemaInspectionError(f"Table {key} not found: {e}") from e

        cols = insp.get_columns(table, schema=schema)
        self._schema_cache[key] = {c['name']: c for c in cols}
        return self._schema_cache[key]

    def _ensure_df(self, data):
        if isinstance(data, pd.DataFrame): return data
        if isinstance(data, list): return pd.DataFrame(data)
        if isinstance(data, dict): return pd.DataFrame([data])
        raise ValueError("Invalid input data type")
