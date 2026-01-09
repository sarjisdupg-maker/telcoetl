"""
data_corrector.py  –  Ultimate Unified Data Sanitizer
─────────────────────────────────────────────────────
Combines the cleanliness of the original corrector.py with the 
robust, production-hardened features of go/sanitizer.py and gk/sanitizer.py.

Key Features:
• Robust Schema Inspection: Fallback to MetaData.reflect if inspect fails.
• Schema Caching: Prevents redundant DB metadata calls (from go/gk).
• Configurable Strictness: strict mode OR failure_threshold.
• Smart Type Coercion: Regex-driven datetime, safe numeric rounding, boolean inference.
• Robust Column Mapping: Case-insensitive matching used in go/gk.
• Outlier Handling: Explicitly drop bad numeric rows (from go/gk).
• Row-level Logging: Detailed degradation reports.
"""

from __future__ import annotations

import json
import logging
import re
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Dict, List, Tuple, Optional, Set
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime as dt

import pandas as pd
import numpy as np
from sqlalchemy import inspect, MetaData, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError, DatabaseError, OperationalError
from sqlalchemy.sql import sqltypes as T
from sqlalchemy.types import TypeEngine, VARCHAR, CLOB, Numeric, String, Boolean, TIMESTAMP, Integer, BigInteger, Float, LargeBinary
from sqlalchemy.dialects.oracle import VARCHAR2, NCLOB, NUMBER
from sqlalchemy import Float as Double


# ───────────────────────── exceptions ───────────────────────────── #
class DataCorrectionError(Exception):
    """Raised when sanitisation fails beyond acceptable thresholds."""

class SchemaInspectionError(DataCorrectionError):
    """Raised when schema inspection fails."""

class DataCoercionError(DataCorrectionError):
    """Raised when type coercion fails beyond threshold."""

# ───────────────────────── data classes ───────────────────────────── #
@dataclass
class ColumnReport:
    """Per-column quality metrics."""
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
    """Overall sanitization quality metrics."""
    table: str
    total_rows: int
    final_rows: int
    rows_dropped: int
    total_processing_time_ms: float
    columns: Dict[str, ColumnReport] = field(default_factory=dict)
    
    def summary(self) -> Dict[str, Any]:
        """Return summary stats."""
        return {
            'table': self.table,
            'total_rows': self.total_rows,
            'final_rows': self.final_rows,
            'rows_dropped': self.rows_dropped,
            'drop_rate': self.rows_dropped / self.total_rows if self.total_rows > 0 else 0.0,
            'processing_time_ms': self.total_processing_time_ms,
            'columns_processed': len(self.columns)
        }


# ──────────────────────── util helpers ──────────────────────────── #
TRUE_SET = {"true", "t", "yes", "y", "1", "on"}
FALSE_SET = {"false", "f", "no", "n", "0", "off"}

# Pre-compiled regex patterns
EMPTY_PATTERN = re.compile(r'^\s*$')
DT_PATTERN_ISO_DT = re.compile(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$')
DT_PATTERN_ISO_D = re.compile(r'\d{4}-\d{2}-\d{2}$')
DT_PATTERN_EU_DT = re.compile(r'\d{2}-\d{2}-\d{4} \d{2}:\d{2}:\d{2}$')

def _round_numeric(val, scale: int):
    """Safely round numeric value to scale with half-up strategy."""
    if pd.isna(val):
        return val
    try:
        q = Decimal(10) ** -scale
        return float(Decimal(str(val)).quantize(q, ROUND_HALF_UP))
    except (ValueError, TypeError, TypeError):
        return pd.NA


# ──────────────────────────── class ────────────────────────────── #
class DataCorrector:
    """ETL-ready sanitiser for arbitrary tabular payloads."""

    # Default Datetime Patterns (ISO + Regional)
    DEFAULT_DT_PATTERNS: List[Tuple[re.Pattern, str]] = [
        (re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"), "%Y-%m-%d %H:%M:%S"),
        (re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}$"), "%Y-%m-%d %H:%M"),
        (re.compile(r"\d{4}-\d{2}-\d{2}$"), "%Y-%m-%d"),
        (re.compile(r"\d{2}-\d{2}-\d{4} \d{2}:\d{2}:\d{2}$"), "%d-%m-%Y %H:%M:%S"),
        (re.compile(r"\d{2}-\d{2}-\d{4} \d{2}:\d{2}$"), "%d-%m-%Y %H:%M"),
        (re.compile(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}$"), "%d/%m/%Y %H:%M:%S"),
        (re.compile(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"), "%d/%m/%Y %H:%M"),
        (re.compile(r"\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}$"), "%Y/%m/%d %H:%M:%S"),
    ]

    def __init__(
        self,
        engine: Engine,
        *,
        col_map: Dict[str, Dict[str, str]] | None = None,
        datetime_patterns: List[Tuple[str | re.Pattern, str]] | None = None,
        strict: bool = False,
        failure_threshold: float = 0.0,
        logger: logging.Logger | None = None,
        log_level: int | str = logging.INFO,
        max_bad_samples: int = 5,
        invalid_date_markers: Set[str] | None = None,
    ):
        """
        :param col_map: Dictionary mapping logical table names to column mappings.
                        Example: {'users': {'userAge': 'age'}}
        :param invalid_date_markers: Set of date strings to treat as NULL. Default includes common invalid dates.
        """
        self.engine = engine
        self.strict = strict
        self.failure_threshold = failure_threshold
        self.max_bad = max_bad_samples
        self.col_map = col_map or {}
        
        # Caching
        self._schema_cache: Dict[str, Dict[str, Any]] = {}

        # Patterns
        patterns = datetime_patterns or self.DEFAULT_DT_PATTERNS
        self.dt_patterns: List[Tuple[re.Pattern, str]] = [
            (re.compile(p) if not isinstance(p, re.Pattern) else p, fmt)
            for p, fmt in patterns
        ]
        
        # Invalid date markers (configurable)
        self.invalid_date_markers = invalid_date_markers or {'1/0/1900', '1900-01-00', '0000-00-00', '1900-01-01'}

        # Logging
        self.log = logger or logging.getLogger(self.__class__.__name__)
        if not self.log.handlers:
            h = logging.StreamHandler()
            h.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s"))
            self.log.addHandler(h)
        self.log.setLevel(log_level)

    # ───────────────────────── public API ───────────────────────── #
    
    def handle_outliers(self, df: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
        """
        Explicitly drops rows where specified columns have non-numeric values.
        Adapted from go/gk implementations.
        """
        if df.empty or not columns:
            return df
        
        dfc = df.copy()
        bad_indices = set()
        initial_len = len(dfc)
        
        for col in columns:
            if col not in dfc.columns: continue
            # Try coerce
            coerced = pd.to_numeric(dfc[col], errors='coerce')
            # Failed = Was not null, but is null after coercion
            failed = dfc[col].notna() & coerced.isna()
            if failed.any():
                bad_indices.update(dfc.index[failed])
        
        if bad_indices:
            self.log.warning(f"Dropping {len(bad_indices)}/{initial_len} rows due to outliers in {columns}")
            dfc = dfc.drop(index=list(bad_indices))
            
        return dfc

    # ───────────────── DDL Schema Alteration Methods ───────────────── #
    
    def map_alter_filter_column(
        self,
        df: pd.DataFrame,
        info: List[Dict[str, Any]],
        table: str,
        engine: Engine,
        schema: Optional[str],
        db_type: str,
        sanitizer,
        quote_fn,
        execute_fn,
        get_identity_cols_fn,
        sa_to_ddl_fn,
        add_column: bool = True
    ) -> pd.DataFrame:
        """
        Add missing columns to table or filter DataFrame to existing columns.
        
        :param df: DataFrame to align
        :param info: Column metadata from inspector
        :param table: Table name
        :param engine: SQLAlchemy engine
        :param schema: Schema name
        :param db_type: Database type
        :param sanitizer: Sanitizer instance for type conversion
        :param quote_fn: Function to quote identifiers
        :param execute_fn: Function to execute SQL
        :param get_identity_cols_fn: Function to get identity columns
        :param sa_to_ddl_fn: Function to convert SA type to DDL string
        :param add_column: If True, add missing columns; if False, filter DataFrame
        :return: Aligned DataFrame
        """
        existing = {c['name'] for c in info}
        schema_name = f"{schema}." if schema else ""
        table_quoted = quote_fn(table)
        is_oracle = db_type == 'oracle'
        
        # Get identity columns
        try:
            from funclib.schema_inspector import SchemaInspector
            inspector = SchemaInspector()
            table_exists = table in inspector.get_table_names(engine, schema)
        except:
            table_exists = True  # Assume exists if check fails
        
        identity_cols = get_identity_cols_fn(table) if table_exists else set()
        
        if add_column:
            new_cols = set(df.columns) - existing
            for col in new_cols - identity_cols:  # Skip identities
                col_quoted = quote_fn(col)
                sa_dtype = sanitizer.pd_to_sa_dtype(str(df[col].dtype), df[col])
                dtype_str = sa_to_ddl_fn(sa_dtype, col, df[col])
                alter_sql = f"ALTER TABLE {schema_name}{table_quoted} ADD {col_quoted} {dtype_str}"
                if is_oracle:
                    alter_sql = f"ALTER TABLE {schema_name}{table_quoted} ADD ({col_quoted} {dtype_str})"
                execute_fn(text(alter_sql))
        else:
            df = df[[c for c in df.columns if c in existing and c not in identity_cols]]
        return df
    
    def map_alter_forced(
        self,
        info: List[Dict[str, Any]],
        mapping: Dict[str, TypeEngine],
        table: str,
        schema: Optional[str],
        db_type: str,
        quote_fn,
        execute_fn,
        sa_to_ddl_fn
    ) -> None:
        """
        Force-alter column types based on mapping.
        
        :param info: Column metadata from inspector
        :param mapping: Dict of {column_name: SQLAlchemy_type}
        :param table: Table name
        :param schema: Schema name
        :param db_type: Database type
        :param quote_fn: Function to quote identifiers
        :param execute_fn: Function to execute SQL
        :param sa_to_ddl_fn: Function to convert SA type to DDL string
        """
        schema_name = f"{schema}." if schema else ""
        table_quoted = quote_fn(table)
        is_oracle = db_type == 'oracle'
        
        for col, sa_dtype in mapping.items():
            if col not in {c['name'] for c in info}:
                continue
            col_info = next(c for c in info if c['name'] == col)
            default_val = col_info.get('default')
            if not col_info.get('nullable', True) and (default_val is None or str(default_val) == ''):
                raise ValueError(f"Cannot force-alter non-empty NOT NULL column '{col}' without validation.")
            col_quoted = quote_fn(col)
            dtype_str = sa_to_ddl_fn(sa_dtype, col, None)  # No data for alter
            if is_oracle and 'varchar2' in dtype_str.lower():
                # Check current length; if widening >4000, error
                curr_type = str(col_info['type']).lower()
                curr_len = int(re.search(r'varchar2\((\d+)\)', curr_type).group(1)) if re.search(r'varchar2\((\d+)\)', curr_type) else 4000
                new_len = int(re.search(r'varchar2\((\d+)\)', dtype_str).group(1)) if re.search(r'varchar2\((\d+)\)', dtype_str) else 4000
                if new_len > 4000:
                    raise ValueError(f"Cannot widen VARCHAR2 '{col}' beyond 4000; use CLOB opt-in.")
            alter_sql = f"ALTER TABLE {schema_name}{table_quoted} MODIFY {col_quoted} {dtype_str}"
            if db_type == 'postgres':
                alter_sql = f"ALTER TABLE {schema_name}{table_quoted} ALTER COLUMN {col_quoted} TYPE {dtype_str}"
            elif db_type == 'mssql':
                alter_sql = f"ALTER TABLE {schema_name}{table_quoted} ALTER COLUMN {col_quoted} {dtype_str}"
            elif db_type == 'mysql':
                alter_sql = f"ALTER TABLE {schema_name}{table_quoted} MODIFY COLUMN {col_quoted} {dtype_str}"
            elif db_type == 'sqlite':
                self.log.warning(f"Skipping forced alter for SQLite column {col} (limited support).")
                continue
            execute_fn(text(alter_sql))

    def sanitize(
        self,
        data: pd.DataFrame | Dict[str, Any] | List[Dict[str, Any]],
        table: str,
        *,
        drop_extra_cols: bool = True,
        schema: str | None = None,
        logical_table_name: str | None = None,
        return_report: bool = False
    ) -> pd.DataFrame | Tuple[pd.DataFrame, SanitizationReport]:
        """
        Main entry point.
        1. Fetches Schema (cached)
        2. Maps Columns (Robust Case-Insensitive)
        3. Coerces Types (vectorized by type family)
        4. Returns DataFrame + optional quality report
        """
        start_time = dt.now()
        df = self._to_df(data).copy(deep=False)  # Lazy copy
        initial_rows = len(df)
        report = SanitizationReport(table=table, total_rows=initial_rows, final_rows=0, rows_dropped=0, total_processing_time_ms=0.0)
        
        # 1. Get Schema FIRST (to allow mapping against physical names)
        meta = self._get_table_meta_robust(table, schema)
        
        # 2. Map Columns (includes case-insensitive match against meta keys)
        df = self._map_columns(df, meta, logical_table_name or table)
        original_columns = set(df.columns)
        
        if drop_extra_cols:
            df = df[[c for c in df.columns if c in meta]]

        # 3. Fill Missing
        for missing in (set(meta) - set(df.columns)):
            # Warning if strict about non-nullable?
            if not meta[missing].get('nullable', True):
                 self.log.debug(f"Missing non-nullable column '{missing}'. Filling NA.")
            df[missing] = pd.NA

        # 4. Group columns by type for vectorized processing
        cols_by_type = self._group_columns_by_type(df, meta)
        
        # 5. Fix Data (vectorized by type family)
        for type_family, cols in cols_by_type.items():
            for col in cols:
                if col not in df: continue
                col_m = meta[col]
                col_type = col_m["type"]
                nullable = col_m.get("nullable", True)
                
                col_start = dt.now()
                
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
                    
                    col_time = (dt.now() - col_start).total_seconds() * 1000
                    if return_report:
                        report.columns[col] = ColumnReport(
                            column=col,
                            type_name=str(col_type),
                            original_nulls=int(self._to_df(data)[col].isna().sum()),
                            final_nulls=int(df[col].isna().sum()),
                            coercion_failures=0,
                            coercion_rate=1.0,
                            rows_dropped=0,
                            processing_time_ms=col_time
                        )
                except Exception as e:
                    self.log.error(f"Failed to fix column '{col}': {e}")
                    if self.strict:
                        raise
        
        # 6. Check and Finalize
        df = df[[*meta.keys()]]
        df = df.astype(object)
        df = df.where(pd.notnull(df), None)
        
        rows_before_nullable = len(df)
        for col, m in meta.items():
            if col not in df.columns:
                continue
            if m.get('nullable', True):
                continue
            if col not in original_columns:
                continue
            null_mask = df[col].isna()
            if null_mask.any():
                dropped_count = int(null_mask.sum())
                self.log.warning(f"Dropping {dropped_count} rows with NULL '{col}' in non-nullable column")
                df = df[~null_mask]
        
        df = df.reset_index(drop=True)
        final_rows = len(df)
        rows_dropped = initial_rows - final_rows
        
        # Update report with detailed metrics
        report.final_rows = final_rows
        report.rows_dropped = rows_dropped
        report.total_processing_time_ms = (dt.now() - start_time).total_seconds() * 1000
        
        if return_report:
            # Add per-column quality summary
            df_orig = self._to_df(data)
            for col in df.columns:
                if col not in report.columns:
                    orig_nulls = int(df_orig[col].isna().sum()) if col in df_orig.columns else 0
                    final_nulls = int(df[col].isna().sum())
                    report.columns[col] = ColumnReport(
                        column=col,
                        type_name=str(meta.get(col, {}).get('type', 'unknown')),
                        original_nulls=orig_nulls,
                        final_nulls=final_nulls,
                        coercion_failures=0,
                        coercion_rate=1.0 if final_nulls == 0 else (1.0 - final_nulls / initial_rows if initial_rows > 0 else 0.0),
                        rows_dropped=0
                    )
            return df, report
        return df

    # ─────────────────── internals ──────────────────────────────── #
    @staticmethod
    def _to_df(data):
        if isinstance(data, pd.DataFrame): return data
        if isinstance(data, dict): return pd.DataFrame([data])
        if isinstance(data, list): return pd.DataFrame(data)
        raise ValueError("data must be DataFrame | dict | list[dict]")

    def _get_table_meta_robust(self, table_name: str, schema_name: str | None) -> Dict[str, Dict[str, Any]]:
        """
        Fetches schema with Caching + Robust Fallback.
        Distinguishes between DB errors and data errors.
        """
        cache_key = f"{schema_name}.{table_name}" if schema_name else table_name
        
        if cache_key in self._schema_cache:
            return self._schema_cache[cache_key]

        try:
            insp = inspect(self.engine)
            if not insp.has_table(table_name, schema=schema_name):
                raise ValueError(f"Table '{table_name}' not found.")
            
            cols = insp.get_columns(table_name, schema=schema_name)
            meta = {c['name']: c for c in cols}
            
            self._schema_cache[cache_key] = meta
            return meta

        except (DatabaseError, OperationalError) as e:
            # Connection/permission error
            self.log.error(f"Database error during inspection: {e}")
            raise SchemaInspectionError(f"Database error for '{table_name}': {e}") from e
        
        except ValueError as e:
            # Table not found
            self.log.error(f"Table not found: {e}")
            raise SchemaInspectionError(f"Table '{table_name}' not found: {e}") from e
        
        except SQLAlchemyError as e:
            # Other SQLAlchemy errors - try fallback
            self.log.warning(f"Inspect failed ({e}). Trying Reflection.")
            try:
                metadata = MetaData()
                metadata.reflect(bind=self.engine, only=[table_name], schema=schema_name)
                
                # Handle schema prefix logic
                tbl = None
                if table_name in metadata.tables:
                    tbl = metadata.tables[table_name]
                elif cache_key in metadata.tables:
                    tbl = metadata.tables[cache_key]
                
                if not tbl:
                     raise SchemaInspectionError(f"Reflection failed for '{table_name}'")

                meta = {}
                for c in tbl.columns:
                    meta[c.name] = {
                        'name': c.name,
                        'type': c.type,
                        'nullable': c.nullable,
                        'default': c.default
                    }
                self._schema_cache[cache_key] = meta
                return meta
            except SchemaInspectionError:
                raise
            except Exception as e2:
                raise SchemaInspectionError(f"Critical schema failure for '{table_name}': {e2}") from e2

    def _map_columns(self, df: pd.DataFrame, meta: Dict[str, Any], logical_name: str) -> pd.DataFrame:
        """
        Enhanced mapping from go/gk:
        1. Explicit Mapping (Logical Name -> Physical Name)
        2. Case-Insensitive Match against Physical Schema
        """
        rename_map = {}
        
        # 1. Prepare Maps
        # Physical Map: lower connection -> real name
        phys_map_lower = {k.lower(): k for k in meta.keys()}
        
        # Logical Map: lower input -> real physical (from config)
        # Config provided as { LogicalTable: { LogicalCol: PhysicalCol } }
        custom_map = self.col_map.get(logical_name, {})
        custom_map_lower = {k.lower(): v for k, v in custom_map.items()}

        unmapped = []
        
        for col in df.columns:
            c_low = col.lower()
            
            # Priority 1: Custom Map
            if c_low in custom_map_lower:
                rename_map[col] = custom_map_lower[c_low]
            
            # Priority 2: Physical Match (Case-Insensitive)
            elif c_low in phys_map_lower:
                rename_map[col] = phys_map_lower[c_low]
                
            else:
                unmapped.append(col)
                
        if unmapped:
            self.log.debug(f"Unmapped columns for '{logical_name}': {unmapped}")
            
        return df.rename(columns=rename_map)

    # ───────────────────── Type Fixers ────────────────────────── #
    
    def _check_failure(self, col: str, bad_mask: pd.Series, series: pd.Series, msg: str, nullable: bool):
        """Enhanced failure checking with detailed metrics."""
        n = int(bad_mask.sum())
        if n == 0:
            return

        total = len(series)
        ratio = n / total if total > 0 else 0.0
        sample = series[bad_mask].head(self.max_bad).tolist()
        
        level = logging.ERROR if (self.strict or ratio > self.failure_threshold) else logging.WARNING
        self.log.log(level, f"[{col}] {n}/{total} failures ({ratio:.1%}) – {msg}. Samples: {sample}")

        critical = False
        if self.strict:
            critical = True
        elif not nullable and n > 0 and ratio > self.failure_threshold:
            critical = True
        elif ratio > self.failure_threshold:
            critical = True

        if critical:
            raise DataCoercionError(f"[{col}] CRITICAL: {n}/{total} failures ({ratio:.1%}). {msg}. Samples={sample}")

    def _fix_string(self, s: pd.Series, max_len: int | None, col: str) -> pd.Series:
        """Vectorized string fixing: trim, truncate, handle empty strings, track mutations."""
        s = s.astype("string").replace({"": pd.NA, " ": pd.NA})
        original_nulls = int(s.isna().sum())
        
        if max_len:
            too_long = s.str.len() > max_len
            truncated_count = int(too_long.sum())
            if truncated_count > 0:
                self.log.info(f"[{col}] Truncating {truncated_count} strings > {max_len} chars")
                s = s.str.slice(0, max_len)
        
        final_nulls = int(s.isna().sum())
        if final_nulls > original_nulls:
            self.log.debug(f"[{col}] String coercion introduced {final_nulls - original_nulls} new NULLs")
        
        return s

    def _fix_numeric(self, s: pd.Series, prec: int, scale: int, col: str, nullable: bool) -> pd.Series:
        """Vectorized numeric fixing: coerce, round, validate precision."""
        s_clean = s.replace(EMPTY_PATTERN, np.nan, regex=False)
        s_in = pd.to_numeric(s_clean, errors="coerce")
        bad = s_in.isna() & s_clean.notna()
        
        # Fallback: Check for Booleans (True/False/Yes/No) -> 1/0
        if bad.any():
            def bool_to_float(val):
                v_str = str(val).strip().lower()
                if v_str in TRUE_SET: return 1.0
                if v_str in FALSE_SET: return 0.0
                return pd.NA
            
            # Helper to rescue specific bad values
            rescued = s[bad].apply(bool_to_float)
            valid_rescued = rescued.dropna()
            if not valid_rescued.empty:
                s_in.loc[valid_rescued.index] = valid_rescued
                # Refresh bad mask
                bad = s_in.isna() & s_clean.notna()

        self._check_failure(col, bad, s, "Invalid Numeric (coercion failed)", nullable)
        
        # Validate precision: warn if exceeds limits
        if prec and s_in.notna().any():
            max_val = s_in.abs().max()
            max_allowed = 10 ** (prec - (scale or 0))
            if max_val > max_allowed:
                self.log.warning(f"[{col}] Max value {max_val:.2e} exceeds precision({prec},{scale}) limit {max_allowed:.2e}")
        
        if scale is not None and scale > 0:
             return s_in.apply(_round_numeric, args=(scale,))
        return s_in

    def _fix_integer(self, s: pd.Series, col: str, nullable: bool) -> pd.Series:
        """Vectorized integer fixing: coerce, handle boolean fallback, validate."""
        s_clean = s.replace(EMPTY_PATTERN, np.nan, regex=False)
        s_floats = pd.to_numeric(s_clean, errors="coerce")
        
        failed_mask = s_floats.isna() & s_clean.notna()
        
        if failed_mask.any():
            potential_bools = s_clean[failed_mask]
            
            def bool_to_int(val):
                v_str = str(val).strip().lower()
                if v_str in TRUE_SET: return 1
                if v_str in FALSE_SET: return 0
                return pd.NA
                
            repaired = potential_bools.apply(bool_to_int)
            valid_repaired = repaired.dropna()
            if not valid_repaired.empty:
                s_floats.loc[valid_repaired.index] = valid_repaired
                failed_mask = s_floats.isna() & s_clean.notna()
        
        s_ints = s_floats.round().astype("Int64")
        bad = s_ints.isna() & s_clean.notna()
        
        self._check_failure(col, bad, s, "Invalid Integer (coercion failed)", nullable)
        return s_ints

    def _fix_boolean(self, s: pd.Series, col: str, nullable: bool) -> pd.Series:
        """Vectorized boolean fixing: handle yes/no/true/false/1/0, strict mode."""
        def to_bool(val):
            if pd.isna(val): return pd.NA
            if isinstance(val, bool): return val
            v = str(val).strip().lower()
            if v in TRUE_SET: return True
            if v in FALSE_SET: return False
            return pd.NA
        converted = s.apply(to_bool).astype("boolean")
        bad = converted.isna() & s.notna()
        self._check_failure(col, bad, s, "Invalid Boolean (expected yes/no/1/0/true/false)", nullable)
        return converted

    def _infer_dt_format(self, val: str) -> str | None:
        """Infer datetime format from value using pre-compiled patterns."""
        for rex, fmt in self.dt_patterns:
            if rex.match(val):
                return fmt
        return None

    def _fix_datetime(self, s: pd.Series, col: str, nullable: bool) -> pd.Series:
        """Vectorized datetime fixing: pattern matching, fallback inference, invalid marker replacement."""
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
        # Replace configured invalid date markers
        s_clean = s_clean.replace(dict.fromkeys(self.invalid_date_markers, np.nan))
        
        parsed = s_clean.apply(parse)
        bad = parsed.isna() & s_clean.notna()
        self._check_failure(col, bad, s, "Invalid DateTime", nullable)
        return parsed

    def _fix_json(self, s: pd.Series, col: str, nullable: bool) -> pd.Series:
        """Vectorized JSON fixing: validate structure, serialize if needed."""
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
        self._check_failure(col, bad, s, "Invalid JSON (not parseable dict/list/string)", nullable)
        return converted
    
    def _group_columns_by_type(self, df: pd.DataFrame, meta: Dict[str, Any]) -> Dict[str, List[str]]:
        """Group columns by SQLAlchemy type family for vectorized processing."""
        cols_by_type = defaultdict(list)
        
        for col, col_meta in meta.items():
            if col not in df.columns:
                continue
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