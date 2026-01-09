"""
Sanitizer: Data casting, validation, and type alignment utilities.
Extracted from DFT class for modularity.
"""
import logging
import re
import numpy as np
import pandas as pd
from typing import Dict, Any, List, Union, Tuple
from functools import lru_cache
from sqlalchemy import String, Boolean, TIMESTAMP, LargeBinary, Integer, BigInteger, Float
from sqlalchemy import Float as Double
from sqlalchemy.types import TypeEngine
from sqlalchemy.dialects.oracle import NCLOB, NUMBER
import pandas.api.types as pd_types
from datetime import datetime

logger = logging.getLogger(__name__)


class Sanitizer:
    """
    Data casting, validation, and type alignment utilities.
    Handles type inference, validation, and DataFrame cleaning for SQL operations.
    """

    # Constants
    DEFAULT_STR_LEN = 4000  # Oracle VARCHAR2 max; use CLOB beyond
    ORACLE_NUMBER_MAX_DIGITS = 38
    ORACLE_DATE_MAX = datetime(9999, 12, 31)

    def __init__(self, db_type: str, default_str_len: int = 4000):
        """
        Initialize Sanitizer with database type.

        :param db_type: Database dialect ('oracle', 'mssql', 'mysql', 'postgres', 'sqlite')
        :param default_str_len: Default length for string columns
        """
        self.db_type = db_type
        self._is_oracle = db_type == 'oracle'
        self.default_str_len = min(default_str_len, self.DEFAULT_STR_LEN)
        self._init_type_maps()
        # Performance: Cache for expensive type inference operations
        self._string_length_cache: Dict[int, Tuple[int, bool]] = {}
        self._precision_scale_cache: Dict[int, Tuple[int, int]] = {}

    def _is_datetime_hint(self, column_name: str) -> bool:
        name = column_name.lower()
        if name.endswith(('_at', '_on', '_dt')):
            return True
        return any(token in name for token in ('date', 'time', 'timestamp'))

    def _init_type_maps(self):
        """Initialize SQLAlchemy and raw type mappings."""
        self._sa_type_map = {
            'object': String(self.default_str_len),
            'string': String(self.default_str_len),
            'bytes': LargeBinary,
            'int8': BigInteger, 'int16': BigInteger, 'int32': Integer, 'int64': BigInteger,
            'uint8': BigInteger, 'uint16': BigInteger, 'uint32': BigInteger, 'uint64': BigInteger,
            'float32': Float, 'float64': Double,
            'bool': Boolean if not self._is_oracle else NUMBER(1),
            'datetime64[ns]': TIMESTAMP,
            'category': String(self.default_str_len),
        }
        self._raw_type_map = {
            'oracle': {
                'str': lambda len_: f'NCLOB' if len_ > 4000 else f'VARCHAR2({len_})',
                'int': 'NUMBER',
                'float': 'FLOAT',
                'bool': 'NUMBER(1)',
                'date': 'TIMESTAMP',
                'bytes': 'BLOB',
                'numeric': lambda p, s: f'NUMBER({p},{s})' if s > 0 else f'NUMBER({p})'
            },
            'mssql': {'str': f'VARCHAR({self.default_str_len})', 'int': 'BIGINT', 'float': 'FLOAT', 'bool': 'BIT', 'date': 'DATETIME2', 'bytes': 'VARBINARY(MAX)', 'numeric': lambda p, s: f'NUMERIC({p},{s})'},
            'mysql': {'str': f'VARCHAR({self.default_str_len})', 'int': 'BIGINT', 'float': 'DOUBLE', 'bool': 'TINYINT(1)', 'date': 'DATETIME', 'bytes': 'BLOB', 'numeric': lambda p, s: f'DECIMAL({p},{s})'},
            'postgres': {'str': f'VARCHAR({self.default_str_len})', 'int': 'BIGINT', 'float': 'DOUBLE PRECISION', 'bool': 'BOOLEAN', 'date': 'TIMESTAMP', 'bytes': 'BYTEA', 'numeric': lambda p, s: f'NUMERIC({p},{s})'},
            'sqlite': {'str': 'TEXT', 'int': 'INTEGER', 'float': 'REAL', 'bool': 'INTEGER', 'date': 'TEXT', 'bytes': 'BLOB', 'numeric': lambda p, s: 'REAL'}
        }
        self.map = self._raw_type_map.get(self.db_type, self._raw_type_map['sqlite'])

    # ---------- Data Cleaning ----------
    def clean_df(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean DataFrame: Replace NaN/None/empty string artifacts to preserve SQL NULLs."""
        df = df.copy()
        # Comprehensive NaN/None/Inf detection and replacement
        null_like = pd.isna(df) | (df == np.inf) | (df == -np.inf) | (df.astype(str).isin(['nan', 'NaN', 'NULL', 'null']))
        df = df.where(~null_like, None)
        # Oracle: Replace empty strings with None
        if self._is_oracle:
            mask = df.astype(str) == ''
            df = df.where(~mask, None)
        # Strip strings
        str_cols = df.select_dtypes(include=['object', 'string']).columns
        for col in str_cols:
            df[col] = df[col].apply(lambda x: x.strip() if isinstance(x, str) else x)
        return df

    def ensure_dataframe(self, data: Union[pd.DataFrame, List[Dict[str, Any]], Dict[str, Any]]) -> pd.DataFrame:
        """Convert input data to cleaned DataFrame."""
        if isinstance(data, pd.DataFrame):
            return self.clean_df(data)
        elif isinstance(data, dict):
            return self.clean_df(pd.DataFrame([data]))
        elif isinstance(data, list):
            return self.clean_df(pd.DataFrame(data))
        raise ValueError("Input must be a pandas DataFrame, list of dicts, or a single dict.")

    def to_dict(self, df: pd.DataFrame) -> List[Dict[str, Any]]:
        """Convert DataFrame to list of dicts with sanitization."""
        df = self.clean_df(df)
        return [{k: '***SANITIZED***' if isinstance(v, (str, bytes)) and len(str(v)) > 50 else v for k, v in row.items()} for row in df.to_dict('records')]

    def to_df(self, data: Union[List[Dict[str, Any]], Dict[str, Any]]) -> pd.DataFrame:
        """Convert dict or list of dicts to cleaned DataFrame."""
        if isinstance(data, dict):
            data = [data]
        return self.clean_df(pd.DataFrame(data))

    # ---------- Validation ----------
    def validate_not_null(self, df: pd.DataFrame, col_info: Dict[str, Any]) -> None:
        """Raise if null-like values in NOT NULL columns."""
        for col, info in col_info.items():
            if col in df.columns and info.get('nullable', True) == False:
                null_vals = ['nan', 'NaN', 'NULL']
                if self._is_oracle:
                    null_vals.append('')
                null_mask = pd.isna(df[col]) | (df[col].astype(str).isin(null_vals))
                if null_mask.any():
                    raise ValueError(f"Null-like values found in NOT NULL column '{col}'.")

    def validate_datetime_range(self, series: pd.Series) -> None:
        """Validate datetimes within Oracle range."""
        if series is None:
            return
        non_null = pd.to_datetime(series.dropna(), errors='coerce').dropna()
        invalid = non_null[non_null > self.ORACLE_DATE_MAX]
        if len(invalid) > 0:
            raise ValueError(f"Datetimes outside Oracle range: {invalid[:5].tolist()}...")

    # ---------- Type Inference ----------
    def infer_string_length(self, series: pd.Series) -> Tuple[int, bool]:
        """Compute true max byte length (UTF-8) across all rows for strings - cached."""
        if series is None:
            return self.default_str_len, False
        
        # Use series id() for cache key (unique per series object)
        cache_key = id(series)
        if cache_key in self._string_length_cache:
            return self._string_length_cache[cache_key]
        
        non_null = series.dropna().astype(str)
        if len(non_null) == 0:
            result = (self.default_str_len, False)
            self._string_length_cache[cache_key] = result
            return result
        
        max_bytes = max(len(x.encode('utf-8')) for x in non_null)
        is_clob = max_bytes > 4000
        if is_clob:
            logger.warning(f"String column requires CLOB (max bytes: {max_bytes} > 4000).")
        
        result = (min(max_bytes, 4000) if not is_clob else 4000, is_clob)
        self._string_length_cache[cache_key] = result
        return result

    def infer_numeric_precision_scale(self, series: pd.Series) -> Tuple[int, int]:
        """Infer NUMBER(p, s): precision (total digits), scale (decimal places) - cached."""
        if series is None:
            return self.ORACLE_NUMBER_MAX_DIGITS, 0
        
        # Use series id() for cache key
        cache_key = id(series)
        if cache_key in self._precision_scale_cache:
            return self._precision_scale_cache[cache_key]
        
        non_null = pd.to_numeric(series.dropna(), errors='coerce').dropna()
        if len(non_null) == 0:
            result = (self.ORACLE_NUMBER_MAX_DIGITS, 0)
            self._precision_scale_cache[cache_key] = result
            return result
        
        # Check range first
        if any(abs(x) > 1e38 for x in non_null):
            raise ValueError("Numeric value exceeds Oracle NUMBER range (>1e38). Consider string conversion.")
        
        precisions = [len(str(int(abs(x)))) for x in non_null if not pd.isna(x)]
        scales = []
        for x in non_null:
            if isinstance(x, (int, np.integer)):
                scales.append(0)
            else:
                scales.append(len(str(x).split('.')[-1]) if '.' in str(x) else 0)
        
        max_p = max(precisions) if precisions else 0
        max_s = max(scales) if scales else 0
        total_digits = max_p + max_s if max_s > 0 else max_p
        
        if total_digits > self.ORACLE_NUMBER_MAX_DIGITS:
            raise ValueError(f"Numeric precision {total_digits} exceeds Oracle limit ({self.ORACLE_NUMBER_MAX_DIGITS}).")
        
        result = (total_digits, max_s)
        self._precision_scale_cache[cache_key] = result
        return result

    # ---------- Type Mapping ----------
    def pd_to_sa_dtype(self, pd_dtype: str, col_data: pd.Series = None, is_clob: bool = False) -> TypeEngine:
        """Map Pandas dtype to SQLAlchemy Type with Oracle enhancements."""
        dtype_key = str(pd_dtype).lower()
        if pd_types.is_integer_dtype(pd_dtype):
            return BigInteger() if not self._is_oracle else NUMBER(precision=self.ORACLE_NUMBER_MAX_DIGITS, scale=0)
        elif pd_types.is_float_dtype(pd_dtype):
            if col_data is not None:
                _, scale = self.infer_numeric_precision_scale(col_data)
                return Double() if not self._is_oracle else NUMBER(precision=self.ORACLE_NUMBER_MAX_DIGITS, scale=scale)
            return Double()
        elif pd_types.is_bool_dtype(pd_dtype):
            return self._sa_type_map['bool']
        elif pd_types.is_datetime64_any_dtype(pd_dtype):
            if col_data is not None:
                self.validate_datetime_range(col_data)
            return TIMESTAMP()
        elif pd_types.is_string_dtype(pd_dtype) or pd_types.is_object_dtype(pd_dtype):
            if col_data is not None and len(col_data) > 0:
                max_len, needs_clob = self.infer_string_length(col_data)
                if self._is_oracle and needs_clob:
                    return NCLOB()
                return String(max_len)
            return String(self.default_str_len)
        elif 'bytes' in dtype_key:
            return LargeBinary()
        else:
            return self._sa_type_map.get(dtype_key, String(self.default_str_len))

    def pd2sql(self, dt: str, col_data: pd.Series = None, extra_params: Dict[str, Any] = None) -> str:
        """Map Pandas dtype to DB-specific SQL string."""
        dt = dt.lower()
        extra_params = extra_params or {}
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
        if re.search('bool', dt):
            return self.map['bool']
        if re.search('datetime|date', dt):
            if self._is_oracle and col_data is not None:
                self.validate_datetime_range(col_data)
            return self.map['date']
        if re.search('bytes|byte', dt):
            return self.map['bytes']
        # String
        if col_data is not None:
            max_len, needs_clob = self.infer_string_length(col_data)
            if self._is_oracle and needs_clob:
                return 'NCLOB'
            return self.map['str'](max_len) if callable(self.map['str']) else self.map['str']
        return self.map['str'](self.default_str_len) if callable(self.map['str']) else self.map['str']

    def dtype_from_table(self, df: pd.DataFrame, info: List[Dict[str, Any]]) -> pd.DataFrame:
        """Coerce DataFrame to match table types, with Oracle validations."""
        tmap = {c['name']: c['type'] for c in info}
        df = self.clean_df(df)
        col_info = {c['name']: c for c in info}
        self.validate_not_null(df, col_info)
        non_nullable_cols = {c['name'] for c in info if not c.get('nullable', True)}

        for col in df.columns:
            if col not in tmap:
                continue
            sa_type = tmap[col]
            type_str = str(sa_type).lower()
            type_cls = sa_type.__class__.__name__.lower()
            mask = pd.isna(df[col])
            non_null_mask = ~mask
            is_datetime_type = 'date' in type_str or any(x in type_cls for x in ('timestamp', 'datetime', 'date'))
            if not is_datetime_type and self._is_datetime_hint(col):
                is_datetime_type = True
            if is_datetime_type:
                dayfirst = False
                if non_null_mask.any():
                    sample_value = df.loc[non_null_mask, col].iloc[0]
                    if isinstance(sample_value, str):
                        token = sample_value.strip()
                        if re.match(r'\d{2}[-/]\d{2}[-/]\d{4}', token):
                            dayfirst = True
                df.loc[non_null_mask, col] = pd.to_datetime(df.loc[non_null_mask, col], errors='coerce', dayfirst=dayfirst)
                if self.db_type == 'sqlite':
                    df[col] = df[col].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S') if pd.notnull(x) else None)
                else:
                    df[col] = df[col].astype(object)
                    df[col] = df[col].apply(lambda x: x.to_pydatetime() if pd.notnull(x) and hasattr(x, 'to_pydatetime') else x)
                if self._is_oracle:
                    self.validate_datetime_range(df[col])
            elif 'int' in type_str or any(x in type_cls for x in ('integer', 'bigint', 'smallint', 'number')):
                df.loc[non_null_mask, col] = pd.to_numeric(df.loc[non_null_mask, col], errors='coerce', downcast='integer')
                if self._is_oracle:
                    if any(abs(x) > 1e38 for x in df.loc[non_null_mask, col].dropna()):
                        raise ValueError(f"Numeric out of Oracle range in column '{col}'.")
            elif 'float' in type_str or any(x in type_cls for x in ('float', 'double', 'real', 'numeric')):
                df.loc[non_null_mask, col] = pd.to_numeric(df.loc[non_null_mask, col], errors='coerce')
            elif 'bool' in type_str or 'boolean' in type_cls or (self._is_oracle and 'number(1)' in type_str):
                if df[col].dtype == 'bool':
                    df[col] = df[col].astype(object)
                df.loc[non_null_mask, col] = df.loc[non_null_mask, col].astype(bool).astype(int)
                if self._is_oracle:
                    df[col] = df[col].map({True: 1, False: 0, 1: 1, 0: 0}).where(df[col].notna(), None)
            else:
                df.loc[non_null_mask, col] = df.loc[non_null_mask, col].astype(str)
            if df[col].dtype == 'bool':
                df[col] = df[col].astype(object)
            df.loc[mask, col] = None
        for col in non_nullable_cols:
            if col in df.columns:
                if pd.isna(df[col]).any():
                    raise ValueError(f"Null-like values found in NOT NULL column '{col}'.")
        return df

    def dtype_to_table(self, df: pd.DataFrame) -> Dict[str, TypeEngine]:
        """Map DF dtypes to SA types with full data inference."""
        df = self.clean_df(df)
        return {c: self.pd_to_sa_dtype(str(df.dtypes[c]), df[c]) for c in df.columns}
