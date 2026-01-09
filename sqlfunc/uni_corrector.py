from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Mapping

import numpy as np
import pandas as pd
from pandas import DataFrame, Series
from sqlalchemy import inspect
from sqlalchemy.engine import Connection
from sqlalchemy.sql import sqltypes as sat


@dataclass
class ColumnMeta:
    """Reflected column metadata needed for alignment."""
    name: str
    type_: Any
    nullable: bool
    default: Any
    char_length: int | None
    numeric_precision: int | None
    numeric_scale: int | None


class SchemaAligner:
    """Align a DataFrame to a SQL table schema with dialect-aware semantics."""

    # Default canonical boolean vocabulary; can be extended by users if needed
    DEFAULT_TRUE = {"1", "true", "yes", "y", "on"}
    DEFAULT_FALSE = {"0", "false", "no", "n", "off"}

    def __init__(self, db_type: str):
        db = db_type.lower()
        supported = {"oracle", "sqlite", "mssql", "postgres", "mysql"}
        if db not in supported:
            raise ValueError(f"Unsupported db_type '{db_type}', expected one of {sorted(supported)}")
        self.db_type = db
        self.true_values: set[str] = set(self.DEFAULT_TRUE)
        self.false_values: set[str] = set(self.DEFAULT_FALSE)

    # ------------------------------------------------------------------ public

    # ------------------------------------------------------------------ public

    def align(self, conn: Connection, df: DataFrame, table: str, add_column: bool = False, truncate_strings: bool = False) -> DataFrame:
        """Return a new DataFrame aligned to the table schema."""
        insp = inspect(conn)
        # Force refresh of columns to ensure we see any we just added
        cols_info = insp.get_columns(table)
        if not cols_info:
            raise ValueError(f"Table '{table}' has no columns or does not exist")

        meta = self._build_column_meta(cols_info)
        col_map = self._build_column_mapping(df.columns.tolist(), meta)

        # Handle missing columns (Evolution)
        if add_column:
            # Re-map with current state to see what is still missing
            mapped_src = set(col_map.keys())
            extra_cols = [c for c in df.columns if c not in mapped_src]
            
            if extra_cols:
                self._add_missing_columns(conn, table, df, extra_cols)
                # Refresh metadata after schema change
                # Re-inspect to ensure we pierce any cache
                insp = inspect(conn)
                cols_info = insp.get_columns(table)
                meta = self._build_column_meta(cols_info)
                col_map = self._build_column_mapping(df.columns.tolist(), meta)

        # Validate required columns even if df has no rows
        self._enforce_required_columns(df, meta, col_map)

        if df.empty:
            # Still need correctly named / ordered columns
            base = self._reorder_and_rename(df, meta, col_map, add_column=False) # Already handled addition
            return base

        aligned = self._reorder_and_rename(df, meta, col_map, add_column=False) # Already handled addition
        aligned = self._standardize_missing(aligned)
        aligned = self._coerce_types(aligned, meta, truncate_strings)
        return aligned

    # --------------------------------------------------------- reflection/meta

    def _add_missing_columns(self, conn: Connection, table: str, df: DataFrame, cols: List[str]) -> None:
        """Add missing columns to the database table."""
        from sqlalchemy import text
        
        # Simple type inference map
        # In a full impl, could reuse teletl.ddl._sql_type logic
        def infer_sql_type(s: Series, db_type: str) -> str:
            if pd.api.types.is_integer_dtype(s):
                return "INTEGER" if db_type == "sqlite" else "BIGINT"
            if pd.api.types.is_float_dtype(s):
                return "REAL" if db_type == "sqlite" else "FLOAT"
            if pd.api.types.is_bool_dtype(s):
                return "INTEGER" if db_type == "sqlite" else "BOOLEAN"
            if pd.api.types.is_datetime64_any_dtype(s):
                return "TEXT" if db_type == "sqlite" else "TIMESTAMP"
            # Default to string/text
            if db_type == "oracle":
                return "VARCHAR2(4000)"
            if db_type == "mssql":
                return "NVARCHAR(MAX)"
            if db_type == "mysql":
                return "TEXT"
            if db_type == "postgres":
                return "TEXT"
            return "TEXT"

        for col in cols:
            sql_type = infer_sql_type(df[col], self.db_type)
            # Quote identifiers
            q_table = self._quote_ident(table)
            q_col = self._quote_ident(col)
            
            if self.db_type == "oracle":
                sql = f"ALTER TABLE {q_table} ADD ({q_col} {sql_type})"
            elif self.db_type == "sqlite":
                # SQLite has limited ALTER TABLE support, but ADD COLUMN is standard
                sql = f"ALTER TABLE {q_table} ADD COLUMN {q_col} {sql_type}"
            else:
                sql = f"ALTER TABLE {q_table} ADD {q_col} {sql_type}"
                
            try:
                conn.execute(text(sql))
            except Exception as e:
                raise ValueError(f"Failed to add column '{col}' ({sql_type}) to table '{table}': {e}") from e

    def _quote_ident(self, name: str) -> str:
        """Basic quoting"""
        if self.db_type == "mysql":
            return f"`{name}`"
        if self.db_type == "mssql":
            return f"[{name}]"
        return f'"{name}"'

    def _build_column_meta(self, cols_info: List[Dict[str, Any]]) -> Dict[str, ColumnMeta]:
        """Build ColumnMeta dictionary from SQLAlchemy reflection."""
        meta: Dict[str, ColumnMeta] = {}
        for c in cols_info:
            t = c["type"]
            meta[c["name"]] = ColumnMeta(
                name=c["name"],
                type_=t,
                nullable=bool(c.get("nullable", True)),
                default=c.get("default"),
                char_length=getattr(t, "length", None),
                numeric_precision=getattr(t, "precision", None),
                numeric_scale=getattr(t, "scale", None),
            )
        return meta

    def _normalize_df_name(self, name: str) -> str:
        """Normalize DataFrame column name only for matching; case-insensitive."""
        return name.lower()

    def _normalize_table_name(self, name: str) -> str:
        """Normalize reflected column name only for matching; case-insensitive."""
        return name.lower()

    def _build_column_mapping(self, df_cols: List[str], meta: Dict[str, ColumnMeta]) -> Dict[str, str]:
        """Map DataFrame column names -> reflected table column names."""
        # For mapping we do case-insensitive match, but keep reflected names in result
        table_index: Dict[str, str] = {}
        for col_name in meta.keys():
            norm = self._normalize_table_name(col_name)
            # Keep first occurrence; quoted mixed-case columns are already exact keys
            if norm not in table_index:
                table_index[norm] = col_name

        mapping: Dict[str, str] = {}
        for src in df_cols:
            norm = self._normalize_df_name(src)
            if norm in table_index:
                mapping[src] = table_index[norm]
        return mapping

    def _enforce_required_columns(self, df: DataFrame, meta: Dict[str, ColumnMeta], col_map: Dict[str, str]) -> None:
        """Ensure all required non-null, no-default columns are present in df."""
        df_targets = {tgt for tgt in col_map.values()}
        missing: List[str] = []
        for col_name, info in meta.items():
            if not info.nullable and info.default is None:
                if col_name not in df_targets:
                    missing.append(col_name)
        if missing:
            raise ValueError(f"Missing required non-null columns with no default: {missing}")

    def _reorder_and_rename(self, df: DataFrame, meta: Dict[str, ColumnMeta], col_map: Dict[str, str], add_column: bool) -> DataFrame:
        """Drop extras (or error), rename to reflected names, and order by table."""
        df_cols = set(df.columns)
        mapped_src = set(col_map.keys())
        extra = sorted(df_cols - mapped_src)

        # Spec: if add_column=False, drop extras; else error
        # NOTE: If we are here, add_column was already handled in align(), so remaining extras are unwanted
        if extra:
            if not add_column:
                df = df.drop(columns=extra)
            else:
                # Should normally not be reached if _add_missing_columns worked
                raise ValueError(f"DataFrame has extra columns not in table: {extra}")

        # Rename to table column names
        rename_dict = {src: tgt for src, tgt in col_map.items() if src in df.columns}
        renamed = df.rename(columns=rename_dict)

        # Order columns to match table (subset that exists in df)
        table_order = [c for c in meta.keys() if c in renamed.columns]
        return renamed[table_order]

    # --------------------------------------------------------- NA normalization

    def _standardize_missing(self, df: DataFrame) -> DataFrame:
        """Convert all NA-like values to Python None for SQLAlchemy binding."""
        # This handles pd.NA, np.nan, NaT, etc.
        return df.where(df.notna(), None)

    # ------------------------------------------------------------ type helpers

    def _is_string_type(self, t: Any) -> bool:
        return isinstance(t, (sat.String, sat.Unicode, sat.Text, sat.UnicodeText, sat.CHAR, sat.VARCHAR, sat.NVARCHAR))

    def _is_bool_type(self, t: Any, meta: ColumnMeta) -> bool:
        if isinstance(t, sat.Boolean):
            return True
        # Oracle: CHAR(1) or NUMBER(1) used as boolean
        if self.db_type == "oracle":
            t_str = str(t).upper()
            if (isinstance(t, sat.CHAR) or "CHAR" in t_str) and (meta.char_length == 1 or meta.char_length is None):
                return True
            if (isinstance(t, (sat.Numeric, sat.DECIMAL)) or "NUMBER" in t_str or "NUMERIC" in t_str) and meta.numeric_precision == 1:
                return True
        # MSSQL BIT
        if self.db_type == "mssql" and (isinstance(t, sat.BIT) or "BIT" in str(t).upper()):
            return True
        # MySQL TINYINT(1)
        if self.db_type == "mysql" and (isinstance(t, sat.TINYINT) or "TINYINT" in str(t).upper()) and meta.numeric_precision == 1:
            return True
        return False

    def _is_int_type(self, t: Any) -> bool:
        return isinstance(t, (sat.INTEGER, sat.BIGINT, sat.SmallInteger))

    def _is_exact_numeric_type(self, t: Any) -> bool:
        return isinstance(t, (sat.Numeric, sat.DECIMAL))

    def _is_float_type(self, t: Any) -> bool:
        return isinstance(t, (sat.Float, sat.REAL, sat.DOUBLE_PRECISION))

    def _is_date_type(self, t: Any) -> bool:
        return isinstance(t, sat.Date) and not isinstance(t, (sat.DateTime, sat.TIMESTAMP))

    def _is_datetime_type(self, t: Any) -> bool:
        return isinstance(t, (sat.DateTime, sat.TIMESTAMP))

    # -------------------------------------------------------------- main coerce

    def _coerce_types(self, df: DataFrame, meta: Dict[str, ColumnMeta], truncate_strings: bool) -> DataFrame:
        """Coerce each column according to reflected SQL type."""
        out = df.copy()
        for name in out.columns:
            info = meta[name]
            t = info.type_
            s = out[name]

            if self._is_string_type(t):
                out[name] = self._coerce_string_column(s, info, truncate_strings)
            elif self._is_bool_type(t, info):
                out[name] = self._coerce_bool_column(s, info)
            elif self._is_datetime_type(t):
                out[name] = self._coerce_datetime_column(s, info)
            elif self._is_date_type(t):
                out[name] = self._coerce_date_column(s, info)
            elif self._is_int_type(t):
                out[name] = self._coerce_int_column(s, info)
            elif self._is_float_type(t):
                out[name] = self._coerce_float_column(s, info)
            elif self._is_exact_numeric_type(t):
                out[name] = self._coerce_decimal_column(s, info)
            else:
                # Leave unknown types unchanged; DB side will complain if incompatible
                out[name] = s
        return out

    # --------------------------------------------------------- string coercion

    def _coerce_string_column(self, s: Series, info: ColumnMeta, truncate_strings: bool) -> Series:
        """Coerce to str, enforcing max length when defined."""
        if s.empty:
            return s.astype(object)

        s2 = s.astype(object)

        def to_str(v: Any) -> str | None:
            if pd.isna(v):
                return None
            return str(v)

        s2 = s2.map(to_str)

        max_len = info.char_length
        if max_len is not None:
            too_long = s2.dropna().map(lambda x: len(x) > max_len)
            if too_long.any():
                if not truncate_strings:
                    bad = s2[too_long].unique().tolist()
                    raise ValueError(
                        f"String overflow in column '{info.name}', max length={max_len}, offending values={bad}"
                    )
                s2 = s2.map(lambda x: None if x is None else x[:max_len])
        return s2

    # --------------------------------------------------------- boolean coercion

    def _coerce_bool_column(self, s: Series, info: ColumnMeta) -> Series:
        """Normalize booleans and render according to dialect-specific storage."""
        if s.empty:
            return s.astype(object)

        def to_bool(v: Any) -> bool | None:
            if pd.isna(v):
                return None
            if isinstance(v, bool):
                return v
            if isinstance(v, (int, np.integer)):
                if v in (0, 1):
                    return bool(v)
                raise ValueError(f"Ambiguous boolean integer '{v}' in column '{info.name}'")
            if isinstance(v, str):
                k = v.strip().lower()
                if not k:
                    return None
                if k in self.true_values:
                    return True
                if k in self.false_values:
                    return False
                raise ValueError(f"Ambiguous boolean string '{v}' in column '{info.name}'")
            raise ValueError(f"Unsupported boolean value '{v}' for column '{info.name}'")

        bools = s.map(to_bool)

        # Dialect-specific representation
        if self.db_type == "oracle":
            if isinstance(info.type_, sat.CHAR):
                return bools.map(lambda v: None if v is None else ("Y" if v else "N"))
            if isinstance(info.type_, sat.NUMERIC):
                return bools.map(lambda v: None if v is None else (1 if v else 0))

        if self.db_type in {"sqlite", "mssql", "mysql"}:
            return bools.map(lambda v: None if v is None else (1 if v else 0))

        if self.db_type == "postgres":
            return bools.map(lambda v: None if v is None else bool(v))

        return bools

    # ---------------------------------------------------------- datetime/date

    _DATETIME_FORMATS: List[str] = [
        "%Y-%m-%d",
        "%Y/%m/%d",
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%d-%m-%Y",
        "%d-%b-%y %H:%M:%S",
        "%d-%b-%Y %H:%M:%S",
        "%m/%d/%Y",
        "%m/%d/%Y %H:%M:%S",
    ]

    def _parse_datetime_series(self, s: Series, col: str) -> Series:
        """Parse to tz-naive UTC-normalized datetimes using limited allowed formats."""
        if s.empty:
            return s

        # First try pandas' robust parser, but only on strings; existing datetimes preserved
        values = s.where(s.notna(), None)

        def to_dt(v: Any) -> datetime | None:
            if pd.isna(v):
                return None
            if isinstance(v, pd.Timestamp):
                if v.tz is not None:
                    return v.tz_convert("UTC").to_pydatetime().replace(tzinfo=None)
                return v.to_pydatetime().replace(tzinfo=None)
            if isinstance(v, datetime):
                if v.tzinfo is not None:
                    # Normalize to UTC then drop tz
                    return v.astimezone(datetime.utcfromtimestamp(0).tzinfo or None).replace(tzinfo=None)
                return v.replace(tzinfo=None)
            if isinstance(v, (int, float, np.integer, np.floating)):
                # Treat as Unix timestamp in seconds
                try:
                    dt = pd.to_datetime(v, unit="s", utc=True)
                except Exception as exc:
                    raise ValueError(f"Numeric datetime value '{v}' cannot be parsed in column '{col}'") from exc
                return dt.to_pydatetime().replace(tzinfo=None)
            if isinstance(v, str):
                txt = v.strip()
                if not txt:
                    return None
                # Try with explicit formats only
                last_err: Exception | None = None
                for fmt in self._DATETIME_FORMATS:
                    try:
                        dt = datetime.strptime(txt, fmt)
                        return dt
                    except Exception as e:
                        last_err = e
                        continue
                raise ValueError(f"Datetime string '{v}' in column '{col}' does not match allowed formats") from last_err
            raise ValueError(f"Unsupported datetime value '{v}' (type {type(v)}) in column '{col}'")

        return values.map(to_dt)

    def _coerce_datetime_column(self, s: Series, info: ColumnMeta) -> Series:
        """Coerce to datetime; for SQLite TEXT, emit ISO strings, numeric kept numeric."""
        parsed = self._parse_datetime_series(s, info.name)

        if self.db_type == "sqlite":
            # Respect underlying storage: if type is text-like -> ISO string,
            # if numeric-like -> keep unix timestamp numeric, else datetime objects.
            t = info.type_
            if self._is_string_type(t):
                return parsed.map(lambda dt: None if dt is None else dt.strftime("%Y-%m-%d %H:%M:%S"))
            if self._is_int_type(t) or self._is_float_type(t):
                # Store as integer/float unix timestamp (seconds)
                return parsed.map(lambda dt: None if dt is None else int(dt.timestamp()))
        # For other dialects: pass naive datetime objects
        return parsed

    def _coerce_date_column(self, s: Series, info: ColumnMeta) -> Series:
        """Coerce to purely date objects."""
        if s.empty:
            return s
        dt_series = self._parse_datetime_series(s, info.name)

        def to_date(v: datetime | None) -> Any:
            if v is None:
                return None
            return v.date()

        return dt_series.map(to_date)

    # ----------------------------------------------------------- integer/num

    def _coerce_int_column(self, s: Series, info: ColumnMeta) -> Series:
        """Coerce to ints; disallow non-integral floats."""
        if s.empty:
            return s

        def to_int(v: Any) -> Any:
            if pd.isna(v):
                return None
            if isinstance(v, (bool, np.bool_)):
                return int(v)
            if isinstance(v, (int, np.integer)):
                return int(v)
            if isinstance(v, (float, np.floating)):
                if np.isnan(v):
                    return None
                if float(v).is_integer():
                    return int(v)
                return None
            if isinstance(v, str):
                txt = v.strip()
                if not txt:
                    return None
                if txt.lstrip("+-").isdigit():
                    try:
                        return int(txt)
                    except ValueError:
                        return None
                return None
            return None

        return s.map(to_int)

    def _coerce_decimal_column(self, s: Series, info: ColumnMeta) -> Series:
        """Coerce to Decimal and enforce precision/scale when defined."""
        if s.empty:
            return s

        has_bounds = self.db_type in {"oracle", "mssql", "postgres", "mysql"} and info.numeric_precision is not None
        p = info.numeric_precision or 38
        scale = info.numeric_scale or 0
        int_digits_max = p - scale

        def to_dec(v: Any) -> Any:
            if pd.isna(v):
                return None
            if isinstance(v, Decimal):
                d = v
            elif isinstance(v, (int, np.integer)):
                d = Decimal(int(v))
            elif isinstance(v, (float, np.floating)):
                d = Decimal(str(v))
            elif isinstance(v, str):
                txt = v.strip()
                if not txt:
                    return None
                try:
                    d = Decimal(txt)
                except Exception as exc:
                    raise ValueError(f"Invalid numeric string '{v}' in column '{info.name}'") from exc
            else:
                raise ValueError(f"Unsupported numeric value '{v}' for column '{info.name}'")

            if has_bounds:
                sign, digits, exponent = d.as_tuple()
                frac_digits = -exponent if exponent < 0 else 0
                int_digits = len(digits) - frac_digits
                if int_digits > int_digits_max or frac_digits > scale:
                    return None
            return d

        return s.map(to_dec)

    def _coerce_float_column(self, s: Series, info: ColumnMeta) -> Series:
        """Coerce to float64; precision/scale not enforced (DB handles)."""
        if s.empty:
            return s

        def to_float(v: Any) -> Any:
            if pd.isna(v):
                return None
            if isinstance(v, (float, np.floating)):
                return float(v)
            if isinstance(v, (int, np.integer, bool, np.bool_)):
                return float(v)
            if isinstance(v, str):
                txt = v.strip()
                if not txt:
                    return None
                try:
                    return float(txt)
                except ValueError as exc:
                    return None
            return None

        return s.map(to_float)


if __name__ == "__main__":
    import sqlalchemy as sa

    # Example usage with SQLite (demonstrates mapping, truncation, booleans, datetimes)
    engine = sa.create_engine("sqlite:///:memory:")
    meta = sa.MetaData()

    users = sa.Table(
        "users",
        meta,
        sa.Column("Id", sa.Integer, primary_key=True, nullable=False),
        sa.Column("UserName", sa.String(8), nullable=False),
        sa.Column("IsActive", sa.Integer, nullable=False),
        sa.Column("CreatedAt", sa.Text, nullable=True),   # store datetime as ISO text
        sa.Column("Score", sa.Float, nullable=True),
    )
    meta.create_all(engine)

    df = pd.DataFrame(
        {
            "id": [1, 2],
            "username": ["AliceLongName", "Bob"],
            "isactive": ["yes", "no"],
            "created_at": ["2026-01-09 12:34:56", "09-Jan-26 14:30:00"],
            "score": ["3.14", 2],
            "extra_col": ["x", "y"],
        }
    )

    aligner = SchemaAligner("sqlite")

    with engine.connect() as conn:
        aligned = aligner.align(conn, df, "users", add_column=False, truncate_strings=True)
        print("Aligned DF:")
        print(aligned)
        aligned.to_sql("users", conn, if_exists="append", index=False)
        rows = conn.execute(sa.text("SELECT * FROM users")).fetchall()
        print("DB rows:")
        print(rows)