import pandas as pd
import logging
import re
from sqlalchemy import text, quoted_name
from sqlalchemy.exc import IntegrityError
from typing import Any, Dict, List, Optional
import numpy as np
from enum import Enum
logger = logging.getLogger(__name__)

class DatabaseServer(str, Enum):
    MSSQL = "mssql"
    ORACLE = "oracle"
    MYSQL = "mysql"
    POSTGRESQL = "postgresql"
    SQLITE = "sqlite"

class ToSQL:
    """A utility class to insert, update, or upsert data into SQL databases with type conversion.
    Supports MSSQL, Oracle, MySQL, PostgreSQL, and SQLite.
    Handles DataFrame or dictionary inputs, with schema validation and type inference.
    """

    # Database-specific type mappings
    SQL_DTYPE_MAP = {
        DatabaseServer.MSSQL: {
            "int64": "BIGINT",
            "float64": "FLOAT",
            "object": "NVARCHAR(MAX)",
            "datetime64[ns]": "DATETIME2",
            "bool": "BIT",
        },
        DatabaseServer.ORACLE: {
            "int64": "NUMBER(19,0)",
            "float64": "BINARY_DOUBLE",
            "object": "CLOB",
            "datetime64[ns]": "TIMESTAMP",
            "bool": "NUMBER(1)",
        },
        DatabaseServer.MYSQL: {
            "int64": "BIGINT",
            "float64": "DOUBLE",
            "object": "LONGTEXT",
            "datetime64[ns]": "DATETIME",
            "bool": "TINYINT",
        },
        DatabaseServer.POSTGRESQL: {
            "int64": "BIGINT",
            "float64": "DOUBLE PRECISION",
            "object": "TEXT",
            "datetime64[ns]": "TIMESTAMP WITHOUT TIME ZONE",
            "bool": "BOOLEAN",
        },
        DatabaseServer.SQLITE: {
            "int64": "INTEGER",
            "float64": "REAL",
            "object": "TEXT",
            "datetime64[ns]": "TEXT",
            "bool": "INTEGER",
        },
    }

    SQL_TO_PD_MAP = {
        DatabaseServer.MSSQL: {
            "BIGINT": "int64",
            "INT": "int32",
            "SMALLINT": "int16",
            "TINYINT": "uint8",
            "FLOAT": "float64",
            "REAL": "float32",
            "NVARCHAR": "object",
            "VARCHAR": "object",
            "TEXT": "object",
            "DATETIME": "datetime64[ns]",
            "DATETIME2": "datetime64[ns]",
            "SMALLDATETIME": "datetime64[ns]",
            "DATE": "datetime64[ns]",
            "BIT": "bool",
        },
        DatabaseServer.ORACLE: {
            "NUMBER": "int64",  # Default to int64; adjust in _dtype_from_table
            "FLOAT": "float64",
            "VARCHAR2": "object",
            "CHAR": "object",
            "CLOB": "object",
            "TIMESTAMP": "datetime64[ns]",
            "DATE": "datetime64[ns]",
        },
        DatabaseServer.MYSQL: {
            "BIGINT": "int64",
            "INT": "int32",
            "SMALLINT": "int16",
            "TINYINT": "int8",
            "DOUBLE": "float64",
            "FLOAT": "float32",
            "VARCHAR": "object",
            "TEXT": "object",
            "LONGTEXT": "object",
            "DATETIME": "datetime64[ns]",
            "DATE": "datetime64[ns]",
            "TIMESTAMP": "datetime64[ns]",
        },
        DatabaseServer.POSTGRESQL: {
            "BIGINT": "int64",
            "INTEGER": "int32",
            "SMALLINT": "int16",
            "DOUBLE PRECISION": "float64",
            "REAL": "float32",
            "TEXT": "object",
            "VARCHAR": "object",
            "CHARACTER VARYING": "object",
            "TIMESTAMP": "datetime64[ns]",
            "TIMESTAMP WITHOUT TIME ZONE": "datetime64[ns]",
            "DATE": "datetime64[ns]",
            "BOOLEAN": "bool",
        },
        DatabaseServer.SQLITE: {
            "INTEGER": "int64",
            "REAL": "float64",
            "TEXT": "object",
            "BLOB": "object",
        },
    }

    ALTER_SYNTAX = {
        DatabaseServer.MSSQL: "ALTER COLUMN {col} {typ}",
        DatabaseServer.ORACLE: "MODIFY {col} {typ}",
        DatabaseServer.MYSQL: "MODIFY COLUMN {col} {typ}",
        DatabaseServer.POSTGRESQL: "ALTER COLUMN {col} TYPE {typ}",
        DatabaseServer.SQLITE: None,
    }

    ADD_SYNTAX = {
        DatabaseServer.MSSQL: "ADD {col} {typ}",
        DatabaseServer.ORACLE: "ADD {col} {typ}",
        DatabaseServer.MYSQL: "ADD COLUMN {col} {typ}",
        DatabaseServer.POSTGRESQL: "ADD COLUMN {col} {typ}",
        DatabaseServer.SQLITE: "ADD COLUMN {col} {typ}",
    }

    def __init__(self, sqlcon, server: Optional[str] = None):
        """Initialize with a SQLAlchemy connection and optional server type.

        Args:
            sqlcon: SQLAlchemy connection object with engine and inspector.
            server: Database type (oracle/mssql/mysql/postgresql/sqlite). Auto-detected if None.
        """
        self.sqlcon = sqlcon
        # Ensure sqlcon has engine and inspector attributes
        if not hasattr(sqlcon, 'engine'):
            # If sqlcon is a connection, get its engine
            self.sqlcon.engine = sqlcon.engine if hasattr(sqlcon, 'engine') else getattr(sqlcon, '_engine', sqlcon)
        if not hasattr(sqlcon, 'inspector'):
            from sqlalchemy import inspect
            engine = getattr(sqlcon, 'engine', sqlcon)
            self.sqlcon.inspector = inspect(engine)
        # Auto-detect server from sqlcon if not provided
        if server is None and hasattr(sqlcon, "url"):
            driver = sqlcon.url.drivername.lower()
            if "oracle" in driver:
                self.server = DatabaseServer.ORACLE
            elif "mysql" in driver:
                self.server = DatabaseServer.MYSQL
            elif "postgres" in driver:
                self.server = DatabaseServer.POSTGRESQL
            elif "sqlite" in driver:
                self.server = DatabaseServer.SQLITE
            elif "mssql" in driver:
                self.server = DatabaseServer.MSSQL
            else:
                self.server = DatabaseServer.POSTGRESQL
        else:
            server = (server or DatabaseServer.POSTGRESQL).lower()
            if server == "postgre":
                server = DatabaseServer.POSTGRESQL
            self.server = DatabaseServer(server)
        self._table_info_cache = {}

    def infer_type(self, series: pd.Series) -> str:
        sample_size = min(100, len(series))
        if sample_size == 0:
            return "object"
        available_data = series.dropna()
        actual_sample_size = min(sample_size, len(available_data))
        if actual_sample_size == 0:
            return "object"
        sample = available_data.sample(actual_sample_size).astype(str)
        try:
            coerced = pd.to_datetime(sample, errors="coerce")
            if not coerced.isna().all():
                return "datetime64[ns]"
        except:
            pass

        # Integer (allow commas, e.g., "1,000")
        if all(re.match(r"^[-+]?\d{1,3}(,\d{3})*$", x.replace(",", "")) for x in sample):
            return "int64"
        # Float (allow commas and scientific notation)
        if all(re.match(r"^[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?$", x.replace(",", "")) for x in sample):
            return "float64"
        # Boolean
        bool_set = {"true", "false", "1", "0", "yes", "no", "t", "f"}
        if all(x.lower() in bool_set for x in sample):
            return "bool"
        return "object"

    def _dtype_from_table(self, df: pd.DataFrame, table_info: List[Dict[str, Any]]) -> pd.DataFrame:
        """Convert DataFrame column types to match table schema.

        Args:
            df: Input DataFrame.
            table_info: List of column metadata from SQLAlchemy inspector.

        Returns:
            pd.DataFrame: DataFrame with adjusted types.
        """
        col_to_sql_type = {col["name"]: str(col["type"]).upper() for col in table_info}
        for col in df.columns:
            if col in col_to_sql_type:
                sql_type = col_to_sql_type[col].split("(")[0]  # Simplify
                pd_type = self.SQL_TO_PD_MAP[self.server].get(sql_type, "object")
                # Special handling for Oracle NUMBER
                if self.server == DatabaseServer.ORACLE and sql_type.startswith("NUMBER"):
                    try:
                        col_type_obj = col.get("type")
                        if hasattr(col_type_obj, 'precision') and hasattr(col_type_obj, 'scale'):
                            precision, scale = col_type_obj.precision, col_type_obj.scale
                            pd_type = "int64" if scale == 0 else "float64"
                        else:
                            pd_type = "float64"  # Default for NUMBER without precision info
                    except (AttributeError, TypeError):
                        pd_type = "float64"  # Safe fallback
                try:
                    if "int" in pd_type or "float" in pd_type:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                    elif "datetime" in pd_type:
                        df[col] = pd.to_datetime(df[col], errors="coerce")
                    else:
                        df[col] = df[col].astype(pd_type, errors="ignore")
                except Exception as e:
                    logger.warning(f"Failed to convert column {col} to {pd_type}: {e}")
        return df

    def _dtype_to_table(self, df: pd.DataFrame) -> Dict[str, str]:
        """Map DataFrame column types to SQL types for table creation.

        Args:
            df: Input DataFrame.

        Returns:
            Dict[str, str]: Column name to SQL type mapping.
        """
        from sqlalchemy import Integer, Float, String, DateTime, Boolean, Text
        
        dtype_dict = {}
        for col in df.columns:
            pd_dtype = df[col].dtype.name
            # Map to SQLAlchemy types instead of strings
            if 'int' in pd_dtype:
                dtype_dict[col] = Integer
            elif 'float' in pd_dtype:
                dtype_dict[col] = Float
            elif 'datetime' in pd_dtype:
                dtype_dict[col] = DateTime
            elif 'bool' in pd_dtype:
                dtype_dict[col] = Boolean
            else:
                dtype_dict[col] = Text
        return dtype_dict

    def _map_alter_filter_column(self, df: pd.DataFrame, table: str, table_info: List[Dict[str, Any]], add_column: bool = True) -> pd.DataFrame:
        """Add missing columns to table or drop invalid columns from DataFrame.

        Args:
            df: Input DataFrame.
            table: Target table name.
            table_info: List of column metadata.
            add_column: If True, add missing columns; else drop them.

        Returns:
            pd.DataFrame: Adjusted DataFrame.
        """
        table_cols = {col["name"] for col in table_info}
        df_cols = set(df.columns)
        diff = df_cols - table_cols
        if add_column:
            add_cmd = self.ADD_SYNTAX.get(self.server, "ADD COLUMN {col} {typ}")
            for col in diff:
                typ = self.SQL_DTYPE_MAP[self.server].get(df[col].dtype.name, "TEXT")
                alter_sql = f"ALTER TABLE {quoted_name(table, True)} {add_cmd.format(col=quoted_name(col, True), typ=typ)}"
                try:
                    with self.sqlcon.engine.begin() as conn:
                        conn.execute(text(alter_sql))
                except Exception as e:
                    logger.warning(f"Failed to add column {col}: {e}")
        else:
            df = df.drop(columns=list(diff), errors="ignore")
        return df

    def _map_alter_forced(self, df: pd.DataFrame, table: str, table_info: List[Dict[str, Any]]) -> None:
        """Alter table column types to match DataFrame.

        Args:
            df: Input DataFrame.
            table: Target table name.
            table_info: List of column metadata.

        Raises:
            NotImplementedError: If server is SQLite.
            ValueError: If alter not supported.
        """
        if self.server == DatabaseServer.SQLITE:
            raise NotImplementedError("SQLite does not support altering column types directly.")
        alter_cmd = self.ALTER_SYNTAX.get(self.server)
        if not alter_cmd:
            raise ValueError(f"Alter not supported for {self.server}")
        col_to_sql = {col["name"]: str(col["type"]).upper() for col in table_info}
        for col in set(df.columns) & set(col_to_sql):
            df_pd = df[col].dtype.name
            df_sql = self.SQL_DTYPE_MAP[self.server].get(df_pd, "TEXT")
            table_sql = col_to_sql[col].split("(")[0]
            if df_sql != table_sql:
                alter_sql = f"ALTER TABLE {quoted_name(table, True)} {alter_cmd.format(col=quoted_name(col, True), typ=df_sql)}"
                try:
                    with self.sqlcon.engine.begin() as conn:
                        conn.execute(text(alter_sql))
                except Exception as e:
                    logger.warning(f"Failed to alter column {col} to {df_sql}: {e}")

    def validate_against_schema(self, df: pd.DataFrame, table_info: List[Dict[str, Any]]) -> pd.DataFrame:
        """Validate DataFrame against table schema, drop invalid rows.

        Args:
            df: Input DataFrame.
            table_info: List of column metadata.

        Returns:
            pd.DataFrame: Validated DataFrame.
        """
        valid_df = df.copy()
        for col_info in table_info:
            col = col_info["name"]
            if col in valid_df.columns and not col_info.get("nullable", True):
                valid_df = valid_df[valid_df[col].notna()]
        return valid_df

    def correct_data(self, row: pd.Series) -> Optional[pd.Series]:
        """Correct data in a row (e.g., strip strings, coerce types).

        Args:
            row: Input row as a Pandas Series.

        Returns:
            Optional[pd.Series]: Corrected row or None if unchanged.
        """
        corrected = row.copy()
        changes = False
        for col, val in corrected.items():
            if pd.isna(val):
                continue
            if isinstance(val, str):
                stripped = val.strip()
                if stripped != val:
                    corrected[col] = stripped
                    changes = True
                if stripped == "":
                    corrected[col] = None
                    changes = True
            inf_type = self.infer_type(pd.Series([val]))
            has_dtype = hasattr(corrected[col], 'dtype')
            curr_type = str(corrected[col].dtype) if has_dtype else type(corrected[col]).__name__
            if str(inf_type) not in str(curr_type):
                try:
                    if "int" in inf_type or "float" in inf_type:
                        corrected[col] = pd.to_numeric(corrected[col], errors="coerce")
                    elif "datetime" in inf_type:
                        corrected[col] = pd.to_datetime(corrected[col], errors="coerce")
                    changes = True
                except:
                    pass
        return corrected if changes else None

    def to_dict(self, df: pd.DataFrame) -> List[Dict[str, Any]]:
        """Convert DataFrame to list of dictionaries.

        Args:
            df: Input DataFrame.

        Returns:
            List[Dict[str, Any]]: List of row dictionaries.
        """
        return df.to_dict(orient="records")

    def to_df(self, data: Any) -> pd.DataFrame:
        """Convert dictionary or list of dictionaries to DataFrame.

        Args:
            data: Dictionary or list of dictionaries.

        Returns:
            pd.DataFrame: Converted DataFrame.
        """
        if isinstance(data, dict):
            return pd.DataFrame([data])
        return pd.DataFrame(data)

    def process_table(self, df: pd.DataFrame, table: str) -> str:
        """Generate SQL query for table creation based on DataFrame types.

        Args:
            df: Input DataFrame.
            table: Table name.

        Returns:
            str: SQL CREATE TABLE query.
        """
        if df is None or table is None:
            raise ValueError("DataFrame and table name required")
        dtype_dict = self._dtype_to_table(df)
        columns_def = ", ".join([f"{quoted_name(col, True)} {typ}" for col, typ in dtype_dict.items()])
        return f"CREATE TABLE {quoted_name(table, True)} ({columns_def})"

    def append(self, data: Any, table: str, add_column: bool = False, forced: bool = False, fallback: bool = False, skip_bad: bool = False, chunksize: int = 1000) -> None:
        """Append data to a table, creating it if it doesn't exist.

        Args:
            data: DataFrame, dict, or list of dicts.
            table: Target table name.
            add_column: If True, add missing columns.
            forced: If True, alter table column types.
            fallback: If True, use row-by-row insert on failure.
            skip_bad: If True, skip rows that fail to insert.
            chunksize: Number of rows per insert batch.

        Raises:
            ValueError: If table or data invalid.
            IntegrityError: If insert fails without fallback.
        """
        df = self.to_df(data) if isinstance(data, (dict, list)) else data
        df = df.drop_duplicates()
        obj_cols = df.select_dtypes(include=["object"]).columns
        df[obj_cols] = df[obj_cols].astype(str)
        for col in obj_cols:
            inf_type = self.infer_type(df[col])
            if inf_type != "object":
                try:
                    df[col] = df[col].astype(inf_type)
                except ValueError:
                    pass

        inspector = self.sqlcon.inspector
        table_key = f"{inspector.engine.url.database}.{table}"
        if table_key not in self._table_info_cache:
            self._table_info_cache[table_key] = inspector.get_columns(table) if inspector.has_table(table) else []
        table_info = self._table_info_cache[table_key]

        if table_info:
            df = self._map_alter_filter_column(df, table, table_info, add_column)
            df = self._dtype_from_table(df, table_info)
            if forced:
                self._map_alter_forced(df, table, table_info)
            df = self.validate_against_schema(df, table_info)
            with self.sqlcon.engine.begin() as conn:
                try:
                    df.to_sql(table, conn, if_exists="append", index=False, chunksize=chunksize)
                    # No need for explicit COMMIT in begin() context
                except IntegrityError as e:
                    logger.warning(f"Bulk append failed: {e}. Falling back...")
                    if fallback:
                        self._lazy_insert(df, table, skip_bad=skip_bad)
                    else:
                        raise
        else:
            dtype_dict = self._dtype_to_table(df)
            with self.sqlcon.engine.begin() as conn:
                df.to_sql(table, conn, if_exists="append", index=False, dtype=dtype_dict, chunksize=chunksize)
                # No need for explicit COMMIT in begin() context
            self._table_info_cache[table_key] = inspector.get_columns(table)

    def _lazy_insert(self, df: pd.DataFrame, table: str, skip_bad: bool = False) -> None:
        """Insert rows one-by-one, logging failures.

        Args:
            df: Input DataFrame.
            table: Target table name.
            skip_bad: If True, skip rows that fail.
        """
        failures = []
        cols = ", ".join([f"{quoted_name(c, True)}" for c in df.columns])
        vals = ", ".join([f":{c}" for c in df.columns])
        sql = f"INSERT INTO {quoted_name(table, True)} ({cols}) VALUES ({vals})"
        for i, row in df.iterrows():
            p = row.to_dict()
            try:
                with self.sqlcon.engine.begin() as conn:
                    conn.execute(text(sql), p)
            except Exception as e:
                corrected_row = self.correct_data(row)
                if corrected_row is not None:
                    p = corrected_row.to_dict()
                    try:
                        with self.sqlcon.engine.begin() as conn:
                            conn.execute(text(sql), p)
                    except Exception as sub_e:
                        if skip_bad:
                            logger.warning(f"Skipped bad row {i}: {sub_e}")
                        else:
                            failures.append((i, str(sub_e)))
                elif skip_bad:
                    logger.warning(f"Skipped bad row {i}: {e}")
                else:
                    failures.append((i, str(e)))
        if failures:
            logger.error(f"Insert failures for table {table}: {failures}")
            if not skip_bad:
                raise ValueError(f"{len(failures)} rows failed to insert")

    def _lazy_update(self, df: pd.DataFrame, table: str, unique_constrain: List[str], skip_bad: bool = False) -> None:
        """Update rows one-by-one, logging failures.

        Args:
            df: Input DataFrame.
            table: Target table name.
            unique_constrain: List of unique constraint columns.
            skip_bad: If True, skip rows that fail.
        """
        failures = []
        set_clause = ", ".join([f"{quoted_name(c, True)} = :{c}" for c in df.columns if c not in unique_constrain])
        where_clause = " AND ".join([f"{quoted_name(c, True)} = :{c}" for c in unique_constrain])
        sql = f"UPDATE {quoted_name(table, True)} SET {set_clause} WHERE {where_clause}"
        for i, row in df.iterrows():
            p = row.to_dict()
            try:
                with self.sqlcon.engine.begin() as conn:
                    conn.execute(text(sql), p)
            except Exception as e:
                corrected_row = self.correct_data(row)
                if corrected_row is not None:
                    p = corrected_row.to_dict()
                    try:
                        with self.sqlcon.engine.begin() as conn:
                            conn.execute(text(sql), p)
                    except Exception as sub_e:
                        if skip_bad:
                            logger.warning(f"Skipped bad row {i}: {sub_e}")
                        else:
                            failures.append((i, str(sub_e)))
                elif skip_bad:
                    logger.warning(f"Skipped bad row {i}: {e}")
                else:
                    failures.append((i, str(e)))
        if failures:
            logger.error(f"Update failures for table {table}: {failures}")
            if not skip_bad:
                raise ValueError(f"{len(failures)} rows failed to update")

    def update(self, data: Any, table: str, unique_constrain: List[str], bulk: bool = True, fallback: bool = True, skip_bad: bool = False, chunksize: int = 1000) -> None:
        """Update records in the table based on unique constraints.

        Args:
            data: DataFrame, dict, or list of dicts.
            table: Target table name.
            unique_constrain: List of unique constraint columns.
            bulk: If True, use temp table for bulk update.
            fallback: If True, fall back to lazy update on failure.
            skip_bad: If True, skip rows that fail.
            chunksize: Number of rows per insert batch.

        Raises:
            ValueError: If table doesn't exist or constraints are missing.
        """
        df = self.to_df(data) if isinstance(data, (dict, list)) else data
        df = df.drop_duplicates(subset=unique_constrain)
        obj_cols = df.select_dtypes(include=["object"]).columns
        df[obj_cols] = df[obj_cols].astype(str)
        for col in obj_cols:
            inf_type = self.infer_type(df[col])
            if inf_type != "object":
                try:
                    df[col] = df[col].astype(inf_type)
                except ValueError:
                    pass

        inspector = self.sqlcon.inspector
        if not inspector.has_table(table):
            raise ValueError(f"Table {table} does not exist")
        table_info = inspector.get_columns(table)
        df = self._dtype_from_table(df, table_info)
        df = self.validate_against_schema(df, table_info)
        missing_constraints = set(unique_constrain) - set(df.columns)
        if missing_constraints:
            raise ValueError(f"Missing unique constraint columns: {missing_constraints}")

        if not bulk:
            self._lazy_update(df, table, unique_constrain, skip_bad=skip_bad)
            return

        temp_table = f"temp_bulk_update_{table}"
        dtype_dict = self._dtype_to_table(df)
        with self.sqlcon.engine.begin() as conn:
            try:
                df.to_sql(temp_table, conn, if_exists="replace", index=False, dtype=dtype_dict, chunksize=chunksize)
                on = " AND ".join([f"t.{quoted_name(c, True)} = s.{quoted_name(c, True)}" for c in unique_constrain])
                set_ = ", ".join([f"t.{quoted_name(c, True)} = s.{quoted_name(c, True)}" for c in df.columns if c not in unique_constrain])
                if self.server == DatabaseServer.MSSQL:
                    sql = f"""
MERGE INTO {quoted_name(table, True)} AS t
USING {quoted_name(temp_table, True)} AS s
ON {on}
WHEN MATCHED THEN
UPDATE SET {set_};
"""
                elif self.server == DatabaseServer.ORACLE:
                    sql = f"""
MERGE INTO {quoted_name(table, True)} t
USING {quoted_name(temp_table, True)} s
ON ({on})
WHEN MATCHED THEN
UPDATE SET {set_}
"""
                elif self.server == DatabaseServer.MYSQL:
                    sql = f"""
UPDATE {quoted_name(table, True)} t
INNER JOIN {quoted_name(temp_table, True)} s ON {on}
SET {set_}
"""
                elif self.server == DatabaseServer.POSTGRESQL:
                    sql = f"""
UPDATE {quoted_name(table, True)} t
SET {set_}
FROM {quoted_name(temp_table, True)} s
WHERE {on}
"""
                elif self.server == DatabaseServer.SQLITE:
                    if fallback:
                        self._lazy_update(df, table, unique_constrain, skip_bad=skip_bad)
                        conn.execute(text(f"DROP TABLE IF EXISTS {quoted_name(temp_table, True)}"))
                        return
                    raise NotImplementedError("Bulk update for SQLite requires fallback")
                conn.execute(text(sql))
                conn.execute(text(f"DROP TABLE IF EXISTS {quoted_name(temp_table, True)}"))
            except Exception as e:
                conn.execute(text(f"DROP TABLE IF EXISTS {quoted_name(temp_table, True)}"))
                if fallback:
                    self._lazy_update(df, table, unique_constrain, skip_bad=skip_bad)
                else:
                    raise

    def upsert(self, data: Any, table: str, unique_constrain: Any, skip_bad: bool = False, chunksize: int = 1000) -> None:
        """Upsert records based on unique constraints.

        Args:
            data: DataFrame, dict, or list of dicts.
            table: Target table name.
            unique_constrain: Unique constraint column(s).
            skip_bad: If True, skip rows that fail.
            chunksize: Number of rows per insert batch.

        Raises:
            ValueError: If server not supported or constraints invalid.
        """
        unique_constrain = [unique_constrain] if isinstance(unique_constrain, str) else unique_constrain
        df = self.to_df(data) if isinstance(data, (dict, list)) else data
        df = df.drop_duplicates(subset=unique_constrain)
        obj_cols = df.select_dtypes(include=["object"]).columns
        df[obj_cols] = df[obj_cols].astype(str)
        for col in obj_cols:
            inf_type = self.infer_type(df[col])
            if inf_type != "object":
                try:
                    df[col] = df[col].astype(inf_type)
                except ValueError:
                    pass

        inspector = self.sqlcon.inspector
        if not inspector.has_table(table):
            self.append(df, table, chunksize=chunksize)
            return

        table_info = inspector.get_columns(table)
        df = self._dtype_from_table(df, table_info)
        df = self.validate_against_schema(df, table_info)
        missing_constraints = set(unique_constrain) - set(df.columns)
        if missing_constraints:
            raise ValueError(f"Missing unique constraint columns: {missing_constraints}")

        if self.server == DatabaseServer.SQLITE:
            # Check if unique index exists or if columns match PK
            indexes = inspector.get_indexes(table)
            unique_exists = any(
                idx["unique"] and set(unique_constrain).issubset(idx["column_names"]) for idx in indexes
            )
            if not unique_exists:
                pk = inspector.get_pk_constraint(table)
                if pk and set(unique_constrain).issubset(pk.get("constrained_columns", [])):
                    unique_exists = True
                    
            if not unique_exists:
                raise ValueError(f"SQLite upsert requires unique index on {unique_constrain}")

        temp_table = f"temp_upsert_{table}"
        dtype_dict = self._dtype_to_table(df)
        with self.sqlcon.engine.begin() as conn:
            df.to_sql(temp_table, conn, if_exists="replace", index=False, dtype=dtype_dict, chunksize=chunksize)
            try:
                on = " AND ".join([f"t.{quoted_name(c, True)} = s.{quoted_name(c, True)}" for c in unique_constrain])
                set_ = ", ".join([f"t.{quoted_name(c, True)} = s.{quoted_name(c, True)}" for c in df.columns if c not in unique_constrain])
                insert_cols = ", ".join([f"{quoted_name(c, True)}" for c in df.columns])
                insert_vals = ", ".join([f"s.{quoted_name(c, True)}" for c in df.columns])
                if self.server == DatabaseServer.MSSQL:
                    sql = f"""
MERGE INTO {quoted_name(table, True)} AS t
USING {quoted_name(temp_table, True)} AS s
ON {on}
WHEN MATCHED THEN
UPDATE SET {set_}
WHEN NOT MATCHED THEN
INSERT ({insert_cols}) VALUES ({insert_vals});
"""
                elif self.server == DatabaseServer.ORACLE:
                    sql = f"""
MERGE INTO {quoted_name(table, True)} t
USING {quoted_name(temp_table, True)} s
ON ({on})
WHEN MATCHED THEN
UPDATE SET {set_}
WHEN NOT MATCHED THEN
INSERT ({insert_cols}) VALUES ({insert_vals})
"""
                elif self.server == DatabaseServer.MYSQL:
                    sql = f"""
INSERT INTO {quoted_name(table, True)} ({insert_cols})
SELECT {insert_vals} FROM {quoted_name(temp_table, True)} AS s
ON DUPLICATE KEY UPDATE {set_}
"""
                elif self.server == DatabaseServer.POSTGRESQL:
                    sql = f"""
INSERT INTO {quoted_name(table, True)} ({insert_cols})
SELECT {insert_vals} FROM {quoted_name(temp_table, True)} AS s
ON CONFLICT ({', '.join([quoted_name(c, True) for c in unique_constrain])}) DO UPDATE SET {set_}
"""
                elif self.server == DatabaseServer.SQLITE:
                    sql = f"""
INSERT INTO {quoted_name(table, True)} ({insert_cols})
SELECT {insert_vals} FROM {quoted_name(temp_table, True)} AS s
ON CONFLICT ({', '.join([quoted_name(c, True) for c in unique_constrain])}) DO UPDATE SET {set_}
"""
                else:
                    raise ValueError(f"Upsert not implemented for {self.server}")
                conn.execute(text(sql))
                conn.execute(text(f"DROP TABLE IF EXISTS {quoted_name(temp_table, True)}"))
            except Exception as e:
                conn.execute(text(f"DROP TABLE IF EXISTS {quoted_name(temp_table, True)}"))
                logger.warning(f"Upsert failed: {e}. Falling back to lazy...")
                for _, row in df.iterrows():
                    where = " AND ".join([f"{quoted_name(c, True)} = :{c}" for c in unique_constrain])
                    check_sql = f"SELECT 1 FROM {quoted_name(table, True)} WHERE {where}"
                    result = conn.execute(text(check_sql), row.to_dict())
                    if result.fetchone():
                        self._lazy_update(pd.DataFrame([row]), table, unique_constrain, skip_bad=skip_bad)
                    else:
                        self._lazy_insert(pd.DataFrame([row]), table, skip_bad=skip_bad)

if __name__ == "__main__":
    pass
    '''
    from sqlalchemy import create_engine
    logging.basicConfig(level=logging.INFO)
    engine = create_engine("sqlite:///:memory:")
    sqlcon = engine.connect()
    to_sql = ToSQL(sqlcon, "sqlite")
    df = pd.DataFrame({
        "id": [1, 2, 3],
        "name": ["Alice", "Bob", "Charlie"],
        "date": ["2023-01-01", "2023-01-02", "2023-01-03"],
        "score": [95.5, 88.0, 92.3]
    })
    to_sql.append(df, "test_table")
    print(to_sql.process_table(df, "test_table"))'''
    to_sql.upsert(df, "test_table", ["id"])