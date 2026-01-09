# dataframe_ddl.py
import re
import json
import math
import datetime as dt
import os
import logging
import pandas as pd
import numpy as np
from typing import Optional, Union, List, Tuple, Dict, Sequence, Any, Mapping

log = logging.getLogger(__name__)


try:
    import sqlglot
except ImportError:
    sqlglot = None


try:
    from .cast_df import cast_df
except ImportError:
    try:
        from cast_df import cast_df
    except ImportError:
        def cast_df(df, **kwargs):
            """Fallback cast_df function when module not available"""
            return df


# Removed duplicated constants (_BOOL_MAP, _PATTERNS, etc.) as they are handled in cast_df

ORACLE_MAX_IDENTIFIER = 30
DEFAULT_VARCHAR_SIZE = 255

DTYPE_MAP = {
    'oracle': {
        'object': 'VARCHAR2(255)', 'string': 'VARCHAR2(255)', 'category': 'VARCHAR2(255)',
        'Int64': 'NUMBER', 'int64': 'NUMBER',
        'Float64': 'BINARY_DOUBLE', 'float64': 'BINARY_DOUBLE', 'float32': 'BINARY_FLOAT',
        'boolean': 'NUMBER(1,0)', 'bool': 'NUMBER(1,0)',
        'datetime64[ns]': 'DATE', 'datetime64[us]': 'DATE',
        'timedelta64[ns]': 'INTERVAL DAY TO SECOND', 'timedelta64[us]': 'INTERVAL DAY TO SECOND',
        'date': 'DATE', 'time': 'DATE', 'datetime': 'DATE', 'timedelta': 'INTERVAL DAY TO SECOND'
    },
    'sqlite': {
        'object': 'TEXT', 'string': 'TEXT', 'category': 'TEXT',
        'Int64': 'INTEGER', 'int64': 'INTEGER',
        'Float64': 'REAL', 'float64': 'REAL', 'float32': 'REAL',
        'boolean': 'INTEGER', 'bool': 'INTEGER',
        'datetime64[ns]': 'DATETIME', 'datetime64[us]': 'DATETIME',
        'timedelta64[ns]': 'TEXT', 'timedelta64[us]': 'TEXT',
        'date': 'DATE', 'time': 'TIME', 'datetime': 'DATETIME', 'timedelta': 'TEXT'
    },
    'mssql': {
        'object': 'VARCHAR(255)', 'string': 'VARCHAR(255)', 'category': 'VARCHAR(255)',
        'Int64': 'BIGINT', 'int64': 'BIGINT',
        'Float64': 'FLOAT', 'float64': 'FLOAT', 'float32': 'REAL',
        'boolean': 'BIT', 'bool': 'BIT',
        'datetime64[ns]': 'DATETIME2', 'datetime64[us]': 'DATETIME2',
        'timedelta64[ns]': 'VARCHAR(255)', 'timedelta64[us]': 'VARCHAR(255)',
        'date': 'DATE', 'time': 'TIME', 'datetime': 'DATETIME2', 'timedelta': 'VARCHAR(255)'
    },
    'mysql': {
        'object': 'VARCHAR(255)', 'string': 'VARCHAR(255)', 'category': 'VARCHAR(255)',
        'Int64': 'BIGINT', 'int64': 'BIGINT',
        'Float64': 'DOUBLE', 'float64': 'DOUBLE', 'float32': 'FLOAT',
        'boolean': 'TINYINT', 'bool': 'TINYINT',
        'datetime64[ns]': 'DATETIME', 'datetime64[us]': 'DATETIME',
        'timedelta64[ns]': 'VARCHAR(255)', 'timedelta64[us]': 'VARCHAR(255)',
        'date': 'DATE', 'time': 'TIME', 'datetime': 'DATETIME', 'timedelta': 'VARCHAR(255)'
    },
    'postgres': {
        'object': 'TEXT', 'string': 'TEXT', 'category': 'TEXT',
        'Int64': 'BIGINT', 'int64': 'BIGINT',
        'Float64': 'DOUBLE PRECISION', 'float64': 'DOUBLE PRECISION', 'float32': 'REAL',
        'boolean': 'BOOLEAN', 'bool': 'BOOLEAN',
        'datetime64[ns]': 'TIMESTAMP', 'datetime64[us]': 'TIMESTAMP',
        'timedelta64[ns]': 'INTERVAL', 'timedelta64[us]': 'INTERVAL',
        'date': 'DATE', 'time': 'TIME', 'datetime': 'TIMESTAMP', 'timedelta': 'INTERVAL'
    }
}

RESERVED_WORDS = {
    'oracle': {'SELECT','INSERT','DELETE','UPDATE','WHERE','FROM','GROUP','ORDER','BY','CREATE','TABLE','INDEX','VIEW','PRIMARY','KEY','FOREIGN','CONSTRAINT','NUMBER','DATE','UNION','ALL','DISTINCT','JOIN','INNER','OUTER','LEFT','RIGHT','ON','USING','HAVING','LIMIT','OFFSET','ALTER','DROP','TRUNCATE','USER'},
    'sqlite': {'SELECT','INSERT','DELETE','UPDATE','WHERE','FROM','TABLE','CREATE','DROP','ALTER','CONSTRAINT','PRIMARY','KEY','FOREIGN','UNIQUE','CHECK','DEFAULT','USER'},
    'mssql': {'SELECT','INSERT','DELETE','UPDATE','WHERE','FROM','TABLE','CREATE','DROP','ALTER','PRIMARY','KEY','FOREIGN','CONSTRAINT','IDENTITY','INT','VARCHAR','DATETIME','BIT','FLOAT','NUMERIC','DECIMAL','BIGINT','SMALLINT','USER'},
    'mysql': {'SELECT','INSERT','DELETE','UPDATE','WHERE','FROM','TABLE','CREATE','DROP','ALTER','PRIMARY','KEY','FOREIGN','CONSTRAINT','INT','VARCHAR','DATETIME','BIGINT','SMALLINT','AUTO_INCREMENT','UNIQUE','INDEX','USER'},
    'postgres': {'SELECT','INSERT','DELETE','UPDATE','WHERE','FROM','TABLE','CREATE','DROP','ALTER','PRIMARY','KEY','FOREIGN','CONSTRAINT','REFERENCES','BIGINT','INTEGER','SMALLINT','VARCHAR','TIMESTAMP','BOOLEAN','NUMERIC','DECIMAL','REAL','USER'}
}

def _is_reserved_identifier(name: str, server: str) -> bool:
    reserved = RESERVED_WORDS.get(server, RESERVED_WORDS['oracle'])
    return name.upper() in reserved


def _warn_reserved_identifier(name: str, server: str) -> None:
    msg = "Reserved identifier '{0}' detected for {1}; quoting automatically".format(name, server)
    log.warning(msg)
    print(msg)


def _py_scalar(v: Any) -> Any:
    """Convert numpy / Pandas scalars & NA to native Python / None."""
    if v is None:
        return None
    if isinstance(v, (pd._libs.missing.NAType, pd.NaT.__class__)):
        return None
    if isinstance(v, (float, np.floating)) and math.isnan(v):
        return None
    if isinstance(v, (np.generic,)):
        return v.item()
    return v

def query_sanitization(server:str,sql:str,params=None):
    if sqlglot is None:
        raise ImportError('sqlglot is required for query_sanitization')
    return sqlglot.transpile(sql,read='tsql',write=server)[0],params

def param_formatting(server:str,sql:str,params=None):
    if params is None: return sql,params
    if isinstance(params,(list,tuple)):
        pmap={f'p{i}':_py_scalar(v) for i,v in enumerate(params,1)}
        def repl(m,_it=iter(range(1,len(params)+1))): return f":p{next(_it)}"
        new=re.sub(r"\?|%s|:\d+\b",repl,sql)
        return new,pmap
    new=re.sub(r"@(\w+)|%\((\w+)\)s",lambda m:f":{m.group(1) or m.group(2)}",sql)
    return new,{k:_py_scalar(v) for k,v in params.items()}

from pathlib import Path

def save_json_to_folder(data: Any, folder_name: str, file_name: str):
    """
    Saves data to a JSON file inside a designated 'out' directory, preventing path traversal.

    Args:
        data: The data to be saved in the JSON file.
        folder_name: The sub-folder inside the 'out' directory.
        file_name: The name of the file to be saved.

    Raises:
        ValueError: If the resulting file path attempts to traverse outside the 'out' directory.
    """
    # Define a secure base directory (the 'out' folder in the script's directory)
    base_dir = Path(__file__).parent.resolve() / 'out'

    # Construct the full target path and resolve it to a canonical, absolute path.
    # This process collapses any '..' or '.' components.
    target_path = (base_dir / folder_name / file_name).resolve()

    # Verify that the resolved target path is within the secure base directory.
    # If target_path is not inside base_dir, relative_to() will raise a ValueError.
    try:
        target_path.relative_to(base_dir)
    except ValueError:
        raise ValueError("Attempted path traversal detected. File writing is restricted to the 'out' directory.")

    # Ensure the parent directory exists before writing the file.
    target_path.parent.mkdir(parents=True, exist_ok=True)

    with open(target_path, 'w') as json_file:
        json.dump(data, json_file, indent=4)

def to_dataframe(data: pd.DataFrame | dict | list[dict]):
    if isinstance(data, dict):
        return pd.DataFrame([data])
    if isinstance(data, list):
        return pd.DataFrame(data)
    return data

def handle_nulls(df: pd.DataFrame) -> pd.DataFrame:
    df = df.replace('', None)
    return df.where(pd.notna(df), None)

def py_to_dtype(val):
    if isinstance(val, pd.Series): return str(val.dtype)
    if isinstance(val, np.dtype): return str(val)
    if isinstance(val, str): return val
    t = val if isinstance(val, type) else type(val)
    if t in (int, np.int64): return 'int64'
    if t in (float, np.float64): return 'float64'
    if t is bool: return 'bool'
    if t is str: return 'object'
    if t in (dt.datetime, dt.date): return 'datetime64[ns]'
    if t is dt.timedelta: return 'timedelta[ns]'
    return 'object'

def _truncate_identifier(name, max_len=ORACLE_MAX_IDENTIFIER):
    return name[:max_len] if len(name) > max_len else name

def escape_identifier(name, server='oracle'):
    dialect = 'postgres' if server == 'postgresql' else server
    reserved_hit = _is_reserved_identifier(name, dialect)
    if reserved_hit:
        _warn_reserved_identifier(name, dialect)
    if dialect in ('oracle', 'postgres', 'sqlite'):
        valid = re.fullmatch(r'[A-Za-z_][A-Za-z0-9_$#]*', name)
        if valid and not reserved_hit:
            return name.upper() if dialect == 'oracle' else name
        return '"{0}"'.format(name.replace('"', '""'))
    if dialect == 'mysql':
        valid = re.fullmatch(r'[A-Za-z_][A-Za-z0-9_$]*', name)
        if valid and not reserved_hit:
            return name
        return '`{0}`'.format(name.replace('`', '``'))
    if dialect == 'mssql':
        return '[{0}]'.format(name.replace(']', ']]'))
    return name

def _normalize_dtype(dtype):
    if dtype in ('int64','int32','int16','int8'): return 'Int64'
    if dtype in ('float64','float32'): return 'Float64'
    if dtype == 'bool': return 'boolean'
    return dtype

def get_sql_type(col_dtype, server, varchar_sizes=None):
    dtype_map = DTYPE_MAP.get(server, DTYPE_MAP['oracle'])
    norm_dtype = _normalize_dtype(col_dtype)
    sql_type = dtype_map.get(norm_dtype)
    if sql_type is None:
        if any(x in col_dtype for x in ('datetime','date','time')):
            sql_type = dtype_map.get('datetime', 'VARCHAR(255)')
        elif 'timedelta' in col_dtype:
            sql_type = dtype_map.get('timedelta', 'VARCHAR(255)')
        else:
            size = (varchar_sizes or {}).get('', DEFAULT_VARCHAR_SIZE) if varchar_sizes else DEFAULT_VARCHAR_SIZE
            sql_type = 'TEXT' if server in ('postgres','sqlite') else 'VARCHAR({0})'.format(size)
    return sql_type

def build_pk_constraint(table, pk, server):
    pk_list = ", ".join(escape_identifier(x, server) for x in ([pk] if isinstance(pk, str) else pk))
    if server == 'sqlite': return "PRIMARY KEY ({0})".format(pk_list)
    name = escape_identifier(_truncate_identifier("{0}_PK".format(table)), server)
    return "CONSTRAINT {0} PRIMARY KEY ({1})".format(name, pk_list)

def build_fk_constraint(table, col, ref_tab, ref_col, idx, server):
    col_esc = escape_identifier(col, server)
    ref_tab_esc = escape_identifier(ref_tab, server)
    ref_col_esc = escape_identifier(ref_col, server)
    if server == 'sqlite': return "FOREIGN KEY ({0}) REFERENCES {1}({2})".format(col_esc, ref_tab_esc, ref_col_esc)
    name = escape_identifier(_truncate_identifier("{0}_fk{1}".format(table, idx)), server)
    return "CONSTRAINT {0} FOREIGN KEY ({1}) REFERENCES {2}({3})".format(name, col_esc, ref_tab_esc, ref_col_esc)

def build_unique_constraint(table, cols, idx, server):
    col_list = ", ".join(escape_identifier(x, server) for x in ([cols] if isinstance(cols, str) else cols))
    if server == 'sqlite': return "UNIQUE ({0})".format(col_list)
    name = escape_identifier(_truncate_identifier("{0}_uq{1}".format(table, idx)), server)
    return "CONSTRAINT {0} UNIQUE ({1})".format(name, col_list)

def _build_autoincrement_clause(col, server, initial_value):
    col_esc = escape_identifier(col, server)
    if server == 'sqlite': return "{0} INTEGER PRIMARY KEY AUTOINCREMENT".format(col_esc)
    if server == 'mysql': return "{0} INT AUTO_INCREMENT".format(col_esc)
    if server == 'mssql': return "{0} INT IDENTITY({1},1)".format(col_esc, initial_value)
    if server == 'postgres': return "{0} SERIAL".format(col_esc)
    if server == 'oracle': return "{0} NUMBER".format(col_esc)
    return ""

def get_table_name(table, schema, server):
    tbl = escape_identifier(table, server)
    if not schema: return tbl
    sch = escape_identifier(schema, server)
    return "{0}.{1}".format(sch, tbl)


def build_create_table_statement(df, table, schema, pk, fk, unique, autoincrement, server, varchar_sizes=None):
    cols, extra_sql = [], ""
    auto_col = autoincrement[0] if autoincrement else None
    pk_cols = [pk] if isinstance(pk, str) else (pk or [])
    escaped = {c: escape_identifier(c, server) for c in df.columns}

    for col in df.columns:
        col_dtype = str(df[col].dtype)
        sql_type = get_sql_type(col_dtype, server, varchar_sizes)
        col_esc = escaped[col]
        if col == auto_col and autoincrement:
            if server == 'oracle': pass
            elif server == 'sqlite':
                cols.append(_build_autoincrement_clause(col, server, autoincrement[1]))
                continue
            else:
                inline = _build_autoincrement_clause(col, server, autoincrement[1])
                if inline: cols.append(inline); continue
        nullable = 'NOT NULL' if not df[col].isna().any() else 'NULL'
        cols.append("{0} {1} {2}".format(col_esc, sql_type, nullable))

    if pk and not (server == 'sqlite' and auto_col in pk_cols):
        cols.append(build_pk_constraint(table, pk, server))
    if fk:
        for i, (c, rt, rc) in enumerate(fk, 1):
            cols.append(build_fk_constraint(table, c, rt, rc, i, server))
    if unique:
        for i, ug in enumerate(unique, 1):
            cols.append(build_unique_constraint(table, ug, i, server))

    tbl_name = get_table_name(table, schema, server)
    ddl = "CREATE TABLE {0} (\n    {1}\n);".format(tbl_name, ",\n    ".join(cols))

    if autoincrement and server == 'oracle':
        seq = escape_identifier(_truncate_identifier("{0}_SEQ".format(table)), server)
        trg = escape_identifier(_truncate_identifier("{0}_TRG".format(table)), server)
        col_esc = escaped[auto_col]
        seq_sql = "CREATE SEQUENCE {0} START WITH {1} INCREMENT BY 1;".format(seq, autoincrement[1])
        trg_sql = "CREATE OR REPLACE TRIGGER {0} BEFORE INSERT ON {1} FOR EACH ROW BEGIN IF :NEW.{2} IS NULL THEN :NEW.{2} := {3}.NEXTVAL; END IF; END;".format(trg, tbl_name, col_esc, seq)
        extra_sql = "\n" + seq_sql + "\n" + trg_sql

    return ddl, extra_sql

def build_schema_json(df, table, schema, pk, fk, unique, autoincrement, server):
    columns = []
    for col in df.columns:
        col_dtype = str(df[col].dtype)
        sql_type = get_sql_type(col_dtype, server)
        nullable = df[col].isna().any()
        sample = None
        non_null = df[col].dropna()
        if not non_null.empty:
            try: sample = str(non_null.iloc[0])
            except IndexError: sample = None
        columns.append({'name': col, 'pandas_dtype': col_dtype, 'sql_dtype': sql_type, 'nullable': nullable, 'sample_value': sample})
    pk_cols = [pk] if isinstance(pk, str) else (pk or [])
    fk_list = [{'column': c, 'references_table': rt, 'references_column': rc} for c, rt, rc in (fk or [])]
    unique_list = [[u] if isinstance(u, str) else u for u in (unique or [])]
    return {
        'server': server, 'schema': schema, 'table': table, 'columns': columns,
        'primary_key': pk_cols, 'foreign_keys': fk_list, 'unique_constraints': unique_list,
        'autoincrement': {'column': autoincrement[0], 'initial_value': autoincrement[1]} if autoincrement else None,
        'row_count': len(df), 'column_count': len(df.columns)
    }

def df_ddl(df, table, server='oracle', schema=None, pk=None, fk=None, unique=None, autoincrement=None, default_varchar=DEFAULT_VARCHAR_SIZE, varchar_sizes=None, cast=True, cast_kwargs=None):
    server = server.lower()
    if server not in DTYPE_MAP: raise ValueError("Unsupported server: {0}".format(server))
    if not isinstance(df, pd.DataFrame): raise TypeError("First argument must be a pandas DataFrame")
    if df.empty: raise ValueError("DataFrame is empty")
    if not table or not isinstance(table, str): raise ValueError("Table name must be non-empty string")
    if schema is None and '.' in table:
        sch, tbl = table.split('.', 1)
        sch = sch.strip()
        tbl = tbl.strip()
        if sch and tbl:
            schema = sch
            table = tbl

    if cast:
        cast_kwargs = cast_kwargs or {}
        df = cast_df(df, **cast_kwargs)

    if autoincrement:
        col, val = autoincrement
        if col not in df.columns: raise ValueError("Autoincrement column '{0}' not in DataFrame".format(col))
        if not isinstance(val, int) or val < 1: raise ValueError("Initial value must be positive integer")
    if unique:
        for u in unique:
            cols = [u] if isinstance(u, str) else u
            for c in cols:
                if c not in df.columns: raise ValueError("Unique constraint references non-existent column '{0}'".format(c))
            if len(set(cols)) != len(cols): raise ValueError("Duplicate column in unique constraint: {0}".format(cols))

    ddl, extra = build_create_table_statement(df, table, schema, pk, fk, unique, autoincrement, server, varchar_sizes)
    ddl += extra
    meta = build_schema_json(df, table, schema, pk, fk, unique, autoincrement, server)
    return ddl, meta

if __name__ == "__main__":
    df_test = pd.DataFrame({
        'user_id': [1, 2, 3],
        'user_name': ['Alice', 'Bob', 'Charlie'],
        'email': ['alice@test.com', 'bob@test.com', None],
        'salary': [50000.50, 60000.75, None],
        'is_active': [True, False, True],
        'hire_date': pd.to_datetime(['2020-01-15', '2019-06-20', '2021-03-10']),
    })
    servers = ['oracle', 'sqlite', 'mssql', 'mysql', 'postgres']
    for srv in servers:
        print("\n{0}".format('='*70))
        print("{0}".format('='*70))
        sql, schema = df_ddl(
            df_test, 'employees', server=srv,
            schema='hr' if srv != 'sqlite' else None,
            pk='user_id', unique=['email'],
            autoincrement=('user_id', 100),
            varchar_sizes={'user_name': 50}
        )
        print(sql)
        