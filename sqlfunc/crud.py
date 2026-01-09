from __future__ import annotations

from typing import Iterable, Mapping, Sequence, Union, List, Dict, Any, Tuple, Callable
from contextlib import contextmanager
from itertools import islice

import sqlalchemy as sa
from sqlalchemy.engine import Engine, Connection
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.dialects import oracle, sqlite, mysql, postgresql, mssql

try:
    import pandas as pd
except ImportError:
    pd = None


DataItem = Mapping[str, Any]
DataLike = Union[Sequence[DataItem], DataItem, "pd.DataFrame"]


def _normalize_data(data: DataLike) -> List[Dict[str, Any]]:
    """Normalize input data into list[dict], converting Timestamps/NaNs for DB compatibility."""
    import datetime as dt
    import numpy as np
    
    if pd is not None and isinstance(data, pd.DataFrame):
        records = data.to_dict(orient="records")
    elif isinstance(data, Mapping):
        records = [dict(data)]
    elif isinstance(data, Sequence):
        records = [dict(row) for row in data]
    else:
        raise TypeError("Unsupported data type; expected dict, list[dict], or DataFrame")
        
    for r in records:
        for k, v in r.items():
            if hasattr(v, 'to_pydatetime'):
                r[k] = v.to_pydatetime()
            elif isinstance(v, (float, np.floating)) and np.isnan(v):
                r[k] = None
            elif v is pd.NaT:
                r[k] = None
            elif isinstance(v, str):
                v_lower = v.lower()
                if v_lower in ('true', 'yes', 'on'):
                    r[k] = True
                elif v_lower in ('false', 'no', 'off'):
                    r[k] = False
    return records


def _chunk_iter(rows: List[Dict[str, Any]], size: int) -> Iterable[List[Dict[str, Any]]]:
    """Yield chunks of rows with given size."""
    it = iter(rows)
    while True:
        chunk = list(islice(it, size))
        if not chunk:
            return
        yield chunk


@contextmanager
def _ensure_connection(eng_or_conn: Union[Engine, Connection]) -> Iterable[Connection]:
    """Yield a Connection; do not manage transaction if caller passed Connection."""
    if isinstance(eng_or_conn, Connection):
        yield eng_or_conn
        return
    engine = eng_or_conn
    with engine.begin() as conn:
        yield conn


def _get_table(conn: Connection, table: Union[str, sa.Table]) -> sa.Table:
    """Resolve table name or return Table as-is, reflecting if needed."""
    if isinstance(table, sa.Table):
        return table
    meta = sa.MetaData()
    return sa.Table(table, meta, autoload_with=conn)


def _ensure_data_columns_in_table(rows: List[Dict[str, Any]], table: sa.Table) -> None:
    """Ensure all keys in rows exist in table columns; raise if not."""
    table_cols = {c.name for c in table.columns}
    invalid = set()
    for r in rows:
        invalid.update(k for k in r.keys() if k not in table_cols)
    if invalid:
        raise ValueError(f"Columns not found in table '{table.name}': {sorted(invalid)}")


def _reflect_unique_sets(inspector: Inspector, table: sa.Table) -> List[Tuple[str, ...]]:
    """Return list of unique/PK column name tuples for table."""
    pk = inspector.get_pk_constraint(table.name)
    pk_cols = tuple(pk.get("constrained_columns") or [])
    unique_sets: List[Tuple[str, ...]] = []
    if pk_cols:
        unique_sets.append(pk_cols)
    for uq in inspector.get_unique_constraints(table.name):
        cols = tuple(uq.get("column_names") or [])
        if cols:
            unique_sets.append(cols)
    return unique_sets


def _validate_constrain_unique(conn: Connection, table: sa.Table, constrain: List[str]) -> Tuple[str, ...]:
    """
    Validate that `constrain` corresponds to a known PK/unique constraint if possible.

    Note: Some DBs or permissions may not expose all metadata; in that case we logically
    trust the caller but still ensure columns exist.
    """
    cols = [c.name for c in table.columns]
    for c in constrain:
        if c not in cols:
            raise ValueError(f"constrain column '{c}' not found in table '{table.name}'")
    if not constrain:
        raise ValueError("constrain must contain at least one column name")
    inspector = sa.inspect(conn)
    try:
        unique_sets = _reflect_unique_sets(inspector, table)
    except Exception:
        return tuple(constrain)
    cset = tuple(sorted(constrain))
    for u in unique_sets:
        if tuple(sorted(u)) == cset:
            return tuple(constrain)
    # Not strictly unique according to catalog; warn via exception, forcing caller to think
    raise ValueError(
        f"constrain={constrain} does not match any primary/unique key on '{table.name}'. "
        "Upsert requires a unique constraint to be safe."
    )


def _execute_with_row_isolation(
    conn: Connection,
    rows: List[Dict[str, Any]],
    bulk_exec: Callable[[List[Dict[str, Any]]], None],
    row_exec: Callable[[Dict[str, Any]], None],
    tolerance: int,
) -> None:
    """
    Execute in two phases: try bulk; if fails, retry row-by-row with attribution.

    - If bulk_exec succeeds, done.
    - If bulk_exec fails, do row_exec for each row; any failing row is collected and
      reported in an aggregated exception with per-row errors.
    """
    if not rows:
        return
    try:
        bulk_exec(rows)
        return
    except Exception as bulk_err:
        bad_rows: List[Tuple[int, Dict[str, Any], Exception]] = []
        failures_in_row = 0
        for idx, r in enumerate(rows):
            try:
                row_exec(r)
            except Exception as row_err:
                bad_rows.append((idx, r, row_err))
                failures_in_row += 1
                if failures_in_row >= tolerance:
                    break
        if bad_rows:
            messages = []
            for idx, r, err in bad_rows:
                messages.append(
                    f"row_index={idx}, row_keys={sorted(r.keys())}, error={type(err).__name__}: {err}"
                )
            raise RuntimeError(
                "Bulk upsert/insert partially failed.\n"
                f"Bulk error: {type(bulk_err).__name__}: {bulk_err}\n"
                "Failing rows (first subset):\n" + "\n".join(messages)
            ) from bulk_err
        raise bulk_err


# ---------- ORACLE ----------

def _oracle_merge_statement(table: sa.Table, key_cols: Tuple[str, ...], sample_row: Dict[str, Any]) -> oracle.dml.OracleMerge:
    """Build Oracle MERGE statement with a named VALUES clause source."""
    src_cols = list(sample_row.keys())
    src_alias = sa.alias(
        sa.select(
            *[sa.bindparam(c, key=None, unique=True) for c in src_cols]
        ).subquery(),
        name="src",
    )
    merge = oracle.dml.OracleMerge(table, src_alias)
    on_expr = sa.and_(*[table.c[c] == src_alias.c[c] for c in key_cols])
    merge = merge.on(on_expr)
    update_cols = {c: src_alias.c[c] for c in src_cols if c not in key_cols}
    if update_cols:
        merge = merge.when_matched_then_update(set_=update_cols)
    insert_cols = {c: src_alias.c[c] for c in src_cols}
    merge = merge.when_not_matched_then_insert(values=insert_cols)
    return merge


def oracle_upsert(engine: Engine, data: DataLike, table: Union[str, sa.Table], constrain: List[str], chunk: int = 10_000, tolerance: int = 5) -> None:
    """Oracle upsert using MERGE with row-level fallback and error attribution."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        key_cols = _validate_constrain_unique(conn, tbl, constrain)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            stmt = _oracle_merge_statement(tbl, key_cols, part[0])
            conn.execute(stmt, part)
        def exec_row(row: Dict[str, Any]) -> None:
            stmt = _oracle_merge_statement(tbl, key_cols, row)
            conn.execute(stmt, [row])
        for part in _chunk_iter(rows, chunk):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


def oracle_insert(engine: Engine, data: DataLike, table: Union[str, sa.Table], chunk_size: int = 10_000, tolerance: int = 5) -> None:
    """Oracle bulk insert with row-level fallback and error attribution."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            conn.execute(tbl.insert(), part)
        def exec_row(row: Dict[str, Any]) -> None:
            conn.execute(tbl.insert(), [row])
        for part in _chunk_iter(rows, chunk_size):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


# ---------- SQLITE ----------

def _sqlite_upsert_stmt(table: sa.Table, key_cols: Tuple[str, ...], sample_row: Dict[str, Any]) -> sa.sql.dml.Insert:
    """Build SQLite INSERT .. ON CONFLICT .. DO UPDATE."""
    ins = sqlite.insert(table)
    update_cols = {c: ins.excluded[c] for c in sample_row.keys() if c not in key_cols}
    return ins.on_conflict_do_update(index_elements=list(key_cols), set_=update_cols)


def sqlite_upsert(engine: Engine, data: DataLike, table: Union[str, sa.Table], constrain: List[str], chunk: int = 10_000, tolerance: int = 5) -> None:
    """SQLite upsert using ON CONFLICT with row-level fallback and error attribution."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        key_cols = _validate_constrain_unique(conn, tbl, constrain)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            stmt = _sqlite_upsert_stmt(tbl, key_cols, part[0])
            conn.execute(stmt, part)
        def exec_row(row: Dict[str, Any]) -> None:
            stmt = _sqlite_upsert_stmt(tbl, key_cols, row)
            conn.execute(stmt, [row])
        for part in _chunk_iter(rows, chunk):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


def sqlite_insert(engine: Engine, data: DataLike, table: Union[str, sa.Table], chunk_size: int = 10_000, tolerance: int = 5) -> None:
    """SQLite bulk insert with row-level fallback and error attribution."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            conn.execute(tbl.insert(), part)
        def exec_row(row: Dict[str, Any]) -> None:
            conn.execute(tbl.insert(), [row])
        for part in _chunk_iter(rows, chunk_size):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


# ---------- MYSQL ----------

def _mysql_upsert_stmt(table: sa.Table, sample_row: Dict[str, Any]) -> sa.sql.dml.Insert:
    """
    Build MySQL INSERT .. ON DUPLICATE KEY UPDATE.

    Note: MySQL chooses the key (PK or any unique index); we don't control which one.
    Caller must ensure data conforms to schema's uniqueness rules.
    """
    ins = mysql.insert(table)
    update_cols = {c: ins.inserted[c] for c in sample_row.keys()}
    return ins.on_duplicate_key_update(**update_cols)


def mysql_upsert(engine: Engine, data: DataLike, table: Union[str, sa.Table], constrain: List[str], chunk: int = 10_000, tolerance: int = 5) -> None:
    """
    MySQL upsert using ON DUPLICATE KEY UPDATE with row-level fallback.

    NOTE: `constrain` is accepted for API symmetry but is not used to define conflict
    target; MySQL uses whatever unique/PK constraint is violated.
    """
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        _ = constrain  # unused, see docstring
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            stmt = _mysql_upsert_stmt(tbl, part[0])
            conn.execute(stmt, part)
        def exec_row(row: Dict[str, Any]) -> None:
            stmt = _mysql_upsert_stmt(tbl, row)
            conn.execute(stmt, [row])
        for part in _chunk_iter(rows, chunk):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


def mysql_insert(engine: Engine, data: DataLike, table: Union[str, sa.Table], chunk_size: int = 10_000, tolerance: int = 5) -> None:
    """MySQL bulk insert with row-level fallback and error attribution."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            conn.execute(tbl.insert(), part)
        def exec_row(row: Dict[str, Any]) -> None:
            conn.execute(tbl.insert(), [row])
        for part in _chunk_iter(rows, chunk_size):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


# ---------- POSTGRESQL ----------

def _postgres_upsert_stmt(table: sa.Table, key_cols: Tuple[str, ...], sample_row: Dict[str, Any]) -> sa.sql.dml.Insert:
    """Build PostgreSQL INSERT .. ON CONFLICT .. DO UPDATE."""
    ins = postgresql.insert(table)
    update_cols = {c: ins.excluded[c] for c in sample_row.keys() if c not in key_cols}
    return ins.on_conflict_do_update(index_elements=list(key_cols), set_=update_cols)


def postgres_upsert(engine: Engine, data: DataLike, table: Union[str, sa.Table], constrain: List[str], chunk: int = 10_000, tolerance: int = 5) -> None:
    """PostgreSQL upsert with row-level fallback and explicit conflict target validation."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        key_cols = _validate_constrain_unique(conn, tbl, constrain)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            stmt = _postgres_upsert_stmt(tbl, key_cols, part[0])
            conn.execute(stmt, part)
        def exec_row(row: Dict[str, Any]) -> None:
            stmt = _postgres_upsert_stmt(tbl, key_cols, row)
            conn.execute(stmt, [row])
        for part in _chunk_iter(rows, chunk):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


def postgres_insert(engine: Engine, data: DataLike, table: Union[str, sa.Table], chunk_size: int = 10_000, tolerance: int = 5) -> None:
    """PostgreSQL bulk insert with row-level fallback and error attribution."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            conn.execute(tbl.insert(), part)
        def exec_row(row: Dict[str, Any]) -> None:
            conn.execute(tbl.insert(), [row])
        for part in _chunk_iter(rows, chunk_size):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


# ---------- MSSQL ----------

def _mssql_merge_statement(table: sa.Table, key_cols: Tuple[str, ...], sample_row: Dict[str, Any]) -> mssql.dml.Merge:
    """Build MSSQL MERGE statement using a VALUES-based source."""
    src_cols = list(sample_row.keys())
    src_values = sa.values(*[sa.column(c) for c in src_cols], name="src")
    merge = mssql.dml.Merge(table, src_values)
    on_expr = sa.and_(*[table.c[c] == src_values.c[c] for c in key_cols])
    merge = merge.on(on_expr)
    update_cols = {c: src_values.c[c] for c in src_cols if c not in key_cols}
    if update_cols:
        merge = merge.when_matched_then_update(set_=update_cols)
    insert_cols = {c: src_values.c[c] for c in src_cols}
    merge = merge.when_not_matched_then_insert(values=insert_cols)
    return merge


def mssql_upsert(engine: Engine, data: DataLike, table: Union[str, sa.Table], constrain: List[str], chunk: int = 10_000, tolerance: int = 5) -> None:
    """MS SQL Server upsert using MERGE with row-level fallback and validated match key."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        key_cols = _validate_constrain_unique(conn, tbl, constrain)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            stmt = _mssql_merge_statement(tbl, key_cols, part[0])
            conn.execute(stmt, part)
        def exec_row(row: Dict[str, Any]) -> None:
            stmt = _mssql_merge_statement(tbl, key_cols, row)
            conn.execute(stmt, [row])
        for part in _chunk_iter(rows, chunk):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


def mssql_insert(engine: Engine, data: DataLike, table: Union[str, sa.Table], chunk_size: int = 10_000, tolerance: int = 5) -> None:
    """MS SQL Server bulk insert with row-level fallback and error attribution."""
    rows = _normalize_data(data)
    if not rows:
        return
    with _ensure_connection(engine) as conn:
        tbl = _get_table(conn, table)
        _ensure_data_columns_in_table(rows, tbl)
        def exec_chunk(part: List[Dict[str, Any]]) -> None:
            conn.execute(tbl.insert(), part)
        def exec_row(row: Dict[str, Any]) -> None:
            conn.execute(tbl.insert(), [row])
        for part in _chunk_iter(rows, chunk_size):
            _execute_with_row_isolation(conn, part, exec_chunk, exec_row, tolerance)


if __name__ == "__main__":
    from sqlalchemy import Column, Integer, String, MetaData, Table, create_engine, text

    eng = create_engine("sqlite:///:memory:")
    meta = MetaData()
    users = Table(
        "users",
        meta,
        Column("id", Integer, primary_key=True),
        Column("username", String(50), unique=True),
        Column("city", String(50)),
    )
    meta.create_all(eng)

    initial = [
        {"id": 1, "username": "alice", "city": "Paris"},
        {"id": 2, "username": "bob", "city": "London"},
    ]
    sqlite_insert(eng, initial, users)

    upserts = [
        {"id": 1, "username": "alice", "city": "Lyon"},     # update
        {"id": 3, "username": "charlie", "city": "Berlin"}, # insert
    ]
    sqlite_upsert(eng, upserts, users, constrain=["id"])

    with eng.connect() as c:
        rows = c.execute(text("select id, username, city from users order by id")).fetchall()
        for r in rows:
            print(dict(r._mapping))