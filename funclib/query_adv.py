
from __future__ import annotations
import re, itertools, datetime as _dt
from typing import Any, Dict, List, Sequence, Tuple, Iterable, Generator

try:                       # lazy pandas import
    import pandas as _pd
except ModuleNotFoundError:
    _pd = None             # noqa: N816

from sqlalchemy import text, inspect
from sqlalchemy.engine import Engine, Connection, Result


# ────────────────────────────── helpers ──────────────────────────────────

_PLACEHOLDER_RE = re.compile(r'(\w+(?:\.\w+)*)\s*(?:([<>=!]+|in|not in|like|between))\s*\?$', re.I)

def _rows(data: Any) -> List[Dict[str, Any]]:
    """dict | list[dict] | DataFrame -> list[dict]"""
    if isinstance(data, dict):
        return [data]
    if _pd and isinstance(data, _pd.DataFrame):
        return data.to_dict("records")
    if isinstance(data, Sequence):
        return list(data)
    raise TypeError("data must be dict, list[dict], or DataFrame")

def _chunks(seq: Sequence, n: int) -> Iterable[Sequence]:
    for i in range(0, len(seq), n):
        yield seq[i : i + n]

def _parse(w: str) -> Tuple[str, str]:
    m = _PLACEHOLDER_RE.match(w.strip())
    if not m:
        raise ValueError(f"Bad placeholder: {w!r}")
    col, op = m.groups(default="=")
    return col, op.lower()

def _fmt_dt(v: Any) -> Any:
    if isinstance(v, _dt.datetime):
        return v.isoformat(sep=" ", timespec="seconds")
    return v

def _get_engine(conn: Engine | Connection | Any) -> Engine:
    if isinstance(conn, Engine):
        return conn
    if isinstance(conn, Connection):
        return conn.engine
    if hasattr(conn, "engine"):
        return conn.engine                     # type: ignore[attr-defined]
    raise TypeError("conn must be Engine | Connection | object with .engine")

def _dialect_name(eng: Engine) -> str:        # sqlite, postgresql, oracle…
    return eng.dialect.name.lower()


# ────────────────────────────── public API ───────────────────────────────

def query_update(
    data: Any,
    table: str,
    where: List[str],
    *,
    expression: str | None = None,
    chunk: int = 1_000,
) -> Generator[Tuple[str, List[Dict[str, Any]]], None, None]:
    """
    Yield `(sql, params_batch)` for bulk updates without executing them.
    `where` must use '?' placeholders (e.g. ``["sitecode = ?", "age >= ?"]``).
    """
    if not where:
        raise ValueError("where required")

    rows = _rows(data)
    if not rows:
        return

    where_meta = [_parse(w) for w in where]
    required = {c for c, _ in where_meta}

    expr = expression or " and ".join(map(str, range(1, len(where) + 1)))
    simple_parts = [f"{c} {op} :{c.replace('.','_')}" for c, op in where_meta]

    for i, part in enumerate(simple_parts, 1):
        expr = expr.replace(str(i), part)

    upd_cols = [c for c in rows[0] if c not in required]
    if not upd_cols:
        raise ValueError("no columns left to update")

    set_clause = ", ".join(f"{c} = :{c}" for c in upd_cols)
    template = f"UPDATE {table} SET {set_clause} WHERE {expr}"

    for batch in _chunks(rows, chunk):
        yield template, [{k: _fmt_dt(v) for k, v in r.items()} for r in batch]


def update_track(
    data: Any,
    table: str,
    where: List[str],
    *,
    conn: Engine | Connection | Any,
    expression: str | None = None,
    chunk: int = 1_000,
) -> Dict[str, int]:
    """
    Copy old rows into `{table}_tracker`, then update table.
    Works with a plain SQLAlchemy Engine / Connection or any wrapper exposing `.engine`.
    """
    eng = _get_engine(conn)
    dialect = _dialect_name(eng)
    rows = _rows(data)
    if not rows:
        return {"tracked": 0, "updated": 0}

    # ---------- build SELECT for rows to track ----------
    cols = {c for w in where for c, _ in [_parse(w)]}
    params: Dict[str, Any] = {}
    conds = []

    for c in cols:
        vals = {r[c] for r in rows}
        if len(vals) == 1:
            params[c] = vals.pop()
            conds.append(f"{c} = :{c}")
        else:
            in_params = [f":{c}_{i}" for i in range(len(vals))]
            params.update({f"{c}_{i}": v for i, v in enumerate(vals)})
            conds.append(f"{c} IN ({', '.join(in_params)})")

    select_sql = f"SELECT * FROM {table} WHERE " + " AND ".join(conds)
    df = _pd.read_sql(select_sql, eng, params=params) if _pd else None
    if df is None or df.empty:
        return {"tracked": 0, "updated": 0}

    tracker = f"{table}_tracker"
    df["track_inserted_at"] = _dt.datetime.now()

    # ---------- ensure tracker table ----------
    insp = inspect(eng)
    if tracker not in insp.get_table_names():
        df.head(0).to_sql(tracker, eng, index=False)         # create empty table

    # ---------- insert old rows ----------
    df.to_sql(tracker, eng, if_exists="append", index=False, chunksize=chunk)

    # ---------- run UPDATEs ----------
    updated = 0
    with eng.begin() as cx:
        for sql, batch in query_update(data, table, where, expression=expression, chunk=chunk):
            cx.execute(text(sql), batch)
            updated += len(batch)

    return {"tracked": int(df.shape[0]), "updated": updated}


def query_select(
    table: str,
    *,
    columns: Sequence[str] | str = "*",
    where: List[str] | None = None,
    expression: str | None = None,
    order_by: Sequence[Tuple[str, str]] | None = None,
    limit: int | None = None,
    offset: int = 0,
) -> Tuple[str, Dict[str, Any]]:
    """
    Minimal but flexible SELECT builder.
    JOIN / GROUP BY logic can be added similarly if needed.
    """
    cols = ", ".join(columns) if isinstance(columns, Sequence) else columns
    sql = [f"SELECT {cols} FROM {table}"]
    params: Dict[str, Any] = {}

    if where:
        meta = [_parse(w) for w in where]
        expr = expression or " and ".join(map(str, range(1, len(where) + 1)))
        parts = []
        for c, op in meta:
            pname = c.replace(".", "_")
            parts.append(f"{c} {op} :{pname}")
            params[pname] = None         # caller supplies value
        for i, part in enumerate(parts, 1):
            expr = expr.replace(str(i), part)
        sql.append("WHERE " + expr)

    if order_by:
        sql.append("ORDER BY " + ", ".join(f"{c} {d.upper()}" for c, d in order_by))
    if limit is not None:
        sql.append(f"LIMIT {limit}")
    if offset:
        sql.append(f"OFFSET {offset}")

    return " ".join(sql), params