import re
import logging
import pandas as pd
from typing import Any, Dict, List, Optional, Union, Tuple
import itertools

logger = logging.getLogger(__name__)

# ─── Dialects / Type Mapping ─────────────────────────────
_DTYPE_MAP = {
    "default":{"int":"INTEGER","float":"REAL","bool":"BOOLEAN","object":"TEXT","datetime":"DATETIME","timedelta":"BIGINT","category":"TEXT"},
    "sqlite":{"timedelta":"INTEGER"},
    "postgres":{"float":"DOUBLE PRECISION","datetime":"TIMESTAMP"},
    "mysql":{"float":"DOUBLE","datetime":"DATETIME"},
    "mssql":{"object":"NVARCHAR(MAX)","datetime":"DATETIME2"},
    "oracle":{"object":"CLOB","datetime":"DATE","bool":"CHAR(1)"},
}

_VALID_OPS = {"=","!=","<",">","<=",">=","like","in","between","not in","is null","is not null"}

ForeignKeyDef = Dict[str, str]

def _placeholder_base(name: str) -> str:
    base = re.sub(r'[^a-zA-Z0-9_]', '_', name)
    base = base.strip('_').lower()
    return base or "p"

def _pd_family(dtype):
    if isinstance(dtype,pd.CategoricalDtype): return "object"
    if pd.api.types.is_integer_dtype(dtype): return "int"
    if pd.api.types.is_float_dtype(dtype): return "float"
    if pd.api.types.is_bool_dtype(dtype): return "bool"
    if pd.api.types.is_datetime64_any_dtype(dtype): return "datetime"
    if pd.api.types.is_timedelta64_dtype(dtype): return "timedelta"
    return "object"

def dtype_to_sql(dtype,dialect="default"):
    fam = _pd_family(dtype)
    mapping = dict(_DTYPE_MAP["default"])
    mapping.update(_DTYPE_MAP.get(dialect, {}))
    return mapping.get(fam,"TEXT")

_DT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(?: \d{2}:\d{2}:\d{2})?$")

def _wrap_dt(ph_val,op,val,dialect):
    if op in ("=","!=","<",">","<=",">=") and isinstance(val,str) and _DT_RE.match(val):
        if dialect=="oracle": return "TO_DATE(" + ph_val + ",'YYYY-MM-DD HH24:MI:SS')"
        if dialect=="mssql": return "CAST(" + ph_val + " AS DATETIME)"
    return ph_val

def cast_val(v:str):
    t = v.strip().strip("'")
    try: return int(t)
    except ValueError:
        try: return float(t)
        except ValueError: return t

# ─── Identifier Sanitization ─────────────────────────────
def sanitize_identifier(name: str, dialect: str = "default") -> str:
    """
    Sanitize and quote SQL identifiers (table/column names) to prevent injection.
    Raises ValueError if name contains suspicious characters.
    """
    # Allow alphanumeric, underscore, space, parentheses, and asterisk (for COUNT(*))
    if not re.match(r'^[a-zA-Z0-9_ \(\)\*]+$', name):
        raise ValueError(f"Invalid SQL identifier: '{name}'. Only alphanumeric and underscore allowed.")
    
    # Only quote if it looks like a simple identifier (no spaces, parens, etc)
    # If it has spaces/parens, it's likely an expression/alias we should leave alone (after validation above)
    is_simple = re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', name)
    
    # Dialect-specific quoting
    if is_simple:
        if dialect == "mysql":
            return f"`{name.replace('`', '``')}`"
        elif dialect in ("postgres", "sqlite", "oracle"):
            dquote = '"'
            return f'{dquote}{name.replace(dquote, dquote + dquote)}{dquote}'
        elif dialect == "mssql":
            return f"[{name.replace(']', ']]')}]"
            
    return name  # Return as-is if not simple (e.g. expressions)

# ─── WHERE Builder ──────────────────────────────────────
def parse_cond(cond: str, dialect: str):
    # Updated regex to support columns with spaces (e.g. "Order Date")
    m = re.match(r"^(?P<col>[\w\s]+?)\s*(?P<op>in|not in|like|>=|<=|!=|=|>|<|between|is null|is not null)\s*(?P<val>.+)?$", cond.strip(), re.I)
    if not m: raise ValueError("Invalid condition: " + cond)
    raw_col,op,val_str = m.group("col","op","val"); op=op.lower()
    col = sanitize_identifier(raw_col.strip(), dialect)
    ph = _placeholder_base(raw_col)
    if op in ("is null", "is not null"): vals = None
    elif op=="in" or op=="not in": vals=[cast_val(x) for x in (val_str or "").strip("()").split(",") if x.strip()]
    elif op=="between":
        parts=[cast_val(x.strip()) for x in (val_str or "").split("and") if x.strip()]
        if len(parts)!=2: raise ValueError("BETWEEN requires 2 values: " + cond)
        vals=parts
    elif op=="like": vals = ['%' + (val_str or "").strip().strip("'") + '%']
    else:
        if val_str is None: raise ValueError("Value required for operator: " + op)
        vals=[cast_val(val_str)]
    return {"col":col,"op":op,"vals":vals,"ph":ph}

def _norm(cond, dialect: str) -> Dict[str, Any]:
    if isinstance(cond, str):  
        return parse_cond(cond, dialect)
    if isinstance(cond, tuple):
        raw, o, v = cond
        col = sanitize_identifier(raw, dialect)
        ph = _placeholder_base(raw)
        o_lower = o.lower()
        if o_lower in ('is null', 'is not null'):
            vals = None
        else:
            if v is None: raise ValueError("Value required for operator: " + o_lower)
            if isinstance(v, str):
                if o_lower == 'like':
                    v = '%' + v + '%'
                elif o_lower == 'between':
                    v = [cast_val(p.strip()) for p in v.split('and')]
                elif o_lower in ('in', 'not in'):
                    v = [cast_val(p.strip()) for p in v.split(',')]
                else:
                    v = cast_val(v)
            vals = v if isinstance(v, list) else [v]
        return {'col': col, 'op': o_lower, 'vals': vals, 'ph': ph}
    if isinstance(cond, dict):
        col_name = cond.get('field', cond.get('col'))
        if not col_name:
            raise ValueError("Condition dictionary must contain 'field' or 'col' key.")
        col = sanitize_identifier(col_name, dialect)
        ph = _placeholder_base(col_name)
        op = cond['operator'].lower()
        vals = cond.get('value', cond.get('vals'))
        if op in ('is null', 'is not null'):
            vals = None
        else:
            if vals is None: raise ValueError("Value required for operator: " + op)
            if isinstance(vals, str):
                if op == 'like':
                    vals = '%' + vals + '%'
                elif op == 'between':
                    vals = [cast_val(p.strip()) for p in vals.split('and')]
                elif op in ('in', 'not in'):
                    vals = [cast_val(p.strip()) for p in vals.split(',')]
            vals = vals if isinstance(vals, list) else [vals]
        return {'col': col, 'op': op, 'vals': vals, 'ph': ph}
    raise TypeError('Unsupported condition type ' + str(type(cond)))# Placeholder counter moved to SQL class instance for thread safety

def build_where(conds, dialect: str = "default", expr=None):
    """
    Thread-safe wrapper for WHERE clause generation.
    Now creates a fresh SQL instance per call to avoid shared state.
    """
    # Create fresh SQL instance - no shared state, thread-safe
    sql_instance = SQL(dialect=dialect)
    return sql_instance._build_where_internal(conds, expr)

# ─── SQL Builder Class ────────────────────────────────────
class SQL:
    def __init__(self, dialect: str = "default"):
        self.dialect = dialect
        # FIX: Thread-safe placeholder counter (instance-based, not global)
        self._placeholder_counter = itertools.count(0)
    
    def _next_placeholder(self) -> int:
        """Get next placeholder number (thread-safe within instance)."""
        return next(self._placeholder_counter)
    
    def _build_snippet(self, spec: Dict[str, Any], params: Dict[str, Any]) -> str:
        """Build SQL snippet from parsed condition (instance method, thread-safe)."""
        col, op, vals, base = spec['col'], spec['op'], spec['vals'], spec['ph']
        if op in ('is null', 'is not null'):
            return col + " " + op.upper()
        if vals is None:
            raise ValueError("Value required for operator: " + op)
        
        if op == 'between':
            if len(vals) != 2:
                raise ValueError("BETWEEN requires exactly 2 values")
            p1 = base + "_" + str(self._next_placeholder()) + "_min"
            p2 = base + "_" + str(self._next_placeholder()) + "_max"
            params[p1], params[p2] = vals[0], vals[1]
            ph1 = _wrap_dt(":" + p1, op, vals[0], self.dialect)
            ph2 = _wrap_dt(":" + p2, op, vals[1], self.dialect)
            return col + " BETWEEN " + ph1 + " AND " + ph2
        
        if op in ('in', 'not in'):
            bind_names = []
            for v in vals:
                pname = base + "_" + str(self._next_placeholder())
                params[pname] = v
                bind_names.append(_wrap_dt(":" + pname, op, v, self.dialect))
            ph_str = ", ".join(bind_names)
            return col + " " + op.upper() + " (" + ph_str + ")"
        
        if len(vals) != 1:
            raise ValueError(op.upper() + " requires exactly 1 value")
        pname = base + "_" + str(self._next_placeholder())
        val = vals[0]
        params[pname] = val
        op_str = " LIKE " if op == 'like' else " " + op.upper() + " "
        return col + op_str + _wrap_dt(":" + pname, op, val, self.dialect)
    
    def _validate_expr(self, expr: str):
        """Validate expression for SQL injection prevention."""
        if not re.match(r"^[\w\s\(\):=<>!]+$", expr):
            raise ValueError("Invalid expression: contains unsafe characters.")
        stack = []
        for char in expr:
            if char == '(':
                stack.append(char)
            elif char == ')':
                if not stack:
                    raise ValueError("Unbalanced parentheses in expression")
                stack.pop()
        if stack:
            raise ValueError("Unbalanced parentheses in expression")
    
    def _build_where_internal(self, conds, expr=None):
        """Internal WHERE clause builder (instance method, thread-safe)."""
        if not conds:
            return "", {}
        
        cond_list = [conds] if isinstance(conds, (str, dict, tuple)) else conds
        parsed = [_norm(c, self.dialect) for c in cond_list]
        params = {}
        frags = []
        
        for cond in parsed:
            frags.append(self._build_snippet(cond, params))
        
        if expr:
            self._validate_expr(expr)
            try:
                sql = re.sub(r"\b(\d+)\b", lambda m: frags[int(m.group(1))-1], expr)
            except IndexError:
                try:
                    sql = expr.format(*frags)
                except IndexError:
                    raise ValueError("Expression placeholders do not match conditions")
        else:
            sql = " AND ".join(frags)
        
        if self.dialect == "postgres":
            sql = re.sub(r':(\w+)', r'%(\1)s', sql)
        elif self.dialect == "mssql":
            sql = re.sub(r':(\w+)', r'@\1', sql)
        
        return sql, params

    def _adapt(self, sql: str) -> str:
        if self.dialect == "postgres":
            sql = re.sub(r':(\w+)', r'%(\1)s', sql)
        elif self.dialect == "mssql":
            sql = re.sub(r':(\w+)', r'@\1', sql)
        return sql

    def select(self, table: str, cols: Union[str, List[str]] = '*', conds=None, expr: Optional[str] = None, order_by: Optional[List[Tuple[str, str]]] = None, limit: Optional[int] = None, offset: Optional[int] = None):
        table = sanitize_identifier(table, self.dialect)
        if isinstance(cols, (list, tuple)):
            c = ",".join(sanitize_identifier(col, self.dialect) for col in cols)
        else:
            c = cols if cols == '*' else sanitize_identifier(cols, self.dialect)
        w, p = build_where(conds, self.dialect, expr)
        sql = "SELECT " + c + " FROM " + table + (" WHERE " + w if w else "")
        if order_by:
            sql += " ORDER BY " + ', '.join(sanitize_identifier(f, self.dialect) + " " + d.upper() for f, d in order_by)
        if self.dialect in ("oracle", "mssql"):
            sql += " OFFSET " + str(offset or 0) + " ROWS"
            if limit: sql += " FETCH NEXT " + str(limit) + " ROWS ONLY"
        else:
            if limit: sql += " LIMIT " + str(limit)
            if offset: sql += " OFFSET " + str(offset)
        sql = self._adapt(sql)
        return sql, p, ""

    def insert_bulk(self, table: str, rows: List[Dict[str, Any]]):
        table = sanitize_identifier(table, self.dialect)
        if not rows: return "", {}, ""
        first_row = rows[0]
        cols = [sanitize_identifier(c, self.dialect) for c in first_row.keys()]
        col_str = ','.join(c for c in cols)
        params: Dict[str, Any] = {}
        value_lines = []
        for r in rows:
            phs = []
            for c in first_row.keys():  # Use first_row keys to ensure consistency
                pname = c + "_" + str(self._next_placeholder())
                params[pname] = r.get(c)
                phs.append(":" + pname)
            value_lines.append("(" + ','.join(phs) + ")")
        if self.dialect == "oracle":
            into = "INTO " + table + " (" + col_str + ") VALUES "
            sql = "INSERT ALL\n" + "\n".join(into + vl for vl in value_lines) + "\nSELECT 1 FROM dual"
        else:
            values_str = ','.join(value_lines)
            sql = "INSERT INTO " + table + " (" + col_str + ") VALUES " + values_str
        sql = self._adapt(sql)
        return sql, params, ""

    def insert(self, table: str, data: Dict[str, Any]):
        return self.insert_bulk(table, [data])

    def update(self, table: str, data: Dict[str, Any], conds=None, expr: Optional[str] = None, allow_full: bool = False):
        table = sanitize_identifier(table, self.dialect)
        sets = [sanitize_identifier(k, self.dialect) + "=:" + k for k in data]
        w, p = build_where(conds, self.dialect, expr)
        allp = dict(data)
        allp.update(p)
        if not w and not allow_full: raise ValueError("Refusing to UPDATE without WHERE clause")
        sql = "UPDATE " + table + " SET " + ','.join(sets) + (" WHERE " + w if w else "")
        sql = self._adapt(sql)
        return sql, allp, ""

    def delete(self, table: str, conds=None, expr: Optional[str] = None, allow_full: bool = False):
        table = sanitize_identifier(table, self.dialect)
        w, p = build_where(conds, self.dialect, expr)
        if not w and not allow_full: raise ValueError("Refusing to DELETE without WHERE clause")
        sql = "DELETE FROM " + table + (" WHERE " + w if w else "")
        sql = self._adapt(sql) # type: ignore
        return sql, p, ""

    def upsert(self, table: str, data: Dict[str, Any], pk: List[str]):
        table = sanitize_identifier(table, self.dialect)
        cols = [sanitize_identifier(c, self.dialect) for c in data]
        vals = [":" + c for c in data]  # Note: c is original key, but safe since params use it
        pk = [sanitize_identifier(p, self.dialect) for p in pk]
        non_pk = [c for c in cols if c not in pk]
        if self.dialect in ("postgres", "postgresql", "sqlite"):
            updates = [c + "=EXCLUDED." + c for c in non_pk]
            sql = "INSERT INTO " + table + " (" + ','.join(cols) + ") VALUES (" + ','.join(vals) + ") ON CONFLICT (" + ','.join(pk) + ") DO UPDATE SET " + ','.join(updates)
        elif self.dialect == "mysql":
            updates = [c + "=VALUES(" + c + ")" for c in non_pk]
            sql = "INSERT INTO " + table + " (" + ','.join(cols) + ") VALUES (" + ','.join(vals) + ") ON DUPLICATE KEY UPDATE " + ','.join(updates)
        elif self.dialect in ("mssql", "oracle"):
            join_cond = " AND ".join("T." + k + "=S." + k for k in pk)
            src = ", ".join(":" + c + " AS " + c for c in data)  # Use original c for params
            upd = ", ".join(c + "=S." + c for c in non_pk)
            sql = "MERGE INTO " + table + " T USING (SELECT " + src + ") S ON (" + join_cond + ") WHEN MATCHED THEN UPDATE SET " + upd + " WHEN NOT MATCHED THEN INSERT (" + ','.join(cols) + ") VALUES (" + ','.join(vals) + ");"
        else: raise ValueError("Upsert not supported for " + self.dialect)
        sql = self._adapt(sql) # type: ignore
        return sql, data, ""

# ─── DF and JSON Helpers ─────────────────────────────────
def df_sql(df: pd.DataFrame, table: str, cols: List[Any], *, expr: Optional[str] = None, dialect: str = "default", pk: Optional[List[str]] = None, use_upsert: bool = False, ops: Optional[List[str]] = None):
    table = sanitize_identifier(table, dialect)
    if ops is None:
        ops = ["select","update","insert","delete"]
    if not isinstance(df, pd.DataFrame) or df.empty: return []
    s = SQL(dialect); out = []
    cond_tpls: List[Tuple[str, str]] = []
    proj: List[str] = []
    for c in cols:
        if isinstance(c, tuple):
            col, op = c
            col = sanitize_identifier(col, dialect)
            if op.lower() not in _VALID_OPS: raise ValueError("Invalid operator: " + op)
            cond_tpls.append((col, op.lower())); proj.append(col)
        elif "?" in str(c):
            m = re.match(r"(\w+)\s*(.*)\?", c)
            if m: 
                col, op = m.groups()
                col = sanitize_identifier(col.strip(), dialect)
                cond_tpls.append((col, op.strip())); proj.append(col)
        else: 
            c = sanitize_identifier(c, dialect)
            proj.append(c)
    for row in df.itertuples(index=False):
        r = dict(zip(df.columns, row))
        conds = [c + " " + op + " " + repr(r.get(c)) for c, op in cond_tpls]  # Note: c is sanitized
        data = {k: r[k] for k in [p.strip('"[]`') for p in proj] if k in r}  # Strip quotes for data keys
        row_ops = []
        if "select" in ops: row_ops.append(s.select(table, proj, conds, expr))
        if use_upsert and "upsert" in ops: row_ops.append(s.upsert(table, data, pk or [p.strip('"[]`') for p in proj]))
        else:
            if "update" in ops: row_ops.append(s.update(table, data, conds, expr))
            if "insert" in ops: row_ops.append(s.insert(table, data))
        if "delete" in ops: row_ops.append(s.delete(table, conds, expr))
        out.append(tuple(row_ops))
    return out

def json_select(payload: Dict[str, Any], *, dialect: str = 'default') -> Tuple[str, Dict[str, Any]]:
    table = sanitize_identifier(payload['table'], dialect)
    fields = payload.get('fields', '*')
    if fields != '*':
        fields = [sanitize_identifier(f, dialect) for f in fields] if isinstance(fields, list) else sanitize_identifier(fields, dialect)
    order_list = payload.get('order-by', [])
    order_by = [(sanitize_identifier(o['field'], dialect), o['direction']) for o in order_list]
    s = SQL(dialect)
    sql, p = s.select(
        table = table,
        cols = fields,
        conds = payload.get('condition'),
        expr = payload.get('expression'),
        order_by = order_by,
        limit = payload.get('limit'),
        offset = payload.get('start'),
    )
    return sql, p

def json_insert(rows: List[Dict[str, Any]], *, dialect: str = 'default', multi_row: bool = True) -> List[Tuple[str, Dict[str, Any]]]:
    results: List[Tuple[str, Dict[str, Any]]] = []
    if not rows: return results
    same_tbl = len({r['table'] for r in rows}) == 1
    s = SQL(dialect)
    if multi_row and same_tbl:
        table = sanitize_identifier(rows[0]['table'], dialect)
        sql, p = s.insert_bulk(table, [r['insertValues'] for r in rows])
        results.append((sql, p))
    else:
        for r in rows:
            table = sanitize_identifier(r['table'], dialect)
            sql, p = s.insert(table, r['insertValues'])
            results.append((sql, p))
    return results

def json_update(payload: Dict[str, Any], *, dialect: str = 'default') -> Tuple[str, Dict[str, Any]]:
    table = sanitize_identifier(payload['table'], dialect)
    s = SQL(dialect)
    sql, p = s.update(
        table = table,
        data = payload['updateValues'],
        conds = payload.get('condition'),
        expr = payload.get('expression')
    )
    if payload.get('limit') and dialect not in ("mysql", "sqlite"):
        raise NotImplementedError("LIMIT in UPDATE not supported for this dialect")
    return sql, p

# ─── Table Creation ───────────────────────────────────────
def create_table(name: str, source: Union[pd.DataFrame, Dict[str, str]], pk: Optional[List[str]] = None, fk: Optional[List[ForeignKeyDef]] = None, dialect: str = "default", if_not_exists: bool = True) -> str:
    name = sanitize_identifier(name, dialect)
    if isinstance(source, pd.DataFrame): 
        cols = [sanitize_identifier(c, dialect) + " " + dtype_to_sql(source.dtypes[c], dialect) for c in source.columns]
    elif isinstance(source, dict): 
        cols = [sanitize_identifier(c, dialect) + " " + t for c, t in source.items()]
    else: raise TypeError("source must be DataFrame or dict")
    cons = []
    if pk: 
        pk = [sanitize_identifier(p, dialect) for p in pk]
        cons.append("PRIMARY KEY (" + ','.join(pk) + ")")
    if fk:
        for f in fk:
            col = sanitize_identifier(f["column"], dialect)
            ref_tbl = sanitize_identifier(f["ref_table"], dialect)
            ref_col = sanitize_identifier(f["ref_column"], dialect)
            od = f.get("on_delete", "")
            ou = f.get("on_update", "")
            if col is None or ref_tbl is None or ref_col is None:
                continue
            fk_sql = "FOREIGN KEY (" + col + ") REFERENCES " + ref_tbl + " (" + ref_col + ")"
            if od: fk_sql += " ON DELETE " + od
            if ou: fk_sql += " ON UPDATE " + ou
            cons.append(fk_sql)
    ine = "IF NOT EXISTS " if if_not_exists and dialect != "oracle" else ""
    return "CREATE TABLE " + ine + name + " (\n  " + ",\n  ".join(cols + cons) + "\n)"

# --- Upsert SQL Builder -----------------------------------
def build_upsert_sql(
    dialect: str,
    schema: str,
    table: str,
    cols: List[str],
    key_cols: List[str],
    placeholders: str,
    quote_fn
) -> Tuple[str, Optional[int]]:
    """
    Build dialect-specific upsert SQL statement.
    
    Args:
        dialect: Database dialect (postgres, mysql, oracle, mssql, sqlite)
        schema: Schema prefix (e.g., "myschema." or "")
        table: Quoted table name
        cols: List of column names
        key_cols: List of key column names for conflict detection
        placeholders: Comma-separated bind placeholders (e.g., ":col1,:col2")
        quote_fn: Function to quote identifiers
    
    Returns:
        Tuple of (sql_string, batch_size_override or None)
    """
    full_table = f"{schema}{table}"
    
    if dialect == "postgres":
        key_list = ",".join(quote_fn(k) for k in key_cols)
        col_list = ",".join(quote_fn(c) for c in cols)
        sets = ",".join(f"{quote_fn(c)}=EXCLUDED.{quote_fn(c)}" for c in cols if c not in key_cols)
        sql = (
            f"INSERT INTO {full_table} ({col_list}) VALUES ({placeholders}) "
            f"ON CONFLICT ({key_list}) DO UPDATE SET {sets}"
        )
        return sql, None
        
    elif dialect == "mysql":
        col_list = ",".join(quote_fn(c) for c in cols)
        sets = ",".join(f"{quote_fn(c)}=VALUES({quote_fn(c)})" for c in cols if c not in key_cols)
        sql = (
            f"INSERT INTO {full_table} ({col_list}) VALUES ({placeholders}) "
            f"ON DUPLICATE KEY UPDATE {sets}"
        )
        return sql, None
        
    elif dialect == "oracle":
        # Oracle MERGE - must be executed one row at a time
        using_select_cols = ", ".join(f":{c[:30]} AS {quote_fn(c)}" for c in cols)
        tgt = " AND ".join(f"t.{quote_fn(k)} = s.{quote_fn(k)}" for k in key_cols)
        
        update_cols = [c for c in cols if c not in key_cols]
        if not update_cols:
            dummy_key = quote_fn(key_cols[0])
            updates = f"{dummy_key} = s.{dummy_key}"
        else:
            updates = ", ".join(f"t.{quote_fn(c)} = s.{quote_fn(c)}" for c in update_cols)
        
        insert_cols = ", ".join(quote_fn(c) for c in cols)
        insert_vals = ", ".join(f"s.{quote_fn(c)}" for c in cols)
        
        sql = (
            f"MERGE INTO {full_table} t "
            f"USING (SELECT {using_select_cols} FROM dual) s "
            f"ON ({tgt}) "
            f"WHEN MATCHED THEN UPDATE SET {updates} "
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
        )
        return sql, 1  # Batch size must be 1 for Oracle MERGE
        
    elif dialect == "mssql":
        source_cols = ", ".join(quote_fn(c) for c in cols)
        source_vals = ", ".join(f":{c[:30]}" for c in cols)
        tgt = " AND ".join(f"t.{quote_fn(k)} = s.{quote_fn(k)}" for k in key_cols)
        
        update_cols = [c for c in cols if c not in key_cols]
        update_clause = ""
        if update_cols:
            updates = ", ".join(f"t.{quote_fn(c)} = s.{quote_fn(c)}" for c in update_cols)
            update_clause = f"WHEN MATCHED THEN UPDATE SET {updates} "
        
        ins_cols = ", ".join(quote_fn(c) for c in cols)
        ins_vals = ", ".join(f"s.{quote_fn(c)}" for c in cols)
        
        sql = (
            f"MERGE {full_table} AS t "
            f"USING (VALUES({source_vals})) AS s ({source_cols}) "
            f"ON ({tgt}) "
            f"{update_clause}"
            f"WHEN NOT MATCHED BY TARGET THEN INSERT ({ins_cols}) VALUES ({ins_vals});"
        )
        return sql, None
        
    elif dialect == "sqlite":
        col_list = ",".join(quote_fn(c) for c in cols)
        key_list = ",".join(quote_fn(k) for k in key_cols)
        sets = ",".join(f"{quote_fn(c)}=excluded.{quote_fn(c)}" for c in cols if c not in key_cols)
        sql = (
            f"INSERT INTO {full_table} ({col_list}) VALUES ({placeholders}) "
            f"ON CONFLICT ({key_list}) DO UPDATE SET {sets}"
        )
        return sql, None
        
    else:
        raise ValueError(f"Upsert not supported for dialect: {dialect}")

if __name__ == "__main__":
    pass
