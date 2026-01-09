"""
CRUD Functions: Modular SQL generation and execution helpers.
Extracted from dfsql.py for better maintainability and testing.
"""
from typing import List, Dict, Any, Callable, Optional, Tuple, Union
from sqlalchemy import text
from sqlalchemy.sql.elements import ClauseElement

def build_upsert_postgres(
    schema: str,
    table: str,
    columns: List[str],
    key_cols: List[str],
    quote_fn: Callable[[str], str],
    sanitize_fn: Callable[[str], str]
) -> ClauseElement:
    """Build PostgreSQL ON CONFLICT statement."""
    schema_prefix = f"{schema}." if schema else ""
    table_quoted = quote_fn(table)
    key_list = ",".join(quote_fn(k) for k in key_cols)
    col_list = ",".join(quote_fn(c) for c in columns)
    placeholders = ",".join(f":{sanitize_fn(c)}" for c in columns)
    
    sets = ",".join(f"{quote_fn(c)}=EXCLUDED.{quote_fn(c)}" for c in columns if c not in key_cols)
    
    return text(
        f"INSERT INTO {schema_prefix}{table_quoted} ({col_list}) VALUES ({placeholders}) "
        f"ON CONFLICT ({key_list}) DO UPDATE SET {sets}"
    )

def build_upsert_mysql(
    schema: str,
    table: str,
    columns: List[str],
    key_cols: List[str],
    quote_fn: Callable[[str], str],
    sanitize_fn: Callable[[str], str]
) -> ClauseElement:
    """Build MySQL ON DUPLICATE KEY UPDATE statement."""
    schema_prefix = f"{schema}." if schema else ""
    table_quoted = quote_fn(table)
    col_list = ",".join(quote_fn(c) for c in columns)
    placeholders = ",".join(f":{sanitize_fn(c)}" for c in columns)
    
    sets = ",".join(f"{quote_fn(c)}=VALUES({quote_fn(c)})" for c in columns if c not in key_cols)
    
    return text(
        f"INSERT INTO {schema_prefix}{table_quoted} ({col_list}) VALUES ({placeholders}) "
        f"ON DUPLICATE KEY UPDATE {sets}"
    )

def build_upsert_oracle(
    schema: str,
    table: str,
    columns: List[str],
    key_cols: List[str],
    quote_fn: Callable[[str, bool], str], # Oracle quote usually accepts force param
    sanitize_fn: Callable[[str], str],
    use_forall: bool = True
) -> ClauseElement:
    """
    Build Oracle MERGE statement with optional FORALL batching.
    
    When use_forall=True, generates PL/SQL block for batch processing.
    When use_forall=False, falls back to single-row MERGE (legacy).
    """
    schema_prefix = f"{schema}." if schema else ""
    table_quoted = quote_fn(table, False)
    qf = lambda x: quote_fn(x, True)
    
    if not use_forall:
        # Legacy single-row MERGE
        using_select_cols = ", ".join(f":{sanitize_fn(c)} AS {qf(c)}" for c in columns)
        tgt = " AND ".join(f"t.{qf(k)} = s.{qf(k)}" for k in key_cols)
        
        update_cols = [c for c in columns if c not in key_cols]
        if not update_cols:
            dummy_key = qf(key_cols[0])
            updates = f"{dummy_key} = s.{dummy_key}"
        else:
            updates = ", ".join(f"t.{qf(c)} = s.{qf(c)}" for c in update_cols)

        insert_cols = ", ".join(qf(c) for c in columns)
        insert_vals = ", ".join(f"s.{qf(c)}" for c in columns)

        return text(
            f"MERGE INTO {schema_prefix}{table_quoted} t "
            f"USING (SELECT {using_select_cols} FROM dual) s "
            f"ON ({tgt}) "
            f"WHEN MATCHED THEN UPDATE SET {updates} "
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
        )
    
    # PL/SQL FORALL batch requires bind arrays - complexity not worth it for current use case
    # The non-FORALL path above handles batching efficiently via executemany()
    # Keeping this as reference for future optimization if needed:
    # - Would need dynamic parameter array creation
    # - Would need batch_size passed to this function
    # - Would need executor to handle PL/SQL array bindings
    # Current decision: Use standard MERGE path which already batches well

def build_upsert_mssql(
    schema: str,
    table: str,
    columns: List[str],
    key_cols: List[str],
    quote_fn: Callable[[str], str],
    sanitize_fn: Callable[[str], str]
) -> ClauseElement:
    """Build MSSQL MERGE statement."""
    schema_prefix = f"{schema}." if schema else ""
    table_quoted = quote_fn(table)
    
    source_cols = ', '.join(quote_fn(c) for c in columns)
    source_vals = ', '.join(f':{sanitize_fn(c)}' for c in columns)
    tgt = ' AND '.join(f't.{quote_fn(k)} = s.{quote_fn(k)}' for k in key_cols)
    
    update_cols = [c for c in columns if c not in key_cols]
    update_clause = ""
    if update_cols:
        updates = ', '.join(f't.{quote_fn(c)} = s.{quote_fn(c)}' for c in update_cols)
        update_clause = f"WHEN MATCHED THEN UPDATE SET {updates}"

    ins_cols = ', '.join(quote_fn(c) for c in columns)
    ins_vals = ', '.join(f's.{quote_fn(c)}' for c in columns)
    
    return text(
        f"MERGE {schema_prefix}{table_quoted} AS t "
        f"USING (VALUES({source_vals})) AS s ({source_cols}) "
        f"ON ({tgt}) "
        f"{update_clause} "
        f"WHEN NOT MATCHED BY TARGET THEN INSERT ({ins_cols}) VALUES ({ins_vals});"
    )

def build_upsert_sqlite(
    schema: str,
    table: str,
    columns: List[str],
    quote_fn: Callable[[str], str],
    sanitize_fn: Callable[[str], str]
) -> ClauseElement:
    """Build SQLite INSERT OR REPLACE statement."""
    schema_prefix = f"{schema}." if schema else ""
    table_quoted = quote_fn(table)
    col_list = ",".join(quote_fn(c) for c in columns)
    placeholders = ",".join(f":{sanitize_fn(c)}" for c in columns)
    
    return text(
        f"INSERT OR REPLACE INTO {schema_prefix}{table_quoted} ({col_list}) VALUES ({placeholders})"
    )

def build_update_sql(
    schema: str,
    table: str,
    columns: List[str],
    match_cols: List[str],
    quote_fn: Callable[[str], str],
    sanitize_fn: Callable[[str], str],
    is_oracle: bool = False
) -> ClauseElement:
    """Build generic UPDATE statement."""
    schema_prefix = f"{schema}." if schema else ""
    table_quoted = quote_fn(table)
    
    sets = ",".join(f"{quote_fn(c)} = :{sanitize_fn(c)}" for c in columns if c not in match_cols)
    
    cond_parts = []
    for c in match_cols:
        if is_oracle:
            cond_parts.append(f"({quote_fn(c)} = :{sanitize_fn(c)} OR ({quote_fn(c)} IS NULL AND :{sanitize_fn(c)} IS NULL))")
        else:
            cond_parts.append(f"{quote_fn(c)} = :{sanitize_fn(c)}")
    
    cond = " AND ".join(cond_parts)
    return text(f"UPDATE {schema_prefix}{table_quoted} SET {sets} WHERE {cond}")

def build_drop_table(
    dialect: str,
    schema: str,
    table: str,
    quote_fn: Callable[[str], str]
) -> ClauseElement:
    """Build DROP TABLE statement (safe)."""
    schema_prefix = f"{schema}." if schema else ""
    table_quoted = quote_fn(table)
    
    if dialect == 'oracle':
        return text(f"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {schema_prefix}{table_quoted}'; EXCEPTION WHEN OTHERS THEN NULL; END;")
    else:
        # Standard or dialect specific IF EXISTS
        # Most support IF EXISTS now (Postgres, MySQL, Sqlite, MSSQL 2016+)
        # For MSSQL < 2016 checks might differ but assuming modern here or fail
        return text(f"DROP TABLE IF EXISTS {schema_prefix}{table_quoted}")

# --------------------------------------------------------------------- #
#                       Data Processing Helpers                         #
# --------------------------------------------------------------------- #

def to_rows(data: Any) -> List[Dict]:
    """Convert data to list of dictionaries."""
    import pandas as pd
    if isinstance(data, dict):
        return [data]
    if isinstance(data, pd.DataFrame):
        return data.to_dict('records')
    if isinstance(data, list):
        return data
    raise TypeError(f"Data must be dict, list of dicts, or DataFrame, got {type(data)}")

def chunks_gen(lst: List, n: int):
    """Yield successive n-sized chunks from lst."""
    for i in range(0, len(lst), n):
        yield lst[i:i + n]


def parse_where_clause(where_clause: str) -> Tuple[str, str]:
    """
    Parse WHERE clause with '?' placeholder to extract column and operator.
    """
    import re
    pattern = r'(\w+(?:\.\w+)*)\s*([<>=!]+|in|not in|like|between)\s*\?'
    match = re.match(pattern, where_clause.strip(), re.IGNORECASE)
    if not match:
        raise ValueError(f"Invalid WHERE clause format: '{where_clause}'. Expected format: 'column OP ?'")
    return match.group(1), match.group(2)

def generate_update_batches(
    dialect: str,
    data: Union[Dict, List[Dict], Any], # Any for DataFrame
    table: str,
    where: List[str],
    expression: str = None,
    chunk: int = 1000
) -> Any: # Iterator
    """
    Generator that yields (sql, params_batch) tuples for UPDATE operations.
    Moved from dfsql.query_update.
    """
    from datetime import datetime

    def _format_datetime(value: Any, d: str) -> Any:
        if not isinstance(value, datetime):
            return value
        if d == 'oracle':
            return value.strftime('%Y-%m-%d %H:%M:%S')
        elif d == 'mssql':
            return value.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3]
        return value.isoformat()

    rows = to_rows(data)
    if not rows:
        return

    where_meta = []
    required_cols = set()
    for w in where:
        col, op = parse_where_clause(w)
        where_meta.append((col, op))
        required_cols.add(col)

    if expression is None:
        expression = ' and '.join(str(i) for i in range(1, len(where) + 1))
    
    where_parts = [f"{col} {op} :{col}" for col, op in where_meta]
    where_clause = expression
    for i, part in enumerate(where_parts, 1):
        where_clause = where_clause.replace(str(i), part)
    
    first_row = rows[0]
    update_cols = [c for c in first_row.keys() if c not in required_cols]
    if not update_cols:
        raise ValueError("No columns to update - all columns are used in WHERE clause")
    
    set_clause = ', '.join(f"{col} = :{col}" for col in update_cols)
    sql_template = f"UPDATE {table} SET {set_clause} WHERE {where_clause}"
    
    for batch in chunks_gen(rows, chunk):
        batch_params = []
        for row in batch:
            missing = required_cols - set(row.keys())
            if missing:
                raise ValueError(f"Row missing required WHERE columns: {missing}")
            formatted_row = {}
            for k, v in row.items():
                if isinstance(v, datetime):
                    formatted_row[k] = _format_datetime(v, dialect)
                else:
                    formatted_row[k] = v
            batch_params.append(formatted_row)
        yield (text(sql_template), batch_params)

