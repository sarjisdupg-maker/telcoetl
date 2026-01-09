import pandas as pd
from sqlalchemy import Table, MetaData, select, update, insert, inspect, and_, text, Column
from sqlalchemy.exc import SQLAlchemyError
from .dtype_trans import transform_dtypes, cast_dataframe_columns
import numpy as np

def smart_upsert(engine, data, table_name, unique_constraint, update_fields, update_logic=None):
    """
    Perform advanced smart upsert operations on a database table using SQLAlchemy.
    """
    if isinstance(data, dict):
        dataframe = pd.DataFrame(data)
    elif isinstance(data, pd.DataFrame):
        dataframe = data.copy()
    else:
        raise ValueError("Input data must be either a pandas DataFrame or a dictionary")

    inspector = inspect(engine)
    table_exists = inspector.has_table(table_name)
    
    database_type = engine.url.drivername.lower()
    is_oracle = 'oracle' in database_type

    if not table_exists:
        if is_oracle:
            table_name = table_name.upper()
        dataframe = transform_dtypes(dataframe)
        dataframe.to_sql(table_name, engine, index=False, if_exists='replace')
        return {"inserts": len(dataframe), "updates": 0, "failures": 0, "dropped_columns": 0}

    # If table exists, check for column existence
    cols_info = inspector.get_columns(table_name)
    if not cols_info and is_oracle:
        table_name = table_name.upper()
        cols_info = inspector.get_columns(table_name)
    
    if not cols_info:
        raise ValueError(f"Table {table_name} columns not found.")

    metadata = MetaData()
    table_cols = [Column(ci['name'], ci['type'], nullable=ci.get('nullable', True)) for ci in cols_info]
    table = Table(table_name, metadata, *table_cols)
    
    existing_columns = [col.name for col in table.columns]
    dataframe = cast_dataframe_columns(dataframe, table, existing_columns, cols_info)

    if isinstance(unique_constraint, str):
        unique_constraint = [unique_constraint]

    # Normalized column map for case-insensitive lookup
    col_map = {c.name.upper(): c for c in table.columns}
    
    results = {"inserts": 0, "updates": 0, "failures": 0, "dropped_columns": 0}

    with engine.connect() as connection:
        for _, row in dataframe.iterrows():
            try:
                def get_val(r, c):
                    v = r[c] if c in r else None
                    return None if pd.isna(v) else v

                # Build where clause
                where_clauses = []
                for uc_col in unique_constraint:
                    uc_up = uc_col.upper()
                    if uc_up in col_map:
                        where_clauses.append(col_map[uc_up] == get_val(row, uc_col))
                    else:
                        # Fallback: check if row has it in any case
                        found_key = next((k for k in row.index if k.upper() == uc_up), None)
                        if found_key:
                            where_clauses.append(col_map[uc_up] == get_val(row, found_key))
                
                if not where_clauses:
                    raise ValueError(f"Unique constraint columns {unique_constraint} not found in table.")

                select_stmt = select(table).where(and_(*where_clauses))
                existing_record = connection.execute(select_stmt).fetchone()

                if existing_record:
                    if update_logic:
                        update_values = update_logic(row.to_dict(), dict(existing_record))
                    else:
                        update_values = {}
                        for uf in update_fields:
                            uf_up = uf.upper()
                            if uf_up in col_map:
                                # Prioritize exact name if in row, else case-insensitive
                                src_key = uf if uf in row else next((k for k in row.index if k.upper() == uf_up), None)
                                if src_key:
                                    update_values[col_map[uf_up].name] = get_val(row, src_key)
                    
                    if update_values:
                        stmt = update(table).where(and_(*where_clauses)).values(**update_values)
                        connection.execute(stmt)
                        results["updates"] += 1
                else:
                    insert_values = {}
                    for col_in_df in row.index:
                        col_up = col_in_df.upper()
                        if col_up in col_map:
                            insert_values[col_map[col_up].name] = get_val(row, col_in_df)
                    
                    if insert_values:
                        stmt = insert(table).values(**insert_values)
                        connection.execute(stmt)
                        results["inserts"] += 1
                
                connection.commit()
            except Exception as e:
                print(f"Row Error: {e}")
                results["failures"] += 1
                connection.rollback()

    return results