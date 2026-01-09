import pandas as pd
import os
import sys
import time
from sqlalchemy import text

# Add local paths
sys.path.append(os.getcwd())

# Import candidates
from sqlfunc.sql_connect import SqlConnect
from sqlfunc.cast_df import cast_df
from funclib.data_profile import profile_dataframe, get_pk
from sqlfunc.ddl import ddl, Dialect
from sqlfunc.uni_corrector import SchemaAligner
from legacy.corrector import DataCorrector as LegacyCorrector
from sqlfunc.upsert import upsert_bulk
from sqlfunc.smart_upsert import smart_upsert

# CSV to read
CSV_FILE = 'csv/active_radio_alarm.csv'
TABLE_NAME = 'PPL1_ALARM_TEST'

# Oracle Connection
ORACLE_CONFIG = {
    'server': 'oracle',
    'host': 'localhost',
    'port': 1521,
    'username': 'akomi',
    'password': 'omi2omi1',
    'database': 'XEPDB1',
    'sid': 'XEPDB1'
}

def run_ppl1():
    print(f"\n{'='*60}")
    print(f">>> PIPELINE 1: New Table Ingestion for {CSV_FILE}")
    print(f"{'='*60}")
    
    db = SqlConnect(**ORACLE_CONFIG)
    engine = db.engine

    # 1. Read CSV
    print(f"\n[1] Reading CSV: {CSV_FILE}")
    df = pd.read_csv(CSV_FILE)
    print(f"    Loaded {len(df)} rows, {len(df.columns)} columns.")

    # 2. Cast Data First (User Request)
    print("\n[2] Casting Data (Robust Type Detection)...")
    start_cast = time.time()
    df_cast = cast_df(df)
    # Sanitize for Oracle: Uppercase and No Spaces
    df_cast.columns = [c.upper().replace(' ', '_').replace(':', '_') for c in df_cast.columns]
    print(f"    Casting complete in {time.time() - start_cast:.4f}s.")

    # 3. Auto-identify PK (On Casted Data)
    print("\n[3] Auto-identifying Primary Key...")
    df_info = profile_dataframe(df_cast)
    df_pk, pk_name, pk_meta = get_pk(df_cast, df_info)
    print(f"    Identified PK: {pk_name}")
    
    pk_list = [pk_name] if isinstance(pk_name, str) else pk_name

    # 4. Generate DDL
    print("\n[4] Generating DDL (Optimized for Oracle)...")
    create_sql = ddl(df_pk, TABLE_NAME, dialect=Dialect.ORACLE, pk=pk_name)
    print(f"    DDL generated:\n{create_sql}")

    # 5. Create Table
    print(f"\n[5] Setting up table {TABLE_NAME} in Oracle...")
    try:
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE {TABLE_NAME}"))
            print(f"    Dropped existing table {TABLE_NAME}.")
    except Exception:
        pass
    
    with engine.begin() as conn:
        conn.execute(text(create_sql))
        print(f"    Created table {TABLE_NAME}.")

    # 6. Load Data (Final Robustness Showdown)
    print(f"\n[6] Execution Phase: Testing Module Robustness")
    
    # --- TEST A: LegacyCorrector + upsert_bulk ---
    print("\n>>> TEST A: LegacyCorrector (legacy) + upsert_bulk (sqlfunc)")
    start_a = time.time()
    try:
        l_corrector = LegacyCorrector(engine)
        # Final sanitization against the real table schema
        df_a = l_corrector.sanitize(df_pk, TABLE_NAME)
        
        # Build bulk query
        data_dicts = df_a.to_dict('records')
        q, p = upsert_bulk(TABLE_NAME, data_dicts, pk_list, 'oracle')
        
        with engine.begin() as conn:
            conn.execute(text(q), p)
        print(f"    SUCCESS! Rows loaded. Time: {time.time() - start_a:.4f}s")
    except Exception as e:
        print(f"    FAILED: {str(e)[:200]}")

    # --- TEST B: SchemaAligner + smart_upsert ---
    print("\n>>> TEST B: SchemaAligner (sqlfunc) + smart_upsert (sqlfunc)")
    start_b = time.time()
    try:
        aligner = SchemaAligner('oracle')
        with engine.connect() as conn:
            # Enable truncation to match Legacy behavior (or at least succeed)
            df_b = aligner.align(conn, df_pk, TABLE_NAME, truncate_strings=True)
        
        # Corrected signature: (engine, data, table_name, unique_constraint, update_fields)
        res = smart_upsert(engine, df_b, TABLE_NAME, unique_constraint=pk_list, update_fields=list(df_b.columns))
        print(f"    SUCCESS! Rows loaded. Result: {res}. Time: {time.time() - start_b:.4f}s")
    except Exception as e:
        print(f"    FAILED: {str(e)[:200]}")

if __name__ == "__main__":
    run_ppl1()
