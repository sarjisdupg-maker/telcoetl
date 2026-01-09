import pandas as pd
import os
import sys
import time
from sqlalchemy import text

# Add local paths
sys.path.append(os.getcwd())

# Import candidates
from sqlfunc.sql_connect import SqlConnect
from funclib.schema_manager import SchemaManager
from sqlfunc.uni_corrector import SchemaAligner
from legacy.corrector import DataCorrector as LegacyCorrector
from sqlfunc.upsert import upsert_bulk
from sqlfunc.smart_upsert import smart_upsert

# CSV to read
CSV_FILE = 'csv/link.csv'
TABLE_NAME = 'PPL2_LINK_TEST'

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

def setup_existing_table(engine):
    """Initial setup for Pipeline 2 testing (Simulation)."""
    print(f"    [Setup] Creating truncated table {TABLE_NAME} with only LINK_ID column...")
    try:
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE {TABLE_NAME}"))
    except: pass
    
    with engine.begin() as conn:
        # Create table with only one column to force 'Add Missing Columns' logic
        # Using LINK_ID to match CSV
        conn.execute(text(f"CREATE TABLE {TABLE_NAME} (LINK_ID VARCHAR2(255) PRIMARY KEY)"))

def run_ppl2():
    print(f"\n{'='*60}")
    print(f">>> PIPELINE 2: Existing Table Synchronization for {CSV_FILE}")
    print(f"{'='*60}")
    
    db = SqlConnect(**ORACLE_CONFIG)
    engine = db.engine
    sm = SchemaManager(engine)

    # 0. Setup (simulate existing table)
    setup_existing_table(engine)
    sm.refresh()

    # 1. Read CSV
    print(f"\n[1] Reading CSV: {CSV_FILE}")
    df = pd.read_csv(CSV_FILE)
    # Sanitize for Oracle: Uppercase and No Spaces/Colons
    df.columns = [c.upper().replace(' ', '_').replace(':', '_') for c in df.columns]
    print(f"    Loaded {len(df)} rows.")

    # 2. Add Missing Columns (User Request)
    print(f"\n[2] Synchronizing Schema for {TABLE_NAME}...")
    details = sm.get_table_details(TABLE_NAME)
    existing_cols = {c.upper() for c in details['columns'].keys()}
    
    # Identify PK
    pk_cols = details.get('pk', ['LINK_ID']) 

    for col in df.columns:
        col_up = col.upper()
        if col_up not in existing_cols:
            print(f"    Adding missing column: {col_up}")
            # Add as VARCHAR2(255) for testing; in prod we'd infer types.
            try:
                sm.add_column(TABLE_NAME, col_up, 'VARCHAR2(255)')
            except Exception as e:
                print(f"    Error adding {col_up}: {e}")
    
    sm.refresh() # Update inspection cache

    # 3. Truncate (User Request)
    print(f"\n[3] Truncating table {TABLE_NAME} before load...")
    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE {TABLE_NAME}"))

    # 4. Multi-Module Showdown
    print(f"\n[4] Execution Phase: Testing Module Robustness")

    # --- TEST A: LegacyCorrector + upsert_bulk ---
    print("\n>>> TEST A: LegacyCorrector (legacy) + upsert_bulk (sqlfunc)")
    start_a = time.time()
    try:
        l_corrector = LegacyCorrector(engine)
        # Sanitize and align with current DB schema
        df_a = l_corrector.sanitize(df, TABLE_NAME)
        
        data_dicts = df_a.to_dict('records')
        q, p = upsert_bulk(TABLE_NAME, data_dicts, pk_cols, 'oracle')
        
        with engine.begin() as conn:
            conn.execute(text(q), p)
        print(f"    SUCCESS! Time: {time.time() - start_a:.4f}s")
    except Exception as e:
        print(f"    FAILED: {str(e)[:200]}")

    # --- TEST B: SchemaAligner + smart_upsert ---
    print("\n>>> TEST B: SchemaAligner (sqlfunc) + smart_upsert (sqlfunc)")
    start_b = time.time()
    try:
        aligner = SchemaAligner('oracle')
        with engine.connect() as conn:
            df_b = aligner.align(conn, df, TABLE_NAME, truncate_strings=True)
        
        # Corrected signature: (engine, data, table_name, unique_constraint, update_fields)
        res = smart_upsert(engine, df_b, TABLE_NAME, unique_constraint=pk_cols, update_fields=list(df_b.columns))
        print(f"    SUCCESS! Rows loaded. Result: {res}. Time: {time.time() - start_b:.4f}s")
    except Exception as e:
        print(f"    FAILED: {str(e)[:200]}")

if __name__ == "__main__":
    run_ppl2()
