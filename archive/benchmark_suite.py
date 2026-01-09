import os
import sys
import time
import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text, MetaData, Table, Column, Integer, String, Float, DateTime, Boolean, inspect
import logging

# Set up logging for benchmarking
logging.basicConfig(level=logging.ERROR)

# Ensure root is in path
sys.path.append(os.getcwd())

# Import candidates
try:
    from funclib.data_corrector import DataCorrector
    from legacy.corrector import DataCorrector as LegacyCorrector
    from sqlfunc.uni_corrector import SchemaAligner
    from funclib.tosql import ToSQL, DatabaseServer
    from sqlfunc.crud import sqlite_upsert
    from sqlfunc.smart_upsert import smart_upsert
    from sqlfunc.upsert import upsert_bulk
    from sqlfunc.sql_connect import SqlConnect
except ImportError as e:
    print(f"Import failed: {e}")
    sys.exit(1)

# --- Configuration ---
DB_PATH = "benchmark.db"
TABLE_NAME = "benchmark_table"
DB_URL = f"sqlite:///{DB_PATH}"

# --- Data Generation ---
def generate_benchmark_data(rows=10000):
    np.random.seed(42)
    data = {
        'id': np.arange(rows),
        'name': [f" Name_{i} " if i % 10 == 0 else f"Name_{i}" for i in range(rows)], # Some with spaces
        'age': [np.random.randint(18, 100) if i % 20 != 0 else "N/A" for i in range(rows)], # Mixed types
        'score': [np.random.uniform(0, 100) if i % 15 != 0 else None for i in range(rows)], # Nulls
        'joined_date': [pd.Timestamp('2020-01-01') + pd.Timedelta(days=np.random.randint(0, 1000)) if i % 25 != 0 else "2020/01/01" for i in range(rows)],
        'active': [np.random.choice(["true", "false", 1, 0, "1", "0"]) for i in range(rows)]
    }
    return pd.DataFrame(data)

def setup_db():
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    engine = create_engine(DB_URL)
    metadata = MetaData()
    Table(
        TABLE_NAME, metadata,
        Column('id', Integer, primary_key=True),
        Column('name', String(100)),
        Column('age', Integer),
        Column('score', Float),
        Column('joined_date', DateTime),
        Column('active', Boolean)
    )
    metadata.create_all(engine)
    return engine

# --- Benchmark Correction ---
def benchmark_correction(df, engine):
    print("\n--- Benchmarking Data Correction ---")
    results = {}

    # 1. DataCorrector
    corrector = DataCorrector(engine, db_type='sqlite')
    start = time.time()
    try:
        clean_df_1 = corrector.sanitize(df, table=TABLE_NAME)
        results['DataCorrector (funclib)'] = time.time() - start
    except Exception as e:
        results['DataCorrector (funclib)'] = f"Failed: {e}"

    # 2. SchemaAligner
    aligner = SchemaAligner(db_type='sqlite')
    start = time.time()
    try:
        with engine.connect() as conn:
            clean_df_2 = aligner.align(conn, df, table=TABLE_NAME)
        results['SchemaAligner (sqlfunc)'] = time.time() - start
    except Exception as e:
        results['SchemaAligner (sqlfunc)'] = f"Failed: {e}"

    # 3. LegacyCorrector
    l_corrector = LegacyCorrector(engine)
    start = time.time()
    try:
        clean_df_l = l_corrector.sanitize(df, table=TABLE_NAME)
        results['LegacyCorrector (legacy)'] = time.time() - start
    except Exception as e:
        results['LegacyCorrector (legacy)'] = f"Failed: {e}"

    # 4. ToSQL.correct_data (Wrapper)
    tosql = ToSQL(engine, server='sqlite')
    start = time.time()
    try:
        # ToSQL.correct_data is row-based, we'll apply it
        clean_df_3 = df.apply(lambda r: tosql.correct_data(r) or r, axis=1)
        results['ToSQL.correct_data (funclib)'] = time.time() - start
    except Exception as e:
        results['ToSQL.correct_data (funclib)'] = f"Failed: {e}"

    for k, v in results.items():
        print(f"{k}: {v:.4f}s" if isinstance(v, float) else f"{k}: {v}")
    
    return results

# --- Benchmark Upsert ---
def benchmark_upsert(df, engine):
    print("\n--- Benchmarking Upsert Operations (1000 rows) ---")
    df_sample = df.head(1000).copy()
    # Ensure ID doesn't conflict for sequential tests if needed, 
    # but we want to test conflicting upserts too.
    
    results = {}

    # 1. ToSQL.upsert
    tosql = ToSQL(engine, server='sqlite')
    start = time.time()
    try:
        tosql.upsert(df_sample, TABLE_NAME, unique_constrain='id')
        results['ToSQL.upsert (funclib)'] = time.time() - start
    except Exception as e:
        results['ToSQL.upsert (funclib)'] = f"Failed: {e}"

    # 2. crud.sqlite_upsert
    start = time.time()
    try:
        sqlite_upsert(engine, df_sample, TABLE_NAME, constrain=['id'])
        results['sqlite_upsert (sqlfunc)'] = time.time() - start
    except Exception as e:
        results['sqlite_upsert (sqlfunc)'] = f"Failed: {e}"

    # 3. smart_upsert
    start = time.time()
    try:
        smart_upsert(engine, df_sample, TABLE_NAME, unique_constraint=['id'], update_fields=['name', 'score'])
        results['smart_upsert (sqlfunc)'] = time.time() - start
    except Exception as e:
        results['smart_upsert (sqlfunc)'] = f"Failed: {e}"

    # 4. upsert_bulk
    from sqlfunc.alclib import Alchemy
    sql_conn = SqlConnect(server='sqlite', database=DB_PATH)
    alc = Alchemy(sql_conn, server='sqlite')
    start = time.time()
    try:
        # upsert_bulk is used via Alchemy class usually or standalone
        # standalone returns query and params
        q, p = upsert_bulk(TABLE_NAME, df_sample.to_dict(orient='records'), ['id'], 'sqlite')
        with engine.begin() as conn:
            conn.execute(text(q), p)
        results['upsert_bulk (sqlfunc)'] = time.time() - start
    except Exception as e:
        results['upsert_bulk (sqlfunc)'] = f"Failed: {e}"

    for k, v in results.items():
        print(f"{k}: {v:.4f}s" if isinstance(v, float) else f"{k}: {v}")
    
    return results

if __name__ == "__main__":
    df = generate_benchmark_data(10000)
    engine = setup_db()
    
    corr_results = benchmark_correction(df, engine)
    upsert_results = benchmark_upsert(df, engine)
    
    # Save results to markdown
    with open("benchmark_results.md", "w") as f:
        f.write("# Benchmark Results\n\n")
        f.write("## Data Correction (10,000 rows)\n")
        f.write("| Implementation | Time (s) |\n")
        f.write("| --- | --- |\n")
        for k, v in corr_results.items():
            val = f"{v:.4f}" if isinstance(v, float) else v
            f.write(f"| {k} | {val} |\n")
            
        f.write("\n## Upsert Operations (1,000 rows)\n")
        f.write("| Implementation | Time (s) |\n")
        f.write("| --- | --- |\n")
        for k, v in upsert_results.items():
            val = f"{v:.4f}" if isinstance(v, float) else v
            f.write(f"| {k} | {val} |\n")
        
        f.write("\n\nAnalyzed at: " + time.strftime("%Y-%m-%d %H:%M:%S") + "\n")
