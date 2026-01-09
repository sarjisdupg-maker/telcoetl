import os
import sys
import time
import pandas as pd
import numpy as np
import datetime as dt
from sqlalchemy import create_engine, text, MetaData, Table, Column, Integer, String, Float, DateTime, BigInteger, inspect
import logging

# Set up logging
logging.basicConfig(level=logging.ERROR)
sys.path.append(os.getcwd())

# Import candidates
try:
    from funclib.data_corrector import DataCorrector
    from legacy.corrector import DataCorrector as LegacyCorrector
    from sqlfunc.uni_corrector import SchemaAligner
    from funclib.tosql import ToSQL, DatabaseServer
    from sqlfunc.smart_upsert import smart_upsert
    from sqlfunc.upsert import upsert_bulk
    from sqlfunc.sql_connect import SqlConnect
except ImportError as e:
    print(f"Import failed: {e}")
    sys.exit(1)

# --- Configuration ---
ORACLE_URL = "oracle+oracledb://akomi:omi2omi1@localhost:1521/?service_name=XEPDB1"
TABLE_PREFIX = "BENCH_"

# --- Data Generation Sets ---
def generate_set_1(rows=500):
    """Set 1: Baseline Clean - 500 rows, valid types, no nulls."""
    data = {
        'id': np.arange(rows),
        'name': [f"Name_{i}" for i in range(rows)],
        'age': np.random.randint(20, 70, size=rows),
        'score': np.random.uniform(50, 100, size=rows),
        'joined_date': [dt.datetime(2020, 1, 1) + dt.timedelta(days=i) for i in range(rows)],
        'active': np.random.choice([0, 1], size=rows)
    }
    return pd.DataFrame(data)

def generate_set_2(rows=2000):
    """Set 2: Type Chaos - 2,000 rows, 'N/A' strings in numbers, boolean strings."""
    data = {
        'id': np.arange(rows),
        'name': [f" Name_{i} " for i in range(rows)],
        'age': [str(np.random.randint(20, 80)) if i % 10 != 0 else "N/A" for i in range(rows)],
        'score': [str(np.random.uniform(0, 100)) if i % 15 != 0 else "ERROR" for i in range(rows)],
        'joined_date': [dt.datetime(2021, 1, 1) + dt.timedelta(days=i) for i in range(rows)],
        'active': np.random.choice(["true", "false", "1", "0", "Yes", "No"], size=rows)
    }
    return pd.DataFrame(data)

def generate_set_3(rows=5000):
    """Set 3: Null Heavy - 5,000 rows, 40% null values."""
    df = generate_set_1(rows)
    for col in ['name', 'age', 'score', 'joined_date', 'active']:
        mask = np.random.random(rows) < 0.4
        df.loc[mask, col] = None
    return df

def generate_set_4(rows=10000):
    """Set 4: Date Variant - 10,000 rows, mixed date formats."""
    df = generate_set_1(rows)
    formats = ["%Y-%m-%d", "%Y/%m/%d", "%d-%m-%Y"] # Oracle usually likes specific formats but we test correction
    def rand_date(i):
        d = dt.datetime(2019, 1, 1) + dt.timedelta(days=i % 1000)
        fmt = formats[i % len(formats)]
        return d.strftime(fmt)
    df['joined_date'] = [rand_date(i) for i in range(rows)]
    return df

def generate_set_5(rows=25000):
    """Set 5: Scale Stress - 25,000 rows, mostly clean high volume."""
    return generate_set_1(rows)

DATA_SETS = {
    "Set 1: Baseline": generate_set_1,
    "Set 2: Type Chaos": generate_set_2,
    "Set 3: Null Heavy": generate_set_3,
    "Set 4: Date Variant": generate_set_4,
    "Set 5: Scale Stress": generate_set_5
}

def setup_oracle_table(engine, table_name):
    metadata = MetaData()
    # Oracle: Use BigInteger for safe ID, String for names, Float for score
    # We define table strictly to test how modules ALIGN to it.
    Table(
        table_name, metadata,
        Column('id', BigInteger, primary_key=True),
        Column('name', String(200)),
        Column('age', Integer),
        Column('score', Float),
        Column('joined_date', DateTime),
        Column('active', Integer) # Oracle doesn't have native bool, usually 0/1
    )
    with engine.begin() as conn:
        try:
            conn.execute(text(f"DROP TABLE {table_name} CASCADE CONSTRAINTS")) # Clean start
        except Exception:
            pass
        metadata.create_all(conn)

def run_oracle_benchmark():
    engine = create_engine(ORACLE_URL)
    results_md = "# Oracle Benchmark Results\n\n"
    
    for set_name, gen_func in DATA_SETS.items():
        print(f"\n>>> Running {set_name}...")
        df = gen_func()
        table_name = f"{TABLE_PREFIX}{set_name.split(':')[0].replace(' ', '_').upper()}"
        
        try:
            setup_oracle_table(engine, table_name)
        except Exception as e:
            print(f"Setup failed for {table_name}: {e}")
            continue

        results_md += f"### {set_name} ({len(df)} rows)\n"
        results_md += "| Implementation | Phase | Time (s) | Status |\n"
        results_md += "| --- | --- | --- | --- |\n"

        # Candidates to test
        # 1. SchemaAligner (Data Correction)
        aligner = SchemaAligner(db_type='oracle')
        start = time.time()
        try:
            with engine.connect() as conn:
                aligner.align(conn, df, table=table_name)
            status = "SUCCESS"
            elapsed = f"{time.time() - start:.4f}"
        except Exception as e:
            status = f"FAILED: {str(e)[:50]}..."
            elapsed = "-"
        results_md += f"| SchemaAligner | Correction | {elapsed} | {status} |\n"

        # 1.5. LegacyCorrector
        l_corrector = LegacyCorrector(engine)
        start = time.time()
        try:
            l_corrector.sanitize(df, table=table_name)
            status = "SUCCESS"
            elapsed = f"{time.time() - start:.4f}"
        except Exception as e:
            status = f"FAILED: {str(e)[:50]}..."
            elapsed = "-"
        results_md += f"| LegacyCorrector | Correction | {elapsed} | {status} |\n"

        # 2. upsert_bulk (Loading - 1000 row sample for speed check or full set)
        sample_size = min(1000, len(df))
        df_upsert = df.head(sample_size).copy()
        start = time.time()
        try:
            # Oracle upsert_bulk uses MERGE
            q, p = upsert_bulk(table_name, df_upsert.to_dict(orient='records'), ['id'], 'oracle')
            with engine.begin() as conn:
                conn.execute(text(q), p)
            status = "SUCCESS"
            elapsed = f"{time.time() - start:.4f}"
        except Exception as e:
            status = f"FAILED: {str(e)[:50]}..."
            elapsed = "-"
        results_md += f"| upsert_bulk | Upsert ({sample_size}) | {elapsed} | {status} |\n"
        
        # 3. smart_upsert
        start = time.time()
        try:
            # We use a smaller subset for smart_upsert if it's too slow on large sets
            smart_sample = min(200, len(df))
            smart_upsert(engine, df.head(smart_sample), table_name, ['id'], ['name', 'score'])
            status = "SUCCESS"
            elapsed = f"{time.time() - start:.4f}"
        except Exception as e:
            status = f"FAILED: {str(e)[:50]}..."
            elapsed = "-"
        results_md += f"| smart_upsert | Upsert ({smart_sample}) | {elapsed} | {status} |\n"

        results_md += "\n"

    with open("oracle_benchmark_results.md", "w") as f:
        f.write(results_md)
        f.write("\n\nAnalyzed at: " + time.strftime("%Y-%m-%d %H:%M:%S") + "\n")
    
    print("\nOracle Benchmark Complete. Results saved to oracle_benchmark_results.md")

if __name__ == "__main__":
    run_oracle_benchmark()
