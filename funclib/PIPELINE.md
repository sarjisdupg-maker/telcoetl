# ETL Pipeline Architecture

This document describes how to chain the `funclib` modules into a cohesive ETL pipeline.

---

## Module Roles

```
┌─────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│ data_profile.py │───▶│ data_corrector.py│───▶│ schema_inspector │
│ (Profile Data)  │    │ (Sanitize/Clean) │    │ (Sync Schema)    │
└─────────────────┘    └──────────────────┘    └──────────────────┘
                                                        │
         ┌──────────────────────────────────────────────┘
         ▼
┌──────────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│ sql_mutation_harness │───▶│ batch_executor  │───▶│ audit_logger    │
│ (Pre-ETL Validator)  │    │ (Chunked Write) │    │ (Log Operation) │
└──────────────────────┘    └─────────────────┘    └─────────────────┘
```

| Module | Purpose |
|:---|:---|
| `connection_manager.py` | Engine creation with driver validation |
| `data_profile.py` | Profile incoming data: types, nulls, uniqueness |
| `data_corrector.py` | Schema-aware sanitization & type coercion |
| `schema_inspector.py` | Inspect/modify DB schema (add columns, alter types) |
| **`sql_mutation_harness.py`** | **Pre-ETL Gate:** Deterministic write validation |
| `batch_executor.py` | Execute with chunking and fallback |
| `sql_builder.py` | Build SELECT/INSERT/UPDATE/UPSERT statements |
| `audit_logger.py` | Rotating file-based audit trail |

---

## Full Pipeline Example

```python
from funclib.connection_manager import ConnectionManager
from funclib.data_profile import profile_dataframe, get_pk
from funclib.data_corrector import DataCorrector
from funclib.schema_inspector import SchemaInspector
from funclib.sql_mutation_harness import MutationHarness
from funclib.batch_executor import BatchExecutor
from funclib.audit_logger import AuditLogger
import time

# ─────────────────────────────────────────────────────────
# 1. SETUP
# ─────────────────────────────────────────────────────────
engine = ConnectionManager.create_engine_with_validation(
    "oracle+oracledb://user:pass@host:1521/service"
)
corrector = DataCorrector(engine, db_type='oracle', failure_threshold=0.05)
inspector = SchemaInspector()
executor = BatchExecutor(engine, batch_size=1000)
auditor = AuditLogger("./etl_audit.log")

# ─────────────────────────────────────────────────────────
# 2. PROFILE (Understand incoming data)
# ─────────────────────────────────────────────────────────
profile = profile_dataframe(raw_df)
df_with_pk, pk_col, pk_meta = get_pk(raw_df, profile)

# ─────────────────────────────────────────────────────────
# 3. SANITIZE (Clean & coerce to schema)
# ─────────────────────────────────────────────────────────
clean_df, report, quarantine = corrector.sanitize(
    df_with_pk, 
    table='TARGET_TABLE',
    schema='HR',
    return_report=True
)

# ─────────────────────────────────────────────────────────
# 4. SCHEMA SYNC (Add missing columns if needed)
# ─────────────────────────────────────────────────────────
def execute_sql(sql):
    with engine.begin() as conn:
        conn.execute(sql)

aligned_df = corrector.map_alter_filter_column(
    clean_df,
    table='TARGET_TABLE',
    schema='HR',
    execute_fn=execute_sql,
    quote_fn=lambda x: f'"{x}"'
)

# ─────────────────────────────────────────────────────────
# 5. VALIDATE (Pre-ETL Gate)
# ─────────────────────────────────────────────────────────
# Verify that writes act exactly as expected before committing fully
from sqlalchemy import MetaData
metadata = MetaData()
metadata.reflect(bind=engine, schema='HR', only=['TARGET_TABLE'])
table_obj = metadata.tables['HR.TARGET_TABLE']

harness = MutationHarness(engine, table_obj, pk_columns=[pk_col], sample_size=20)
result = harness.validate(aligned_df, operations=['insert', 'upsert'])

if not result.passed:
    print(f"FATAL: Validation failed with {len(result.errors)} errors.")
    # Log errors and HALT pipeline
    auditor.log_operation('VALIDATE', 'TARGET_TABLE', 0, 0, f'FAIL: {result.errors[0]}')
    raise RuntimeError("Pre-ETL Validation Failed")

print("Validation PASSED. Proceeding to write.")

# ─────────────────────────────────────────────────────────
# 6. WRITE (Batch insert with fallback)
# ─────────────────────────────────────────────────────────
start = time.time()
rows_inserted = executor.batch_insert(aligned_df, table_obj)
duration = time.time() - start

# ─────────────────────────────────────────────────────────
# 7. AUDIT (Log for traceability)
# ─────────────────────────────────────────────────────────
auditor.log_operation('INSERT', 'TARGET_TABLE', rows_inserted, duration, 'OK')
```

---

## Best Practices

1. **Profile First**: Always run `profile_dataframe()` to understand nulls and types
2. **Set Thresholds**: Use `failure_threshold=0.05` to allow 5% coercion failures
3. **Validate Writes**: Run `MutationHarness.validate()` on a sample to catch dialect issues or trigger side-effects early.
4. **Use Quarantine**: Enable `return_report=True` to capture failed rows
5. **Batch Writes**: Default to 1000 rows per batch (Oracle bind limit)
