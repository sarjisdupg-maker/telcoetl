# DataCorrector Module

A unified ETL data sanitizer for schema-aware type coercion, outlier handling, and DDL evolution.

---

## Quick Start

```python
from sqlalchemy import create_engine
from funclib.data_corrector import DataCorrector

engine = create_engine("oracle+oracledb://user:pass@host:1521/service")
corrector = DataCorrector(engine, db_type='oracle')
```

---

## Core API

### `sanitize(data, table, schema=None, return_report=False)`

Coerces a DataFrame to match the target table's schema.

```python
clean_df = corrector.sanitize(raw_df, table='USERS', schema='HR')

# With report
clean_df, report, quarantine = corrector.sanitize(raw_df, table='USERS', return_report=True)
print(report.summary())
```

### `handle_outliers(df, columns)`

Removes rows with outliers (IQR method) or non-numeric values.

```python
cleaned = corrector.handle_outliers(df, columns=['AMOUNT', 'SCORE'])
```

### `map_alter_filter_column(df, table, execute_fn, quote_fn)`

Adds missing columns to DB table (schema evolution).

```python
aligned_df = corrector.map_alter_filter_column(
    df, table='USERS', 
    execute_fn=lambda sql: conn.execute(sql),
    quote_fn=lambda x: f'"{x}"'
)
```

---

## Decorators

### `@sanitize_output` – Clean function return values

```python
from funclib.data_corrector import sanitize_output

@sanitize_output(corrector, table='USERS')
def fetch_users():
    return pd.read_csv('users.csv')
```

### `@sanitize_input` – Clean function arguments

```python
from funclib.data_corrector import sanitize_input

@sanitize_input(corrector, table='DATA', arg_name='df')
def process(df):
    return df.groupby('id').sum()
```

### `@with_outlier_handling` – Remove outliers before processing

```python
from funclib.data_corrector import with_outlier_handling

@with_outlier_handling(corrector, columns=['value'])
def analyze(df):
    return df.describe()
```

---

## Configuration

| Parameter | Default | Description |
|:---|:---:|:---|
| `engine` | `None` | SQLAlchemy engine for schema inspection |
| `db_type` | `'oracle'` | `oracle`, `mssql`, `postgres`, `sqlite` |
| `strict` | `False` | Raise on any coercion failure |
| `failure_threshold` | `0.0` | Max failure ratio before raising (e.g., `0.05` = 5%) |
| `col_map` | `{}` | `{'TABLE': {'logical_col': 'PHYSICAL_COL'}}` |

---

## Exceptions

| Exception | When Raised |
|:---|:---|
| `SchemaInspectionError` | Table not found or DB connection issue |
| `DataCoercionError` | Coercion failures exceed threshold (or `strict=True`) |
| `DataCorrectionError` | Base class for all module errors |

---

## Example Pipeline

```python
from funclib.data_corrector import DataCorrector, sanitize_output, with_outlier_handling

corrector = DataCorrector(engine, failure_threshold=0.05)

@sanitize_output(corrector, table='CLEAN_DATA')
@with_outlier_handling(corrector, columns=['amount'])
def etl_pipeline():
    df = pd.read_csv('raw.csv')
    df['amount'] = df['amount'].str.replace('$', '')
    return df

result = etl_pipeline()  # Returns sanitized, outlier-free DataFrame
```
