# Active ETL Pipeline

Unified production-ready ETL pipeline for Oracle and other SQL databases.

## Components

- `active/config.py`: Database connection and strategy configuration.
- `active/pipeline.py`: Core logic for state detection (Ingest vs Sync) and execution.
- `ppl.py`: CLI entry point.

## Usage

Run the pipeline from the root directory:

```bash
python ppl.py --file your_data.csv --table TARGET_TABLE --strategy [MODERN|LEGACY]
```

## Features

- **Auto-Ingestion**: Automatically creates tables with inferred types and Primary Keys if they don't exist.
- **Sync Mode**: Automatically adds missing columns to existing tables and performs upserts.
- **Oracle Robustness**: Handles reserved keywords (e.g., `USER`) via automated quoting and manages Oracle-specific type mappings.
- **Strategies**:
  - `LEGACY`: High-performance bulk `MERGE` operation.
  - `MODERN`: Row-by-row processing with precise row-level tracking and strict alignment.

## Batch Processing

You can process an entire folder of CSV files at once using `ppl_batch.py`. This script will look for a `config.yml` file in the `csv/` folder for table-specific overrides (like Primary Keys or Data Types).

```bash
python ppl_batch.py --dir folder_path --strategy [MODERN|LEGACY]
```

### Configuration Override (`csv/config.yml`)

The pipeline respects custom settings provided in the YAML:

```yaml
table_name:
  pk: [col1, col2]
  dtypes:
    col_name: str
```
