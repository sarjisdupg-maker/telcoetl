# TelcoETL: High-Performance Oracle ETL Pipeline

TelcoETL is a robust, production-ready ETL framework designed specifically for ingesting large-scale Telecom datasets into Oracle databases. It balances high-performance bulk operations with modern, safe validation strategies.

## Key Features

- Professional Unified CLI: A single entry point (cli.py) for all operations, powered by click.
- Interactive Windows Starter: A menu-driven start_etl.bat for users who prefer a non-command-line interface.
- Dynamic Schema Management:
  - Auto-Discovery: Automatically identifies Primary Keys and data types during ingestion.
  - Dynamic Configuration: Automatically updates csv/config.yml with detected metadata to ensure consistent future runs.
  - State Detection: Intelligent switching between "Ingest New" and "Sync Existing" modes.
- Oracle-First Architecture:
  - Automated quoting for Oracle reserved keywords (e.g., USER).
  - Robust handling of case-sensitive identifiers and Oracle-specific data mappings.
- Dual Processing Strategies:
  - LEGACY: Optimized for speed using bulk MERGE operations, ideal for multi-million row datasets.
  - MODERN: Focuses on data integrity with row-by-row validation, precise tracking, and SchemaAligner protection.

## System Architecture and Workflow

```mermaid
graph TD
    User([User / RPA Script]) -->|CLI| CLI[cli.py]
    User -->|Interactive| BAT[start_etl.bat]
    
    CLI --> PIPE[pipeline.py]
    BAT --> CLI
    
    subgraph "Core Orchestration"
        PIPE --> CFG{Config exists?}
        CFG -->|Yes| LOAD_CFG[Load dtypes/PK]
        CFG -->|No| AUTO_PROFILE[funclib: profile_dataframe]
        AUTO_PROFILE --> SAVE_CFG[Update config.yml]
    end

    subgraph "Execution Layer"
        PIPE -->|Table State| STATE{Table exists?}
        STATE -->|No| INGEST[Handle New Table: DDL + Ingest]
        STATE -->|Yes| SYNC[Handle Existing: Align + Sync]
        
        INGEST --> STRAT{Strategy?}
        SYNC --> STRAT
        
        STRAT -->|LEGACY| BULK[sqlfunc: upsert_bulk]
        STRAT -->|MODERN| SMART[sqlfunc: smart_upsert]
    end

    BULK --> DB[(Oracle DB)]
    SMART --> DB
```

## Why TelcoETL?

Developed to solve specific challenges in high-frequency Telecom environments:

- Intermediate Observability: In RPA and automated workflows, intermediate data is often lost or hidden on remote servers. TelcoETL dumps this "middle-process" data into queryable tables, enabling remote inspection and deep troubleshooting without server logins.
- Zero-Schema Development: Relieves developers from the burden of writing DDL for every new data source. "Design once, run anywhere"—the pipeline handles the schema so you can focus on the logic.
- Automated SFTP Pipelines: Ideal for 15-minute interval processing where multiple devices dump concurrent data streams that need immediate, structured ingestion.

## Installation

Ensure you have Python 3.8+ installed. Install the required dependencies:

```bash
pip install pandas sqlalchemy oracledb PyYAML click
```

## How to Use

### 1. The Easy Way (Windows Interactive)

Double-click start_etl.bat. This will guide you through:

- Selecting Single File or Batch mode.
- Providing paths and table names.
- Choosing the processing strategy.

### 2. The Professional Way (CLI)

Use cli.py for advanced automation and scripting.

#### Process a Single File

```bash
python cli.py single --file csv/data.csv --table TARGET_TABLE --strategy MODERN
```

#### Process a Directory in Batch

```bash
python cli.py batch --dir csv/ --strategy LEGACY
```

## Configuration (csv/config.yml)

The pipeline allows for fine-grained control via a YAML configuration file. If a file is processed for the first time, the pipeline will populate this file automatically.

```yaml
TABLE_NAME:
  pk: [ID_COL1, ID_COL2]  # Detected or manual PK
  operation: upsert        # 'upsert' or 'insert'
  dtypes:                 # Explicit type overrides
    STATUS_CODE: str
```

## Technical Project Structure

### 1. Production Layer (active/)

The core orchestration layer that defines the user interface and high-level logic.

- pipeline.py
  - ETLPipeline (Class): Coordinates state detection and execution.
  - run(): Entry point for processing a specific CSV.
  - _handle_new_table(): Orchestrates DDL generation and initial data load.
  - _handle_existing_table(): Manages schema alignment and adds missing columns.
- batch_runner.py
  - run_batch(): Iterates through directories, applying config.yml settings.
- config.py: Central storage for Oracle credentials and default operational parameters.

### 2. Analytical Library (funclib/)

Specialized tools for data discovery and schema generation.

- data_profile.py
  - profile_dataframe(): Generates metadata and uniqueness statistics.
  - get_pk(): Sophisticated algorithm to identify or synthesize Primary Keys.
- proc_ddl.py
  - df_ddl(): Converts DataFrame schemas to SQL DDL with automated Oracle reserved keyword quoting.
- schema_manager.py
  - SchemaManager (Class): High-level API for inspecting tables and altering schemas (e.g., add_column).

### 3. Database Utility Layer (sqlfunc/)

Low-level drivers and data correction utilities.

- cast_df.py
  - cast_df(): Robust type-coercion engine using regex patterns and sampling.
- uni_corrector.py
  - SchemaAligner (Class): Ensures incoming DataFrames match the target table's strict types.
- smart_upsert.py
  - smart_upsert(): Row-by-row upsert logic with detailed conflict management.
- upsert.py
  - upsert_bulk(): Generates High-performance Oracle MERGE statements for Legacy mode.
- sql_connect.py
  - SqlConnect (Class): Centralized SQLAlchemy engine manager.

---
Developed for efficient Telecom Data Engineering.
