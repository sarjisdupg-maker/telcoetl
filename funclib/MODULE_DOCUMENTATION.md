# FuncLib Module Documentation

## Overview
FuncLib is a comprehensive SQLAlchemy-based data processing library designed for ETL operations, database management, and data quality assurance across multiple database platforms.

---

## Core Modules

### 1. `engine_manager.py`
**Purpose**: Database connection pooling, query execution, and audit logging

#### Strengths:
- Thread-safe connection pooling with automatic cleanup
- Built-in audit logging with rolling file system
- Buffered result handling prevents connection leaks
- Support for both engine and session contexts
- Automatic connection validation and retry logic

#### Weaknesses:
- Global state in registry could cause issues in multi-tenant apps
- Audit logging is file-based only (no database/remote logging)
- Limited connection pool configuration options
- No connection health monitoring

#### Use Cases:
- **ETL Pipelines**: Centralized database connection management
- **Data Processing**: Batch operations with connection reuse
- **Audit Requirements**: Applications needing query logging
- **Multi-database**: Applications connecting to multiple databases

#### Example:
```python
db_mgr = EngineManager.init('postgresql://user:pass@host/db', log_dir='logs')
result = db_mgr.exec('SELECT * FROM users WHERE active = :active', {'active': True})
```

---

### 2. `schema_manager.py`
**Purpose**: Database schema inspection, validation, and DDL operations

#### Strengths:
- Cross-database schema introspection
- Automatic column type detection and validation
- DDL generation for schema evolution
- Identity column detection across databases
- Constraint validation for upsert operations

#### Weaknesses:
- Limited to basic DDL operations
- No schema versioning or migration support
- Oracle-specific logic hardcoded in places
- No rollback mechanism for failed DDL

#### Use Cases:
- **Schema Evolution**: Automatic table structure updates
- **Data Validation**: Ensuring data matches schema constraints
- **Database Migration**: Cross-platform schema analysis
- **ETL Validation**: Pre-processing schema checks

#### Example:
```python
schema_mgr = SchemaManager(engine)
tables = schema_mgr.list_tables(pattern='user_.*')
details = schema_mgr.get_table_details('users')
```

---

### 3. `data_corrector.py`
**Purpose**: Unified ETL data sanitization, type coercion, and quality assurance

#### Strengths:
- Comprehensive data cleaning pipeline
- Outlier detection with multiple algorithms
- Type inference with database-specific mapping
- Decorator-based data processing
- Detailed reporting and error tracking

#### Weaknesses:
- High memory usage for large datasets
- Complex configuration with many parameters
- Oracle-centric design may not suit all databases
- Limited streaming/chunked processing

#### Use Cases:
- **Data Quality**: Cleaning messy data before database insertion
- **ETL Pipelines**: Automated data transformation
- **Data Migration**: Converting between different data formats
- **API Data Processing**: Sanitizing incoming data

#### Example:
```python
corrector = DataCorrector(engine, db_type='postgres')
clean_df = corrector.sanitize(raw_df, table='users', return_report=True)
```

---

### 4. `sql_builder.py`
**Purpose**: Dynamic SQL generation with security and cross-database support

#### Strengths:
- Thread-safe SQL generation
- Comprehensive WHERE clause building
- Cross-database dialect support
- SQL injection prevention
- Complex condition expression support

#### Weaknesses:
- Limited to basic CRUD operations
- No advanced SQL features (CTEs, window functions)
- Verbose API for complex queries
- Limited query optimization

#### Use Cases:
- **Dynamic Queries**: Building queries from user input
- **API Backends**: Generating database queries from REST parameters
- **Reporting Systems**: Flexible filtering and sorting
- **Data Export**: Parameterized data extraction

#### Example:
```python
sql = SQL('postgres')
query, params = sql.select('users', ['name', 'email'], 
                          conds=[('active', '=', True), ('age', '>', 18)])
```

---

### 5. `batch_executor.py`
**Purpose**: High-performance batch operations with fallback mechanisms

#### Strengths:
- Automatic chunking for large datasets
- Fallback to row-by-row processing on errors
- Transaction management
- Support for both engines and sessions
- Error isolation and reporting

#### Weaknesses:
- Limited to insert operations
- No batch update/delete support
- Memory intensive for large batches
- Limited error recovery strategies

#### Use Cases:
- **Bulk Data Loading**: High-volume data insertion
- **ETL Processing**: Batch data transformation
- **Data Migration**: Moving large datasets
- **API Bulk Operations**: Processing multiple records

#### Example:
```python
executor = BatchExecutor(engine, batch_size=5000)
rows_inserted = executor.execute_batch(insert_sql, data_records)
```

---

### 6. `tosql.py`
**Purpose**: Advanced DataFrame-to-database operations with schema evolution

#### Strengths:
- Automatic type inference and conversion
- Schema evolution (add columns, alter types)
- Bulk operations (insert, update, upsert)
- Cross-database compatibility
- Data validation and correction

#### Weaknesses:
- Complex API with many parameters
- Heavy memory usage for type inference
- Limited streaming support
- Oracle-specific optimizations may not apply elsewhere

#### Use Cases:
- **Data Loading**: DataFrame to database with schema management
- **ETL Endpoints**: Processing structured data files
- **Data Synchronization**: Keeping databases in sync
- **Analytics Pipelines**: Loading processed data

#### Example:
```python
tosql = ToSQL(connection, server='postgres')
tosql.upsert(df, 'users', unique_constrain=['email'])
```

---

### 7. `proc_ddl.py`
**Purpose**: DDL generation from DataFrames with cross-database support

#### Strengths:
- Automatic DDL generation from data
- Cross-database type mapping
- Constraint generation (PK, FK, unique)
- Autoincrement handling per database
- JSON schema export

#### Weaknesses:
- Limited DDL customization options
- No index generation
- Basic constraint support only
- Oracle identifier length limitations

#### Use Cases:
- **Rapid Prototyping**: Quick table creation from data
- **Data Modeling**: Generating schemas from samples
- **Migration Tools**: Cross-database schema conversion
- **Documentation**: Schema metadata generation

#### Example:
```python
ddl, metadata = df_ddl(df, 'users', server='postgres', 
                       pk='id', unique=['email'])
```

---

### 8. `cast_df.py`
**Purpose**: Intelligent DataFrame type casting and data cleaning

#### Strengths:
- Automatic type detection from samples
- Configurable sampling strategies
- Outlier handling integration
- Minimal dependencies
- Performance optimized

#### Weaknesses:
- Limited to basic data types
- No custom type handlers
- Sampling may miss edge cases
- Limited datetime format support

#### Use Cases:
- **Data Preprocessing**: Cleaning raw data files
- **Type Inference**: Automatic schema detection
- **Data Quality**: Standardizing mixed-type columns
- **ETL Input**: Preparing data for processing

#### Example:
```python
clean_df = cast_df(raw_df, dtype={'date_col': 'datetime64[ns]'})
```

---

### 9. `data_profile.py`
**Purpose**: Data profiling, sampling, and primary key generation

#### Strengths:
- Comprehensive data profiling
- Intelligent primary key generation
- Balanced sampling strategies
- ETL-optimized metadata
- Configurable thresholds

#### Weaknesses:
- Limited to basic statistics
- No advanced profiling (correlations, distributions)
- Memory intensive for large datasets
- Simple PK generation logic

#### Use Cases:
- **Data Discovery**: Understanding new datasets
- **ETL Planning**: Determining processing strategies
- **Quality Assessment**: Data completeness analysis
- **Schema Design**: Identifying key candidates

#### Example:
```python
profile = profile_dataframe(df)
sampled_df, metadata = sample_dispatcher(df, percent=10)
df_with_pk, pk_name, pk_meta = get_pk(df, profile)
```

---

### 10. `connection_manager.py`
**Purpose**: Database engine creation and driver validation

#### Strengths:
- Automatic driver detection and validation
- Helpful error messages for missing drivers
- Oracle batch size optimization
- Database type normalization
- Clean separation of concerns

#### Weaknesses:
- Limited to basic connection creation
- No connection pooling configuration
- No retry logic
- Limited database support

#### Use Cases:
- **Application Startup**: Database connection initialization
- **Multi-database**: Supporting different database types
- **Error Handling**: User-friendly database setup
- **Development**: Quick database connections

#### Example:
```python
engine = ConnectionManager.create_engine_with_validation(
    'postgresql://user:pass@host/db'
)
db_type = ConnectionManager.get_db_type(engine)
```

---

## Support Modules

### 11. `crudfunc.py`
**Purpose**: Modular SQL generation helpers for CRUD operations

#### Strengths:
- Database-specific SQL generation
- Parameterized query building
- Batch operation support
- Clean function-based API

#### Weaknesses:
- Limited to basic CRUD
- No query optimization
- Verbose for complex operations

### 12. `identifier_utils.py`, `type_converter.py`, etc.
**Purpose**: Utility functions for specific tasks

#### Strengths:
- Focused, single-purpose functions
- Reusable across modules
- Well-tested common operations

#### Weaknesses:
- Scattered functionality
- Limited documentation
- Inconsistent APIs

---

## Legacy Modules (`legacy/`)

### `sanitizer.py`, `outliers.py`, etc.
**Purpose**: Previous versions of core functionality

#### Note:
These modules are maintained for backward compatibility but should not be used in new projects. Use the newer equivalents in the main package.

---

## Recommendations

### For New Projects:
1. **Start with**: `engine_manager.py` + `schema_manager.py`
2. **Data Processing**: `data_corrector.py` + `cast_df.py`
3. **Bulk Operations**: `batch_executor.py` + `tosql.py`

### For ETL Pipelines:
1. **Connection Management**: `engine_manager.py`
2. **Data Quality**: `data_corrector.py`
3. **Schema Evolution**: `tosql.py`
4. **Profiling**: `data_profile.py`

### For API Backends:
1. **Dynamic Queries**: `sql_builder.py`
2. **Connection Pooling**: `engine_manager.py`
3. **Data Validation**: `data_corrector.py`

### Performance Considerations:
- Use `batch_executor.py` for large datasets (>10K rows)
- Enable chunking in `tosql.py` for memory efficiency
- Use sampling in `data_profile.py` for large datasets
- Consider connection pooling for high-concurrency applications

### Security Notes:
- All modules include SQL injection prevention
- Use parameterized queries throughout
- Validate input data before processing
- Consider additional security review for production use