import pandas as pd
from sqlalchemy.types import INTEGER, TEXT, FLOAT, BOOLEAN, DATETIME
from sqlalchemy.types import TypeDecorator, INTEGER, TEXT, String
from typing import Dict, List, Any
from datetime import datetime
import re
import numpy as np
try:
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.preprocessing import LabelEncoder
    SKLEARN_AVAILABLE = True
except ImportError:
    SKLEARN_AVAILABLE = False
from sqlalchemy.dialects.postgresql import ARRAY, BIGINT, BIT, BOOLEAN, BYTEA, CHAR, CIDR, DATE, DOUBLE_PRECISION, ENUM, FLOAT, HSTORE, INET, INTEGER, INTERVAL, JSON, JSONB, MACADDR, MONEY, NUMERIC, OID, REAL, SMALLINT, TEXT, TIME, TIMESTAMP, UUID, VARCHAR, INT4RANGE, INT8RANGE, NUMRANGE, DATERANGE, TSRANGE, TSTZRANGE, TSVECTOR
from sqlalchemy.dialects.mysql import BIGINT, BINARY, BIT, BLOB, BOOLEAN, CHAR, DATE, DATETIME, DECIMAL, DOUBLE, ENUM, FLOAT, INTEGER, JSON, LONGBLOB, LONGTEXT, MEDIUMBLOB, MEDIUMINT, MEDIUMTEXT, NCHAR, NUMERIC, SET, SMALLINT, TEXT, TIME, TIMESTAMP, TINYBLOB, TINYINT, TINYTEXT, VARBINARY, VARCHAR, YEAR
import  datetime as dt

'''
dtype_trans
transform_dtypes(df, dtype_map=None)
cast_dataframe_columns(df, table, existing_columns, table_info=None) > returns df
df_to_table_datatype(param: pd.DataFrame, table_dtype: list) > returns df
def dict_to_table_datatype(param: Dict, table_dtype: List, fallback_to_custom: bool = True) > returns dict
auto_convert_dtypes_ml(df) > returns df

'''
# --- Cleaned & Refactored Dtype Mapping --- #
dtype_mapping = {
    ARRAY: list, BIGINT: int, BIT: bool, BOOLEAN: bool, BYTEA: bytes, CHAR: str, CIDR: str, DATE: 'datetime64[ns]', 
    DOUBLE_PRECISION: float, ENUM: 'category', FLOAT: float, HSTORE: dict, INET: str, INTEGER: int, INTERVAL: 'timedelta64[ns]', 
    JSON: dict, JSONB: dict, MACADDR: str, MONEY: float, NUMERIC: float, OID: int, REAL: float, SMALLINT: int, TEXT: str, 
    TIME: 'datetime64[ns]', TIMESTAMP: 'datetime64[ns]', UUID: str, VARCHAR: str, INT4RANGE: str, INT8RANGE: str, 
    NUMRANGE: str, DATERANGE: str, TSRANGE: str, TSTZRANGE: str, TSVECTOR: str,
    BINARY: bytes, BLOB: bytes, DATETIME: 'datetime64[ns]', DECIMAL: float, DOUBLE: float, LONGBLOB: bytes, LONGTEXT: str,
    MEDIUMBLOB: bytes, MEDIUMINT: int, MEDIUMTEXT: str, NCHAR: str, SET: 'category', TINYBLOB: bytes, TINYINT: int,
    TINYTEXT: str, VARBINARY: bytes, YEAR: int
}


def transform_dtypes(df: pd.DataFrame, dtype_map: Dict[str, str] = None):
    dtype_map = dtype_map or {}
    for col, override_type in dtype_map.items():
        if override_type:
            df[col] = pd.to_numeric(df[col], errors='coerce').astype(str(override_type)) # type: ignore

    object_cols = df.select_dtypes(include=['object']).columns
    for col in object_cols:
        if any(x in col.lower() for x in ['date', 'time', 'timestamp']):
            df[col] = pd.to_datetime(df[col], errors='coerce')
        elif df[col].str.replace('.', '', 1).str.isnumeric().all():
            df[col] = pd.to_numeric(df[col], errors='coerce')
        elif df[col].isin(['true', 'false', '1', '0']).all():
            df[col] = df[col].map({'true': True, 'false': False, '1': True, '0': False})
        else:
            df[col] = df[col].astype(str)
    return df


def df_to_table_datatype(df: pd.DataFrame, table_dtype: List[Dict]) -> pd.DataFrame:
    type_mapping = {
        INTEGER: 'int64',
        TEXT: 'object',
        FLOAT: 'float64',
        BOOLEAN: 'bool',
        DATETIME: 'datetime64[ns]'
    }
    for column in table_dtype:
        col_name = column['name']
        col_type = column['type']
        if col_name in df.columns:
            for sql_type, pandas_type in type_mapping.items():
                if isinstance(col_type, sql_type):
                    if pandas_type == 'object':
                        df[col_name] = df[col_name].astype(str)
                    elif pandas_type == 'datetime64[ns]':
                        df[col_name] = pd.to_datetime(df[col_name], errors='coerce')
                    else:
                        df[col_name] = pd.to_numeric(df[col_name], errors='coerce').astype(pandas_type)
    return df


def cast_dataframe_columns(df, table, existing_columns: List[str], table_info: List[Dict]) -> pd.DataFrame:
    if table_info is not None:
        df = df_to_table_datatype(df, table_info)

    for col in df.columns:
        if col in existing_columns:
            column_type = type(table.columns[col].type)
            if column_type in dtype_mapping:
                try:
                    df[col] = df[col].astype(dtype_mapping[column_type])
                except Exception as e:
                    print(f"Failed to convert column '{col}' to {dtype_mapping[column_type]}: {e}")
        else:
            df = df.drop(columns=[col])
            print(f"Dropped column '{col}' not in table.")
    return df


def create_table_query(server: str, table_name: str, columns_dict_or_df, primary_key: str = None, add_auto_incremental_column: str = None) -> str:
    SERVER_AUTO_INCREMENT = {
        'mysql': 'INTEGER AUTO_INCREMENT',
        'postgres': 'SERIAL',
        'sqlite': 'INTEGER PRIMARY KEY AUTOINCREMENT'
    }

    DATA_TYPE_MAPPING = {
        str: 'TEXT DEFAULT NULL',
        int: 'INTEGER DEFAULT NULL',
        float: 'REAL DEFAULT NULL',
        bool: {'postgres': 'BOOLEAN', 'default': 'INTEGER DEFAULT NULL'},
        dt.datetime: 'TIMESTAMP DEFAULT NULL',
        pd.Timestamp: 'TIMESTAMP DEFAULT NULL',
        dt.date: 'DATE DEFAULT NULL',
        dt.time: 'TIME DEFAULT NULL'
    }

    def check_datatype(d, server):
        # Handle type objects directly
        if d is str:
            return 'TEXT DEFAULT NULL'
        elif d is int:
            return 'INTEGER DEFAULT NULL'
        elif d is float:
            return 'REAL DEFAULT NULL'
        elif d is bool:
            return 'BOOLEAN DEFAULT NULL' if server == 'postgres' else 'INTEGER DEFAULT NULL'
        elif d is dt.datetime:
            return 'TIMESTAMP DEFAULT NULL'
        elif d is dt.date:
            return 'DATE DEFAULT NULL'
        elif d is dt.time:
            return 'TIME DEFAULT NULL'
        
        # Handle actual instances
        if isinstance(d, str):
            return 'TEXT DEFAULT NULL'
        elif isinstance(d, int) and not isinstance(d, bool):  # bool is subclass of int
            return 'INTEGER DEFAULT NULL'
        elif isinstance(d, float):
            return 'REAL DEFAULT NULL'
        elif isinstance(d, bool):
            return 'BOOLEAN DEFAULT NULL' if server == 'postgres' else 'INTEGER DEFAULT NULL'
        elif isinstance(d, dt.datetime):
            return 'TIMESTAMP DEFAULT NULL'
        elif isinstance(d, dt.date):
            return 'DATE DEFAULT NULL'
        elif isinstance(d, dt.time):
            return 'TIME DEFAULT NULL'
        
        # Handle pandas Timestamp safely
        try:
            if hasattr(pd, 'Timestamp') and isinstance(d, pd.Timestamp):
                return 'TIMESTAMP DEFAULT NULL'
        except:
            pass
        
        # Handle pandas Series
        if hasattr(d, 'dtype'):  # pandas Series
            try:
                if pd.api.types.is_string_dtype(d):
                    return 'TEXT DEFAULT NULL'
                elif pd.api.types.is_numeric_dtype(d):
                    return 'REAL DEFAULT NULL' if pd.api.types.is_float_dtype(d) else 'INTEGER DEFAULT NULL'
                elif pd.api.types.is_datetime64_any_dtype(d):
                    return 'TIMESTAMP DEFAULT NULL'
            except:
                pass
        
        return 'TEXT DEFAULT NULL'

    def extract_columns_from_df(df):
        return {column: df[column].dropna().iloc[0] if not df[column].dropna().empty else None for column in df.columns}

    def add_auto_increment_column(columns_dict, column_name, server):
        columns_dict[column_name] = SERVER_AUTO_INCREMENT.get(server, 'INTEGER AUTO_INCREMENT')
        return columns_dict

    def prepare_columns(columns_dict, server):
        columns = []
        for column_name, data_type in columns_dict.items():
            datatype = check_datatype(data_type, server)
            if server == 'mysql' and datatype == 'TEXT DEFAULT NULL':
                datatype = 'VARCHAR(255) DEFAULT NULL'
            columns.append(f"    {column_name} {datatype}")
        return columns

    columns_dict = extract_columns_from_df(columns_dict_or_df) if isinstance(columns_dict_or_df, pd.DataFrame) else columns_dict_or_df
    if add_auto_incremental_column:
        columns_dict = add_auto_increment_column(columns_dict, add_auto_incremental_column, server)

    columns = prepare_columns(columns_dict, server)
    if primary_key:
        if primary_key not in columns_dict:
            raise ValueError(f"Primary key '{primary_key}' not found in columns.")
        if not add_auto_incremental_column:
            columns.append(f"    PRIMARY KEY ({primary_key})")

    if server == 'oracle':
        query = f"CREATE TABLE {table_name} (" + ",\n".join(columns) + "\n)"
    else:
        query = f"CREATE TABLE IF NOT EXISTS {table_name} (" + ",\n".join(columns) + "\n);"
    return query.strip()


# ---------------------- dtype_dict_convert.py ---------------------------------- #
class CoercedInteger(TypeDecorator):
    """Custom SQLAlchemy Integer type with intelligent type coercion."""
    impl = INTEGER

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        
        try:
            if isinstance(value, (int, float)):
                return int(value)
            
            str_value = str(value).strip().replace(',', '').replace(' ', '')
            float_val = float(str_value)
            return int(float_val)
        
        except (ValueError, TypeError):
            return None

class CoercedText(TypeDecorator):
    """Custom SQLAlchemy Text type with robust string conversion."""
    impl = TEXT

    def __init__(self, max_length=None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.max_length = max_length

    def process_bind_param(self, value, dialect):
        # Convert ALL text columns to string, with optional length truncation
        if value is None:
            return None
        
        # Universal string conversion with type-agnostic approach
        str_value = str(value).strip()
        
        # Truncate if max_length is specified
        if self.max_length:
            str_value = str_value[:self.max_length]
        
        return str_value if str_value else None

def parse_datetime(value):
    """
    Flexible datetime parsing with multiple format support.
    
    Examples:
        >>> parse_datetime('2024-10-01 19:20')
        '2024-10-01 19:20'
        >>> parse_datetime('2024/10/01')
        '2024-10-01 00:00'
        >>> parse_datetime('202410011920')
        '2024-10-01 19:20'
    """
    if value is None:
        return None
    
    # Convert input to string and remove any extra whitespace
    str_value = str(value).strip()
    
    # Define parsing formats
    formats = [
        '%Y-%m-%d %H:%M',    # '2024-10-01 19:20'
        '%Y%m%d%H%M',        # '202410011920'
        '%Y-%m-%d',          # '2024-10-01'
        '%Y%m%d',            # '20241001'
        '%Y/%m/%d',          # '2024/10/01'
        '%Y/%m/%d %H:%M',    # '2024/10/01 19:20'
    ]
    
    # Try parsing with different formats
    for fmt in formats:
        try:
            parsed_dt = datetime.strptime(str_value, fmt)
            # If no time specified, default to 00:00
            return parsed_dt.strftime('%Y-%m-%d %H:%M')
        except ValueError:
            continue
    
    return None

def dict_to_table_datatype(
    param: Dict[str, Any], 
    table_dtype: List[Dict[str, Any]], 
    fallback_to_custom: bool = True
) -> Dict[str, Any]:
    """
    Advanced data type conversion with strict text and integer type handling.
    
    Examples:
        >>> table_def = [{'name': 'region', 'type': CoercedText()}]
        >>> to_table_datatype({'region': 123}, table_def)
        {'region': '123'}
        >>> to_table_datatype({'region': None}, table_def)
        {'region': None}
    """
    # Create a mapping of column names to their type specifications
    dtype_map = {col['name']: col for col in table_dtype}
    
    # Create a copy of the input parameter
    param_mod = param.copy()
    
    for col_name, value in param.items():
        if col_name not in dtype_map:
            continue  # Skip columns not in the table definition
        
        col_type = dtype_map[col_name]['type']
        
        try:
            # Strict type conversion based on column type
            if isinstance(col_type, type(CoercedInteger())):
                # Integer column conversion
                coerced_value = CoercedInteger().process_bind_param(value, None)
                param_mod[col_name] = coerced_value
            
            elif isinstance(col_type, type(CoercedText())):
                # Text column conversion (universal string handling)
                max_length = col_type.max_length if hasattr(col_type, 'max_length') else None
                
                # Convert ALL inputs to string, including numbers, None, etc.
                coerced_value = (
                    str(value).strip()[:max_length] 
                    if value is not None 
                    else None
                )
                param_mod[col_name] = coerced_value
            
            # Special handling for datetime columns
            if col_name in ['DATE_TIME', 'DTTM']:
                param_mod[col_name] = parse_datetime(value)
        
        except Exception:
            # Fallback to basic conversion if advanced fails
            if fallback_to_custom:
                try:
                    if isinstance(col_type, type(INTEGER())):
                        param_mod[col_name] = int(value) if value is not None else None
                    elif isinstance(col_type, type(TEXT())):
                        param_mod[col_name] = str(value) if value is not None else None
                except Exception:
                    param_mod[col_name] = None
            else:
                param_mod[col_name] = None
    
    return param_mod

# ---------------------- dtype_pandas_convert_ml.py ---------------------------------- #


class DataTypeClassifier:
    '''transfrom pandas dataframe dtypes into right type'''
    def __init__(self):
        self.clf = RandomForestClassifier(n_estimators=100)
        self.label_encoder = LabelEncoder()
        self.trained = False
        
    def _extract_features(self, value):
        value = str(value)
        return [
            len(value),                                           # Length of string
            sum(c.isdigit() for c in value) / max(len(value), 1),# Ratio of digits
            sum(c.isalpha() for c in value) / max(len(value), 1),# Ratio of letters
            sum(c in '/-:' for c in value) / max(len(value), 1), # Ratio of date separators
            sum(c == '.' for c in value) / max(len(value), 1),   # Ratio of decimal points
            int(bool(re.match(r'^-?\d+$', value))),              # Is integer pattern
            int(bool(re.match(r'^-?\d*\.\d+$', value))),         # Is float pattern
            int(bool(re.match(r'^\d{4}-\d{2}-\d{2}$', value))), # Is date pattern
            int(value.lower() in ['true', 'false', '0', '1'])    # Is boolean pattern
        ]

    def train(self):
        """Train the classifier with synthetic data"""
        # Generate synthetic training data
        training_data = []
        labels = []
        
        # Integers
        for i in range(100):
            val = str(np.random.randint(-1000, 1000))
            training_data.append(self._extract_features(val))
            labels.append('integer')
        
        # Floats
        for i in range(100):
            val = str(np.random.uniform(-1000, 1000))
            training_data.append(self._extract_features(val))
            labels.append('float')
        
        # Dates
        for i in range(100):
            date = pd.Timestamp('2020-01-01') + pd.Timedelta(days=i)
            val = date.strftime('%Y-%m-%d')
            training_data.append(self._extract_features(val))
            labels.append('datetime')
        
        # Booleans
        for val in ['True', 'False', '0', '1'] * 25:
            training_data.append(self._extract_features(val))
            labels.append('boolean')
        
        # Text
        for i in range(100):
            val = ''.join(np.random.choice(list('abcdefghijklmnopqrstuvwxyz'), size=10))
            training_data.append(self._extract_features(val))
            labels.append('object')

        # Train the classifier
        self.label_encoder.fit(labels)
        self.clf.fit(training_data, self.label_encoder.transform(labels))
        self.trained = True

    def predict_dtype(self, series):
        if not self.trained:
            self.train()
            
        # Get sample of non-null values
        sample = series.dropna().astype(str)
        if len(sample) == 0:
            return 'object'
        
        # Extract features from sample values
        features = [self._extract_features(val) for val in sample.head()]
        
        # Make prediction based on majority vote
        predictions = self.label_encoder.inverse_transform(
            self.clf.predict(features)
        )
        predicted_type = max(set(predictions), key=list(predictions).count)
        
        return predicted_type

def auto_convert_dtypes_ml(df, datetime_format='%Y-%m-%d %H:%M'):
    """Convert DataFrame columns to appropriate dtypes using ML classifier"""
    if not SKLEARN_AVAILABLE:
        return transform_dtypes(df)
    classifier = DataTypeClassifier()
    conversions = {}
    for column in df.columns:
        predicted_type = classifier.predict_dtype(df[column])
        try:
            if predicted_type == 'integer':
                conversions[column] = pd.to_numeric(df[column], downcast='integer')
            elif predicted_type == 'float':
                conversions[column] = pd.to_numeric(df[column], downcast='float')
            elif predicted_type == 'boolean':
                conversions[column] = df[column].astype(str).str.lower().map({'true': True, 'false': False, '1': True, '0': False})
            elif predicted_type == 'datetime':
                conversions[column] = pd.to_datetime(df[column], errors='coerce')
                print(conversions[column])
            else:
                conversions[column] = df[column]
        except:
            conversions[column] = df[column]
    return pd.DataFrame(conversions)
