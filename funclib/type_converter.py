"""
Type conversion utilities: SQLAlchemy to DDL string conversion.
Extracted from dfsql.py for modularity.
"""
import pandas as pd
from sqlalchemy.types import TypeEngine, VARCHAR, CLOB, Numeric, String, Boolean, TIMESTAMP, Integer, BigInteger, Float, LargeBinary
from sqlalchemy.dialects.oracle import VARCHAR2, NCLOB, NUMBER
from sqlalchemy import Float as Double


class TypeConverter:
    """Convert SQLAlchemy types to dialect-specific DDL strings."""
    
    ORACLE_NUMBER_MAX_DIGITS = 38
    
    def __init__(self, db_type: str, default_str_len: int = 4000):
        """
        Initialize type converter.
        
        :param db_type: Database type ('oracle', 'postgres', 'mysql', 'mssql', 'sqlite')
        :param default_str_len: Default string length
        """
        self.db_type = db_type
        self.default_str_len = default_str_len
        self._is_oracle = db_type == 'oracle'
        
        # DDL type map for each database
        self._type_map = {
            'oracle': {
                'str': lambda len_: f'NCLOB' if len_ > 4000 else f'VARCHAR2({len_})',
                'int': 'NUMBER',
                'float': 'FLOAT',
                'bool': 'NUMBER(1)',
                'date': 'TIMESTAMP',
                'bytes': 'BLOB',
                'numeric': lambda p, s: f'NUMBER({p},{s})' if s > 0 else f'NUMBER({p})'
            },
            'mssql': {
                'str': f'VARCHAR({default_str_len})',
                'int': 'BIGINT',
                'float': 'FLOAT',
                'bool': 'BIT',
                'date': 'DATETIME2',
                'bytes': 'VARBINARY(MAX)',
                'numeric': lambda p, s: f'NUMERIC({p},{s})'
            },
            'mysql': {
                'str': f'VARCHAR({default_str_len})',
                'int': 'BIGINT',
                'float': 'DOUBLE',
                'bool': 'TINYINT(1)',
                'date': 'DATETIME',
                'bytes': 'BLOB',
                'numeric': lambda p, s: f'DECIMAL({p},{s})'
            },
            'postgres': {
                'str': f'VARCHAR({default_str_len})',
                'int': 'BIGINT',
                'float': 'DOUBLE PRECISION',
                'bool': 'BOOLEAN',
                'date': 'TIMESTAMP',
                'bytes': 'BYTEA',
                'numeric': lambda p, s: f'NUMERIC({p},{s})'
            },
            'sqlite': {
                'str': 'TEXT',
                'int': 'INTEGER',
                'float': 'REAL',
                'bool': 'INTEGER',
                'date': 'TEXT',
                'bytes': 'BLOB',
                'numeric': lambda p, s: 'REAL'
            }
        }
        self.map = self._type_map[db_type]
    
    def sa_to_ddl(self, sa_type: TypeEngine, col_name: str, col_data: pd.Series, sanitizer=None) -> str:
        """
        Convert SQLAlchemy type to dialect-specific DDL string.
        
        :param sa_type: SQLAlchemy type instance
        :param col_name: Column name
        :param col_data: Column data (pandas Series)
        :param sanitizer: Optional Sanitizer instance for string length inference
        :return: DDL type string
        """
        type_cls = sa_type.__class__.__name__.lower()
        
        if isinstance(sa_type, (String, VARCHAR)):
            if self._is_oracle and sanitizer and col_data is not None:
                max_len, needs_clob = sanitizer.infer_string_length(col_data)
                return 'NCLOB' if needs_clob else f'VARCHAR2({max_len})'
            return f'VARCHAR({sa_type.length or self.default_str_len})'
        
        elif isinstance(sa_type, (CLOB, NCLOB)):
            return 'NCLOB' if self._is_oracle else 'CLOB'
        
        elif isinstance(sa_type, (Numeric, NUMBER)):
            p = sa_type.precision or self.ORACLE_NUMBER_MAX_DIGITS
            s = sa_type.scale or 0
            if self._is_oracle:
                return f'NUMBER({p},{s})' if s > 0 else f'NUMBER({p})'
            return self.map['numeric'](p, s)
        
        elif isinstance(sa_type, (TIMESTAMP,)):
            return self.map['date']
        
        elif isinstance(sa_type, Boolean) and self._is_oracle:
            return 'NUMBER(1)'
        
        elif isinstance(sa_type, (Integer, BigInteger)):
            return self.map['int']
        
        elif isinstance(sa_type, (Float, Double)):
            return self.map['float']
        
        elif isinstance(sa_type, LargeBinary):
            return self.map['bytes']
        
        else:
            raise ValueError(f"Unsupported SA type {type_cls} for DDL.")
