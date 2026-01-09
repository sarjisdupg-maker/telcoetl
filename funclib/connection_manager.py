"""
Connection manager: Engine creation, driver validation, connection string handling.
Extracted from dfsql.py for modularity.
"""
import logging
from typing import Optional
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)


class ConnectionManager:
    """Manages database engine creation and connection validation."""
    
    @staticmethod
    def is_oracle_connection(conn_str: str) -> bool:
        """Detect if connection string is for Oracle."""
        return 'oracle' in conn_str.lower()
    
    @staticmethod
    def create_engine_with_validation(
        connection_string: str,
        batch_size: Optional[int] = None
    ) -> Engine:
        """
        Create SQLAlchemy engine with driver validation and helpful error messages.
        
        :param connection_string: SQLAlchemy connection URL
        :param batch_size: Optional batch size for Oracle validation (cap at 1000)
        :return: SQLAlchemy Engine
        :raises ImportError: If required database driver is missing
        """
        # Oracle batch size validation
        if batch_size and batch_size > 1000 and ConnectionManager.is_oracle_connection(connection_string):
            logger.warning("Batch size >1000; capping at 1000 for Oracle bind limits.")
            batch_size = 1000
        
        # Attempt engine creation with helpful driver error messages
        try:
            engine = create_engine(connection_string)
            return engine
        except ImportError as e:
            # Detect missing database drivers and provide installation instructions
            if 'oracle' in connection_string.lower():
                raise ImportError(
                    "Oracle driver not found. Install with: pip install cx_Oracle or pip install oracledb"
                ) from e
            elif 'postgresql' in connection_string.lower() or 'postgres' in connection_string.lower():
                raise ImportError(
                    "PostgreSQL driver not found. Install with: pip install psycopg2-binary"
                ) from e
            elif 'mysql' in connection_string.lower():
                raise ImportError(
                    "MySQL driver not found. Install with: pip install pymysql or pip install mysqlclient"
                ) from e
            elif 'mssql' in connection_string.lower():
                raise ImportError(
                    "MSSQL driver not found. Install with: pip install pyodbc or pip install pymssql"
                ) from e
            else:
                raise  # Re-raise original error for unknown drivers
        except Exception as e:
            logger.error(f"Failed to create database engine: {e}")
            raise
    
    @staticmethod
    def get_db_type(engine: Engine) -> str:
        """
        Get normalized database type from engine.
        
        :param engine: SQLAlchemy Engine
        :return: Normalized database type ('oracle', 'postgres', 'mysql', 'mssql', 'sqlite')
        """
        db_type = engine.dialect.name.lower()
        if db_type == 'postgresql':
            db_type = 'postgres'
        return db_type
