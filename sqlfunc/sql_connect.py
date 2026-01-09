import threading
from functools import wraps
from contextlib import contextmanager
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import sessionmaker, scoped_session, Session
from sqlalchemy.pool import QueuePool
from sqlalchemy.engine import Engine
from typing import List, Any, Optional, Dict, Callable, TypeVar, Union, cast
import pandas as pd
from sqlalchemy.exc import SQLAlchemyError

T = TypeVar('T')

class SqlConnect:
    """A thread-safe SQL database manager using SQLAlchemy with support for external connections."""
    
    def __init__( self, server: Optional[str] = None, database: Optional[str] = None,host: Optional[str] = None,
                 port: Optional[int] = None, username: Optional[str] = None, password: Optional[str] = None, sid=None):
        if server and database:
            self._engine = self._create_engine(server, database, host, port, username, password, sid)
            self._session_factory = sessionmaker(bind=self._engine)
        else:
            raise ValueError("Either provide engine or (server, database) combination")
        self.Session = scoped_session(self._session_factory)
        self._session_local = threading.local()
        self.inspector = inspect(self._engine)

    def _create_engine(self, server, database=None, host=None, port=None, username=None, password=None, sid=None):
        #pip install pymysql psycopg2 cx_oracle pyodbc
        connection_strings = {
            "mysql": f"mysql+pymysql://{username}:{password}@{host}:{port}/{database}",
            "sqlite": f"sqlite:///{database}",
            "postgresql": f"postgresql+psycopg2://{username}:{password}@{host}:{port}/{database}",
            "oracle": f"oracle+oracledb://{username}:{password}@{host}:{port}/?service_name={sid}",
            "mssql": f"mssql+pyodbc://{username}:{password}@{host}:{port}/{database}?driver=ODBC+Driver+17+for+SQL+Server"
        }
        if server not in connection_strings:
            raise ValueError(f"Invalid server type. Supported types: {', '.join(connection_strings.keys())}")
        try:
            return create_engine(connection_strings[server],poolclass=QueuePool,pool_size=5, pool_pre_ping=True,
                                 max_overflow=10, pool_recycle=3600)
        except Exception as e:
            raise RuntimeError(f"Failed to create engine for {connection_strings[server]}: {e}")

    def with_session(self, func: Callable[..., T]) -> Callable[..., T]:
        @wraps(func)
        def wrapper(*args, **kwargs):
            with self.session_scope() as session:
                return func(session=session, *args, **kwargs)
        return wrapper

    def with_connection(self, func: Callable[..., T]) -> Callable[..., T]:
        @wraps(func)
        def wrapper(*args, **kwargs):
            with self._engine.connect() as connection:
                return func(connection=connection, *args, **kwargs)
        return wrapper

    @contextmanager
    def session_scope(self):
        """Provide a transactional scope around a series of operations."""
        session = self.get_session()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            self.close_session()

    def get_session(self) -> Session:
        """Get or create a thread-local session."""
        if not hasattr(self._session_local, 'session'):
            self._session_local.session = self.Session()
        return cast(Session, self._session_local.session)

    def close_session(self):
        """Close the current thread-local session if it exists."""
        if hasattr(self._session_local, 'session'):
            self._session_local.session.close()
            self.Session.remove()
            del self._session_local.session
    
    def execute(self, query, params= None):
        try:
            with self.session_scope() as session:
                result = session.execute(text(query)) if params is None else session.execute(query, params)
                if result:
                    df = pd.DataFrame(result.fetchall(), columns=result.keys())  # type: ignore
                    return df
                is_dml = any(query.lower().startswith(cmd) for cmd in ('insert', 'update', 'delete')) 
                if is_dml: session.commit()  # Commit within the with block
                return result.rowcount
        except SQLAlchemyError as e:
            session.rollback()  # Rollback within the with block
            raise e

    def get_dataframe(self, query: str, params: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
        with self.engine.connect() as connection:
            return pd.read_sql_query(text(query), connection, params=params)

    @property
    def engine(self) -> Engine:
        return self._engine

    @property
    def session_factory(self) -> sessionmaker:
        return self._session_factory
    
    def db_tables(self, table=None):
        if table is None: return self.inspector.get_table_names()
        else: return self.inspector.get_columns(table)
            
    def table_info(self, table_name: str) -> List[Dict[str, Any]]:
        return self.inspector.get_columns(table_name) # type: ignore
    
    def columns_datatype(self, table_name: str) -> Dict[str, str]:
        columns_info = self.inspector.get_columns(table_name)
        return {col["name"]: col["type"].__visit_name__ for col in columns_info}
    
    def get_table_schema(self, table_name: str) -> Dict[str, Any]:
        schema_info = {
            'columns': self.table_info(table_name),
            'primary_keys': self.inspector.get_pk_constraint(table_name),
            'foreign_keys': self.inspector.get_foreign_keys(table_name),
            'indexes': self.inspector.get_indexes(table_name),
            'unique_constraints': self.inspector.get_unique_constraints(table_name)
        }
        return schema_info
    
    def describe_table(self, table_name: str) -> pd.DataFrame:
        query = f"SELECT * FROM {table_name}"
        df = self.get_dataframe(query)
        return df.describe()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close_session()
        self.Session.remove()
        
