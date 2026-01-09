"""
Batch execution utilities: Insert operations with chunking and fallback logic.
Supports both engine and session execution contexts.
"""
import logging
from typing import List, Dict, Any, Optional, Union, Iterator
from contextlib import contextmanager
import pandas as pd
from sqlalchemy import text, Table
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql import Insert

logger = logging.getLogger(__name__)


class BatchExecutor:
    """Execute batch operations with automatic chunking and fallback."""
    
    def __init__(
        self,
        engine_or_session: Union[Engine, Session],
        batch_size: int = 1000,
        sanitize_param_fn=None
    ):
        """
        Initialize batch executor.
        
        :param engine_or_session: SQLAlchemy Engine or Session
        :param batch_size: Default batch size
        :param sanitize_param_fn: Function to sanitize parameter names
        """
        self.executor = engine_or_session
        self.batch_size = batch_size
        self.sanitize_param_fn = sanitize_param_fn or (lambda x: x)
        self._is_session = isinstance(engine_or_session, Session)
    
    @contextmanager
    def transaction(self):
        """Context manager for transactional execution."""
        if self._is_session:
            # Session already manages transactions
            try:
                yield self.executor
                self.executor.commit()
            except Exception:
                self.executor.rollback()
                raise
        else:
            # Engine needs explicit connection
            with self.executor.connect() as conn:
                try:
                    yield conn
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
    
    def execute_batch(
        self,
        sql: Union[str, Insert],
        params: Union[List[Dict[str, Any]], Dict[str, Any]],
        chunk_size: Optional[int] = None
    ) -> int:
        """
        Execute batch with automatic chunking and fallback.
        
        :param sql: SQL statement or Insert object
        :param params: Parameters (single dict or list of dicts)
        :param chunk_size: Override default batch size
        :return: Total rows affected
        """
        chunk_size = chunk_size or self.batch_size
        
        # Sanitize param names
        if isinstance(params, list):
            params = [{self.sanitize_param_fn(k): v for k, v in p.items()} for p in params]
        else:
            params = {self.sanitize_param_fn(k): v for k, v in params.items()}
        
        # Single row
        if isinstance(params, dict):
            with self.transaction() as executor:
                result = executor.execute(sql, params)
                return result.rowcount or 1
        
        # Batch rows
        total_rows = 0
        for chunk in self._chunk_params(params, chunk_size):
            with self.transaction() as executor:
                try:
                    result = executor.execute(sql, chunk)
                    total_rows += result.rowcount or len(chunk)
                except SQLAlchemyError as e1:
                    logger.warning(f"Batch exec failed: {e1}. Trying raw fallback...")
                    total_rows += self._execute_raw_fallback(sql, chunk)
        
        return total_rows
    
    def _execute_raw_fallback(self, sql, params: List[Dict[str, Any]]) -> int:
        """Fallback to raw connection for batch execution."""
        if self._is_session:
            engine = self.executor.bind
        else:
            engine = self.executor
        
        raw_conn = engine.raw_connection()
        try:
            cursor = raw_conn.cursor()
            
            # Compile SQL to text
            if hasattr(sql, 'compile'):
                compiled = sql.compile(dialect=engine.dialect, compile_kwargs={"literal_binds": False})
                sql_text = compiled.string
            else:
                sql_text = str(sql)
            
            # Execute with raw cursor
            if hasattr(cursor, 'executemany'):
                cursor.executemany(sql_text, params)
                rowcount = cursor.rowcount or len(params)
            else:
                rowcount = 0
                for p in params:
                    cursor.execute(sql_text, p)
                    rowcount += cursor.rowcount or 1
            
            raw_conn.commit()
            return rowcount
        except Exception as e:
            raw_conn.rollback()
            logger.error(f"Raw fallback failed: {e}")
            raise
        finally:
            raw_conn.close()
    
    def batch_insert(
        self,
        df: pd.DataFrame,
        table: Table,
        batch_size: Optional[int] = None,
        fallback: bool = True
    ) -> int:
        """
        Insert DataFrame in batches.
        
        :param df: DataFrame to insert
        :param table: SQLAlchemy Table object
        :param batch_size: Override default batch size
        :param fallback: Use raw connection on error
        :return: Total rows inserted
        """
        if df.empty:
            return 0
        
        batch_size = batch_size or self.batch_size
        records = df.to_dict('records')
        base_sql = table.insert()
        
        total_inserted = 0
        
        for chunk in self._chunk_params(records, batch_size):
            with self.transaction() as executor:
                try:
                    result = executor.execute(base_sql, chunk)
                    total_inserted += result.rowcount or len(chunk)
                except SQLAlchemyError as e:
                    if not fallback:
                        raise
                    logger.warning(f"Insert failed: {e}. Trying fallback...")
                    total_inserted += self._execute_raw_fallback(base_sql, chunk)
        
        return total_inserted
    
    @staticmethod
    def _chunk_params(params: List[Dict[str, Any]], chunk_size: int) -> Iterator[List[Dict[str, Any]]]:
        """Yield chunks of parameters."""
        for i in range(0, len(params), chunk_size):
            yield params[i:i + chunk_size]


def create_batch_executor(
    engine_or_session: Union[Engine, Session],
    batch_size: int = 1000,
    sanitize_param_fn=None
) -> BatchExecutor:
    """
    Factory function to create BatchExecutor.
    
    :param engine_or_session: SQLAlchemy Engine or Session
    :param batch_size: Default batch size
    :param sanitize_param_fn: Function to sanitize parameter names
    :return: BatchExecutor instance
    """
    return BatchExecutor(engine_or_session, batch_size, sanitize_param_fn)
