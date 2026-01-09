"""
Audit logging utilities: Rotating file-based audit trail for SQL operations.
Extracted from dfsql.py for modularity and reusability.
"""
import logging
import pathlib
import threading
import time
from datetime import datetime
from functools import wraps
from typing import Optional, Callable

logger = logging.getLogger(__name__)

# Thread-safe file operations
_LOG_LOCK = threading.Lock()
_MAX_BYTES = 5_000_000  # 5 MB per file


def rotating_append(path: pathlib.Path, line: str) -> None:
    """
    Append line to audit log with automatic rotation when size exceeds limit.
    
    :param path: Path to audit log file
    :param line: Line to append
    """
    try:
        with _LOG_LOCK:
            if path.exists() and path.stat().st_size > _MAX_BYTES:
                ts = datetime.utcnow().strftime('%Y%m%d%H%M%S')
                try:
                    path.rename(path.with_suffix(f'.{ts}.log'))
                except OSError:
                    pass  # Best effort
            
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open('a', encoding='utf-8') as f:
                f.write(line)
    except Exception as e:
        logger.error(f"Audit write failed: {e}")


def audit_decorator(audit_file_attr: str = 'audit_file') -> Callable:
    """
    Decorator factory to audit log execution time and query.
    
    :param audit_file_attr: Name of instance attribute containing audit file path
    :return: Decorator function
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(self, sql, *args, **kwargs):
            start = time.time()
            status = 'OK'
            try:
                return func(self, sql, *args, **kwargs)
            except Exception as exc:
                status = f'ERR:{exc}'
                raise
            finally:
                # Check if audit is enabled on instance
                audit_file = getattr(self, audit_file_attr, None)
                if audit_file:
                    dur = time.time() - start
                    # Extract simple string representation of SQL
                    q_str = str(sql)[:700].replace('\n', ' ')
                    line = f'{datetime.utcnow().isoformat()} | {status} | {dur:.3f} | {q_str}\n'
                    rotating_append(pathlib.Path(audit_file), line)
        return wrapper
    return decorator


class AuditLogger:
    """Structured audit logger for SQL operations."""
    
    def __init__(self, audit_file: Optional[str] = None, max_bytes: int = _MAX_BYTES):
        """
        Initialize audit logger.
        
        :param audit_file: Path to audit log file (None disables auditing)
        :param max_bytes: Maximum file size before rotation
        """
        self.audit_file = audit_file
        self.max_bytes = max_bytes
        self._lock = threading.Lock()
    
    def log_query(self, sql: str, duration: float, status: str = 'OK', params: Optional[dict] = None) -> None:
        """
        Log SQL query execution.
        
        :param sql: SQL query string
        :param duration: Execution duration in seconds
        :param status: Status ('OK' or 'ERR:...')
        :param params: Query parameters (optional)
        """
        if not self.audit_file:
            return
        
        q_str = str(sql)[:700].replace('\n', ' ')
        param_str = f' | params={params}' if params else ''
        line = f'{datetime.utcnow().isoformat()} | {status} | {duration:.3f} | {q_str}{param_str}\n'
        
        rotating_append(pathlib.Path(self.audit_file), line)
    
    def log_operation(self, operation: str, table: str, rows: int, duration: float, status: str = 'OK') -> None:
        """
        Log high-level operation.
        
        :param operation: Operation type ('INSERT', 'UPDATE', 'UPSERT', etc.)
        :param table: Table name
        :param rows: Number of rows affected
        :param duration: Execution duration in seconds
        :param status: Status ('OK' or 'ERR:...')
        """
        if not self.audit_file:
            return
        
        line = f'{datetime.utcnow().isoformat()} | {status} | {duration:.3f} | {operation} {table} ({rows} rows)\n'
        rotating_append(pathlib.Path(self.audit_file), line)
