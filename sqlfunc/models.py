from dataclasses import dataclass, field
import pandas as pd
from typing import Optional, Any, List, Dict


@dataclass(slots=True)
class OperationResult:
    """Standardized result object for all database operations."""
    success: bool
    data: Optional[pd.DataFrame] = None
    affected_rows: int = 0
    error: Optional[str] = None
    execution_time_ms: float = 0.0
    query: Optional[str] = None
    params: Optional[Any] = None
    
    def __repr__(self) -> str:
        return (
            f"OperationResult(success={self.success}, "
            f"affected_rows={self.affected_rows}, "
            f"error={self.error!r}, "
            f"time={self.execution_time_ms:.2f}ms)"
        )
