"""
Identifier utilities: SQL identifier quoting, sanitization, and validation.
Extracted from dfsql.py for modularity and reusability.
"""
import re
import logging
from typing import Optional

logger = logging.getLogger(__name__)


class IdentifierUtils:
    """SQL identifier handling utilities for cross-dialect compatibility."""
    
    MAX_IDENTIFIER_BYTES = 30  # Oracle pre-12.2 limit
    MAX_BIND_NAME_CHARS = 30   # Truncate param names for Oracle safety
    
    def __init__(self, db_type: str):
        """
        Initialize identifier utilities for specific database dialect.
        
        :param db_type: Database type ('oracle', 'mssql', 'mysql', 'postgres', 'sqlite')
        """
        self.db_type = db_type
        self._is_oracle = db_type == 'oracle'
    
    def needs_quoting(self, ident: str) -> bool:
        """
        Check if identifier needs quoting (special chars or case sensitivity).
        
        :param ident: Identifier to check
        :return: True if quoting is required
        :raises ValueError: If identifier exceeds max byte length
        """
        if len(ident.encode('utf-8')) > self.MAX_IDENTIFIER_BYTES:
            raise ValueError(f"Identifier '{ident}' exceeds {self.MAX_IDENTIFIER_BYTES} bytes.")
        
        special = re.search(r'[^a-zA-Z0-9_$#]', ident)
        return bool(special) or not ident.isupper()  # Oracle uppercases unquoted
    
    def quote_identifier(self, ident: str, force: bool = False) -> str:
        """
        Quote identifier if needed; preserves case for quoted identifiers.
        
        For Oracle, unquoted identifiers are implicitly uppercased.
        Quoted identifiers are case-sensitive and must match exactly.
        
        :param ident: Identifier to quote
        :param force: Force quoting even if not needed
        :return: Quoted or raw identifier
        """
        if self.needs_quoting(ident) or force:
            return f'"{ident}"'  # Preserve case when quoting for all dialects
        
        # For unquoted identifiers, Oracle will uppercase them
        return ident.upper() if self._is_oracle else ident
    
    def sanitize_param_name(self, name: str) -> str:
        """
        Sanitize and truncate param names for safe SQL binding.
        
        :param name: Parameter name to sanitize
        :return: Sanitized parameter name
        """
        # Replace non-alphanumeric with underscore
        clean_name = re.sub(r'[^a-zA-Z0-9_]', '_', name)
        
        if self._is_oracle and len(clean_name) > self.MAX_BIND_NAME_CHARS:
            short = clean_name[:self.MAX_BIND_NAME_CHARS]
            logger.warning(f"Truncated param '{name}' to '{short}'.")
            return short
        
        return clean_name
    
    def validate_identifier(self, ident: str, max_bytes: Optional[int] = None) -> bool:
        """
        Validate identifier against dialect rules.
        
        :param ident: Identifier to validate
        :param max_bytes: Override max byte length (defaults to class constant)
        :return: True if valid
        :raises ValueError: If identifier is invalid
        """
        max_bytes = max_bytes or self.MAX_IDENTIFIER_BYTES
        
        if not ident:
            raise ValueError("Identifier cannot be empty.")
        
        byte_len = len(ident.encode('utf-8'))
        if byte_len > max_bytes:
            raise ValueError(f"Identifier '{ident}' exceeds {max_bytes} bytes ({byte_len}).")
        
        # Check for SQL injection patterns
        dangerous = re.search(r'[;\'"\\]|--|/\*|\*/|xp_|sp_|exec|execute', ident, re.IGNORECASE)
        if dangerous:
            raise ValueError(f"Identifier '{ident}' contains potentially dangerous characters.")
        
        return True


# Convenience functions for backward compatibility
def quote_identifier(ident: str, db_type: str, force: bool = False) -> str:
    """Standalone function to quote identifier."""
    util = IdentifierUtils(db_type)
    return util.quote_identifier(ident, force)


def sanitize_param_name(name: str, db_type: str) -> str:
    """Standalone function to sanitize parameter name."""
    util = IdentifierUtils(db_type)
    return util.sanitize_param_name(name)
