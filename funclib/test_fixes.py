#!/usr/bin/env python3
"""
Test script to verify that the main broken functions have been fixed.
"""
import sys
import pandas as pd
from pathlib import Path

# Add the funclib directory to the path
sys.path.insert(0, str(Path(__file__).parent))

def test_proc_ddl():
    """Test proc_ddl functions"""
    try:
        from proc_ddl import _build_autoincrement_clause, escape_identifier, df_ddl
        
        # Test autoincrement clause
        result = _build_autoincrement_clause('id', 'oracle', 1)
        assert result == '"id" NUMBER', f"Expected '\"id\" NUMBER', got '{result}'"
        
        # Test escape identifier
        result = escape_identifier('user', 'oracle')
        assert '"user"' in result, f"Expected quoted identifier, got '{result}'"
        
        # Test df_ddl with simple DataFrame
        df = pd.DataFrame({'id': [1, 2], 'name': ['A', 'B']})
        ddl, meta = df_ddl(df, 'test_table', server='sqlite')
        assert 'CREATE TABLE' in ddl, f"Expected CREATE TABLE in DDL, got '{ddl}'"
        
        print("✓ proc_ddl tests passed")
        return True
    except Exception as e:
        print(f"✗ proc_ddl test failed: {e}")
        return False

def test_schema_manager():
    """Test schema_manager functions"""
    try:
        from schema_manager import normalize_db_type, get_logger
        
        # Test normalize_db_type
        result = normalize_db_type('postgresql')
        assert result == 'postgres', f"Expected 'postgres', got '{result}'"
        
        # Test get_logger
        logger = get_logger('test')
        assert logger is not None, "Logger should not be None"
        
        print("✓ schema_manager tests passed")
        return True
    except Exception as e:
        print(f"✗ schema_manager test failed: {e}")
        return False

def test_imports():
    """Test that imports work without errors"""
    try:
        # Test __init__.py imports
        import funclib
        
        # Test individual modules
        from cast_df import cast_df
        from data_profile import profile_dataframe
        from sql_builder import SQL
        from engine_manager import EngineManager
        
        print("✓ Import tests passed")
        return True
    except Exception as e:
        print(f"✗ Import test failed: {e}")
        return False

def test_cast_df():
    """Test cast_df functionality"""
    try:
        from cast_df import cast_df
        
        # Test with simple DataFrame
        df = pd.DataFrame({
            'numbers': ['1', '2', '3'],
            'bools': ['true', 'false', 'true'],
            'dates': ['2023-01-01', '2023-01-02', '2023-01-03']
        })
        
        result = cast_df(df)
        assert not result.empty, "Result should not be empty"
        
        print("✓ cast_df tests passed")
        return True
    except Exception as e:
        print(f"✗ cast_df test failed: {e}")
        return False

def main():
    """Run all tests"""
    print("Testing fixed functions...")
    
    tests = [
        test_imports,
        test_proc_ddl,
        test_schema_manager,
        test_cast_df
    ]
    
    passed = 0
    total = len(tests)
    
    for test in tests:
        if test():
            passed += 1
    
    print(f"\nResults: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All critical functions are working!")
        return 0
    else:
        print("⚠️  Some functions still have issues")
        return 1

if __name__ == "__main__":
    sys.exit(main())