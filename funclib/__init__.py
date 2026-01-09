"""
funclib - Independent utility functions library
No dependencies on other project modules
"""
# Import core modules that exist
try:
    from .crudfunc import *
except ImportError:
    pass

try:
    from .legacy.sanitizer import Sanitizer
except ImportError:
    try:
        from .data_corrector import DataCorrector as Sanitizer
    except ImportError:
        pass

try:
    from .legacy.outliers import detect_outliers, replace_outliers_with_zero_safe
except ImportError:
    pass

try:
    from .data_profile import profile_dataframe, get_pk, sample_dispatcher
except ImportError:
    pass

# SQL generation utilities (no public API, internal use)
try:
    from . import sql_builder
except ImportError:
    pass

try:
    from . import query_adv
except ImportError:
    pass
