"""Independent module for outlier detection and replacement in pandas DataFrames."""

import numpy as np
import pandas as pd
from typing import List, Union, Literal


def detect_outliers(df: pd.DataFrame, columns: List[str] = None, method: str = 'iqr', 
                    threshold: float = 1.5, z_thresh: float = 3.0, drop_nans: bool = True) -> pd.Series:
    """Returns boolean mask: True = Valid Row, False = Outlier. Fully independent."""
    if not isinstance(df, pd.DataFrame):
        raise ValueError("Input must be a pandas DataFrame.")
    
    dfc = df.copy()
    if columns is None:
        columns = dfc.select_dtypes(include=[np.number]).columns.tolist()
    
    if not columns:
        return pd.Series(True, index=dfc.index)
    
    mask = pd.Series(True, index=dfc.index)
    
    for col in columns:
        x = dfc[col].dropna() if drop_nans else dfc[col]
        if len(x) == 0:
            continue
        
        if method == 'iqr':
            q1, q3 = x.quantile([0.25, 0.75])
            iqr = q3 - q1
            if iqr == 0:
                continue
            lower = q1 - threshold * iqr
            upper = q3 + threshold * iqr
            col_mask = dfc[col].between(lower, upper, inclusive='both')
            if not drop_nans:
                col_mask = col_mask.fillna(False)
            mask &= col_mask
            
        elif method == 'zscore':
            z = (x - x.mean()) / x.std(ddof=1)
            col_mask = pd.Series(abs(z) < z_thresh, index=x.index)
            if drop_nans:
                full_mask = pd.Series(True, index=dfc.index)
                full_mask.loc[x.index] = col_mask
                col_mask = full_mask
            else:
                col_mask = col_mask.reindex(dfc.index).fillna(False)
            mask &= col_mask
            
        else:
            raise ValueError("Method must be 'iqr' or 'zscore'.")
    
    return mask


def replace_outliers_with_zero_safe(df: pd.DataFrame, columns: Union[List[str], str] = None, 
                                    method: str = 'iqr', threshold: float = 1.5, z_thresh: float = 3.0, 
                                    drop_nans: bool = True, replace_nans_with_zero: bool = True) -> pd.DataFrame:
    """Replaces numeric outliers with 0. Preserves non-numeric string values in object columns. Fully independent."""
    if not isinstance(df, pd.DataFrame):
        raise ValueError("Input must be a pandas DataFrame.")
    
    dfc = df.copy()
    
    if columns is None:
        numeric_cols = dfc.select_dtypes(include=[np.number]).columns.tolist()
        object_cols = []
        for col in dfc.select_dtypes(include=['object']).columns:
            if dfc[col].dtype == 'object':
                temp = pd.to_numeric(dfc[col], errors='coerce').notna().sum()
                if temp > 0:
                    object_cols.append(col)
        columns = numeric_cols + object_cols
    elif isinstance(columns, str):
        columns = [columns]
    
    if not columns:
        return dfc
    
    for col in columns:
        x_numeric = pd.to_numeric(dfc[col], errors='coerce')
        non_numeric_mask = x_numeric.isna()
        x_for_calc = x_numeric.dropna() if drop_nans else x_numeric
        
        if len(x_for_calc) == 0:
            continue
        
        outlier_mask = None
        if method == 'iqr':
            q1, q3 = x_for_calc.quantile([0.25, 0.75])
            iqr = q3 - q1
            if iqr == 0:
                continue
            lower = q1 - threshold * iqr
            upper = q3 + threshold * iqr
            outlier_mask = ~x_numeric.between(lower, upper, inclusive='both')
            if not drop_nans:
                outlier_mask = outlier_mask.fillna(True)
        elif method == 'zscore':
            z = (x_for_calc - x_for_calc.mean()) / x_for_calc.std(ddof=1)
            outlier_mask = pd.Series(abs(z) >= z_thresh, index=x_for_calc.index)
            if drop_nans:
                full_outlier = pd.Series(False, index=dfc.index)
                full_outlier.loc[x_for_calc.index] = outlier_mask
                outlier_mask = full_outlier
            else:
                outlier_mask = outlier_mask.reindex(dfc.index).fillna(True)
        
        if outlier_mask is not None:
            to_replace = outlier_mask & ~non_numeric_mask
            dfc.loc[to_replace, col] = 0
        
        if replace_nans_with_zero:
            nan_mask = x_numeric.isna() & dfc[col].isna()
            dfc.loc[nan_mask, col] = 0
    
    return dfc


def _process_outliers_interactive(df: pd.DataFrame, method: str) -> pd.DataFrame:
    """CLI helper to ask user for outlier decisions (internal, but exposed for direct use). Fully independent."""
    dfc = df.copy()
    numeric_cols = dfc.select_dtypes(include=[np.number]).columns.tolist()
    summary = []

    for col in numeric_cols:
        mask = detect_outliers(dfc, columns=[col], method=method)
        n = (~mask).sum()
        if n > 0:
            vals = dfc.loc[~mask, col]
            summary.append({'Column': col, 'Count': n, 'Min': vals.min(), 'Max': vals.max()})

    if not summary:
        print(">> No outliers detected.")
        return dfc

    print(f"\n--- OUTLIER DETECTION ({method.upper()}) ---")
    print(f"{'Column':<20} | {'Count':<8} | {'Min':<10} | {'Max':<10}")
    print("-" * 60)
    for row in summary:
        print(f"{row['Column']:<20} | {row['Count']:<8} | {round(row['Min'], 2):<10} | {round(row['Max'], 2):<10}")
    print("-" * 60)

    while True:
        print("\nOptions: [A] Clean All, [S] Select Columns, [N] Skip")
        choice = input("Decision (A/S/N): ").strip().upper()
        if choice == 'N':
            return dfc
        if choice == 'A':
            return replace_outliers_with_zero_safe(dfc, columns=numeric_cols, method=method)
        if choice == 'S':
            targets = []
            for row in summary:
                if input(f"Clean {row['Column']}? (y/n): ").lower() == 'y':
                    targets.append(row['Column'])
            return replace_outliers_with_zero_safe(dfc, columns=targets, method=method)
    
        print("Invalid selection.")
        
