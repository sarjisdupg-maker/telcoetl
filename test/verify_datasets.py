import pandas as pd
import os

files = ['test/titanic.csv', 'test/telco_churn.csv', 'test/iris.csv']

for f in files:
    if os.path.exists(f):
        try:
            df = pd.read_csv(f)
            print(f"File: {f}")
            print(f"Rows: {len(df)}")
            print(f"Columns: {list(df.columns)}")
            print("-" * 30)
        except Exception as e:
            print(f"Error reading {f}: {e}")
    else:
        print(f"File not found: {f}")
