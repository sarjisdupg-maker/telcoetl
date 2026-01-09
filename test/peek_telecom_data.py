import pandas as pd
import os

csv_dir = 'csv'
files = [f for f in os.listdir(csv_dir) if f.endswith('.csv')]

print(f"Peeking into {len(files)} files in '{csv_dir}' folder:\n")

for f in files:
    path = os.path.join(csv_dir, f)
    try:
        # Some telecom csvs might use semicolons or specific encodings
        # We'll try common defaults
        df = pd.read_csv(path, nrows=5)
        print(f"--- File: {f} ---")
        print(df)
        print("\n" + "="*50 + "\n")
    except Exception as e:
        print(f"Error reading {f}: {e}\n")
