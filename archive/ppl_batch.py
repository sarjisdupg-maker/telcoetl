import argparse
import logging
import sys
import os

# Add current dir to path to ensure relative imports work if needed
sys.path.append(os.getcwd())

from active.batch_runner import run_batch

def main():
    parser = argparse.ArgumentParser(description="Batch ETL Pipeline - Process a folder of CSVs using config.yml")
    parser.add_argument("--dir", required=True, help="Directory containing CSV files to process")
    parser.add_argument("--config", default="csv/config.yml", help="Path to config.yml (default: csv/config.yml)")
    parser.add_argument("--strategy", choices=["MODERN", "LEGACY"], help="Override default strategy")
    
    args = parser.parse_args()
    
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    print(f"\n{'='*60}")
    print(f"Starting Batch ETL Process for directory: {args.dir}")
    print(f"{'='*60}\n")
    
    results = run_batch(args.dir, config_yml_path=args.config, strategy=args.strategy)
    
    print(f"\n{'='*60}")
    print("BATCH PROCESS COMPLETE")
    print(f"{'='*60}")
    for res in results:
        status = res['status'].upper()
        file = res['file']
        if status == 'SUCCESS':
            print(f"✅ {file}: {res['result'].get('rows', 0)} rows processed ({res['result'].get('strategy')})")
        else:
            print(f"❌ {file}: FAILED - {res.get('error')}")
    print(f"{'='*60}\n")

if __name__ == "__main__":
    main()
