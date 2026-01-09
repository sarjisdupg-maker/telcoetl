import sys
import argparse
import logging
from active.pipeline import ETLPipeline
from active.config import DEFAULT_STRATEGY

def main():
    parser = argparse.ArgumentParser(description="Unified ETL Pipeline (Oracle Production)")
    parser.add_argument("--file", required=True, help="Path to source CSV file")
    parser.add_argument("--table", required=True, help="Target Oracle table name")
    parser.add_argument("--strategy", default=DEFAULT_STRATEGY, choices=['MODERN', 'LEGACY'], 
                        help=f"Processing strategy (default: {DEFAULT_STRATEGY})")
    parser.add_argument("--config", default="csv/config.yml", help="Path to config.yml for dynamic updates")
    parser.add_argument("--log", default="INFO", help="Logging level (DEBUG, INFO, etc.)")

    args = parser.parse_args()

    # Configure logging
    logging.basicConfig(
        level=getattr(logging, args.log.upper()),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    try:
        pipeline = ETLPipeline(strategy=args.strategy)
        result = pipeline.run(args.file, args.table, config_path=args.config)
        
        print("\n" + "="*40)
        print("PIPELINE EXECUTION COMPLETE")
        print("="*40)
        for k, v in result.items():
            print(f"{k.capitalize()}: {v}")
        print("="*40)

    except Exception as e:
        print(f"\nCRITICAL ERROR: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
