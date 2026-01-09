import yaml
import os
import logging
from typing import Optional
from .pipeline import ETLPipeline

def run_batch(folder_path: str, config_yml_path: str = 'csv/config.yml', strategy: Optional[str] = None):
    """
    Reads CSV files from a folder and config.yml from csv folder, 
    then applies ETLPipeline with the specific configuration.
    """
    logger = logging.getLogger("BatchRunner")
    
    if not os.path.exists(config_yml_path):
        logger.warning(f"Config file not found: {config_yml_path}. Proceeding with auto-detection.")
        config = {}
    else:
        with open(config_yml_path, 'r') as f:
            config = yaml.safe_load(f) or {}

    pipeline = ETLPipeline(strategy=strategy)
    results = []

    for filename in os.listdir(folder_path):
        if filename.endswith('.csv'):
            csv_path = os.path.join(folder_path, filename)
            # Table name is filename without extension
            base_name = os.path.splitext(filename)[0]
            table_name = base_name.upper()
            
            # Lookup config (case-insensitive key match)
            table_config = next((v for k, v in config.items() if k.upper() == base_name.upper()), {})
            
            pk = table_config.get('pk')
            dtypes = table_config.get('dtypes')
            operation = table_config.get('operation')
            
            logger.info(f"Processing {filename} with config: PK={pk}, dtypes={dtypes}, operation={operation}")
            try:
                result = pipeline.run(csv_path, base_name, pk_override=pk, dtype_override=dtypes, config_path=config_yml_path, operation_override=operation)
                results.append({"file": filename, "status": "success", "result": result})
            except Exception as e:
                logger.error(f"Failed to process {filename}: {e}", exc_info=True)
                results.append({"file": filename, "status": "failed", "error": str(e)})

    return results

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    # Example usage: apply to the csv/ folder
    run_batch('csv')
