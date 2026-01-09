import pandas as pd
import time
import logging
import yaml
import os
from sqlalchemy import text, inspect
from typing import List, Dict, Any, Optional

from sqlfunc.sql_connect import SqlConnect
from sqlfunc.cast_df import cast_df
from funclib.data_profile import profile_dataframe, get_pk
from funclib.proc_ddl import df_ddl
from funclib.schema_manager import SchemaManager

# Strategies
from legacy.corrector import DataCorrector as LegacyCorrector
from sqlfunc.upsert import upsert_bulk
from sqlfunc.uni_corrector import SchemaAligner
from sqlfunc.smart_upsert import smart_upsert

from .config import ORACLE_CONFIG, DEFAULT_STRATEGY

class ETLPipeline:
    def __init__(self, strategy: str = DEFAULT_STRATEGY):
        self.strategy = strategy.upper()
        self.db = SqlConnect(**ORACLE_CONFIG)
        self.engine = self.db.engine
        self.sm = SchemaManager(self.engine)
        self.logger = logging.getLogger("ETLPipeline")

    def _sanitize_column_names(self, df: pd.DataFrame) -> pd.DataFrame:
        """Basic character sanitization. Reserved keywords are handled by proc_ddl via quoting."""
        df.columns = [c.upper().replace(' ', '_').replace(':', '_') for c in df.columns]
        return df

    def _get_table_exists(self, table_name: str) -> bool:
        inspector = inspect(self.engine)
        return inspector.has_table(table_name) or inspector.has_table(table_name.upper())

    def run(self, csv_path: str, table_name: str, pk_override: List[str] = None, dtype_override: Dict[str, Any] = None, config_path: str = None, operation_override: str = None):
        self.logger.info(f"Starting Pipeline for {csv_path} -> {table_name} (Strategy: {self.strategy})")
        table_name_orig = table_name
        table_name = table_name.upper()

        # 1. Read and Sanitize
        df = pd.read_csv(csv_path)
        df = self._sanitize_column_names(df)
        df = cast_df(df, dtype=dtype_override) # Always cast early, respect overrides
        self.logger.info(f"Loaded {len(df)} rows, {len(df.columns)} columns.")

        # 2. Branch: Ingest New or Sync Existing
        operation = operation_override or "upsert" 
        if not self._get_table_exists(table_name):
            df, pk_cols, detected_pk = self._handle_new_table(df, table_name, pk_override=pk_override)
            
            # If we don't have an override, and we detected a PK, update config
            if config_path and not pk_override:
                operation = "upsert" if pk_cols else "insert"
                self._update_config_file(config_path, table_name_orig, pk_cols, operation)
        else:
            df, pk_cols = self._handle_existing_table(df, table_name, pk_override=pk_override)
            
        # 3. Execution Phase (Legacy vs Modern vs Insert)
        if operation == "insert" or not pk_cols:
            self.logger.info("Executing Pure Insert Strategy (Append Mode)")
            return self._run_insert(df, table_name)

        if self.strategy == 'LEGACY':
            return self._run_legacy(df, table_name, pk_cols)
        else:
            return self._run_modern(df, table_name, pk_cols)

    def _run_insert(self, df: pd.DataFrame, table_name: str):
        start = time.time()
        # Basic to_sql append. For production, we might want to use a safer bulk insert.
        df.to_sql(table_name, self.engine, if_exists='append', index=False)
        elapsed = time.time() - start
        self.logger.info(f"Insert Load Complete in {elapsed:.4f}s")
        return {"strategy": "INSERT", "time": elapsed, "rows": len(df)}

    def _update_config_file(self, config_path: str, table_key: str, pk: List[str], operation: str):
        """Update or create entry in config.yml."""
        try:
            config = {}
            if os.path.exists(config_path):
                with open(config_path, 'r') as f:
                    config = yaml.safe_load(f) or {}

            # Don't overwrite if already exists and has meaningful data
            if table_key in config:
                # If it exists, we only update if it was empty or specifically missing PK
                if not config[table_key].get('pk'):
                    config[table_key]['pk'] = pk
                    config[table_key]['operation'] = operation
            else:
                config[table_key] = {
                    'pk': pk,
                    'operation': operation
                }

            with open(config_path, 'w') as f:
                yaml.dump(config, f, default_flow_style=False, sort_keys=False)
            self.logger.info(f"Updated config file {config_path} for {table_key}")
        except Exception as e:
            self.logger.error(f"Failed to update config file: {e}")

    def _handle_new_table(self, df: pd.DataFrame, table_name: str, pk_override: List[str] = None):
        self.logger.info(f"Table {table_name} does not exist. Initializing Ingestion Mode.")
        
        # [A] Data already casted in run()
        df_cast = df
        
        # [B] PK Identification
        if pk_override:
            self.logger.info(f"Using explicit PK override: {pk_override}")
            final_pk = pk_override
            final_df = df_cast
            pk_cols = [pk_override] if isinstance(pk_override, str) else pk_override
        else:
            df_info = profile_dataframe(df_cast)
            df_pk, pk_name, pk_meta = get_pk(df_cast, df_info)
            pk_cols = pk_meta['components']
            
            if 'pk' in df_pk.columns and 'pk' not in df_cast.columns:
                self.logger.info(f"Using synthetic PK column: pk (Alias for: {pk_name})")
                final_pk = 'pk'
                final_df = df_pk
            else:
                final_pk = pk_cols
                final_df = df_pk

        # [C] DDL & Create
        ddl_sql, _ = df_ddl(final_df, table_name, server='oracle', pk=final_pk, cast=False)
        ddl_sql = ddl_sql.strip().rstrip(';')
        with self.engine.begin() as conn:
            conn.execute(text(f"DROP TABLE {table_name}")) if self._get_table_exists(table_name) else None
            conn.execute(text(ddl_sql))
        
        self.logger.info(f"Created table {table_name} with PK: {final_pk}")
        pk_list = [final_pk] if isinstance(final_pk, str) else final_pk
        return final_df, pk_list, (pk_list if not pk_override else [])

    def _handle_existing_table(self, df: pd.DataFrame, table_name: str, pk_override: List[str] = None):
        self.logger.info(f"Table {table_name} exists. Initializing Sync Mode.")
        
        # [A] Synchronize Columns
        details = self.sm.get_table_details(table_name)
        existing_cols = {c.upper() for c in details['columns'].keys()}
        
        # Use provided PK or detect from DB
        if pk_override:
            self.logger.info(f"Using explicit PK override for Sync: {pk_override}")
            pk_cols = [pk_override] if isinstance(pk_override, str) else pk_override
        else:
            pk_cols = details.get('pk', [])
        
        for col in df.columns:
            if col.upper() not in existing_cols:
                self.logger.info(f"Adding missing column: {col.upper()}")
                self.sm.add_column(table_name, col.upper(), 'VARCHAR2(255)')
        
        # If 'PK' is a column in the table but not in our DF, we might need to synthesize it
        # especially if the ingestion logic created it.
        # But if pk_override is 'PK', we already handled it above.
        is_synthetic_pk = any(p.upper() == 'PK' for p in pk_cols)
        if is_synthetic_pk and 'PK' not in df.columns.map(lambda x: x.upper()):
             # Re-run profiling logic to get the composite/alias if needed
             df_info = profile_dataframe(df)
             df_pk, pk_name, pk_meta = get_pk(df, df_info)
             if pk_name.upper() == 'PK':
                 df = df_pk
        
        self.sm.refresh()
        return df, pk_cols

    def _run_legacy(self, df: pd.DataFrame, table_name: str, pk_cols: List[str]):
        self.logger.info("Executing Legacy Strategy (LegacyCorrector + upsert_bulk)")
        start = time.time()
        
        corrector = LegacyCorrector(self.engine)
        df_clean = corrector.sanitize(df, table_name)
        
        data_dicts = df_clean.to_dict('records')
        query, params = upsert_bulk(table_name, data_dicts, pk_cols, 'oracle')
        
        with self.engine.begin() as conn:
            conn.execute(text(query), params)
            
        elapsed = time.time() - start
        self.logger.info(f"Legacy Load Complete in {elapsed:.4f}s")
        return {"strategy": "LEGACY", "time": elapsed, "rows": len(df_clean)}

    def _run_modern(self, df: pd.DataFrame, table_name: str, pk_cols: List[str]):
        self.logger.info("Executing Modern Strategy (SchemaAligner + smart_upsert)")
        start = time.time()
        
        aligner = SchemaAligner('oracle')
        with self.engine.connect() as conn:
            df_clean = aligner.align(conn, df, table_name, truncate_strings=True)
        
        res = smart_upsert(self.engine, df_clean, table_name, unique_constraint=pk_cols, update_fields=list(df_clean.columns))
        
        elapsed = time.time() - start
        self.logger.info(f"Modern Load Complete in {elapsed:.4f}s. Result: {res}")
        return {"strategy": "MODERN", "time": elapsed, "rows": len(df_clean), "details": res}
