import re, math, json, pandas as pd
from typing import Dict, Any, List, Iterable
from sqlalchemy import text, Table, MetaData, column, insert, update
from sqlalchemy.exc import SQLAlchemyError

class DFT:
    def __init__(self, SqlCon, server: str):
        self.sc = sqlcon
        self.db = server.lower()
        self.meta = MetaData()
        self.map = {
            'oracle':    {'str':'VARCHAR2(255)','int':'NUMBER','float':'FLOAT','bool':'NUMBER(1)','date':'DATE','bytes':'BLOB'},
            'mssql':     {'str':'VARCHAR(255)','int':'BIGINT','float':'FLOAT','bool':'BIT','date':'DATETIME2','bytes':'VARBINARY(MAX)'},
            'mysql':     {'str':'VARCHAR(255)','int':'BIGINT','float':'DOUBLE','bool':'TINYINT(1)','date':'DATETIME','bytes':'BLOB'},
            'postgres':  {'str':'VARCHAR(255)','int':'BIGINT','float':'DOUBLE PRECISION','bool':'BOOLEAN','date':'TIMESTAMP','bytes':'BYTEA'},
            'sqlite':    {'str':'TEXT','int':'INTEGER','float':'REAL','bool':'INTEGER','date':'TEXT','bytes':'BLOB'}
        }[self.db]

    # ---------- dtype helpers ----------



    def _dtype_from_table(self, df: pd.DataFrame, info: List[Dict[str, Any]]) -> pd.DataFrame:
        tmap = {c['name']:str(c['type']).lower() for c in info}
        for col in df.columns:
            if col not in tmap: continue
            sql_t = tmap[col]
            if 'date' in sql_t: df[col] = pd.to_datetime(df[col], errors='coerce')
            elif 'int' in sql_t: df[col] = pd.to_numeric(df[col], errors='coerce', downcast='integer')
            elif 'float' in sql_t: df[col] = pd.to_numeric(df[col], errors='coerce')
            else: df[col] = df[col].astype(str)
        return df

    def _dtype_to_table(self, df: pd.DataFrame) -> Dict[str,str]:
        return {c:self._pd2sql(str(df[c].dtype)) for c in df.columns}

    # ---------- table / column management ----------
    def _map_alter_filter_column(self, df: pd.DataFrame, info: List[Dict[str,Any]], add_column: bool=True) -> pd.DataFrame:
        existing = {c['name'] for c in info}
        if add_column:
            for col in df.columns:
                if col in existing: continue
                col_type = self._pd2sql(str(df[col].dtype))
                self.sc.execute(f'ALTER TABLE {self.table} ADD {col} {col_type}')
        else:
            df = df[[c for c in df.columns if c in existing]]
        return df

    def _map_alter_forced(self, info: List[Dict[str,Any]], mapping: Dict[str,str]):
        for col, sql_t in mapping.items():
            self.sc.execute(f'ALTER TABLE {self.table} MODIFY {col} {sql_t}' if self.db!='postgres' else f'ALTER TABLE {self.table} ALTER COLUMN {col} TYPE {sql_t}')

    # ---------- utils ----------
    def _chunks(self, it: Iterable[Dict[str,Any]], n: int):
        for i in range(0, len(it), n): yield it[i:i+n]

    def to_dict(self, df: pd.DataFrame) -> List[Dict[str,Any]]:
        return json.loads(df.to_json(orient='records'))

    def to_df(self, data: List[Dict[str,Any]]) -> pd.DataFrame:
        return pd.DataFrame(data)

    def process_table(self, table: str, df: pd.DataFrame):
        cols = self._dtype_to_table(df)
        cols_sql = ','.join(f'{k} {v}' for k,v in cols.items())
        self.sc.execute(f'CREATE TABLE {table} ({cols_sql})')
        return cols

    # ---------- core insert / update ----------
    def append(self, df: pd.DataFrame, table: str, add_column: bool=False, forced: bool=False, fallback: bool=False, batch: int=1000):
        self.table = table
        if table not in self.sc.db_tables():
            self.process_table(table, df)
        info = self.sc.table_info(table)
        df = self._dtype_from_table(df, info)
        if add_column: df = self._map_alter_filter_column(df, info, True)
        else: df = self._map_alter_filter_column(df, info, False)
        if forced: self._map_alter_forced(info, self._dtype_to_table(df))
        self.batch_insert(df, table, batch_size=batch, fallback=fallback)

    def upsert(self, df: pd.DataFrame, table: str, key_cols: List[str], batch: int=1000, fallback: bool=False):
        self.table = table
        if table not in self.sc.db_tables(): self.process_table(table, df)
        info = self.sc.table_info(table)
        df = self._dtype_from_table(df, info)
        cols = df.columns.tolist()
        placeholders = ','.join(f':{c}' for c in cols)
        sets = ','.join(f'{c}=EXCLUDED.{c}' if self.db=='postgres' else f'{c}=VALUES({c})' for c in cols if c not in key_cols)
        if self.db=='postgres':
            sql = f'INSERT INTO {table} ({",".join(cols)}) VALUES ({placeholders}) ON CONFLICT ({",".join(key_cols)}) DO UPDATE SET {sets}'
        elif self.db=='mysql':
            sql = f'INSERT INTO {table} ({",".join(cols)}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {sets}'
        else:  # generic MERGE
            tgt = ' AND '.join([f't.{k}=s.{k}' for k in key_cols])
            updates = ','.join([f'{c}=s.{c}' for c in cols if c not in key_cols])
            sql = f'MERGE INTO {table} t USING (SELECT {placeholders}) s ON ({tgt}) WHEN MATCHED THEN UPDATE SET {updates} WHEN NOT MATCHED THEN INSERT ({",".join(cols)}) VALUES ({placeholders})'
        self.batch_insert(df, table, sql_override=sql, batch_size=batch, fallback=fallback)

    # ---------- batch insert ----------
    def batch_insert(self, data: pd.DataFrame, table: str, batch_size: int=1000, fallback: bool=False, sql_override: str=None):
        records = self.to_dict(data)
        if not records: return
        cols = records[0].keys()
        base_sql = sql_override or f'INSERT INTO {table} ({",".join(cols)}) VALUES ({",".join(":"+c for c in cols)})'
        try:
            for chunk in self._chunks(records, batch_size):
                self.sc.execute(base_sql, chunk)
        except SQLAlchemyError as e:
            if fallback:
                self.fallback_to_lazy_insert(base_sql, records)
            else: raise

    # ---------- fallback single row insert ----------
    def fallback_to_lazy_insert(self, sql: str, records: List[Dict[str,Any]]):
        for r in records:
            try: self.sc.execute(sql, r)
            except Exception as e:
                r2={k:(None if (isinstance(v,float) and math.isnan(v)) else (str(v).strip() if isinstance(v,str) else v)) for k,v in r.items()}
                try: self.sc.execute(sql, r2)
                except Exception as ex:
                    print('Row failed:', r2, ex)

    # ---------- bulk update ----------
    def update(self, df: pd.DataFrame, table: str, match_cols: List[str], fallback: bool=False, batch: int=1000):
        cols=df.columns.tolist()
        sets=','.join(f'{c}=:{c}' for c in cols if c not in match_cols)
        cond=' AND '.join(f'{c}=:{c}' for c in match_cols)
        sql=f'UPDATE {table} SET {sets} WHERE {cond}'
        self.batch_insert(df, table, sql_override=sql, batch_size=batch, fallback=fallback)
        
