"""
smart_schema.py
Compact helper that
1) “smart–casts” object columns ➜ typed DataFrame
2) builds CREATE-TABLE DDL   (oracle | mssql | mysql | postgres | sqlite)
3) returns a minimal JSON-Schema (draft-07 flavour)

Public call
-----------
clean_df, ddl_sql, json_def = prepare(df, 'my_table',
                                      dialect='postgres', pk='id',
                                      fk=[('role_id','roles','id')])

Dependencies : pandas only.
"""

from __future__ import annotations
import re, json, logging, pandas as pd
from enum import Enum
from typing import List, Dict
from .cast_df import cast_df as cast_df_robust

# Aliases for backward compatibility
cast_dataframe = cast_df_robust



##############################################################################
# ───── meta (dialects, type-maps, quoting) ──────────────────────────────────
##############################################################################
class Dialect(str, Enum):
    ORACLE='oracle'; MSSQL='mssql'; MYSQL='mysql'; POSTGRES='postgres'; SQLITE='sqlite'

# generic fallback
_COMMON = {'object':'TEXT','string':'TEXT','category':'TEXT',
           'int64':'BIGINT','Int64':'BIGINT','float32':'FLOAT','float64':'DOUBLE',
           'bool':'BOOLEAN','boolean':'BOOLEAN',
           'datetime64[ns]':'TIMESTAMP','datetime64[us]':'TIMESTAMP',
           'timedelta[ns]':'BIGINT'}

# per-dialect overrides (flattened => lookup O(1))
_OVR = {
 Dialect.ORACLE:{
  'object':'VARCHAR2(255)','category':'VARCHAR2(255)','string':'VARCHAR2(255)',
  'int64':'NUMBER','Int64':'NUMBER','int':'NUMBER',
  'float64':'BINARY_DOUBLE','float32':'BINARY_FLOAT','float':'BINARY_DOUBLE',
  'bool':'NUMBER(1,0)','boolean':'NUMBER(1,0)','datetime64[ns]':'DATE','datetime64[us]':'DATE',
  'datetime':'DATE','timedelta[ns]':'INTERVAL DAY TO SECOND','timedelta':'INTERVAL DAY TO SECOND'},
 Dialect.MSSQL:{
  'object':'NVARCHAR(255)','category':'NVARCHAR(255)','string':'NVARCHAR(255)',
  'int64':'BIGINT','Int64':'BIGINT','int':'INT',
  'float64':'FLOAT','float32':'REAL','float':'FLOAT',
  'bool':'BIT','datetime64[ns]':'DATETIME2','datetime64[us]':'DATETIME2',
  'datetime':'DATETIME2','timedelta[ns]':'TIME','timedelta':'TIME'},
 Dialect.MYSQL:{
  'object':'VARCHAR(255)','category':'VARCHAR(255)','string':'VARCHAR(255)',
  'int64':'BIGINT','Int64':'BIGINT','int':'INT',
  'float64':'DOUBLE','float32':'FLOAT','float':'DOUBLE',
  'bool':'TINYINT(1)','datetime64[ns]':'DATETIME','datetime':'DATETIME',
  'timedelta[ns]':'TIME','timedelta':'TIME'},
 Dialect.POSTGRES:{
  'object':'VARCHAR(255)','category':'VARCHAR(255)','string':'VARCHAR(255)',
  'int64':'BIGINT','Int64':'BIGINT','int':'INTEGER',
  'float64':'DOUBLE PRECISION','float32':'REAL','float':'DOUBLE PRECISION',
  'bool':'BOOLEAN','datetime64[ns]':'TIMESTAMP','datetime':'TIMESTAMP',
  'timedelta[ns]':'INTERVAL','timedelta':'INTERVAL'},
 Dialect.SQLITE:{
  'int64':'INTEGER','Int64':'INTEGER','bool':'INTEGER',
  'timedelta[ns]':'INTEGER','timedelta':'INTEGER'}           # rest via _COMMON
}

ESC = { Dialect.ORACLE:   lambda n: n.upper() if re.fullmatch(r'[A-Za-z][\w$#]{0,29}',n) else f'"{n}"',
        Dialect.MSSQL:    lambda n: f'[{n.replace("]","]]")}]',
        Dialect.MYSQL:    lambda n: f'`{n.replace("`","``")}`',
        Dialect.POSTGRES: lambda n: f'"{n}"',
        Dialect.SQLITE:   lambda n: f'"{n}"' }

##############################################################################
# ───── heuristic column casting ─────────────────────────────────────────────
##############################################################################
_PAT = {'int':r'^-?\d+$',
        'float':r'^-?\d+\.\d+$',
        'bool':r'^(true|false|yes|no|t|f|1|0)$',
        'date':r'^\d{4}-\d{2}-\d{2}$',
        'ts':r'^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}'}



##############################################################################
# ───── builders : sql-type, ddl, json-schema ────────────────────────────────
##############################################################################
def _sql_type(pd_dtype:str, d:Dialect)->str:
    return _OVR[d].get(pd_dtype, _COMMON.get(pd_dtype,'TEXT'))

def ddl(df:pd.DataFrame, table:str, *, dialect:Dialect=Dialect.ORACLE,
        schema:str|None=None, pk:list[str]|str|None=None,
        fk:list[tuple[str,str,str]]|None=None,
        auto_inc:bool=True)->str:
    esc=ESC[dialect]; pk=[pk] if isinstance(pk,str) else pk or []
    lines=[]
    for c in df.columns:
        sql=_sql_type(str(df[c].dtype),dialect); extra=''
        if auto_inc and c in pk and re.match(r'(?i)(big)?int|number',sql):
            if   dialect==Dialect.MYSQL:    extra=' AUTO_INCREMENT'
            elif dialect==Dialect.MSSQL:    extra=' IDENTITY(1,1)'
            elif dialect==Dialect.POSTGRES: sql='BIGSERIAL' if 'BIG' in sql else 'SERIAL'
            elif dialect==Dialect.SQLITE:   extra=' PRIMARY KEY AUTOINCREMENT'; pk=[]
        lines.append(f"{esc(c)} {sql}{extra}")
    if pk: lines.append(f"PRIMARY KEY ({', '.join(map(esc,pk))})")
    if fk:
        for i,(col,rt,rc) in enumerate(fk,1):
            lines.append(f"FOREIGN KEY ({esc(col)}) REFERENCES {esc(rt)}({esc(rc)})")
    tbl = (f"{esc(schema)}." if schema else '') + esc(table)
    suffix=" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4" if dialect==Dialect.MYSQL else ''
    return "CREATE TABLE "+tbl+" (\n    "+",\n    ".join(lines)+f"\n){suffix}"

def json_schema(df:pd.DataFrame)->dict:
    j=lambda d:'integer' if 'int' in d else 'number' if 'float' in d else \
               'boolean' if d=='boolean' else 'string'
    return {'type':'object',
            'properties':{c:{'type':j(str(df[c].dtype))} for c in df}}

##############################################################################
# ───── facade ───────────────────────────────────────────────────────────────
##############################################################################
def prepare(df:pd.DataFrame, table:str, *,
            dialect:Dialect='oracle', schema:str|None=None,
            pk:list[str]|str|None=None,
            fk:list[tuple[str,str,str]]|None=None,
            th:int=50, sample_ratio:float=0.05, min_sample:int=5)\
          ->tuple[pd.DataFrame,str,dict]:
    clean=cast_df_robust(df, th=th, sample_ratio=sample_ratio, min_sample=min_sample)
    return clean, ddl(clean,table,dialect=dialect,schema=schema,pk=pk,fk=fk), json_schema(clean)

##############################################################################
# ───── backward compatibility ───────────────────────────────────────────────
##############################################################################
def auto_convert_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    return cast_df_robust(df)

def df_to_table_datatype(df: pd.DataFrame, table_dtype: List[Dict]) -> pd.DataFrame:
    df = cast_df_robust(df)
    type_mapping = {
        'INTEGER': 'Int64', 'BIGINT': 'Int64', 'SMALLINT': 'Int64', 'NUMBER': 'Int64',
        'TEXT': 'object', 'VARCHAR': 'object', 'NVARCHAR': 'object', 'VARCHAR2': 'object',
        'FLOAT': 'float64', 'DOUBLE': 'float64', 'REAL': 'float64', 'BINARY_DOUBLE': 'float64',
        'BOOLEAN': 'boolean', 'BIT': 'boolean', 'TINYINT': 'boolean',
        'DATETIME': 'datetime64[ns]', 'TIMESTAMP': 'datetime64[ns]', 'DATE': 'datetime64[ns]', 'DATETIME2': 'datetime64[ns]'
    }
    for column in table_dtype:
        col_name = column['name']
        col_type = str(column['type']).upper()
        if col_name not in df.columns:
            continue
        for sql_type, pandas_type in type_mapping.items():
            if sql_type in col_type:
                try:
                    if pandas_type == 'object':
                        df[col_name] = df[col_name].astype(str)
                    elif pandas_type == 'datetime64[ns]':
                        df[col_name] = pd.to_datetime(df[col_name], errors='coerce')
                    elif pandas_type == 'boolean':
                        df[col_name] = df[col_name].astype('boolean')
                    else:
                        df[col_name] = df[col_name].astype(pandas_type)
                except Exception as e:
                    logging.warning(f"Failed to cast {col_name}: {e}")
                break
    return df

generate_ddl = prepare

##############################################################################
# ───── quick demo ───────────────────────────────────────────────────────────
##############################################################################
if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(levelname)s:%(message)s')
    demo=pd.DataFrame({'id':[1,2],'name':['Ann','Bob'],'active':['yes','no'],
                       'score':['12.5','16.3'],'created':['2024-05-01 10:00:00',
                                                           '2024-05-02 11:00:00']})
    for d in Dialect:
        df2, ddl_sql, js = prepare(demo,'users',dialect=d,pk='id',
                                   fk=[('id','other','user_id')])
        print(f'\n── {d.value.upper()} ──\n{ddl_sql}')
    print('\nJSON schema:\n',json.dumps(js,indent=2,default=str))