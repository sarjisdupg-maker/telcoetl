import re, os
import pandas as pd
import numpy as np
from sqlalchemy import Table, MetaData, select, update, insert, inspect, and_, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy import inspect, Table, Column, MetaData
from collections import defaultdict
from typing import Union, List, Dict, Any
import datetime as dt
from .sql_connect import SqlConnect
from .dtype_trans import df_to_table_datatype, auto_convert_dtypes_ml, dict_to_table_datatype, cast_dataframe_columns
from .built_where import sql_where, single_list_query, multi_list_query, parse_plain_sql
from .upsert import upsert_execute, upsert_lazy, upsert_bulk_enhanced


class Alchemy:
    
    def __init__(self, sql_connect, server, is_execute=False, verb=True, writer_dir=None, write=True):
        self.sql_connect = sql_connect
        self.ins = inspect(self.sql_connect.engine)
        self.server = server
        self.table_name = None
        self.data, self.unique_constraint, self.update_fields = pd.DataFrame([]), None, None
        self.is_execute = is_execute
        print('is_execute is set to - ', self.is_execute)
        self.verb = verb
        print('details verb print is set to - ', self.verb)
        self.counts, self.write = 0, write
        self.writer_dir = os.getcwd() + '\\writer' if writer_dir is None else writer_dir
        try: os.mkdir(self.writer_dir)
        except: pass
    
    def execute(self, query, param = None):
        if self.verb == True:
            print('query:', query)
            print('param:', param)
        
        if self.is_execute==False: 
            return query, param
        else:
            with self.sql_connect.session_scope() as session:
                try:
                    query = query.strip()
                    result = session.execute(text(query)) if param is None else session.execute(text(query), param)
                    if query.lower().startswith("select"):
                        df = pd.DataFrame(result.fetchall())
                        if not df.empty:
                            df.columns = result.keys()
                        return df
                    session.commit()
                    affected_rows = result.rowcount
                    if self.verb == True: print({"success": True,"affected_rows": affected_rows})
                    return {"success": True,"affected_rows": affected_rows}
                except Exception as e:
                    if self.verb == True: print({"success": False,"error": str(e),"query": query,"parameters": param})
                    return {"success": False,"error": str(e),"query": query,"parameters": param}

    def table_info(self, table_name: str):
        return self.ins.get_columns(table_name)
    
    def columns_datatype(self, table_name: str):
        columns_info = self.ins.get_columns(table_name)
        return {col["name"]: col["type"].__visit_name__ for col in columns_info}
    
    def build_where(self, conditions, expression):
        dc = single_list_query(conditions)
        alchemy_query = dc['alchemy_query']
        params = dc['alchemy_params']
        if expression is None:
            conditions = list(alchemy_query.values())
            query = ' AND '.join(conditions)
        else:
            def replace_condition(match):
                condition_num = int(match.group(1))
                return alchemy_query[condition_num]
            query = re.sub(r'\b(\d+)\b', replace_condition, expression)
        return query, params
    
    def insert(self, table, insert_params, dtype_convert=True):
        '''Building SQL INSERT INTO query from dictionary to apply with SQLAlchemy'''
        if dtype_convert == True:
            if self.ins.has_table(table) == False:
                df = insert_params if isinstance(insert_params, pd.DataFrame) else pd.DataFrame([insert_params])
                return self.export_df(table, df)
            else:
                insert_params = dict_to_table_datatype(insert_params, self.table_info(table))
        columns = ', '.join(insert_params.keys())
        placeholders = ', '.join(f':{key}' for key in insert_params.keys())
        query = f"INSERT INTO {table} ({columns}) VALUES ({placeholders})"
        insert_result = self.execute(query, insert_params)
        if isinstance(insert_result, dict) and insert_result.get("success") and self.verb==True: 
            print(insert_result)
            return self.select(table)
        else: 
            return insert_result
            
    def update(self, table, update_params, where, expression=None, dtype_convert=True):
        if dtype_convert == True:
            update_params = dict_to_table_datatype(update_params, self.table_info(table))
        '''Building SQL UPDATE query from dictionary to apply with SQLAlchemy'''
        where_clause, param = self.build_where(where, expression)
        set_clause = ', '.join(f"{key} = :{key}" for key in update_params.keys())
        query = f"UPDATE {table} SET {set_clause} WHERE {where_clause}"
        update_params.update(param)
        if self.is_execute == False: return query, update_params
        update_rs = self.execute(query, update_params)
        if isinstance(update_rs, dict) and update_rs.get("success") == True and self.verb == True:
            print(update_rs)
            return self.select(table)
        else:
            return update_rs

    def delete(self, table, where_clause):
        '''Building SQL DELETE query to apply with SQLAlchemy'''
        query = f"DELETE FROM {table} WHERE {where_clause}"
        return self.execute(query)
    
    def select(self, table, where=None, expression=None,  columns=['*']):
        param = None
        if where is not None:
            p, param = self.build_where(where, expression)
            query = f"SELECT {','.join(columns)} FROM {table} WHERE {p}"
        else:
            query = f"SELECT {','.join(columns)} FROM {table}"
        return self.execute(query, param)

    def upsert_execute(self, select, update, insert):
        """Execute upsert operation using separated function"""
        return upsert_execute(self.sql_connect, select, update, insert, self.is_execute, self.verb)

    def export_df(self, table, dataframe, if_exist = 'replace'):
        try:
            dataframe = auto_convert_dtypes_ml(dataframe)
            dataframe.to_sql(table, self.sql_connect.engine, index=False, if_exists=if_exist) # type: ignore
            self.sql_connect.engine.connect().commit()
            print(f"data exported sucessfully in table {table}")
            return 0
        except:
            print("data export failed")
            return 1
      
    def get_cell_value(self):
        pass
        
    def columns_not_indb(self, table, data):
        existing_columns = [col['name'] for col in self.ins.get_columns(table)]
        columns = set(data.columns) if isinstance(data, pd.DataFrame) else set(list(data))
        invalid = columns - set(existing_columns)
        return invalid

    def drop_invalid_columns(self, table, dataframe):
        invalid_columns = self.columns_not_indb(table, dataframe)
        if invalid_columns:
            dataframe = dataframe.drop(columns=invalid_columns)
            print(f"Dropped non-existent columns: {', '.join(invalid_columns)}")
        return dataframe, invalid_columns

    def transform_dtypes(self, table_name, dataframe):
        metadata = MetaData()
        table = Table(table_name, metadata, autoload_with=self.sql_connect.engine)
        existing_columns = [col.name for col in table.columns]
        dataframe = cast_dataframe_columns(dataframe, table, existing_columns, self.table_info(table_name))
        return dataframe
    
    def upsert_lazy(self, table, data, update_fields=None, where_condition=None, expression=None, file_path=None):
        """Lazy upsert operation using separated function"""
        return upsert_lazy(self, table, data, update_fields, where_condition, expression, file_path, self.writer_dir, self.write)

    def upsert_bulk(self, table, data, unique_constraint):
        """Building SQL UPSERT query from dictionary to apply with SQLAlchemy using separated function"""
        return upsert_bulk_enhanced(self, table, data, unique_constraint)


if __name__ == "__main__":
    server = 'sqlite'
    y = SqlConnect(server,'test.db')
    ob = Alchemy(sql_connect=y, server=server)
    table_name='T3'
    unique_constraint=['SL']
    update_fields=['ALERTTYPE', 'SEVERITY']
    x = ob.upsert_lazy(table_name, pd.read_csv('a1.csv'), unique_constraint, update_fields, '1 and 2')


