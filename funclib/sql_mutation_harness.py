"""
sql_mutation_harness.py - Deterministic SQL Write Validator (Pre-ETL Gate)
──────────────────────────────────────────────────────────────────────────
Validates DataFrame -> SQL safety via real, value-level INSERT/UPSERT/UPDATE ops.
Enforces explicit dialect behavior for Postgres, MySQL, SQLite, Oracle, MSSQL.
"""
from __future__ import annotations
import hashlib
import logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Literal, Optional, Tuple, Union
import pandas as pd
import numpy as np
from sqlalchemy import Table, MetaData, text, select, insert, update, inspect
from sqlalchemy.dialects import postgresql, mysql, sqlite
from sqlalchemy.engine import Engine

log = logging.getLogger(__name__)

@dataclass(frozen=True)
class ValidationError:
    op: str
    crosscheck: str
    col: str
    exp: Any
    act: Any
    dialect: str

@dataclass
class ValidationResult:
    passed: bool
    errors: List[ValidationError] = field(default_factory=list)
    delta: Dict[str, Dict[str, Tuple[Any, Any]]] = field(default_factory=dict)
    dialect: str = ""

class MutationHarness:
    """
    Deterministic validator for SQL write paths.
    Validates safely without relying on row counts or assumed schema behaviors.
    """
    
    def __init__(self, engine: Engine, table: Table, pk_cols: List[str], sample_size: int = 10, seed: int = 42):
        self.eng = engine
        self.tbl = table
        self.pk = pk_cols
        self.n = sample_size
        self.seed = seed
        self.dialect = engine.dialect.name.lower()
        self._is_oracle = 'oracle' in self.dialect
        self._is_mssql = 'mssql' in self.dialect

    def validate(self, df: pd.DataFrame, operations=['insert', 'upsert', 'update']) -> ValidationResult:
        """Run deterministic validation sequence."""
        if df.empty: return ValidationResult(True, dialect=self.dialect)
        
        # 1. Deterministic Sample & Setup
        sdf = self._sample(df)
        sdf = self._inject_crosscheck(sdf)
        sdf = self._assign_roles(sdf)
        
        # 2. Mutate & Record Delta
        delta = self._build_delta(sdf)
        
        # 3. Execute Plans
        errs = []
        try:
            with self.eng.begin() as conn:
                # A. INSERT (Role: 'insert' + 'update')
                ins_rows = sdf[sdf['_role'].isin(['insert', 'update'])].drop(columns=['_role'])
                if 'insert' in operations and not ins_rows.empty:
                    self._exec_insert(conn, ins_rows)

                # B. UPDATE (Role: 'update') -> Mutate & Apply
                if 'update' in operations:
                    upd_rows = sdf[sdf['_role'] == 'update'].copy()
                    for idx, row in upd_rows.iterrows():
                        cc = row['__crosscheck__']
                        if cc in delta:
                            for col, (old, new) in delta[cc].items():
                                upd_rows.at[idx, col] = new
                    if not upd_rows.empty:
                        self._exec_update(conn, upd_rows)

                # C. UPSERT (Role: 'upsert') -> Mixed state
                if 'upsert' in operations:
                    ups_rows = sdf[sdf['_role'] == 'upsert'].copy()
                    # Apply mutations to simulate new values
                    for idx, row in ups_rows.iterrows():
                        cc = row['__crosscheck__']
                        if cc in delta:
                            for col, (old, new) in delta[cc].items():
                                ups_rows.at[idx, col] = new
                    if not ups_rows.empty:
                        self._exec_upsert(conn, ups_rows)

                # 4. Verification
                errs = self._verify(conn, delta)
                if errs: raise RuntimeError("Validation Failed") # Trigger rollback if wanted, or just capture

        except Exception as e:
            if str(e) != "Validation Failed":
                log.error(f"Harness Execution Crash: {e}")
                errs.append(ValidationError("execution", "ALL", "ALL", "Success", str(e), self.dialect))

        return ValidationResult(passed=len(errs)==0, errors=errs, delta=delta, dialect=self.dialect)

    def _sample(self, df: pd.DataFrame) -> pd.DataFrame:
        """Stable hash sampling."""
        return df.sample(n=min(len(df), self.n), random_state=self.seed).copy()

    def _inject_crosscheck(self, df: pd.DataFrame) -> pd.DataFrame:
        """Inject unique hex sentinel."""
        df['__crosscheck__'] = [hashlib.md5(f"{self.seed}-{i}".encode()).hexdigest()[:12] for i in range(len(df))]
        return df

    def _assign_roles(self, df: pd.DataFrame) -> pd.DataFrame:
        """Assign insert/upsert/update roles deterministically."""
        roles = ['insert', 'upsert', 'update']
        df['_role'] = [roles[i % len(roles)] for i in range(len(df))]
        return df

    def _build_delta(self, df: pd.DataFrame) -> Dict[str, Dict]:
        """Generate deterministic mutations for non-key columns."""
        delta = {}
        target_cols = [c.name for c in self.tbl.columns if c.name not in self.pk and c.name != '__crosscheck__']
        
        for _, row in df.iterrows():
            cc = row['__crosscheck__']
            changes = {}
            for col in target_cols:
                val = row[col]
                # Simple deterministic mutations
                if isinstance(val, (str, bytes)): changes[col] = (val, f"{val}_mut")
                elif isinstance(val, (int, float, np.number)): changes[col] = (val, val + 1)
                # Skip datetimes/complex types for brevity in this compacted version
            if changes: delta[cc] = changes
        return delta

    def _exec_insert(self, conn, df: pd.DataFrame):
        data = df.to_dict('records')
        conn.execute(insert(self.tbl), data)

    def _exec_update(self, conn, df: pd.DataFrame):
        # Row-by-row update to ensure precision (batch updates are trickier with distinct where clauses)
        for _, row in df.iterrows():
            # Only update mutated cols
            data = {k: v for k, v in row.items() if k in self.tbl.columns and k not in self.pk and k != '__crosscheck__'}
            stmt = update(self.tbl).where(self.tbl.c.__crosscheck__ == row['__crosscheck__']).values(**data)
            conn.execute(stmt)

    def _exec_upsert(self, conn, df: pd.DataFrame):
        data = df.to_dict('records')
        
        if self.dialect == 'postgresql' or self.dialect == 'sqlite':
            stmt = postgresql.insert(self.tbl).values(data)
            upd_dict = {c.name: c for c in stmt.excluded if c.name not in self.pk}
            stmt = stmt.on_conflict_do_update(index_elements=self.pk, set_=upd_dict)
            conn.execute(stmt)
            
        elif self.dialect == 'mysql':
            stmt = mysql.insert(self.tbl).values(data)
            upd_dict = {k: stmt.excluded[k] for k in data[0].keys() if k not in self.pk}
            stmt = stmt.on_duplicate_key_update(**upd_dict)
            conn.execute(stmt)
            
        elif self._is_oracle or self._is_mssql:
            # MERGE implementation
            for row in data:
                set_clause = ", ".join([f"{k} = :{k}" for k in row if k not in self.pk])
                cols = ", ".join(row.keys())
                vals = ", ".join([f":{k}" for k in row])
                on_clause = " AND ".join([f"target.{k} = :{k}" for k in self.pk])
                
                # Basic MERGE structure
                if self._is_oracle:
                    sql = f"""MERGE INTO {self.tbl.name} target USING (SELECT 1 FROM DUAL) src 
                              ON ({on_clause}) 
                              WHEN MATCHED THEN UPDATE SET {set_clause} 
                              WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})"""
                else: # MSSQL
                    sql = f"""MERGE INTO {self.tbl.name} WITH (HOLDLOCK) AS target 
                              USING (SELECT {', '.join([f':{k} AS {k}' for k in row])}) AS src 
                              ON ({on_clause.replace(':', 'src.')})
                              WHEN MATCHED THEN UPDATE SET {set_clause.replace(':', 'src.')} 
                              WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals});"""
                
                conn.execute(text(sql), row)
        else:
            raise NotImplementedError(f"Upsert not supported for {self.dialect}")

    def _verify(self, conn, delta: Dict) -> List[ValidationError]:
        errs = []
        # Pull all crosscheck rows
        ccs = list(delta.keys())
        if not ccs: return []
        
        # Need to cast or quote properly in prod, assuming clean here
        q_ccs = "', '".join(ccs) 
        # Using text for easy IN clause with list, strictly for crosscheck lookup
        sql = select(self.tbl).where(text(f"__crosscheck__ IN ('{q_ccs}')"))
        found = pd.read_sql(sql, conn)
        
        found_map = found.set_index('__crosscheck__')
        
        for cc, changes in delta.items():
            if cc not in found_map.index:
                errs.append(ValidationError('verify', cc, 'ROW', 'Present', 'Missing', self.dialect))
                continue
            
            row = found_map.loc[cc]
            for col, (old, new) in changes.items():
                act = row[col]
                # Rough equality check
                if str(act) != str(new):
                    errs.append(ValidationError('verify', cc, col, new, act, self.dialect))
                    
        return errs
