# Oracle Benchmark Results

### Set 1: Baseline (500 rows)
| Implementation | Phase | Time (s) | Status |
| --- | --- | --- | --- |
| SchemaAligner | Correction | 0.0325 | SUCCESS |
| LegacyCorrector | Correction | 0.1229 | SUCCESS |
| upsert_bulk | Upsert (500) | 0.0661 | SUCCESS |
| smart_upsert | Upsert (200) | - | FAILED: Could not load table BENCH_SET_1: BENCH_SET_1... |

### Set 2: Type Chaos (2000 rows)
| Implementation | Phase | Time (s) | Status |
| --- | --- | --- | --- |
| SchemaAligner | Correction | 0.0507 | SUCCESS |
| LegacyCorrector | Correction | 0.3872 | SUCCESS |
| upsert_bulk | Upsert (1000) | - | FAILED: (oracledb.exceptions.DatabaseError) ORA-01722: inv... |
| smart_upsert | Upsert (200) | - | FAILED: Could not load table BENCH_SET_2: BENCH_SET_2... |

### Set 3: Null Heavy (5000 rows)
| Implementation | Phase | Time (s) | Status |
| --- | --- | --- | --- |
| SchemaAligner | Correction | 0.0806 | SUCCESS |
| LegacyCorrector | Correction | 0.5114 | SUCCESS |
| upsert_bulk | Upsert (1000) | 0.0925 | SUCCESS |
| smart_upsert | Upsert (200) | - | FAILED: Could not load table BENCH_SET_3: BENCH_SET_3... |

### Set 4: Date Variant (10000 rows)
| Implementation | Phase | Time (s) | Status |
| --- | --- | --- | --- |
| SchemaAligner | Correction | 0.7123 | SUCCESS |
| LegacyCorrector | Correction | 4.9316 | SUCCESS |
| upsert_bulk | Upsert (1000) | - | FAILED: (oracledb.exceptions.DatabaseError) ORA-01861: lit... |
| smart_upsert | Upsert (200) | - | FAILED: Could not load table BENCH_SET_4: BENCH_SET_4... |

### Set 5: Scale Stress (25000 rows)
| Implementation | Phase | Time (s) | Status |
| --- | --- | --- | --- |
| SchemaAligner | Correction | 0.2863 | SUCCESS |
| LegacyCorrector | Correction | 4.4779 | SUCCESS |
| upsert_bulk | Upsert (1000) | 0.1034 | SUCCESS |
| smart_upsert | Upsert (200) | - | FAILED: Could not load table BENCH_SET_5: BENCH_SET_5... |



Analyzed at: 2026-01-09 11:10:24
