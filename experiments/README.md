# Experiments

One script per requirement. E1–E4 are core; E5 is possible if time. Each writes a CSV to `experiments/results/` (git-ignored) for the report.

| ID | Script | Requirement | Measures | Compare against |
|---|---|---|---|---|
| E1 | `e1_unified_sql.py` | Unified SQL | Join CSV + JSON + Parquet + PostgreSQL; latency | *if time:* federated vs ingested (idea #7) |
| E2 | `e2_schema_evolution.py` | Schema evolution | Inject each change class; queries still pass; breaking change quarantined | — |
| E3 | `e3_small_files.py` | Compaction | 10k small files: file count, query latency before/after; target-size sweep | FFD vs concat (#3); naive vs workload-aware policy (#2) |
| E4 | `e4_consistency.py` | Consistency | Query loop during compaction: errors, result equality | — |
| E5 | *if time* | Compaction | E3 workload on DuckLake (`ducklake_merge_adjacent_files`) | our compactor |

Data generator: `datagen.py` (synthetic sales/events with controllable file count, size and schema drift).
