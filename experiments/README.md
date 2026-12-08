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

## Running

Postgres must be up (`docker compose up -d`). Experiments use their own catalog
databases (`homelake_exp`, `homelake_exp_e4`) and lakes under `data/exp/`, so they never
touch the `homelake` catalog. Small-file templates are generated once and cached.

```bash
uv run python experiments/e3_small_files.py              # ~10k files: sweep + policy
uv run python experiments/e4_consistency.py              # 30 s with leases, 30 s without
```

- **E3 sweep:** one lake of N small files (4 partitions), compacted with each target size.
  Reports files, compaction time and median latency of 4 queries. `*_ms` is end to end
  (catalog read, lease, view over the snapshot's files, execution); `scan_exec_ms` is
  execution only. A check query proves compaction kept exactly the same rows.
- **E3 policy:** two datasets, `hot` (queried) and `cold` (never queried, 10% more small
  files), one cycle with a budget for half the bytes. The baseline compacts `cold`, the
  workload-aware score compacts `hot`.
- **E4:** reader threads, an appender, the compactor and GC (retention 0) run at the same
  time. A result is valid only if it is a state some commit produced, and both reads in
  one session agree. The `no-leases` mode disables read leases to show what they prevent.

Figures for the report (PNG 300 dpi + PDF) from the CSVs:

```bash
uv run --extra experiments python experiments/plots.py   # -> experiments/results/figures/
```
