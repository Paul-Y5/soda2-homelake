# Experiments

One script per requirement (E1–E4), plus E5 on when to convert native data and E6 comparing our compaction with DuckLake's. Each writes a CSV to `experiments/results/`; `plots.py` turns them into the report's figures (`experiments/results/figures/*.png`).

| ID | Script | Requirement | Measures | Compare against |
|---|---|---|---|---|
| E1 | `e1_unified_sql.py` | Unified SQL | One query over 9 source formats; 4-source join latency as data grows | federated vs ingested |
| E2 | `e2_schema_evolution.py` | Schema evolution | Inject each change class; queries still pass; breaking change quarantined | — |
| E3 | `e3_small_files.py` | Compaction | 10k small files: file count, query latency before/after; target-size sweep | baseline vs workload-aware policy |
| E4 | `e4_consistency.py` | Consistency | Query loop during compaction: errors, result equality | — |
| E5 | `e5_adaptive.py` | Native first | Hot dataset + cold tail: cumulative time (conversion + queries) per strategy | native vs eager vs auto vs lazy |
| E6 | `e6_ducklake.py` | Compaction | E3's small files (not partitioned) on DuckLake: file count, merge time, query execution before/after | our compactor |

Each script generates its own synthetic smart-home data (deterministic, from `range()`), so no dataset is committed.

`datagen.py` writes the same kind of sensor files to a folder for demos and manual runs:
CSV/JSON/Parquet, incremental across calls, with one schema drift per call
(`--drift add|widen|reorder|drop|rename|break|text`) and `--every S` to trickle files
in for `homelake monitor`:

```bash
uv run python experiments/datagen.py --files 20 --out data/raw/events
uv run homelake source add events data/raw/events && uv run homelake ingest events
uv run python experiments/datagen.py --files 1 --drift add --out data/raw/events
uv run homelake ingest events && uv run homelake history events   # v2 adds battery
```

## Running

Postgres must be up (`docker compose up -d`). Experiments use their own catalog
databases (`homelake_exp`, `homelake_exp_e1`, `homelake_exp_e2`, `homelake_exp_e4`, `homelake_exp_e6`) and lakes under `data/exp/`, so they never
touch the `homelake` catalog. Small-file templates are generated once and cached.

```bash
uv run python experiments/e1_unified_sql.py --sizes 10000,100000,1000000,5000000 --repeats 30   # report run
uv run python experiments/e2_schema_evolution.py         # one batch per change kind, ~1 s
uv run python experiments/e3_small_files.py              # ~10k files: sweep + policy
uv run python experiments/e4_consistency.py              # 120 s with leases, 120 s without
uv run python experiments/e5_adaptive.py --repeats 5      # 4 strategies x 5 runs, median
uv run python experiments/e6_ducklake.py                  # needs the ducklake extension (INSTALL once)
```

With `STORE=s3` the lakes live in RustFS instead of `data/exp/`, one bucket per run
(`homelake-exp-e3-64mb`...), emptied at the start of the next run with the same name. Only
`homelake-exp-*` buckets are ever emptied. Results get an `_s3` suffix (`e3_sweep_s3.csv`),
so they sit next to the local ones:

```bash
STORE=s3 uv run python experiments/e3_small_files.py
STORE=s3 uv run python experiments/e4_consistency.py
```

- **E1 formats:** a smart home with one source per format (readings JSON, devices CSV,
  tariffs Parquet, owners PostgreSQL, rooms Excel, alerts XML, maintenance Avro,
  firmware ORC, manuals PDF) and one query joining all nine, run federated (read in
  place) and ingested (Parquet in the lake). Both must return exactly the same rows.
- **E1 scale:** a 4-source join as readings grow (10k to 5M rows): median latency
  federated vs ingested, the one-off ingestion time, and the number of queries after
  which ingesting has paid for itself (`breakeven_queries`). APIs are left out: their
  network latency would dominate and is not reproducible.
- **E2:** one dataset fed by Parquet batches, each injecting one change (same, narrower
  type, add, widen, reorder, drop, rename, incompatible type, typed -> text). After each
  batch: decision vs expected, schema version, visible rows, three queries written for
  v1 (each must return exactly the rows computed in Python from the committed batches),
  and time travel to the first snapshot (must be unchanged).
- **E3 sweep:** one lake of N small files (4 partitions), compacted with each target size.
  Reports files, compaction time (CSV only, not plotted) and median latency of 4 queries. `*_ms` is end to end
  (catalog read, lease, view over the snapshot's files, execution); `scan_exec_ms` is
  execution only. A check query proves compaction kept exactly the same rows.
- **E3 policy:** two datasets, `hot` (queried) and `cold` (never queried, 10% more small
  files), one cycle with a budget for half the bytes. The baseline compacts `cold`, the
  workload-aware score compacts `hot`.
- **E4:** reader threads, an appender, the compactor and GC (retention 0) run at the same
  time. A result is valid only if it is a state some commit produced, and both reads in
  one session agree. The `no-leases` mode disables read leases to show what they prevent.
  If any thread dies, the run fails and writes no results.

Figures for the report (PNG, 300 dpi) from the CSVs; `e3_before_after.png` is not in the report (spare, e.g. for slides):

```bash
uv run --extra experiments python experiments/plots.py   # -> experiments/results/figures/
```
