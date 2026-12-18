# HomeLake

Adaptive SQL lakehouse for heterogeneous data sources: unified SQL, schema evolution and workload-aware small-file compaction.

> **Data Driven Systems** (MSc, Universidade de Aveiro, 2026) - Homework Assignment 2, **Option B: SQL on file system documents and databases**

![Architecture](docs/architecture.png)

## What it does

- **Heterogeneous sources:** CSV, JSON, Parquet, Avro, ORC, XML, Excel, PDF, PostgreSQL, REST APIs, local folders or S3 (RustFS).
- **Unified SQL:** one DuckDB query joins ingested datasets, federated (read-in-place) sources and the catalog itself (`hl.*`), with time travel (`--as-of`).
- **Schema evolution:** changes are detected on ingest; compatible ones evolve the schema, breaking ones go to quarantine.
- **Small-file compaction:** a middleware merges small Parquet files, prioritising the datasets queries actually read.
- **Consistency:** every change is a snapshot in a PostgreSQL catalog; running queries keep their snapshot while compaction commits.

Data flows through three layers: `bronze/` (raw copy of each item), `silver/` (typed Parquet, rebuildable from bronze) and `gold/` (curated tables materialized from SQL).

Stack: Python, DuckDB, Parquet, PostgreSQL (catalog), RustFS (S3-compatible store; a local folder by default).

## Quick start

```bash
docker compose up -d                    # PostgreSQL + RustFS
uv sync --extra dev                     # add --extra studio for the web UI
cp homelake.example.toml homelake.toml  # source declarations
uv run homelake init                    # create the catalog tables
uv run pytest                           # uses its own database, homelake_test
```

Run commands from the repository root. Lake files go to `data/lake/` (or the RustFS bucket with `STORE=s3`). `homelake reset --yes` starts over.

## Demo

```bash
# Live data: weather and air quality (ingested), electricity price (federated)
uv run homelake ingest
uv run homelake sql "SELECT * FROM weather ORDER BY time DESC LIMIT 5"

# Schema evolution and time travel
mkdir -p data/raw/sales
printf 'id,customer_id,amount\n1,10,5.5\n' > data/raw/sales/a.csv
uv run homelake ingest sales_csv                        # schema v1
printf 'id,customer_id,amount,channel\n2,10,1.0,web\n' > data/raw/sales/b.csv
uv run homelake ingest sales_csv                        # new column -> schema v2
uv run homelake sql "SELECT * FROM sales_csv" --as-of sales_csv=1
uv run homelake history sales_csv

# Compaction, garbage collection, gold
uv run homelake compact sales_csv --min-files 2
uv run homelake gc --retention 0
uv run homelake gold by_channel "SELECT channel, sum(amount) FROM sales_csv GROUP BY 1"
```

## Commands

| Command | What it does |
|---|---|
| `homelake init` | Create the catalog tables |
| `homelake sources` / `source add NAME URI` / `source remove NAME` | List, declare or remove sources in `homelake.toml` |
| `homelake ingest [SOURCE]` | Ingest new or changed items |
| `homelake monitor` | Keep ingesting as items appear (Ctrl-C to stop) |
| `homelake sql "..." [--as-of DS=SNAP]` | Unified SQL query |
| `homelake shell` | Interactive SQL |
| `homelake history DATASET` | Schema versions and snapshots |
| `homelake why DATASET "CONDITION" [--as-of N] [--limit N]` | Where matching rows came from: file, ingestion, bronze copy and original file (gold: the SQL and its inputs) |
| `homelake rebuild DATASET` | Regenerate silver from bronze (gold: re-run its SQL) |
| `homelake gold [NAME [SQL]] [--stale]` | List, build or refresh gold datasets |
| `homelake compact [DATASET] [--loop]` | Merge small files (`--loop`: run as middleware) |
| `homelake gc [--dry-run]` | Delete files no snapshot or query needs |
| `homelake studio` | Web UI (Streamlit): SQL with time travel, catalog, sources and ingest, live compaction, lineage |
| `homelake reset --yes` | Empty the catalog and delete the lake |

`homelake <command> -h` lists every option.

## Declaring sources

Each `[sources.<name>]` block in `homelake.toml` is one source:

| Key | Meaning |
|---|---|
| `kind` | `csv`, `json`, `parquet`, `avro`, `excel`, `orc`, `xml`, `pdf`, `postgres`, `api` |
| `uri` | A glob (local or `s3://bucket/pattern`), a PostgreSQL DSN or a URL |
| `mode` | `ingest` (copied to Parquet) or `federate` (read in place on every query) |
| `dataset` | Target dataset (default: the source name); several sources can share one |
| `options` | Connector options, e.g. `delim`, `tables`, `records_path`, `record_tag` (required for XML), `sheet` (Excel), `time_column`, `partition_by` (ingest only) |

`homelake source add` writes the block for you, guessing `kind` from the URI and checking a sample first.

## Project structure

```
src/homelake/
  config.py     settings from environment variables
  models.py     shared types (schemas, snapshots, data files, sources)
  connectors/   one connector per format
  schema/       schema change detection and policy
  ingestion/    bronze -> silver pipeline, source monitor
  catalog/      PostgreSQL transaction log (schema.sql)
  storage/      local folder or S3
  query/        unified SQL over pinned snapshots, gold datasets, lineage (`why`)
  compaction/   scorer, compactor, GC
  platform/     CLI, Studio (studio.py, live.py), source declarations (sources.py)
experiments/    E1–E4 and data generator
tests/
```

## Documentation

| Document | Purpose |
|---|---|
| [docs/HW02.pdf](docs/HW02.pdf) | Assignment brief |
| [docs/report.md](docs/report.md) | Technical report |
| [docs/architecture.md](docs/architecture.md) | Architecture and experiments |
| [docs/platform.md](docs/platform.md) | CLI, Studio and demo script |
| [docs/state-of-art.md](docs/state-of-art.md) | Literature review |
| [experiments/README.md](experiments/README.md) | How to run the experiments |

## License

See [LICENSE](LICENSE).
