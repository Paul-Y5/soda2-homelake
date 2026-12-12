# HomeLake

Adaptive SQL Lakehouse for heterogeneous data sources, featuring schema evolution, unified SQL queries, and intelligent small-file compaction.

> **Data Driven Systems** (MSc, Universidade de Aveiro, 2026) - Homework Assignment 2, **Option B: SQL on file system documents and databases**

## Overview

HomeLake is a platform for querying, integrating and analyzing heterogeneous data stored in **file systems, data lakes and databases** through **SQL**, following the principles of a **data lakehouse** architecture.

The focus is on **data management, integration, organization, updates and optimization** across the whole data pipeline. Raw SQL execution speed is not the main goal.

## Requirements

### 1. Heterogeneous sources and formats
Support for different data formats and sources:

| Category | Targets | How |
|---|---|---|
| Structured / semi-structured files | CSV, JSON, Parquet, Avro | DuckDB native readers |
| | XML, ORC | thin adapters (`xml.etree`, `pyarrow.orc`) |
| Tabular documents | Excel | DuckDB `read_xlsx` |
| Documents | PDF | one row per page: `(file, page, text)` |
| Relational databases | PostgreSQL | DuckDB `postgres` scanner |
| Object stores | RustFS (S3-compatible) | DuckDB `httpfs`; fallback: local folder |
| APIs | REST / JSON | `httpx` → Arrow |
| Object stores | RustFS (S3-compatible) | lake storage (`STORE=s3`) and sources (`uri = "s3://bucket/pattern"`), via DuckDB `httpfs` and boto3 |

### 2. Unified SQL
Integrated SQL querying across all sources, including joins between different formats and systems.

### 3. Schema evolution
Automatically detect schema changes and adapt the ingestion and query pipelines to them, while keeping data **consistent and compatible**.

### 4. Small files compaction
An automated **middleware** that monitors storage partitions and dynamically compacts small files into **optimally sized Parquet files**.

### 5. Consistency during compaction
Compaction must run **without disrupting active SQL queries**.

## Tech Stack (planned)

- **Python**: core implementation
- **DuckDB**: unified SQL query engine
- **Parquet**: lakehouse storage format
- **PostgreSQL**: relational source and metadata
- **RustFS**: S3-compatible object store (Apache 2.0; replaces MinIO, whose open-source edition is no longer maintained). A local folder is the fallback.

## Principles

- Modular architecture that can be extended later.
- Avoid unnecessary complexity.
- Every requirement backed by tests and measurable experiments.

## Deliverables

- Documented source code (datasets excluded from the repository).
- Technical report (up to 3,000 words).
- In-class presentation.

## Documentation

| Document | Purpose |
|---|---|
| [docs/HW02.pdf](docs/HW02.pdf) | Assignment brief (Option B) |
| [docs/state-of-art.md](docs/state-of-art.md) | Literature review and innovation opportunities |
| [docs/architecture.md](docs/architecture.md) | Baseline architecture, components and experiments |
| [docs/platform.md](docs/platform.md) | Demo platform: integrated SQL, CLI first then a minimal web Studio, demo script |

## Project Structure

```
src/homelake/
  connectors/   one connector per format (CSV, JSON, Parquet, PostgreSQL, Excel, API, XML, PDF, Avro, ORC)
  schema/       schema change detection + policy (accept / evolve / quarantine)
  ingestion/    raw -> bronze -> staging -> commit; source monitor
  catalog/      PostgreSQL transaction log (schema.sql)
  storage/      local folder or S3 (RustFS)
  query/        unified SQL over pinned snapshots + federated sources
  compaction/   scorer, bin-packing, compactor, GC
  platform/     CLI (`homelake`) + HomeLake Studio (Streamlit)
experiments/    E1–E4 scripts and data generator
tests/
```

Code comments: `EXPLORE` is an open question or alternative to test, and `TODO` is plain implementation work.

## Quick Start

```bash
docker compose up -d                    # PostgreSQL (catalog) + RustFS
uv sync --extra dev                     # or: pip install -e '.[dev]'
cp homelake.example.toml homelake.toml  # source declarations (see below)
uv run homelake init                    # create the catalog tables (idempotent)
uv run pytest                           # uses its own database, homelake_test
```

`src/homelake/catalog/schema.sql` runs on the first boot of the PostgreSQL volume and on `homelake init` (safe to re-run; run it again after pulling schema changes). To start from scratch, run `homelake reset --yes`: it empties the catalog and deletes `data/lake/`.

## Using the CLI

Run every command from the repository root (paths in `homelake.toml` are relative to it). Lake files go to `data/lake/` (`LOCAL_ROOT`), the catalog to PostgreSQL (`PG_DSN`). With `STORE=s3` they go to the RustFS bucket `S3_BUCKET` instead (created on first use).

The catalog and the lake belong together: the catalog remembers the lake location it was first used with and refuses any other, and `ingest` stops if committed files went missing (e.g. `data/lake/` was deleted). In both cases the error says what happened; `homelake reset --yes` starts over.

Every ingested item is first kept as-is in `bronze/` (the CSV/JSON file, the raw API response); `silver/` is typed Parquet derived from it. If silver files are lost, `homelake rebuild DATASET` replays the bronze copies and commits the result as one new snapshot. Data ingested before this existed has no bronze record: run `homelake reset --yes` once.

| Command | What it does |
|---|---|
| `homelake sources` | List the sources declared in `homelake.toml` (also `homelake source list`) |
| `homelake source add NAME URI [--kind K] [--mode M] [--dataset D] [--option K=V]` | Declare a source in `homelake.toml`, after reading a sample of it |
| `homelake source remove NAME` | Delete a source declaration (data already ingested stays) |
| `homelake ingest [SOURCE]` | Ingest new or changed items of `mode = "ingest"` sources (all, or one) |
| `homelake monitor [--interval S] [--api-interval S]` | Keep ingesting new or changed items as they appear (Ctrl-C to stop) |
| `homelake sql "SELECT ..." [--as-of DATASET=SNAPSHOT]` | One query over datasets, federated sources and the catalog (`hl.*`) |
| `homelake shell [--as-of ...]` | Interactive SQL; end statements with `;`, quit with `\q` |
| `homelake history DATASET` | Schema versions and snapshots of a dataset |
| `homelake rebuild DATASET` | Regenerate a dataset's silver files from its bronze copies |
| `homelake compact [DATASET] [--min-files N] [--max-mb MB] [--policy workload\|baseline] [--loop]` | Merge small files into larger Parquet files, one new snapshot per dataset |
| `homelake gc [--retention SECONDS] [--dry-run]` | Delete silver files no snapshot or running query needs anymore |
| `homelake init` | Create or update the catalog tables and bind the catalog to the lake |
| `homelake reset --yes` | Empty the catalog and delete the lake (start over) |

`gc` deletes files replaced by a commit (e.g. by `rebuild`) once they are older than the retention (`GC_RETENTION_SECONDS`, default 600) and no running query reads them, plus files no commit references (crashed ingestions). Time travel to snapshots whose files were collected stops working; bronze is never deleted.

`compact` merges a partition's small files (below `SMALL_FILE_MB`) into files of up to `TARGET_FILE_MB` once it has `--min-files` of them (default 5), casting old files to the latest schema. Queries already running keep reading their snapshot; the merged files stay on disk until `gc` removes them.

- **What first:** every `homelake sql` query records which partitions it read (`hl.partition_stats`, halved every `READS_HALF_LIFE_SECONDS`, default 1 h). The default `workload` policy scores a partition as small files × (1 + log(1 + recent reads)), so the partitions queries actually use are compacted first; `--policy baseline` counts small files only.
- **How much:** `--max-mb` (or `COMPACT_MAX_MB`) caps the input rewritten per cycle; the highest-scoring work of all datasets goes first and the rest waits for the next cycle. Default 0 = no limit.
- `--loop` repeats every `--interval` seconds (Ctrl-C to stop): the background middleware, with the throttle keeping each cycle short.

`monitor` polls the ingest sources (files every `--interval`, default 10 s; APIs every `--api-interval`, default 300 s) and ingests what changed, printing one line per item. It re-reads `homelake.toml` every cycle, so `homelake source add` takes effect without a restart. A source that fails (API down, malformed file) is reported once and retried on the next poll; the others keep going.

### 1. Ingest live data (no local files needed)

The example config ingests outdoor weather and air quality for Aveiro (Open-Meteo) and federates the day-ahead electricity price for Portugal (Energy-Charts). All three are free, need no key, and expose a UTC `time` column.

```bash
uv run homelake ingest
uv run homelake sql "SELECT * FROM weather ORDER BY time DESC LIMIT 5"

# Cheapest hours to run the washing machine, with temperature and air quality
uv run homelake sql "
  SELECT date_trunc('hour', p.time) AS hour, round(avg(p.price), 1) AS eur_mwh,
         any_value(w.temperature_2m) AS temp_c, any_value(a.european_aqi) AS aqi
  FROM energy_price p
  JOIN weather w     ON w.time = date_trunc('hour', p.time)
  JOIN air_quality a ON a.time = date_trunc('hour', p.time)
  GROUP BY 1 ORDER BY eur_mwh LIMIT 5"
```

Each query only prepares the datasets and sources it reads, so a federated API is called only by queries that use it. A source that cannot be read (e.g. `products_parquet` before you add files, or an API that is down) is skipped with a warning; the rest still works. Running `ingest` again skips responses that did not change. The raw API responses are kept in `data/lake/bronze/`.

### 2. Ingest files and watch the schema evolve

```bash
mkdir -p data/raw/sales
printf 'id,customer_id,amount\n1,10,5.5\n2,11,7.0\n' > data/raw/sales/2026-12-01.csv
uv run homelake ingest sales_csv          # schema v1, snapshot 1

printf 'id,customer_id,amount,channel\n3,10,1.0,web\n' > data/raw/sales/2026-12-02.csv
uv run homelake ingest sales_csv          # new column -> schema v2, snapshot 2

uv run homelake sql "SELECT * FROM sales_csv ORDER BY id"   # old rows: channel = NULL
uv run homelake sql "SELECT * FROM sales_csv" --as-of sales_csv=1  # time travel
uv run homelake history sales_csv

rm -r data/lake/silver/sales_csv                 # lose the Parquet files...
uv run homelake rebuild sales_csv                # ...and rebuild them from bronze

uv run homelake compact sales_csv --min-files 2  # merge the 2 small files into 1
uv run homelake gc --retention 0                 # delete the replaced files now
```

### 3. Query the catalog

```bash
uv run homelake sql "SELECT * FROM hl.datasets"
uv run homelake sql "SELECT * FROM hl.data_files WHERE removed_snapshot IS NULL"
uv run homelake sql "SELECT * FROM hl.quarantine"   # breaking schema changes land here
```

### Declaring sources

Each `[sources.<name>]` in `homelake.toml` is one source. Edit the file, or let the CLI write the block; it guesses `kind` from the URI and reads a sample first, so a wrong path, URL or format fails right away:

```bash
uv run homelake source add sensors data/raw/sensors                # folder -> data/raw/sensors/**/*.csv
uv run homelake source add inbox data/raw/inbox --kind json        # empty folder: files land later
uv run homelake source add prices "https://api.example/prices" --mode federate \
    --option records_path=data --option time_column=time
uv run homelake source add rooms data/raw/rooms/*.csv --option 'partition_by=["room"]'
uv run homelake source remove sensors
```

| Key | Meaning |
|---|---|
| `kind` | Connector: `csv`, `json`, `parquet`, `avro`, `excel`, `orc`, `xml`, `pdf`, `postgres`, `api` |
| `uri` | Where the data is: a glob, a PostgreSQL DSN or a URL |
| `mode` | `ingest` (copied to Parquet: snapshots, schema evolution, compaction) or `federate` (read in place on every query, always fresh) |
| `dataset` | Dataset the source feeds (default: the source name). Several sources can share one, e.g. CSV + JSON of the same entity |
| `options` | Passed to the connector, e.g. `delim` for CSV, `tables` for PostgreSQL, `records_path` and `time_column` for APIs, `record_tag` (required) for XML, `sheet` for Excel, `partition_by` for ingest |
| `uri` | Where the data is: a glob (local path or `s3://bucket/pattern`), a PostgreSQL DSN or a URL |

## Scope

Budget: about 20 h per student (40 h in total), including the report and the presentation.

**Core** (covers every point of the brief):
- All formats and sources in the table above, each as a thin connector.
- Automatic schema change detection on ingest, with classification and quarantine (#4) and a queryable version history (#6).
- A compaction daemon that monitors partitions, scores them by small files × reads (#2), bin-packs to a target Parquet size (#3) and commits under snapshot isolation (#1).
- Integrated SQL over ingested and federated sources, the catalog as SQL (`hl.*`) and time travel (`AS OF`), through the CLI (built first).
- Experiments E1–E4.

**Possible if time:** a minimal web Studio (SQL, Sources & schema, Compaction tabs); federated vs ingested comparison (#7); DuckLake comparison on E3.

**Future work:** source monitor (polling or S3 events); lazy vs eager schema migration (#5); rename detection; adaptive target file size; incremental ingestion; PDF table extraction; a **Smart Home** setting (sensors, energy, temperature, humidity, devices).

## License

See [LICENSE](LICENSE).
