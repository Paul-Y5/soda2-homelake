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
  connectors/   one connector per format (CSV, JSON, Parquet, PostgreSQL; stretch: Excel, API, XML, PDF, Avro, ORC)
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

Code comments mark where the research goes:
`INNOVATE(#n)` is a contribution (n = idea number in [state-of-art](docs/state-of-art.md#gaps--innovation-opportunities-for-homelake)), `EXPLORE` is an open question or alternative to test, and `TODO` is plain implementation work.

## Quick Start

```bash
docker compose up -d                    # PostgreSQL (catalog) + RustFS
uv sync --extra dev                     # or: pip install -e '.[dev]'
cp homelake.example.toml homelake.toml
uv run pytest
uv run homelake sources
```

`src/homelake/catalog/schema.sql` only runs when the PostgreSQL volume is first created. After changing it, recreate the catalog with `docker compose down -v && docker compose up -d` (this wipes the catalog).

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
