# Platform

> *Develop a platform that implements and demonstrates the proposed mechanisms, enabling integrated SQL querying across heterogeneous data sources.*

The `homelake` package implements the mechanisms; two front-ends over the same library demonstrate them: the CLI (`platform/cli.py`) and HomeLake Studio, a Streamlit UI (`platform/studio.py`, light theme by default).

## 1. Integrated SQL

One DuckDB session where everything is a table:

| Name | What it is | Example |
|---|---|---|
| `<dataset>` | Ingested data: a view over a **pinned snapshot** of Parquet files | `household` |
| `<gold>` | A table materialized from SQL (`homelake gold`) | `by_room` |
| `<source>` | Federated: read in place (file glob, PostgreSQL table or REST API) | `meter_daily`, `home_db.home.device_state`, `energy_price` |
| `hl.*` | The catalog, read-only | `hl.snapshots`, `hl.schema_versions`, `hl.data_files`, `hl.quarantine` |

Each source is ingested or federated, as declared in `homelake.toml`; E1 measures the trade-off. The `auto` and `lazy` modes start native and convert once read often enough (`homelake promote`, or the monitor); E5 measures them.

## 2. Studio tabs

| Tab | Shows | Requirement |
|---|---|---|
| **Home** | Charts of the household data (power by hour per meter, energy per meter and per month, today's price), appliance states; each names its source: ingested or federated, real or synthetic | Unified SQL over heterogeneous sources |
| **SQL** | Editor with example cross-source queries; "As of" runs a query over earlier snapshots | Integrated SQL, time travel |
| **Catalog** | Datasets in the lake and federated sources; for one dataset, its snapshots and schema versions; for gold, its SQL and freshness | Snapshots, schema evolution |
| **Ingest** | Add, check and remove sources; ingest one or all now, with a live log | Heterogeneous sources |
| **Compaction** | Compactor's plan per partition, "Compact now", a background query loop (files, latency, errors) | Compaction without disrupting queries |
| **Lineage** | A row traced to its silver file, ingestion, bronze copy and source (gold: SQL and inputs) | Provenance |

## 3. Demo script (≈7 min)

With the Studio, steps 2–6 use the Ingest, Home, SQL and Catalog tabs, step 7 the Compaction tab; Lineage traces a row at the end. Step 2 downloads the real data (~20 MB): run it before presenting if the room has no network.

1. `docker compose up -d && homelake reset --yes && homelake init` (a fresh lake: `events` is created partitioned by `room`)
2. `python experiments/datagen.py --real && homelake ingest`: 2 M real readings (CSV), real meter rooms, synthetic tariffs.
3. Run "Should the water heater run now?" (SQL examples): federated PostgreSQL, Parquet and API joined with ingested CSV. `datagen.py --state` changes the appliance states; the next query sees them without ingesting.
4. Schema evolution: `datagen.py && datagen.py --files 2 --drift add`, ingest: `events` v1 (Catalog: partitioned by `room`, one folder per room), then v2 (a `battery` column). `datagen.py --files 2 --drift widen --out data/raw/events`, ingest; the Catalog shows v3 (`value` BIGINT → DOUBLE) and old rows still answer.
5. Quarantine: `datagen.py --files 1 --drift break --out data/raw/events`, ingest; the file lands in `hl.quarantine` and queries are unaffected.
6. Time travel: `homelake sql "SELECT count(*) FROM events AS OF 1"` (or `--as-of events=1`; Studio: "As of"). Delete one file of `data/raw/events` and ingest: its rows leave the current snapshot, `AS OF` still shows them.
7. Compaction: `datagen.py --files 2000 --out data/raw/events`, ingest, start the query loop and compact: files drop to one per room partition, errors stay at 0.
8. Gold: `homelake gold by_room "SELECT room, count(*) AS n FROM events GROUP BY 1"`; ingest more events, then `homelake gold --stale` refreshes it.
9. Event-driven ingestion: `homelake monitor --interval 120`, then `datagen.py --files 1 --out data/raw/events`: the file is ingested within a second (a watched folder), not after 120 s.
10. Convert when it pays: `homelake source add daily_auto "data/raw/household-daily/*.parquet" --mode auto`; query it four times (`hl.native_reads` counts), `homelake promote`; the same SQL now reads Parquet (`hl.datasets`: `daily_auto`, silver).
