# Platform

> **Status:** CLI implemented; Studio implemented with the SQL, Catalog, Ingest, Compaction and Lineage tabs (`platform/studio.py`).

Assignment bullet:

> *Develop a platform that implements and demonstrates the proposed mechanisms, enabling integrated SQL querying across heterogeneous data sources.*

This bullet asks for two things. The platform must **implement** the mechanisms (the `homelake` package) and it must **demonstrate** them (something you can watch working in class). HomeLake answers both with a single SQL entry point and two front-ends.

## 1. What "integrated SQL" means in HomeLake

A single DuckDB session where everything is a table:

| Namespace | What it is | Example |
|---|---|---|
| `<dataset>` | Ingested data: a view over a **pinned snapshot** of Parquet files | `sales_csv` |
| `<gold>` | A curated table materialized from SQL (`homelake gold`), queried like any dataset | `by_channel` |
| `<source>` (federated) | Read in place: file glob, PostgreSQL table or REST API | `meter_daily`, `home_db.home.device_state`, `energy_price` |
| `hl.*` | The catalog itself, read-only | `hl.snapshots`, `hl.schema_versions`, `hl.data_files`, `hl.quarantine` |

So a single query can mix data and metadata:

```sql
-- Which schema version did each file come from? (data + catalog)
SELECT f.partition, f.schema_version, count(*) AS files
FROM hl.data_files f WHERE f.removed_snapshot IS NULL GROUP BY 1, 2;
```

**Ingest vs federate** is declared per source in `homelake.toml` (`mode = "ingest" | "federate"`). Experiment E1 measures latency federated vs ingested as data grows.

## 2. Front-ends

| Front-end | Use | Where |
|---|---|---|
| **CLI** `homelake …` | **Built first (core).** Demo, experiments, CI | `platform/cli.py` |
| **HomeLake Studio** (Streamlit) | Web UI for the presentation: SQL, Catalog, Ingest, Compaction, Lineage | `platform/studio.py` |

The CLI is enough for the demo: `hl.*` tables cover sources, schema versions, files and quarantine. Both front-ends call the same `homelake` library, so the Studio adds no new logic.

The Studio tabs:

| Tab | Shows | Brief point |
|---|---|---|
| **SQL** | Editor + result table over datasets, federated sources and `hl.*`, cross-source joins; "As of" runs it over earlier snapshots (`weather=3`) | Integrated SQL across heterogeneous sources, time travel |
| **Catalog** | Every dataset (layer, sources, snapshot, files, rows); for one, its snapshots and schema versions; for gold, its SQL and whether an input changed since the last build | Snapshots, schema evolution, gold freshness |
| **Ingest** | The sources in `homelake.toml`; add one (checked by reading one item), remove one, "Ingest" one or all now, with a live log | Adding heterogeneous sources, incremental ingestion |
| **Compaction** | File count per partition, a "Compact" button, a background query loop showing 0 errors | Compaction without disrupting queries (the tab does not run GC, so replaced files stay on disk; E4 is what tests read leases) |
| **Lineage** | A row traced to its silver file, ingestion, bronze copy and source (gold: its SQL and inputs) | Provenance across the pipeline |

Quarantine stays in the CLI or the SQL tab (`hl.quarantine`). The Ingest tab runs ingestion once per click: continuous polling stays in `homelake monitor`, so nothing changes the lake by itself during a demo.

## 3. Demo script (≈5 min)

Written for the CLI. With the Studio, steps 2–4 use the *Ingest*, *SQL* and *Catalog* tabs, step 5 uses the *Compaction* tab, and the *Lineage* tab traces a row after step 7.

1. `docker compose up -d && homelake init`
2. Fetch the real household data (`experiments/datagen.py --real`: 2 M real readings in 48 CSV files, real meter rooms, synthetic tariffs), drop CSV + JSON files into `data/raw/`, then `homelake ingest`. Run the per-room energy join (real readings × real meter rooms × synthetic tariffs) and the "should the water heater run now?" query, which mixes federated PostgreSQL, Parquet and API with ingested CSV; `datagen.py --state` changes the hub states and the next query sees them without ingesting.
3. Add a column to new CSV files, then ingest. `SELECT * FROM hl.schema_versions` shows v2 (`add_column`). Old and new rows are both queryable.
4. Send a file with an incompatible type. It shows up in `hl.quarantine`. Queries are unaffected.
5. Generate 5k small files and count them in `hl.data_files`. Start the query loop and compact. File count drops, latency drops, and errors stay at 0.
6. Time travel: `homelake sql --as-of sales_csv=<old snapshot> "SELECT count(*) FROM sales_csv"` (Studio: the "As of" box).
7. Gold: `homelake gold by_channel "SELECT channel, sum(amount) FROM sales_csv GROUP BY 1"`, ingest more, then `homelake gold --stale` refreshes it.

## 4. Where to innovate (platform-level)

Only the two cheap ideas are kept:

| Idea | Value | Effort |
|---|---|---|
| **Catalog as SQL** (`hl.*` tables joinable with data) | Makes the internals observable. Strong for the report. | Low |
| **Time travel** (`--as-of DS=N`, Studio "As of") | Falls out of snapshots for free. Shows Req. 5 visually. | Low |

## 5. Out of scope / future work

- Authentication and multi-user access.
- A custom SQL parser. DuckDB is the engine; time travel inside the SQL text (`FROM ds AS OF 42`) would need a small rewrite and is future work.
- Studio: running GC from the Compaction tab, and per-partition read counts (today a query counts as a read of every partition of the datasets it references).
- Smart Home ingestion as a real deployment. The demo uses real household consumption (UCI) plus live weather and price APIs; the experiments use synthetic smart-home data, for control.
