# Platform

> **Status:** proposal (2026-12-02). Scaffold in `src/homelake/platform/`.

Assignment bullet:

> *Develop a platform that implements and demonstrates the proposed mechanisms, enabling integrated SQL querying across heterogeneous data sources.*

This bullet asks for two things. The platform must **implement** the mechanisms (the `homelake` package) and it must **demonstrate** them (something you can watch working in class). HomeLake answers both with a single SQL entry point and two front-ends.

## 1. What "integrated SQL" means in HomeLake

A single DuckDB session where everything is a table:

| Namespace | What it is | Example |
|---|---|---|
| `<dataset>` | Ingested data: a view over a **pinned snapshot** of Parquet files | `sales` |
| `<source>` (federated) | Read in place: CSV/JSON/Parquet glob, PostgreSQL table | `crm.customers` |
| `hl.*` | The catalog itself, read-only | `hl.snapshots`, `hl.schema_versions`, `hl.data_files`, `hl.quarantine` |

So a single query can mix data and metadata:

```sql
-- Revenue per customer segment: Parquet (ingested CSV) + live PostgreSQL
SELECT c.segment, sum(s.amount)
FROM sales s JOIN crm.customers c USING (customer_id)
GROUP BY 1;

-- Which schema version did each file come from? (data + catalog)
SELECT f.partition, f.schema_version, count(*) AS files
FROM hl.data_files f WHERE f.removed_snapshot IS NULL GROUP BY 1, 2;
```

**Ingest vs federate** is declared per source in `homelake.toml` (`mode = "ingest" | "federate"`). This is a design dimension we can measure (idea #7): freshness and latency, federated vs materialized.

## 2. Front-ends

| Front-end | Use | Where |
|---|---|---|
| **CLI** `homelake …` | Scripted demo, experiments, CI | `platform/cli.py` |
| **HomeLake Studio** (Streamlit) | Visual demo in the presentation | `platform/studio.py` |

The Studio has one tab per requirement, so the presentation can follow the tabs:

1. **SQL**: editor with cross-source joins and a per-dataset `AS OF snapshot` picker.
2. **Sources**: declared sources, mode, last seen, quarantined files.
3. **Schema**: version timeline per dataset with classified diffs.
4. **Storage**: file-size histogram per partition, small-file count over time.
5. **Compaction**: run a cycle live while a background query loop shows 0 errors.

## 3. Demo script (≈5 min)

1. `docker compose up -d && homelake init`
2. Drop CSV + JSON files into `data/raw/`, then `homelake ingest`. **Studio › SQL**: join with PostgreSQL.
3. Add a column to new CSV files, then ingest. **Studio › Schema** shows v2 (`add_column`). Old and new rows are both queryable.
4. Send a file with an incompatible type. It shows up in **Studio › Sources › quarantine**. Queries are unaffected.
5. Generate 5k small files. **Studio › Storage** shows the histogram. Start the query loop and compact. File count drops, latency drops, and errors stay at 0.
6. Time travel: `SELECT count(*) FROM sales AS OF <old snapshot>`.

## 4. Where to innovate (platform-level)

These go beyond "a SQL console". Pick 1–2 at most, since each student has about 20 h.

| Idea | Value | Effort |
|---|---|---|
| **Catalog as SQL** (`hl.*` tables joinable with data) | Makes the internals observable. Cheap, and strong for the report. | Low |
| **Time travel in SQL** (`AS OF`) | Falls out of snapshots for free. Shows Req. 5 visually. | Low |
| **Per-query provenance**: show which source, snapshot and files each table in the result came from | "Integration" and "organization" focus of the brief | Medium |
| **Human-in-the-loop rename**: low-confidence rename detection asks in the Studio | Connects schema evolution (#4) to the UI | Medium |
| **Consistent cut across datasets**: pin all datasets at one catalog instant | Joins see a consistent lake state | Low–Medium |
| **Live mechanism dashboard** (files, p95 latency, errors over time) | Best presentation moment | Medium |

## 5. Out of scope

- Authentication and multi-user access.
- A custom SQL parser. DuckDB is the engine, and only `AS OF` needs a small rewrite.
- Smart Home ingestion (future vision in the README).
