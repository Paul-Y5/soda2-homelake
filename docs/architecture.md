# Architecture

> **Status:** proposal (2026-11-25), scope cut on 2026-12-04. Catalog implemented (PR #1); the rest in progress.

## Goal

A small lakehouse where **DuckDB** runs unified SQL over immutable **Parquet** files in **RustFS** (S3), with a local folder as fallback. A **PostgreSQL** catalog acts as the transaction log. We build the three core mechanisms ourselves:

1. **Schema evolution:** detect schema changes and adapt ingestion and queries.
2. **Small-file compaction:** a background middleware that merges small files into optimally sized Parquet files.
3. **Snapshot isolation:** compaction never disrupts active queries.

DuckLake / Delta are compared **qualitatively** in the report. A measured DuckLake comparison on E3 is possible if time.

![HomeLake architecture](architecture.svg)

Source: [`architecture.drawio`](architecture.drawio). The diagram shows the full design; the source Monitor is future work.

## Components

| Component | Role |
|---|---|
| **Storage (RustFS; local folder fallback)** | Immutable Parquet files named by UUID, laid out as `{bronze\|silver\|gold}/{dataset}/{partition}/`. Files are never overwritten. |
| **Catalog (PostgreSQL)** | Datasets, sources, schema versions, snapshots, the files in each snapshot, and read leases. Commits are atomic SQL transactions. |
| **Connectors + ingestion** | One connector per format (`discover()`, `read()`), mostly using DuckDB readers. Flow: raw → `bronze/` → Parquet in staging → commit. Data becomes visible only on commit. Bronze keeps each item in its original format; silver is derived from it and can be regenerated (`homelake rebuild`), so the native data is never lost. |
| **Schema Inspector** | Compares the incoming schema with the current version and classifies the change (see below). |
| **Monitor** *(future work)* | Polls sources for new or changed files and schemas, then triggers ingestion. In the core scope ingestion is triggered manually with `homelake ingest`. |
| **Query Service** | Each dataset is a DuckDB view over a **pinned snapshot's file list** (not a glob), held by a read lease while the query runs. |
| **Compactor** | Background daemon (the brief's "middleware that monitors storage partitions"): score partitions by small files × recent reads (`hl.partition_stats`, fed by every query) → bin-pack small files → throttle to a per-cycle byte budget, hottest first → rewrite to staging → commit a new snapshot → garbage-collect later. |

## Schema evolution

| Change | Policy |
|---|---|
| Add column / widen type / reorder | Compatible: new schema version; old files read with `union_by_name` + casts |
| Rename | Treated as drop + add (rename detection is future work) |
| Drop column | Kept as a nullable column and flagged |
| Incompatible type | Breaking: the file is quarantined and not committed |

Old files are reconciled **lazily** at query time. Compaction rewrites them to the latest schema, so compaction also acts as migration.

## Compaction without disrupting queries

1. Write the new files to staging.
2. Commit in one transaction: new snapshot = old files − inputs + outputs (optimistic check against the base snapshot).
3. Tombstone the inputs. They are deleted only when no read lease references them and the retention period has passed.

**Guarantee:** every query reads one complete snapshot, and no file it is reading is ever deleted.

## Experiments

| Requirement | Evidence |
|---|---|
| Unified SQL | Join across CSV + JSON + Parquet + PostgreSQL |
| Schema evolution | Inject each change class; queries keep working |
| Compaction | 10k small files before vs after: file count and latency; target-size sweep |
| Consistency | Query loop during compaction: 0 errors, identical results |

## Decisions

- **Formats:** all formats in the brief are covered by thin connectors. CSV, JSON, Parquet, Avro, Excel and PostgreSQL use DuckDB readers; XML, ORC, API and PDF use small Python adapters. PDF is read as one row per page; table extraction is future work.
- **GC:** by read leases plus a retention period (`homelake gc`); also removes orphan files no commit references. Not compared experimentally.
- **Storage:** RustFS. First task: a spike to confirm DuckDB `httpfs` works with it (globbing, multipart writes). If it fails, fall back to a local folder and keep S3 as a read-only source.
