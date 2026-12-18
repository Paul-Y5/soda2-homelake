# Architecture

> **Status:** implemented (2026-12-13). DuckLake compaction is compared in E6.

## Goal

A small lakehouse where **DuckDB** runs unified SQL over immutable **Parquet** files, stored in a local folder or in **RustFS** (S3). A **PostgreSQL** catalog acts as the transaction log. We build the core mechanisms ourselves:

1. **Unified SQL:** ingested datasets, federated sources and the catalog in one query.
2. **Schema evolution:** detect schema changes and adapt ingestion and queries.
3. **Small-file compaction:** a background middleware that merges small files into optimally sized Parquet files.
4. **Snapshot isolation:** compaction never disrupts active queries.
5. **Native first:** data stays in its native format until reading it costs more than converting it.

DuckLake / Delta / Iceberg are compared **qualitatively** in the report; DuckLake compaction also in E6.

![HomeLake architecture](architecture.svg)

Source: [`architecture.drawio`](architecture.drawio) (export PNG/SVG with draw.io after editing).

## Components

| Component | Role |
|---|---|
| **Storage** | Local folder (default) or RustFS (`STORE=s3`). Immutable files named by UUID under `{bronze\|silver\|gold}/{dataset}/{partition}/`; never overwritten. |
| **Catalog (PostgreSQL, schema `hl`)** | Ingest watermarks (fingerprints of items already seen; source declarations live in `homelake.toml`), datasets (with layer), schema versions, snapshots, data files (added/removed snapshot), quarantine, read leases, per-partition read counts, reads of native data (`hl.native_reads`, for promotion), and the lake location it is bound to. Commits are atomic SQL transactions with a compare-and-swap on the base snapshot. |
| **Connectors** | One per kind (`discover()`, `relation()`, `raw()`, `replay()`): CSV, JSON, Parquet, Avro, Excel and PostgreSQL use DuckDB readers; XML, ORC, PDF and REST APIs use small Python adapters. Each source is `ingest` (copied, versioned), `federate` (read in place on every query), `auto` (federated until hot, then ingested) or `lazy` (copied to bronze only until hot, then silver is rebuilt). |
| **Ingestion pipeline** | Copy the raw item to `bronze/` → read it back from bronze → Schema Inspector → typed Parquet in staging → commit. Data becomes visible only on commit. Each silver row carries its ingestion id (`_hl_ingest_id`, hidden from queries), so its origin survives compaction. `homelake rebuild` regenerates silver from bronze. A `lazy` item stops after the schema check: the append commits with no files and the dataset stays in layer `bronze`. |
| **Schema Inspector** | Compares the incoming schema with the current version and classifies the change (see below). |
| **Monitor** | `homelake monitor` polls ingest sources (files every 10 s, APIs every 300 s) and ingests new or changed items, using the fingerprints stored in the catalog. A changed item commits a `replace` (its old rows dropped by ingestion id), an item gone from the source a `delete`. Each poll also promotes the `auto`/`lazy` datasets whose decayed native reads reached `PROMOTE_READS` (default 4, E1's break-even; `homelake promote` does the same by hand). |
| **Query Service** | Each dataset is a DuckDB view over a **pinned snapshot's file list** (not a glob), held by a read lease while the query runs. Federated sources are attached in place; a `lazy` dataset not yet promoted is a view over its bronze copies, read with the connector that made them. A promoted dataset keeps its name, so the same SQL reads Parquet after promotion. Every query of native data counts one read. `hl.*` exposes the catalog read-only. Only what the query references is prepared. Time travel: `FROM ds AS OF 42` in SQL, `--as-of ds=42` (CLI) or the "As of" box (Studio). |
| **Gold** | `homelake gold NAME "SQL"` runs a query through the Query Service and materializes the result as one Parquet file in `gold/`. Each refresh is one snapshot whose summary records the SQL and the input snapshots, so stale gold tables can be detected (`--stale`). |
| **Compactor** | Background middleware (the brief's "middleware that monitors storage partitions"): score partitions by small files × recent reads (`hl.partition_stats`; a query counts as a read of every partition of each dataset it references, so the score separates hot from cold datasets, not partitions within one) → bin-pack small files → throttle to a per-cycle byte budget, hottest first → rewrite into `silver/` (not yet committed) → commit a new snapshot. Gold is skipped. |
| **GC** | Deletes files removed by a commit once no read lease references them and the retention has passed, plus orphan files no commit references. Bronze is never deleted. |
| **CLI / Studio** | `homelake …` drives every step. The Streamlit Studio (`homelake studio`) has five tabs: SQL (with time travel), Catalog (snapshots, schema versions, gold freshness), Ingest (add, remove and ingest sources), Compaction (a query loop running while compaction commits) and Lineage. |

## Schema evolution

| Change | Policy |
|---|---|
| Same, narrower type (fits the column), reorder | Accepted, no new version; a narrower value is cast to the column type on write |
| Add column / widen type | Compatible: new schema version; old files read with `union_by_name` (missing columns are NULL) |
| Drop column | Compatible: the column is kept (nullable) so old queries still work |
| Rename | Treated as drop + add, so a new version (rename detection is future work) |
| Incompatible type, typed → text | Breaking: the item is quarantined (`hl.quarantine`) and not committed |

Old files are reconciled **lazily** at query time. Compaction rewrites them to the latest schema, so compaction also acts as migration.

## Compaction without disrupting queries

1. Write the new files into `silver/` (not yet part of any snapshot; GC treats them as orphans only after one hour).
2. Commit in one transaction: new snapshot = old files − inputs + outputs (compare-and-swap on the base snapshot). If an append committed in between, the compaction rebases on the new snapshot as long as all its inputs are still live; otherwise it deletes its outputs and the next cycle retries.
3. Tombstone the inputs. They are deleted only when no read lease references them and the retention period has passed.

**Guarantee:** every query reads one complete snapshot, and no file it is reading is ever deleted.

## Experiments

See [`experiments/README.md`](../experiments/README.md).

| Requirement | Experiment |
|---|---|
| Unified SQL | E1: one query over 9 formats; federated vs ingested latency as data grows |
| Schema evolution | E2: inject each change class; queries keep working, breaking ones quarantined |
| Compaction | E3: ~10k small files before vs after; target-size sweep; workload-aware vs baseline policy |
| Consistency | E4: readers, appender, compactor and GC concurrently: 0 errors, every result a committed state |
| Native first | E5: hot dataset + cold tail; cumulative time for native, eager, `auto` and `lazy` |
| Compaction vs DuckLake | E6: E3's small files, our compactor vs `ducklake_merge_adjacent_files` |

## Decisions

- **Formats:** every format in the brief has a thin connector. PDF is read as one row per page; table extraction is future work.
- **Storage:** RustFS (MinIO's open-source edition is archived). Only the S3 API is used; DuckDB `httpfs` is loaded only when the lake or a source is on S3.
- **Bronze first:** silver is always derived from the bronze copy, never from the source, so the two cannot diverge and silver can be rebuilt.
- **Gold is a full refresh:** each build recomputes the whole result; incremental refresh and dependency ordering are future work.
