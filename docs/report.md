# HomeLake: an Adaptive SQL Lakehouse for Heterogeneous Data

Data Driven Systems, Universidade de Aveiro, 2026. Homework 2, Option B.
Authors: Paulo Cunha 118741, Bernardo Martins 120151.
Repository: [github-link](https://github.com/Paul-Y5/soda2-homelake)

---

## Abstract

Data for one question is often split across files, databases, object stores and web APIs, in many formats, with schemas that change over time. We present HomeLake, a small lakehouse on Python, DuckDB and Parquet, with a PostgreSQL catalog acting as transaction log. It reads ten source kinds, in place or ingested into Parquet. Three mechanisms are our own: a schema-change classifier with a per-class policy, a workload-aware compaction middleware, and snapshot isolation with read leases. One query joins nine formats with identical rows federated or ingested; all ten schema batches get the expected decision; compaction cuts 10,000 files to 4 and scan latency by 22–28× locally and 53–75× on S3; 3,115 queries run during 449 compactions with zero errors, against 14.0 % errors without leases; and converting data only once it is read four times costs half as much as never converting and within 5 % of converting everything up front.

## 1. Introduction

The lakehouse architecture [1, 2] keeps data in open columnar files on cheap storage and adds a metadata layer that provides tables, transactions and SQL.

Our motivating scenario is a smart-home assistant: it needs sensor readings, device files, price APIs and manuals together.

Option B adds three problems to plain SQL access:

1. **Heterogeneity**: many formats and source systems must be queryable together.
2. **Schema drift**: sources change their schema; ingestion and queries must adapt while keeping data consistent and compatible.
3. **Small files**: ingestion produces many small files, which degrade scans; an automated middleware must compact them without disrupting running queries.

Our focus is data management around the query engine, not raw query speed: DuckDB [8] executes the SQL.

**Contributions.** (i) Connectors and four access modes per source: federated, ingested, and two adaptive ones that convert once reads pay for it. (ii) A schema inspector with nine change classes and a policy that accepts, evolves or quarantines. (iii) A compaction middleware that scores partitions by small files and recent reads, bin-packs under an I/O budget, and commits with optimistic concurrency. (iv) Snapshot isolation with read leases and a garbage collector that never removes a file a running query can reach. (v) Six experiments: one per requirement, one on when to convert, one against DuckLake.

## 2. Background and Related Work

**Table formats and federation.** Delta Lake [2], Apache Iceberg [9] and Apache Hudi [10] publish each table version as a list of immutable Parquet files; DuckLake [11] keeps that list in a SQL database, as HomeLake does in PostgreSQL. Federated engines such as Apache Calcite [4] query sources in place instead; HomeLake supports both per source and converts once copying pays off.

**Schema, small files and consistency.** Schema-evolution work distinguishes change kinds and lazy versus eager migration [7]; table formats mostly allow added columns and fixed promotions, while we attach a decision to every change class. Small files are merged by bin packing [6] (Delta `OPTIMIZE`, Iceberg `rewrite_data_files`); OCF-HP [5] schedules compaction by predicted hot partitions, of which our scorer is a simple form. Snapshot isolation [3] protects readers, but old files are deleted after a time-based retention; we add read leases.

## 3. Architecture

![HomeLake architecture](architecture.png)

*Figure 1. HomeLake components and data flow.*

**Overview.** Connectors discover source items; ingestion copies each item to bronze, checks its schema and commits typed Parquet; the query service builds DuckDB views over a pinned snapshot; the compactor and garbage collector maintain storage in the background. A CLI and a web UI (`homelake studio`) expose every step.

**Medallion layout.** Immutable UUID-named files live under `{bronze|silver|gold}/{dataset}/{partition}/`. Bronze keeps each ingested item in its original format; silver holds typed Parquet; gold holds curated tables materialized from SQL (`homelake gold`), each refresh one snapshot recording its SQL and input snapshots. Ingestion reads the bronze copy, not the source; because silver is derived, `homelake rebuild` regenerates it from bronze.

**Provenance.** Each append snapshot records its source, options and bronze object, each compaction its inputs and outputs, and every silver row carries its append's id in a hidden column. `homelake why DATASET "id = 42"` traces a row, even after compaction, to its file, ingestion, bronze copy and original item; a gold row traces to its SQL and input snapshots.

**Catalog.** PostgreSQL tables (schema `hl`) store datasets, fingerprints of items already seen, schema versions with their changes, snapshots, the data files of each snapshot, quarantined items, read leases and decayed read counts. Sources are declared in `homelake.toml`. Queries can join catalog tables such as `hl.snapshots` with data.

**Storage.** Two backends implement one interface: a local folder and S3 (tested on RustFS). DuckDB reads `s3://` URLs through `httpfs`.

## 4. Unified SQL over Heterogeneous Sources

**Connectors.** Each source has a kind, a URI and a mode. A connector implements `discover()`, returning items with a fingerprint (modification time and size, or ETag and size on S3), and `relation()`, returning a DuckDB relation for one item. `homelake monitor` ingests new items: local folders on file events (watchdog), S3 and APIs by polling.

| Source | Reader |
|---|---|
| CSV, JSON, Parquet, Avro, Excel | DuckDB readers (Avro and Excel through extensions installed on first use) |
| PostgreSQL | DuckDB `postgres` scanner (ATTACH, read-only) |
| XML, ORC | Python adapters (`xml.etree`, `pyarrow.orc`) to Arrow |
| PDF | one row per page `(file, page, text)`, or per table row (`tables = true`, or `"text"` for tables without ruling lines; pdfplumber) |
| REST / JSON API | `httpx` to Arrow |
| Any file kind on S3 | `s3://bucket/pattern` URIs |

*Table 1. Source kinds and how they are read.*

**Two modes.** In `ingest` mode, items are copied into the lake and versioned; queries read Parquet and can use time travel (`FROM ds AS OF 42` or `--as-of ds=42`). In `federate` mode the source is read in place on every query: always fresh, but each query pays the source's cost.

**Updates.** Files are immutable, so a changed item (new fingerprint; for PostgreSQL, row count and newest `xmin`) is re-ingested as one `replace` snapshot: its new files, minus the rows its earlier ingestions wrote, found by their hidden ingest id. Files that compaction mixed with other rows are rewritten without them. An item deleted at the source commits a `delete` snapshot that drops its rows the same way. Older snapshots keep the old rows for time travel, and `rebuild` replays only live items (Figure 2).

![Ingestion flow](flow_ingest.png)

*Figure 2. Ingesting one source item.*

**Adaptive modes.** An `auto` source is federated; a `lazy` source is copied to bronze only (schema checked, snapshot committed, no Parquet) and queries read the bronze copies. Native reads are counted with decay; at N the monitor or `homelake promote` converts the dataset to Parquet under the same name (Figure 3). N follows ski rental: convert once the extra cost of native reads equals one conversion, E1's break-even (3 to 6), so N = 4 by default.

![Adaptive modes](flow_adaptive.png)

*Figure 3. Promotion of an `auto` or `lazy` dataset.*

**Query service.** HomeLake parses each query to find the tables it references and prepares only those, so an API is not called by a query that does not read it. An ingested dataset becomes a view over the explicit file list of one snapshot, not a glob, so files committed or removed during the query are invisible. A read lease protects that list until the session ends, and the read is recorded for the compactor. Federated sources become views over their readers; sources sharing a dataset are combined with `UNION ALL BY NAME`. A failing source is skipped and reported.

## 5. Schema Evolution

**Detection.** For every incoming item, the inspector compares its schema with the dataset's current version by column name and type. Each difference falls into one class: same, narrower type (fits the existing column), added column, widened type (lossless promotion, e.g. INTEGER to BIGINT, DATE to TIMESTAMP), reorder, dropped column, rename (seen as drop plus add), incompatible type, and typed column to text. Changes are stored with the new schema version, or with the quarantined item if breaking.

**Policy.** The decision follows the class:

| Change | Decision | Effect |
|---|---|---|
| same, narrower, reorder, drop | accept | append; a dropped column stays, NULL for new rows |
| add, widen, rename | evolve | new schema version, then append |
| incompatible, typed to text | quarantine | item parked in `hl.quarantine`, nothing committed |

*Table 2. Schema-change policy.*

Typed-to-text is breaking even though every value fits in a string, because queries written for the typed column (`sum(value)`) would stop binding. BIGINT to DOUBLE is exact only up to 2^53, so a batch that would round larger values is quarantined.

**Consistency and compatibility.** At query time, old files are reconciled lazily: the view reads all files with `union_by_name` and projects the latest schema, so a new column is NULL for old rows and old queries keep working. Compaction rewrites its inputs to the latest schema, an eager migration of the files it touches. Quarantine is atomic: a breaking item never produces a partial commit.

## 6. Small-File Compaction without Disrupting Queries

**Problem.** Each ingestion commit creates at least one file per partition, so frequent small batches produce thousands of tiny files, each adding open, metadata and footer costs to a scan.

**Monitor and scorer.** A cycle lists files below a small-file threshold (16 MB) per partition; partitions with fewer than five are skipped. The baseline score is the small-file count; the workload-aware score is `small_files × (1 + log(1 + reads))`, where `reads` counts the queries that referenced the dataset, decayed with a one-hour half-life, so the score separates hot datasets from cold ones. The logarithm keeps one hot partition from starving the rest.

**Bin packing and budget.** Small files of each partition are packed by first-fit decreasing into bins of the target size (128 MB by default). All bins compete for one per-cycle budget of input bytes: the highest-scoring run first, the rest wait.

**Snapshot isolation.** A compaction writes its outputs into `silver/`, outside any snapshot, and then commits one transaction: new snapshot = base files − inputs + outputs, guarded by a compare-and-swap on the dataset's current snapshot. If an ingestion committed in between, the compaction rebases onto the new snapshot as long as all its inputs are still live; otherwise it deletes its outputs and retries next cycle.

**Leases and garbage collection.** A query reads its snapshot's file list and takes a lease on it in one transaction, so no deletion can fall in between. The garbage collector deletes a removed file only after a retention period, and only if no live lease pins a snapshot containing it (Figure 4). It also removes orphans (files of a crashed writer, never committed), but only after one hour, because E4 showed that a younger "orphan" may be the output of a compaction not yet committed. Bronze is never collected.

![Snapshot isolation](flow_consistency.png)

*Figure 4. A query keeps snapshot 7 while compaction commits 8.*

## 7. Experimental Evaluation

**Setup.** DuckDB 2.0.1, PyArrow 26 and PostgreSQL 17 in Docker on one laptop (Intel Core i7-1355U, 12 threads, 15 GB RAM, Python 3.12). E1, E2, E5 and E6 use local storage; E3 and E4 also run on RustFS 1.0.7 (S3, same machine). Each experiment generates deterministic synthetic data (the demo also uses real household readings [12]), uses its own catalog and lake, and reports medians. Scripts are in `experiments/`, raw results in `experiments/results/`.

### 7.1 E1: Unified SQL

**Nine formats, one query.** A smart home with one source per format (readings JSON, devices CSV, tariffs Parquet, owners PostgreSQL, rooms Excel, alerts XML, maintenance Avro, firmware ORC, manuals PDF) was queried by a single SQL statement joining all nine. Federated and ingested runs returned the same 40 rows: 160 ms federated against 93 ms ingested (median of 30), with 0.37 s to ingest all nine.

**Scale.** A four-source join was run as readings grew from 10 thousand to 5 million rows (Table 3, Figure 5). Results were identical in both modes. Federated latency grows because every query re-parses JSON; ingested latency grows slowly over Parquet. Ingestion is paid once and breaks even after 3 to 6 queries.

| Readings | Federated | Ingested | Speed-up | Ingest (once) | Break-even |
|---|---|---|---|---|---|
| 10 k | 100 ms | 56 ms | 1.8× | 0.25 s | 6 queries |
| 100 k | 173 ms | 60 ms | 2.9× | 0.43 s | 4 |
| 1 M | 432 ms | 98 ms | 4.4× | 0.99 s | 3 |
| 5 M | 827 ms | 218 ms | 3.8× | 2.14 s | 4 |

*Table 3. E1: federated vs ingested four-source join (median of 30).*

![E1 scale](../experiments/results/figures/e1_scale.png)

*Figure 5. E1: latency of the four-source join as data grows.*

APIs were left out of the benchmark because network latency is not reproducible.

### 7.2 E2: Schema Evolution

One dataset received ten Parquet batches of 10,000 rows: the first created the schema and each of the others injected one change. All ten decisions matched the policy of Table 2. The schema reached version 4; the two breaking batches were quarantined and the visible row count stayed at 80,000. After every batch, three queries written for version 1 (count, sum by device, latest reading) still returned correct results, and time travel to the first snapshot returned the original data. 

### 7.3 E3: Small Files

**Target-size sweep.** A lake of 10,000 files (4.1 KB each, 39.8 MB, four partitions) was compacted with target sizes from 1 MB to 128 MB (Figure 6). With 16 MB or more, the files became 4 (one per partition) and the lake shrank to 23.7 MB. Locally, compaction took about 2 s and a full scan dropped from 963 ms to 35–43 ms end to end (DuckDB execution alone: 595 to 3–7 ms). The remaining ~35 ms are fixed costs (catalog read, lease, views), so beyond a few files per partition the target size hardly matters here.

![E3 target-size sweep](../experiments/results/figures/e3_sweep.png)

*Figure 6. E3: file count and full-scan latency (end to end and DuckDB execution only) per target size.*

**On S3.** On RustFS small files hurt more, since every file costs separate HTTP requests (Figure 7): the scan took 4,969 ms, five times the local time, and compaction (7–9 s) brought it to 66–93 ms, 53–75× faster.

![E3 local vs S3](../experiments/results/figures/e3_local_vs_s3.png)

*Figure 7. E3: full scan before and after compaction (128 MB target), local folder vs S3.*

**Policy under a budget.** Two datasets, `hot` (5,000 small files, queried) and `cold` (5,500 small files, never queried), shared a budget of 21 MB, enough for about half the bytes (Figure 8). The baseline picked `cold`, which has more small files, leaving the queried data untouched (hot scan 514 ms). The workload-aware score compacted `hot` to 4 files and its scan dropped from 517 ms to 33 ms (16×; on S3, from 2,341 to 79 ms).

![E3 policy comparison](../experiments/results/figures/e3_policy.png)

*Figure 8. E3: baseline vs workload-aware policy under the same budget.*

### 7.4 E4: Consistency during Compaction

Four reader threads, one appender, the compactor and the garbage collector (retention 0) ran together for 120 s, starting from 2,000 small files (Table 4, Figure 9). A result is valid only if it equals a state some commit produced, and two reads in one session must agree.

| Storage | Mode | Queries | Errors | Compactions | p50 / p95 |
|---|---|---|---|---|---|
| local | leases | 3,115 | 0 (0 %) | 449 | 148 / 160 ms |
| local | no leases | 3,289 | 460 (14.0 %) | 458 | 144 / 155 ms |
| S3 | leases | 1,757 | 0 (0 %) | 167 | 238 / 391 ms |
| S3 | no leases | 1,737 | 103 (5.9 %) | 240 | 241 / 352 ms |

*Table 4. E4 summary (120 s per mode).*

With leases, every query returned a valid result while 449 compactions committed locally and over 4,500 files were deleted. Without leases, the garbage collector deleted files that running queries had pinned, and those queries failed. Leases changed median latency by a few milliseconds.

A longer run exposed a race: the lease was taken after reading the file list, so the garbage collector could delete those files in between. It is now taken in the same transaction; Table 4 is after the fix.

![E4 timeline](../experiments/results/figures/e4_timeline.png)

*Figure 9. E4: query latency and errors over time, with and without leases (local storage).*

### 7.5 E5: When to Convert

One hot CSV dataset (1 M rows) is read by 20 queries and three cold ones (250 k rows each) are read once, under four strategies: always native, eager conversion at ingestion, `auto` and `lazy` (N = 4). Figure 10 shows the cumulative time (conversion plus queries). Native pays about 340 ms per hot query and ends at 7.8 s. `auto` converts the hot dataset at the fourth read (0.95 s), then queries Parquet at about 40 ms and ends at 3.9 s, within 5 % of eager (3.7 s) without converting the cold datasets. `lazy` also pays the bronze copy (1.2 s) and ends at 5.3 s, in exchange for snapshots and schema checks before promotion. Adaptive conversion halves the cost of staying native and would beat eager with more cold data.

![E5 adaptive](../experiments/results/figures/e5_adaptive.png)

*Figure 10. E5: median cumulative time per strategy over five runs (band: min to max); dots mark promotions, dotted lines the cold reads.*

### 7.6 E6: Compaction vs DuckLake

E3's 10,000 small files (not partitioned) were registered 100 per snapshot in HomeLake and DuckLake [11], both with PostgreSQL catalogs, and compacted to 128 MB (Figure 11). Both reached one file; DuckLake's `merge_adjacent_files` took 2.1 s, our compactor 3.1 s. Before compaction a point lookup took 31 ms on DuckLake but 1,458 ms on HomeLake, likely because DuckLake skips files by the min/max statistics in its catalog, while our view opens every footer. After compaction, execution took 7–24 ms in HomeLake and 24–30 ms in DuckLake, but DuckLake's figure includes reading its catalog, which our session pays while it is prepared (a full scan takes 87 ms end to end). Our compaction is on par with DuckLake's; the gap is pruning files before reading them.

![E6 DuckLake](../experiments/results/figures/e6_ducklake.png)

*Figure 11. E6: query execution before and after compaction, HomeLake vs DuckLake.*

### 7.7 Discussion and Threats to Validity

Data is synthetic and runs use one machine, so absolute numbers do not transfer. S3 runs have no network latency, which would make small files costlier still. E4 uses a retention of 0 s to expose races that a real window would make rarer, not impossible.

## 8. Limitations and Future Work

- Updates: a changed item replaces all its rows, even for one changed row; there is no SQL UPDATE, DELETE or MERGE.
- Schema: renames are detected as drop plus add; one policy for all datasets.
- Compaction: fixed target size; reads are counted per dataset; no file pruning by column statistics before opening footers (E6).
- Sources: S3 and APIs are polled (local folders use file events); a changed PostgreSQL table is re-read whole (no incremental ingestion or CDC); PDF table cells stay text.
- Adaptive modes: N is fixed per source kind, not estimated per source; a promoted dataset never returns to native; `auto` has no snapshots or schema checks before promotion.
- Gold: each refresh recomputes the whole result.

## 9. Conclusion

HomeLake shows that a small set of mechanisms around DuckDB and a PostgreSQL catalog covers the Option B brief: ten source kinds behind one SQL dialect, schema changes classified and absorbed or quarantined without breaking queries, and compaction that prioritises the data queries read while running beside them without errors, thanks to pinned snapshots and read leases. Updates and deletes at the source become snapshots too, so time travel and lineage survive them. Adaptive modes defer conversion until reads pay for it, at half the cost of staying native, and our compaction matches DuckLake's.

## References

1. M. Armbrust, A. Ghodsi, R. Xin, M. Zaharia. Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics. CIDR, 2021.
2. M. Armbrust et al. Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores. PVLDB 13(12), 2020.
3. H. Berenson et al. A Critique of ANSI SQL Isolation Levels. SIGMOD, 1995.
4. E. Begoli et al. Apache Calcite: A Foundational Framework for Optimized Query Processing over Heterogeneous Data Sources. SIGMOD, 2018.
5. B. Sun et al. OCF-HP: An Offline Compaction Framework Based on Hotspot Prediction for Data Lakehouse. ICETIS, 2024, pp. 733–741.
6. Y. Lyu, X. Fan, K. Liu. An Optimized Strategy for Small Files Storing and Accessing in HDFS. IEEE CSE and EUC, 2017, pp. 611–614.
7. M. Klettke, U. Störl, M. Shenavai, S. Scherzinger. NoSQL Schema Evolution and Big Data Migration at Scale. IEEE Big Data, 2016, pp. 2764–2774.
8. M. Raasveldt, H. Mühleisen. DuckDB: an Embeddable Analytical Database. SIGMOD, 2019.
9. Apache Iceberg. Table Spec. https://iceberg.apache.org/spec/ (accessed 2026-12-18).
10. Apache Hudi. Compaction. https://hudi.apache.org/docs/compaction/ (accessed 2026-12-18).
11. DuckLake. Specification: Introduction. https://ducklake.select/docs/stable/specification/introduction (accessed 2026-12-18).
12. G. Hebrail and A. Berard. "Individual Household Electric Power Consumption," UCI Machine Learning Repository, 2006. [Online]. Available: https://doi.org/10.24432/C58K54.

## Appendix (not counted)

- A. Repository layout and reproduction: `README.md`, `experiments/README.md`.
- B. CLI commands.

| Command | Purpose |
|---|---|
| `homelake init` | create the catalog tables |
| `homelake sources`, `source add NAME URI`, `source remove NAME` | list, declare and delete sources in `homelake.toml` |
| `homelake ingest [SOURCE]` | one ingestion pass (new, changed or deleted items only) |
| `homelake monitor` | ingest new or changed items as they appear (local folders on file events) |
| `homelake sql "SELECT …" [--as-of DS=N]` | unified SQL, optionally over earlier snapshots (`FROM ds AS OF N`) |
| `homelake shell` | interactive SQL |
| `homelake history DATASET` | schema versions and snapshots |
| `homelake why DATASET "COND"` | lineage of matching rows (silver, bronze, source; gold: SQL, inputs) |
| `homelake compact [DATASET] [--loop]` | merge small files |
| `homelake gc [--dry-run]` | delete files no snapshot or reader needs |
| `homelake rebuild DATASET` | regenerate silver from bronze (gold: re-run its SQL) |
| `homelake promote [DATASET]` | convert hot `auto`/`lazy` datasets to Parquet (or one now) |
| `homelake gold [NAME [SQL]]`, `gold --stale` | build, list or refresh gold datasets |
| `homelake studio` | launch the web UI |
| `homelake reset --yes` | empty the catalog and delete the lake |
