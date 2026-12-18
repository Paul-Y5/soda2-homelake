# HomeLake: an Adaptive SQL Lakehouse for Heterogeneous Data

Data Driven Systems, MSc, Universidade de Aveiro, 2026. Homework 2, Option B.
Authors: Paulo Cunha 118741, Bernardo Martins 120151.
Repository: [github-link](https://github.com/Paul-Y5/soda2-homelake)

---

## Abstract

Data that matters to one question is often split across files, databases, object stores and web APIs, in many formats, with schemas that change over time. Lakehouses promise SQL over open formats, but ingestion keeps creating small files that slow queries down, and maintaining the lake must not break the queries that read it. We present HomeLake, a small lakehouse built on Python, DuckDB and Parquet, with a PostgreSQL catalog that acts as a transaction log. It reads ten source kinds (eight file and document formats, PostgreSQL and REST APIs, files locally or on S3) either in place or ingested into Parquet. Three mechanisms are our own: a schema-change classifier with a per-class policy, a workload-aware compaction middleware, and snapshot isolation with read leases. In our experiments, one query joins nine formats and returns identical rows federated or ingested; all ten schema batches (nine changes) get the expected decision and queries written for the first schema keep working; compaction to a 128 MB target reduces 10,000 files to 4 and scan latency by 25× locally and 66× on S3; 3,115 queries run during 449 compactions with zero errors, against 14.0 % errors without leases; and keeping data native until it has been read four times, then converting it, costs less than reading it in place forever or converting everything up front.

## 1. Introduction

Answering one question often means joining CSV exports, spreadsheets, databases and live APIs. The lakehouse architecture [1, 2] addresses this by keeping data in open columnar files on cheap storage and adding a metadata layer that provides tables, transactions and SQL.

Option B of the assignment raises three problems on top of plain SQL access:

1. **Heterogeneity**: many formats and source systems must be queryable together.
2. **Schema drift**: sources change their schema; ingestion and queries must adapt while keeping data consistent and compatible.
3. **Small files**: ingestion produces many small files, which degrade scans; an automated middleware must compact them without disrupting running queries.

Following the brief, our focus is data management, integration, organisation and optimisation across the pipeline, not raw query speed: DuckDB [8] executes the SQL, and our work is everything around it.

**Contributions.** (i) A uniform connector layer and four access modes per source: federated, ingested, and two adaptive ones that stay native until reads pay for conversion. (ii) A schema inspector that sorts every change into one of nine cases and a policy that accepts, evolves or quarantines. (iii) A compaction middleware that scores partitions by small files and recent reads, bin-packs them to a target size under an I/O budget, and commits through optimistic concurrency. (iv) Snapshot isolation with read leases and a garbage collector that never removes a file a running query can reach. (v) Five experiments, one per requirement and one on when to convert.

## 2. Background and Related Work

**Table formats.** Delta Lake [2], Apache Iceberg and Apache Hudi turn a directory of immutable Parquet files into a table with snapshots: a log or manifest lists the files of each version, a commit atomically publishes a new version, and readers see one consistent version. DuckLake moves this metadata into a SQL database. HomeLake follows the same idea at a smaller scale: the catalog is a set of PostgreSQL tables, and a commit is one SQL transaction with a compare-and-swap on the current snapshot.

**Federation.** Polystore and federation systems such as Apache Calcite [4] and PolyWeb query sources in place to avoid costly conversion. Lakehouses instead copy data into one format. Delta Lake converts on write; Dremio reads data in its native format and speeds up frequent queries with *reflections*, optimised copies that the engine substitutes for the original transparently. HomeLake supports both per source and adds adaptive modes that convert once copying pays off.

**Schema evolution.** Work on schema evolution in NoSQL stores and data lakes distinguishes change kinds (add, delete, rename, type change) and lazy versus eager migration [7]. Table formats mostly allow adding columns and a fixed set of type promotions. We classify every change and attach an explicit decision to each class.

**Small files.** The small-file problem is well known in HDFS, where merge strategies based on bin packing [6] reduce metadata and open costs. In lakehouses, Delta's `OPTIMIZE` and Iceberg's `rewrite_data_files` bin-pack small files into larger ones, and OCF-HP [5] schedules Hudi compaction by predicted hot partitions. Our scorer is a simple, explainable form of the latter.

**Consistency.** Snapshot isolation [3] lets readers see a fixed state while writers commit new ones. Lakehouses obtain it with immutable files plus a versioned file list; the remaining risk is physical deletion of files an old snapshot still needs, which Iceberg and Delta handle with time-based retention. We add explicit read leases.

## 3. Architecture

![HomeLake architecture](architecture.png)

*Figure 1. HomeLake components and data flow.*

**Overview.** Connectors discover source items; ingestion copies each item to bronze, checks its schema and commits typed Parquet; the query service builds DuckDB views over a pinned snapshot; the compactor and garbage collector maintain storage in the background. A CLI exposes every step, and a web UI (`homelake studio`) shows SQL with time travel, the catalog, source management and ingestion, compaction under a live query loop, and row lineage.

**Medallion layout.** Storage holds immutable files named by UUID under `{bronze|silver|gold}/{dataset}/{partition}/`. Bronze keeps every ingested item in its original format; silver holds typed Parquet; gold holds curated tables materialized from SQL over the lake (`homelake gold`), each refresh one snapshot recording the SQL and its inputs' snapshots. Ingestion reads the bronze copy, not the source, so silver always matches bronze; because silver is derived, `homelake rebuild` can regenerate a dataset from bronze, so native data is never lost.

**Provenance.** Each append snapshot records its source, connector options and bronze object, and each compaction snapshot its inputs and outputs; every silver row also carries its append's id in a hidden column. `homelake why DATASET "id = 42"` uses them to trace a row, even after compaction, to its file, ingestion, bronze copy and original item (not the line within it); a gold row traces to its SQL and input snapshots.

**Catalog.** PostgreSQL tables (schema `hl`) store datasets, the fingerprints of items already seen (sources themselves are declared in `homelake.toml`), schema versions with their changes, snapshots, the data files of each snapshot (with an added and a removed snapshot), quarantined items, read leases and decayed per-partition read counts. When a query references `hl`, the catalog is attached read-only, so `hl.snapshots` or `hl.schema_versions` can be joined with data.

**Storage.** Two interchangeable backends implement one interface (put, list, move, delete, list stale files): a local folder and an S3-compatible store, tested against RustFS. We chose RustFS because MinIO, the usual self-hosted option, was archived in April 2026; only the S3 API is used, so other S3 stores (Ceph, SeaweedFS, Garage) need only configuration. DuckDB reads `s3://` URLs through its `httpfs` extension, which is loaded only when the lake or a source is on S3.

**Challenges.** The design answers the five technical challenges discussed in the course for unified SQL over heterogeneous sources:

| Challenge | HomeLake mechanism | Evidence |
|---|---|---|
| Schema discovery and metadata extraction | `discover()` per connector; DuckDB or Arrow infers one (name, type) schema per item | Sec. 4, E1 |
| Schema heterogeneity and evolution | change classifier, policy, schema versions, `union_by_name` reconciliation | Sec. 5, E2 |
| Source abstraction and logical catalog | datasets in the `hl` catalog, sources declared in `homelake.toml`; ingest or federate per source | Sec. 4, E1 |
| Query processing across sources | DuckDB pushdown, conversion to Parquet, compaction | Sec. 6, E1, E3 |
| Source monitoring and drift detection | fingerprints, `homelake monitor`, quarantine | Sec. 5, E2 |

*Table 1. Course challenges and where HomeLake addresses them.*

## 4. Unified SQL over Heterogeneous Sources

**Connectors.** Each source is declared with a kind, a URI and a mode. A connector implements `discover()`, returning items with a fingerprint (modification time and size, or ETag and size on S3), and `relation()`, returning a DuckDB relation for one item.

| Source | Reader |
|---|---|
| CSV, JSON, Parquet, Avro, Excel | DuckDB readers (Avro and Excel through extensions installed on first use) |
| PostgreSQL | DuckDB `postgres` scanner (ATTACH, read-only) |
| XML, ORC | Python adapters (`xml.etree`, `pyarrow.orc`) to Arrow |
| PDF | one row per page: `(file, page, text)` |
| REST / JSON API | `httpx` to Arrow |
| Any file kind on S3 | `s3://bucket/pattern` URIs |

*Table 2. Source kinds and how they are read.*

**Two modes.** In `ingest` mode, items are copied into the lake and versioned; queries read Parquet and can travel back in time (`--as-of DATASET=SNAPSHOT`). In `federate` mode the source is read in place on every query, so results are always fresh but each query pays the source's cost.

**Adaptive modes.** Two modes start native and convert once the data is hot. An `auto` source is federated; a `lazy` source is copied to bronze only (schema checked, snapshot committed, no Parquet) and queries read the bronze copies. Each query that reads native data counts one read, decayed like partition reads. Once the reads reach a threshold N, `homelake promote` (or the monitor) converts the dataset: `auto` is ingested, `lazy` rebuilds silver from bronze. The Parquet view keeps the dataset's name, so the same SQL now reads Parquet. The threshold follows ski rental: keep paying the extra cost of a native read until it equals one conversion; that is E1's break-even, 3 to 6 queries, so N defaults to 4 and can be set per source kind. Bronze, silver and gold thus play the role of the native data, raw reflections and aggregation reflections, but substitution is by name, not by matching query plans.

**Query service.** For each query, HomeLake parses the SQL to find which tables it references and prepares only those: an API is not called by a query that does not read it. Each ingested dataset becomes a view over the explicit file list of one snapshot, not a glob, so files committed or removed during the query are invisible to it. A read lease protects that file list until the session ends, and the read is recorded for the compactor. Federated sources become views over their readers; sources that share a dataset are combined with `UNION ALL BY NAME`. A source that fails is skipped and reported, without breaking queries that do not use it.

## 5. Schema Evolution

**Detection.** For every incoming item, the inspector compares its schema with the dataset's current version by column name and type. Each difference falls into one class: same, narrower type (fits the existing column), added column, widened type (lossless promotion, e.g. INTEGER to BIGINT, DATE to TIMESTAMP), reorder, dropped column, rename (seen as drop plus add), incompatible type, and typed column to text. Changes that create a version (add, widen, and rename as drop plus add) are stored with that schema version; same, narrower, reorder and drop are accepted without one; breaking changes are stored with the quarantined item, typed-to-text as an incompatible type.

**Policy.** The decision follows the class:

| Change | Decision | Effect |
|---|---|---|
| same, narrower, reorder, drop | accept | append; a dropped column stays, NULL for new rows |
| add, widen, rename | evolve | new schema version, then append |
| incompatible, typed to text | quarantine | item parked in `hl.quarantine`, nothing committed |

*Table 3. Schema-change policy.*

Typed-to-text is treated as breaking even though every value fits in a string, because queries written for the typed column (`sum(value)`, `ts > ...`) would stop binding.

**Consistency and compatibility.** Schema versions and their changes are stored in the catalog, and every data file records the version it was written with. At query time, old files are reconciled lazily: the view reads all files with `union_by_name` and projects the latest schema, so a new column is NULL for old rows and old queries keep working. Compaction rewrites its inputs to the latest schema, which turns it into an eager migration of the files it touches. Time travel to an older snapshot reports the schema that snapshot was written with. Quarantine is atomic: a breaking item never produces a partial commit.

## 6. Small-File Compaction without Disrupting Queries

**Problem.** Each ingestion commit creates at least one file per partition, so frequent small batches produce thousands of files of a few kilobytes. Every file adds open, metadata and footer costs to a scan.

**Monitor and scorer.** A compaction cycle lists, for every partition of the current snapshot, the files below a small-file threshold (16 MB by default). Partitions with fewer than five small files are left alone. The baseline score is the number of small files; the workload-aware score is `small_files × (1 + log(1 + reads))`, where `reads` is a read count stored per partition and decayed with a one-hour half-life. A query counts as a read of every partition of each dataset it references, so today the score separates hot datasets from cold ones, not partitions within one dataset. The logarithm prefers hot partitions without letting one of them starve all others.

**Bin packing and budget.** Small files of each partition are packed by first-fit decreasing into bins of the target size (128 MB by default). All bins of all datasets compete for one per-cycle budget of input bytes: the highest-scoring bins run first, the rest wait for the next cycle. The budget bounds the I/O a cycle takes from queries. `homelake compact --loop` runs cycles as a daemon.

**Snapshot isolation.** A compaction writes its outputs into `silver/`, outside any snapshot, and then commits one transaction: new snapshot = base files − inputs + outputs, guarded by a compare-and-swap on the dataset's current snapshot. If an ingestion committed in between, the compaction rebases: an append only adds files, so it re-applies on top of the new snapshot as long as all its inputs are still live; otherwise it deletes its outputs and retries in the next cycle. It never overwrites newer data. Running queries keep the snapshot they pinned.

**Leases and garbage collection.** Removed files are not deleted at commit time. The garbage collector deletes a file only when its removal is older than a retention period and no live lease pins a snapshot that contains it. It also removes orphans (files written by a crashed writer and never committed), but only after at least one hour, because experiment E4 showed that a younger "orphan" may be the output of a compaction that has not committed yet. Bronze is never collected. Hence no running query can lose a file it is reading.

## 7. Experimental Evaluation

**Setup.** DuckDB 2.0.1, PyArrow 26 and PostgreSQL 17 in Docker on one laptop: an Intel Core i7-1355U (12 threads, 15 GB RAM, Python 3.12) with the performance power profile. E1 and E2 use local storage; E3 and E4 run on a local folder and on RustFS 1.0.7 (S3, same machine). Each experiment generates deterministic synthetic smart-home data, uses its own catalog database and lake, and reports medians. Scripts are in `experiments/`, raw results in `experiments/results/`.

### 7.1 E1: Unified SQL

**Nine formats, one query.** A smart home with one source per format (readings JSON, devices CSV, tariffs Parquet, owners PostgreSQL, rooms Excel, alerts XML, maintenance Avro, firmware ORC, manuals PDF) was queried by a single SQL statement joining all nine. Federated and ingested runs returned exactly the same 40 rows; the ingested run took 93 ms against 160 ms federated (median of 30), and ingestion of all nine sources took 0.37 s.

**Scale.** A four-source join was run as readings grew from 10 thousand to 5 million rows (Table 4, Figure 2). Results were identical in both modes. Federated latency grows with the source because every query re-parses JSON; ingested latency grows slowly because it scans compressed Parquet. Ingestion is paid once, so it breaks even after 3 to 6 queries.

| Readings | Federated | Ingested | Speed-up | Ingest (once) | Break-even |
|---|---|---|---|---|---|
| 10 k | 100 ms | 56 ms | 1.8× | 0.25 s | 6 queries |
| 100 k | 173 ms | 60 ms | 2.9× | 0.43 s | 4 |
| 1 M | 432 ms | 98 ms | 4.4× | 0.99 s | 3 |
| 5 M | 827 ms | 218 ms | 3.8× | 2.14 s | 4 |

*Table 4. E1: federated vs ingested four-source join (median of 30).*

![E1 scale](../experiments/results/figures/e1_scale.png)

*Figure 2. E1: latency of the four-source join as data grows.*

APIs were left out because network latency is not reproducible. In a separate one-off measurement (not stored in `experiments/results/`), a join of the electricity-price API with two ingested datasets (96, 48 and 48 rows) took 0.77 s as a CLI command with the API federated and 0.41 s with it ingested. The query itself ran in about 10 ms in both modes; opening the session took 267 ms against 67 ms (medians of eight runs), most of it the API request. Federation buys freshness at the price of the source's latency on every query.

### 7.2 E2: Schema Evolution

One dataset received ten Parquet batches of 10,000 rows: the first created the schema and each of the others injected one change. All ten decisions matched the policy of Table 3. The schema reached version 4; the two breaking batches were quarantined and the visible row count stayed at 80,000. After every batch, three queries written for version 1 (count, sum by device, latest reading) still returned correct results, and time travel to the first snapshot returned the original data. Ingestion took 6 to 14 ms per batch (the two quarantined batches are the fastest, since nothing is written to silver).


### 7.3 E3: Small Files

**Target-size sweep.** A lake of 10,000 files (4.1 KB each, 39.8 MB, four partitions) was compacted with target sizes from 1 MB to 128 MB (Figure 3). With 16 MB or more, the 10,000 files became 4 (one per partition) and the lake shrank to 23.7 MB, since thousands of Parquet footers disappear. Locally, compaction took about 2 s and a full scan dropped from 963 ms to 35–43 ms end to end; DuckDB's execution alone dropped from 595 ms to 3–7 ms. The remaining ~35 ms are fixed costs (catalog read, lease, view creation), so beyond a few files per partition the target size hardly matters at this scale.

![E3 target-size sweep](../experiments/results/figures/e3_sweep.png)

*Figure 3. E3: file count and full-scan latency (end to end and DuckDB execution only) per target size.*

**On S3.** The same run on RustFS shows that small files hurt more on object storage, where every file costs separate HTTP requests (Figure 4). The scan of 10,000 files took 4,969 ms, five times the local time; compaction took 7–9 s and brought it to 66–93 ms, 53–75× faster.

![E3 local vs S3](../experiments/results/figures/e3_local_vs_s3.png)

*Figure 4. E3: full scan before and after compaction (128 MB target), local folder vs S3.*

**Policy under a budget.** Two datasets, `hot` (5,000 small files, queried) and `cold` (5,500 small files, never queried), shared a budget of 21 MB, enough for about half the bytes (Figure 5). The baseline picked `cold`, which has more small files, and left the queried data untouched (hot scan 514 ms). The workload-aware score compacted `hot` to 4 files and its scan dropped from 517 ms to 33 ms (16×; on S3, from 2,341 to 79 ms). With limited I/O, compacting where queries are is what improves latency.

![E3 policy comparison](../experiments/results/figures/e3_policy.png)

*Figure 5. E3: baseline vs workload-aware policy under the same budget.*

### 7.4 E4: Consistency during Compaction

Four reader threads, one appender, the compactor and the garbage collector (retention 0) ran together for 120 s, starting from 2,000 small files (Table 5, Figure 6). A result is valid only if it equals a state some commit produced, and two reads in one session must agree.

| Storage | Mode | Queries | Errors | Compactions | p50 / p95 |
|---|---|---|---|---|---|
| local | leases | 3,115 | 0 (0 %) | 449 | 148 / 160 ms |
| local | no leases | 3,289 | 460 (14.0 %) | 458 | 144 / 155 ms |
| S3 | leases | 1,757 | 0 (0 %) | 167 | 238 / 391 ms |
| S3 | no leases | 1,737 | 103 (5.9 %) | 240 | 241 / 352 ms |

*Table 5. E4 summary (120 s per mode).*

With leases, every query returned a valid result while 449 compactions committed locally and over 4,500 files were deleted. Without leases, the garbage collector deleted files that running queries had pinned, and queries failed because a file was missing (`IOException`, "No files found" or "Cannot open file", locally; `HTTPException`, "HTTP HEAD error", on S3). On S3 fewer compactions ran in the same time, so fewer queries failed. Leases changed median latency by only a few milliseconds (+4 ms locally, −3 ms on S3).

Running E4 for 120 s instead of 30 s exposed a race: a session read the snapshot's file list and only then took the lease, so a compaction and the garbage collector could delete those files in between (9 errors in 2,181 queries; that run is not kept in `experiments/results/`). The lease is now taken in the transaction that reads the current snapshot; Table 5 is after the fix.

![E4 timeline](../experiments/results/figures/e4_timeline.png)

*Figure 6. E4: query latency and errors over time, with and without leases (local storage).*

### 7.5 E5: When to Convert

One hot CSV dataset (1 M rows) is read by 20 queries and three cold ones (250 k rows each) are read once, under four strategies: always native, eager conversion at ingestion, `auto` and `lazy` (N = 4). Figure 7 shows the cumulative time (conversion plus queries). `auto` follows native until the fourth read, pays one ingestion (2.1 s) and then queries at Parquet speed (about 100 ms instead of 300 ms); it ends cheapest (6.4 s, against 7.2 s native and 8.2 s eager), because eager also converts the cold datasets that are read only once. `lazy` copies everything to bronze first (2.6 s) and converts the hot dataset later, so it ends as costly as eager (8.3 s): it pays for snapshots and schema checks before promotion, which `auto` lacks. The ranking depends on how many cold datasets there are and on N; run-to-run variation is about 1 s.

![E5 adaptive](../experiments/results/figures/e5_adaptive.png)

*Figure 7. E5: cumulative time per strategy; dots mark promotions, dotted lines the cold reads.*

### 7.6 Discussion and Threats to Validity

Data is synthetic and each run is on one machine, so absolute numbers do not transfer to a cluster. Every query writes to the catalog (lease, release, read count), so the latency of small queries includes a fixed catalog cost. S3 runs used RustFS on the same machine: they pay one HTTP request per file but no network latency, which would make small files on S3 costlier still. E4 uses an aggressive retention of 0 s to expose races that a real retention window would make rarer, not impossible.

## 8. Limitations and Future Work

- Schema: renames are detected as drop plus add; the policy is the same for every dataset; BIGINT to DOUBLE may lose precision above 2^53; a change is not checked against saved queries to warn which ones it would break.
- Compaction: the target size is fixed rather than adapted per dataset; reads are counted per dataset rather than per partition actually scanned.
- Sources: the monitor polls instead of reacting to events; PostgreSQL tables have no change fingerprint and no incremental ingestion; S3 sources share the lake's credentials; PDF tables are not extracted.
- Adaptive modes: a promoted dataset never goes back to native when it cools down; reads are counted per dataset, and N is one number per source kind rather than estimated from each source's measured cost; after promotion an `auto` dataset is only as fresh as the last ingestion; before promotion an `auto` dataset has no snapshots or schema checks (`lazy` has both); `auto` and `lazy` sources should not feed the same dataset; gold tables are never created automatically, unlike Dremio's aggregation reflections.
- Gold: each refresh recomputes the whole result as one unpartitioned file, and refresh order between dependent gold tables is not managed.
- Platform: the Studio (a Streamlit UI) runs on localhost only, with no authentication or multi-user access, and its Compaction tab does not run GC; time travel is a query option, not SQL syntax (`AS OF`); no measured comparison with DuckLake.

## 9. Conclusion

HomeLake shows that a small set of mechanisms around DuckDB and a PostgreSQL catalog covers the Option B brief: ten source kinds behind one SQL dialect, schema changes classified and absorbed or quarantined without breaking queries, and compaction that prioritises the data queries read while running beside them without errors, thanks to pinned snapshots and read leases.

## References

1. M. Armbrust, A. Ghodsi, R. Xin, M. Zaharia. Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics. CIDR, 2021.
2. M. Armbrust et al. Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores. PVLDB 13(12), 2020.
3. H. Berenson et al. A Critique of ANSI SQL Isolation Levels. SIGMOD, 1995.
4. E. Begoli et al. Apache Calcite: A Foundational Framework for Optimized Query Processing over Heterogeneous Data Sources. SIGMOD, 2018.
5. OCF-HP: An Offline Compaction Framework Based on Hotspot Prediction for Data Lakehouse. IEEE Xplore, doc. 10593781.
6. An Optimized Strategy for Small Files Storing and Accessing in HDFS (OMSS). IEEE Xplore, doc. 8005864.
7. NoSQL Schema Evolution and Big Data Migration at Scale. IEEE Xplore, doc. 7840924.
8. M. Raasveldt, H. Mühleisen. DuckDB: an Embeddable Analytical Database. SIGMOD, 2019.

## Appendix (not counted)

- A. Repository layout and reproduction: `README.md`, `experiments/README.md`.
- B. CLI commands.

| Command | Purpose |
|---|---|
| `homelake init` | create the catalog tables |
| `homelake sources`, `source add NAME URI`, `source remove NAME` | list, declare and delete sources in `homelake.toml` |
| `homelake ingest [SOURCE]` | one ingestion pass (new or changed items only) |
| `homelake monitor` | ingest new or changed items as they appear |
| `homelake sql "SELECT …" [--as-of DS=N]` | unified SQL, optionally over earlier snapshots |
| `homelake shell` | interactive SQL |
| `homelake history DATASET` | schema versions and snapshots |
| `homelake why DATASET "COND"` | lineage of matching rows (silver, bronze, source; gold: SQL, inputs) |
| `homelake compact [DATASET] [--loop]` | merge small files |
| `homelake gc [--dry-run]` | delete files no snapshot or reader needs |
| `homelake rebuild DATASET` | regenerate silver from bronze (gold: re-run its SQL) |
| `homelake gold [NAME [SQL]]`, `gold --stale` | build, list or refresh gold datasets |
| `homelake studio` | launch the web UI |
| `homelake reset --yes` | empty the catalog and delete the lake |
