"""Ingestion: source item -> bronze copy -> typed Parquet in staging -> catalog commit.

Data becomes visible ONLY at commit. A crash before commit leaves orphan files in
_staging/, which GC removes; readers never see them.
"""

from __future__ import annotations

import os
import re
import uuid
from dataclasses import dataclass

import duckdb

from homelake.catalog import Catalog, CommitConflict, LayerChanged, ingest_id_of
from homelake.connectors import Connector, SourceItem, connector_for
from homelake.models import (
    INGEST_ID,
    ChangeKind,
    DataFile,
    Layer,
    Schema,
    SchemaChange,
    SourceSpec,
)
from homelake.schema import decide, diff_schemas
from homelake.schema.policy import Decision
from homelake.storage import ObjectStore
from homelake.storage.store import data_path

MAX_COMMIT_ATTEMPTS = 5


@dataclass
class IngestResult:
    item: str
    decision: Decision
    snapshot_id: int | None
    rows: int


def ingest_item(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    connector: Connector,
    dataset: str,
    item: SourceItem,
    partition_by: list[str] | None = None,
    lazy: bool = False,
) -> IngestResult:
    """Ingest one source item as one append commit.

    lazy: stop after bronze and the schema check, and commit an append with no files.
    Once a dataset is bronze, every item it gets is lazy; once silver, none is.

    1. bronze: copy the raw item as-is, then read that copy, not the source: silver
       always matches its bronze copy, even if the source changes meanwhile. Items
       without a copy (database tables) are read from the source.
    2. schema: classify incoming vs current schema (diff_schemas + decide).
       QUARANTINE -> hl.quarantine row, nothing committed.
       EVOLVE     -> new schema version (skipped when only the column order changed).
    3. write: one Parquet file per partition value to _staging/, columns cast to the
       current schema types, then moved to silver/. Each row also gets this ingestion's
       id in the hidden INGEST_ID column, so its origin survives compaction. Not the
       snapshot id: that is only known at commit, after the file is written.
    4. commit: catalog.commit(..., "append"); on CommitConflict retry on top of the new
       snapshot. An append removes nothing, so it cannot really conflict; the file's
       schema_version stays valid because versions are only ever added.
       An item already ingested from this source (a file rewritten in place) commits
       a 'replace' instead: the new files plus the removal of the rows its earlier
       ingestions wrote, found by INGEST_ID (see _drop_rows). Row-level updates of
       the source thus reach the lake without UPDATE/DELETE on the files.

    Ingestion is what *creates* small files. EXPLORE: a write-side
    buffer (micro-batch until N MB or T seconds) and compare "prevent" vs "cure"
    (compaction) in experiment E3.
    """
    layer = catalog.layer(dataset)
    lazy = layer == Layer.BRONZE.value or (lazy and layer is None)
    catalog.ensure_dataset(
        dataset, partition_by, Layer.BRONZE.value if lazy else Layer.SILVER.value
    )

    bronze = _bronze_copy(store, connector, dataset, item)
    if lazy and bronze is None:
        raise ValueError(f"{connector.spec.name}: {connector.kind} has no bronze copy, use auto")

    try:
        return _ingest_copy(
            con, catalog, store, connector, dataset, item, partition_by, bronze, lazy
        )
    except BaseException as e:
        # Nothing was committed. GC never touches bronze, so a bad file retried by the
        # monitor would leave one more copy behind on every poll.
        if bronze is not None:
            store.delete([bronze])
            # Name the source, not the deleted copy (whose uuid changes on every retry,
            # so the monitor would report the same error again and again).
            url = store.url(bronze)
            e.args = tuple(a.replace(url, item.key) if isinstance(a, str) else a for a in e.args)
        raise


def _ingest_copy(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    connector: Connector,
    dataset: str,
    item: SourceItem,
    partition_by: list[str] | None,
    bronze: str | None,
    lazy: bool = False,
) -> IngestResult:
    """Steps 2-4 of ingest_item, reading the bronze copy if there is one."""
    if bronze is not None:
        rel = connector.replay(con, store, bronze)
    else:
        rel = connector.relation(con, item)
    incoming: Schema = list(zip(rel.columns, [str(t) for t in rel.types], strict=True))
    if any(c.lower() == INGEST_ID for c in rel.columns):  # DuckDB names ignore case
        raise ValueError(f"{item.key}: column name {INGEST_ID} is reserved by HomeLake")

    version, current = catalog.current_schema(dataset)
    plan = decide(current, diff_schemas(current, incoming), incoming)
    changes = plan.changes
    if plan.decision is not Decision.QUARANTINE:
        changes = _lossy_to_double(
            con, catalog, store, dataset, rel, current, incoming, plan.merged
        )
    if plan.decision is Decision.QUARANTINE or changes:
        catalog.quarantine(dataset, item.key, changes)
        return IngestResult(item.key, Decision.QUARANTINE, None, 0)

    decision = Decision.ACCEPT
    if plan.decision is Decision.EVOLVE and plan.merged != current:
        version = catalog.add_schema_version(dataset, plan.merged, plan.changes)
        decision = Decision.EVOLVE

    ingest_id = uuid.uuid4().hex
    if lazy:  # the bronze copy is the data until promotion
        files = []
    else:
        files = write_files(
            con, store, dataset, rel, dict(plan.merged), partition_by or [], version, ingest_id
        )

    try:
        # Provenance: `homelake rebuild` replays the bronze copy with this connector.
        spec = connector.spec
        summary = {
            "source": spec.name,
            "kind": spec.kind,
            "options": spec.options,
            "bronze": bronze,
            "ingest_id": ingest_id,
            "item": item.key,
            "fingerprint": item.fingerprint,
            "schema_version": version,  # a lazy append has no files to tell (time travel)
        }
        # lazy: only while the dataset is still bronze; promoted meanwhile, this item
        # would have no Parquet, so it fails and is ingested again into silver.
        expect = Layer.BRONZE.value if lazy else None
        replaces = [
            ingest_id_of(sid, s)
            for sid, s in catalog.ingest_log(dataset)
            if s.get("source") == spec.name and s.get("item") == item.key
        ]
        if replaces:
            summary["replaces"] = replaces
            snapshot_id = _commit_replace(con, catalog, store, dataset, files, summary, expect)
        else:
            snapshot_id = _commit_append(catalog, dataset, files, summary, expect)
    except BaseException:
        store.delete([f.path for f in files])  # never committed: nobody can see them
        raise

    # lazy: 0, counting would parse the whole file, the very cost lazy defers
    rows = 0 if lazy else sum(f.row_count for f in files)
    return IngestResult(item.key, decision, snapshot_id, rows)


def _bronze_copy(
    store: ObjectStore, connector: Connector, dataset: str, item: SourceItem
) -> str | None:
    """Keep what arrived, as-is: files are copied from disk, other items (API
    responses) come from connector.raw(). Returns the bronze key (None: nothing kept).

    Hive folders of the source path (year=2026/) are kept in the key: DuckDB reads
    them as columns, so dropping them would lose data.
    EXPLORE: snapshot DB tables to bronze too (e.g. COPY TO Parquet), so they can be
    replayed."""
    hive = ""
    if connector.kind != "api":  # a URL is not a folder path
        folders = item.key.split("/")[:-1]
        hive = "".join(f"{d}/" for d in folders if re.fullmatch(r"\w+=.+", d))
    prefix = f"{Layer.BRONZE.value}/{dataset}/{hive}{uuid.uuid4().hex}-"
    if os.path.isfile(item.key):
        key = prefix + os.path.basename(item.key)
        store.put(item.key, key)
        return key
    if (raw := connector.raw(item)) is not None:
        name, data = raw
        store.put_bytes(prefix + name, data)
        return prefix + name
    return None


DOUBLE_EXACT = 2**53  # integers above this do not all fit a DOUBLE's 53-bit mantissa


def _lossy_to_double(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    dataset: str,
    rel: duckdb.DuckDBPyRelation,
    current: Schema,
    incoming: Schema,
    merged: Schema,
) -> list[SchemaChange]:
    """BIGINT -> DOUBLE is lossless only up to 2^53. The incoming batch is cast to a
    DOUBLE column (its BIGINT sniffed narrower), or the stored BIGINT values are read
    as DOUBLE once the column widens: check the largest value that would be converted.
    Returns one INCOMPATIBLE_TYPE change per lossy column (the batch is quarantined).
    A lazy dataset has no Parquet files yet: only the incoming batch is checked."""
    cur, inc, out = dict(current), dict(incoming), dict(merged)
    lossy: list[SchemaChange] = []
    for col, target in out.items():
        if target.upper() != "DOUBLE":
            continue
        sources = []
        if inc.get(col, "").upper() == "BIGINT":
            sources.append(rel)
        if cur.get(col, "").upper() == "BIGINT":
            urls = [store.url(f.path) for f in catalog.snapshot(dataset).files]
            if urls:
                sources.append(con.read_parquet(urls, union_by_name=True))
        for src in sources:
            ((top,),) = src.aggregate(f'max(abs("{col}"::HUGEINT))').fetchall()
            if top is not None and top > DOUBLE_EXACT:
                lossy.append(
                    SchemaChange(ChangeKind.INCOMPATIBLE_TYPE, col, cur.get(col), inc.get(col))
                )
                break
    return lossy


def write_files(
    con: duckdb.DuckDBPyConnection,
    store: ObjectStore,
    dataset: str,
    rel: duckdb.DuckDBPyRelation,
    types: dict[str, str],
    partition_by: list[str],
    version: int,
    ingest_id: str | None = None,
) -> list[DataFile]:
    """One Parquet file per partition value, moved to silver/ but not committed.

    `ingest_id` fills the INGEST_ID column. Without it (compaction) the column is copied
    from `rel` if present; rows of files written before it existed are NULL.
    """
    # Cast to the current schema types: a narrower incoming type (BIGINT for a
    # DOUBLE column) is written as the wider one, so files agree on types. Columns
    # follow the schema order, not the source's: union_by_name takes its column
    # order from whichever file it reads first.
    cols = [c for c in types if c in rel.columns]
    exprs = [f'CAST("{c}" AS {types[c]}) AS "{c}"' for c in cols]
    if ingest_id is not None:
        exprs.append(f"'{ingest_id}' AS {INGEST_ID}")
    elif INGEST_ID in rel.columns:
        exprs.append(INGEST_ID)
    rel = rel.project(", ".join(exprs))
    parts = rel.select(*partition_by).distinct().fetchall() if partition_by else [()]

    files: list[DataFile] = []
    try:
        for values in parts:
            chunk = rel
            for col, val in zip(partition_by, values, strict=True):
                column = duckdb.ColumnExpression(col)
                chunk = chunk.filter(
                    column.isnull() if val is None else column == duckdb.ConstantExpression(val)
                )
            partition = partition_value(dict(zip(partition_by, values, strict=True)))
            staging = data_path(Layer.SILVER, dataset, partition, staging=True)
            chunk.write_parquet(store.url(staging))
            ((_, size),) = store.list(staging)
            # fetchall(): DuckDB 2 keeps the connection busy until a result is drained.
            ((rows,),) = con.execute(
                "SELECT count(*) FROM read_parquet(?)", [store.url(staging)]
            ).fetchall()
            final = staging.removeprefix("_staging/")
            store.move(staging, final)
            files.append(DataFile(final, partition, size, rows, version))
    except BaseException:
        store.delete([f.path for f in files])
        raise
    return files


def _commit_append(
    catalog: Catalog,
    dataset: str,
    files: list[DataFile],
    summary: dict,
    expect_layer: str | None = None,
) -> int:
    for _ in range(MAX_COMMIT_ATTEMPTS):
        base = catalog.current_snapshot_id(dataset)
        try:
            return catalog.commit(
                dataset,
                base,
                "append",
                add=files,
                remove=[],
                summary=summary,
                expect_layer=expect_layer,
            )
        except LayerChanged:
            raise  # a new base does not help
        except CommitConflict:
            continue
    raise CommitConflict(f"{dataset}: gave up after {MAX_COMMIT_ATTEMPTS} attempts")


def _commit_replace(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    dataset: str,
    files: list[DataFile],
    summary: dict,
    expect_layer: str | None = None,
    operation: str = "replace",
) -> int:
    """Commit `files` and drop the rows of the ingestions in summary["replaces"]
    ('delete': no files, the item is gone from the source).

    Copy-on-write: on a conflict (a compaction moved those rows meanwhile) the
    rewrite is redone on top of the new snapshot."""
    for _ in range(MAX_COMMIT_ATTEMPTS):
        base = catalog.current_snapshot_id(dataset)
        remove, rewritten = _drop_rows(con, catalog, store, dataset, base, summary["replaces"])
        try:
            return catalog.commit(
                dataset,
                base,
                operation,
                add=files + rewritten,
                remove=remove,
                summary=summary,
                expect_layer=expect_layer,
            )
        except CommitConflict as e:
            store.delete([f.path for f in rewritten])
            if isinstance(e, LayerChanged):
                raise
        except BaseException:
            store.delete([f.path for f in rewritten])
            raise
    raise CommitConflict(f"{dataset}: gave up after {MAX_COMMIT_ATTEMPTS} attempts")


def _drop_rows(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    dataset: str,
    base: int,
    ingest_ids: list[str],
) -> tuple[list[str], list[DataFile]]:
    """Files of snapshot `base` holding rows of `ingest_ids`: (paths to remove, rewrites
    of those files without the rows). A file with only such rows is just removed.
    A lazy dataset has no files: its bronze copies drop out via Catalog.ingest_log."""
    live = {store.url(f.path): f for f in catalog.snapshot(dataset, base).files}
    if not live:
        return [], []
    rel = con.read_parquet(list(live), union_by_name=True, filename=True)
    if INGEST_ID not in rel.columns:  # only files from before ingest ids
        return [], []
    ids = ", ".join("'" + i.replace("'", "''") + "'" for i in ingest_ids)
    old = f"{INGEST_ID} IN ({ids})"
    hits = rel.query(
        "_live",
        f"SELECT filename, count(*) FILTER ({old}) = count(*) FROM _live "
        f"GROUP BY filename HAVING count(*) FILTER ({old}) > 0",
    ).fetchall()
    version, schema = catalog.current_schema(dataset)
    partition_by = catalog.partition_by(dataset)
    rewritten: list[DataFile] = []
    try:
        for url, only_old in hits:
            if not only_old:
                keep = con.read_parquet(url).filter(f"{INGEST_ID} IS NULL OR NOT ({old})")
                rewritten += write_files(
                    con, store, dataset, keep, dict(schema), partition_by, version
                )
    except BaseException:
        store.delete([f.path for f in rewritten])
        raise
    return [live[url].path for url, _ in hits], rewritten


def delete_item(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    dataset: str,
    source: str,
    key: str,
) -> int | None:
    """An item gone from its source (a deleted file): commit one 'delete' snapshot
    that drops the rows its live ingestions wrote, as a replace with no new files.
    Time travel to earlier snapshots still sees them; `homelake rebuild` and lazy
    datasets stop replaying its bronze copies. None if nothing of it is live."""
    replaces = [
        ingest_id_of(sid, s)
        for sid, s in catalog.ingest_log(dataset)
        if s.get("source") == source and s.get("item") == key
    ]
    if not replaces:
        return None
    summary = {"source": source, "item": key, "replaces": replaces}
    return _commit_replace(con, catalog, store, dataset, [], summary, operation="delete")


@dataclass
class RebuildResult:
    snapshot_id: int
    items: int  # bronze copies replayed
    files: int
    rows: int
    rows_before: int


def rebuild(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    dataset: str,
    layer: str | None = None,
) -> RebuildResult:
    """Regenerate a dataset's silver files from its bronze copies.

    layer: move the dataset to it in the rebuild's commit (promoting a lazy dataset).

    Bronze keeps every item in its original format; silver is derived from it (typed,
    columnar, ready to query). This replays every committed append, oldest first,
    with the connector that read it, and commits the result as ONE 'rebuild' snapshot
    that replaces all live files. Readers pinned to an older snapshot are unaffected;
    history and schema versions are kept. Quarantined items were never appended, so
    they stay out. Works even when the silver files are gone (lake partly lost).

    Rows keep the id of their original ingestion. Appends from before ingest ids get
    'snapshot:<id>', so their rows gain an origin too.
    """
    base = catalog.current_snapshot_id(dataset)
    log = catalog.ingest_log(dataset)
    if not log:
        raise ValueError(f"{dataset}: nothing ingested, nothing to rebuild")
    no_bronze = [snap for snap, s in log if not s.get("bronze")]
    if no_bronze:
        raise ValueError(
            f"{dataset}: snapshots {no_bronze} have no bronze copy (database source, or "
            "ingested before bronze keys were recorded), so silver cannot be rebuilt"
        )
    present = {key for key, _ in store.list(f"{Layer.BRONZE.value}/{dataset}")}
    lost = [s["bronze"] for _, s in log if s["bronze"] not in present]
    if lost:
        raise FileNotFoundError(
            f"{dataset}: {len(lost)} bronze copies are missing from {store.location}, "
            f"e.g. {lost[0]}"
        )

    version, schema = catalog.current_schema(dataset)
    partition_by = catalog.partition_by(dataset)
    old = catalog.snapshot(dataset, base).files
    files: list[DataFile] = []
    try:
        for snap, s in log:
            spec = SourceSpec(name=s["source"], kind=s["kind"], uri="", options=s["options"])
            rel = connector_for(spec).replay(con, store, s["bronze"])
            ingest_id = s.get("ingest_id") or f"snapshot:{snap}"
            files += write_files(
                con, store, dataset, rel, dict(schema), partition_by, version, ingest_id
            )
        snapshot_id = catalog.commit(
            dataset,
            base,
            "rebuild",
            add=files,
            remove=[f.path for f in old],
            summary={"replayed": len(log)},
            layer=layer,
        )
    except BaseException:
        store.delete([f.path for f in files])
        raise
    return RebuildResult(
        snapshot_id,
        len(log),
        len(files),
        sum(f.row_count for f in files),
        sum(f.row_count for f in old),
    )


def partition_value(row_partition_cols: dict) -> str:
    """Hive-style partition path, e.g. {"year": 2026, "month": 12} -> 'year=2026/month=12'.

    EXPLORE: partition evolution (changing partition_by later) — out of scope unless
    time allows; mention as future work.
    """
    return "/".join(f"{k}={v}" for k, v in row_partition_cols.items())
