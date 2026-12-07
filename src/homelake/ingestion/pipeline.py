"""Ingestion: source item -> bronze copy -> typed Parquet in staging -> catalog commit.

Data becomes visible ONLY at commit. A crash before commit leaves orphan files in
_staging/, which GC removes; readers never see them.
"""

from __future__ import annotations

import os
import uuid
from dataclasses import dataclass

import duckdb

from homelake.catalog import Catalog, CommitConflict
from homelake.connectors import Connector, SourceItem
from homelake.models import DataFile, Layer, Schema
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
) -> IngestResult:
    """Ingest one source item as one append commit.

    1. bronze: copy the raw item as-is (provenance; lets us re-ingest later).
    2. schema: classify incoming vs current schema (diff_schemas + decide).
       QUARANTINE -> hl.quarantine row, nothing committed.
       EVOLVE     -> new schema version (skipped when only the column order changed).
    3. write: one Parquet file per partition value to _staging/, columns cast to the
       current schema types, then moved to silver/.
    4. commit: catalog.commit(..., "append"); on CommitConflict retry on top of the new
       snapshot. An append removes nothing, so it cannot really conflict; the file's
       schema_version stays valid because versions are only ever added.

    Ingestion is what *creates* small files. EXPLORE: a write-side
    buffer (micro-batch until N MB or T seconds) and compare "prevent" vs "cure"
    (compaction) in experiment E3.
    """
    catalog.ensure_dataset(dataset, partition_by)
    rel = connector.relation(con, item)
    incoming: Schema = list(zip(rel.columns, [str(t) for t in rel.types], strict=True))

    _bronze_copy(store, connector, dataset, item)

    version, current = catalog.current_schema(dataset)
    plan = decide(current, diff_schemas(current, incoming), incoming)
    if plan.decision is Decision.QUARANTINE:
        catalog.quarantine(dataset, item.key, plan.changes)
        return IngestResult(item.key, Decision.QUARANTINE, None, 0)

    decision = Decision.ACCEPT
    if plan.decision is Decision.EVOLVE and plan.merged != current:
        version = catalog.add_schema_version(dataset, plan.merged, plan.changes)
        decision = Decision.EVOLVE

    files = _write_files(con, store, dataset, rel, dict(plan.merged), partition_by or [], version)
    try:
        snapshot_id = _commit_append(catalog, dataset, files)
    except BaseException:
        store.delete([f.path for f in files])  # never committed: nobody can see them
        raise
    return IngestResult(item.key, decision, snapshot_id, sum(f.row_count for f in files))


def _bronze_copy(store: ObjectStore, connector: Connector, dataset: str, item: SourceItem) -> None:
    """Keep what arrived, as-is: files are copied from disk, other items (API
    responses) come from connector.raw(). EXPLORE: snapshot DB tables to bronze
    too (e.g. COPY TO Parquet), so they can be replayed."""
    prefix = f"{Layer.BRONZE.value}/{dataset}/{uuid.uuid4().hex}-"
    if os.path.isfile(item.key):
        store.put(item.key, prefix + os.path.basename(item.key))
    elif (raw := connector.raw(item)) is not None:
        name, data = raw
        store.put_bytes(prefix + name, data)


def _write_files(
    con: duckdb.DuckDBPyConnection,
    store: ObjectStore,
    dataset: str,
    rel: duckdb.DuckDBPyRelation,
    types: dict[str, str],
    partition_by: list[str],
    version: int,
) -> list[DataFile]:
    # Cast to the current schema types: a narrower incoming type (BIGINT for a
    # DOUBLE column) is written as the wider one, so files agree on types. Columns
    # follow the schema order, not the source's: union_by_name takes its column
    # order from whichever file it reads first.
    cols = [c for c in types if c in rel.columns]
    rel = rel.project(", ".join(f'CAST("{c}" AS {types[c]}) AS "{c}"' for c in cols))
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


def _commit_append(catalog: Catalog, dataset: str, files: list[DataFile]) -> int:
    for _ in range(MAX_COMMIT_ATTEMPTS):
        base = catalog.current_snapshot_id(dataset)
        try:
            return catalog.commit(dataset, base, "append", add=files, remove=[])
        except CommitConflict:
            continue
    raise CommitConflict(f"{dataset}: gave up after {MAX_COMMIT_ATTEMPTS} attempts")


def partition_value(row_partition_cols: dict) -> str:
    """Hive-style partition path, e.g. {"year": 2026, "month": 12} -> 'year=2026/month=12'.

    EXPLORE: partition evolution (changing partition_by later) — out of scope unless
    time allows; mention as future work.
    """
    return "/".join(f"{k}={v}" for k, v in row_partition_cols.items())
