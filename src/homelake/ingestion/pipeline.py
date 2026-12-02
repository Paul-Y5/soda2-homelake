"""Ingestion: source item -> bronze copy -> typed Parquet in staging -> catalog commit.

Data becomes visible ONLY at commit. A crash before commit leaves orphan files in
_staging/, which GC removes; readers never see them.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

from homelake.catalog import Catalog
from homelake.connectors import Connector, SourceItem
from homelake.schema import decide, diff_schemas
from homelake.schema.policy import Decision
from homelake.storage import ObjectStore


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
) -> IngestResult:
    """Steps (TODO each):

    1. bronze: copy the raw item as-is (keeps provenance; lets us re-ingest later).
    2. schema: incoming = connector.schema(); changes = diff_schemas(current, incoming);
       plan = decide(...).
       - QUARANTINE -> catalog quarantine row, return.
       - EVOLVE     -> catalog.add_schema_version(plan.merged, changes).
    3. write: COPY (relation) TO store.url(data_path(SILVER, dataset, partition, staging=True))
       (FORMAT parquet). One file per partition value.
    4. commit: catalog.commit(dataset, base, "append", add=[...], remove=[]),
       retry on CommitConflict (re-check schema first!).

    INNOVATE(#3): ingestion is what *creates* small files. EXPLORE: a write-side
    buffer (micro-batch until N MB or T seconds) and compare "prevent" vs "cure"
    (compaction) in experiment E3.
    """
    _ = (diff_schemas, decide)  # used in the TODO above
    raise NotImplementedError  # TODO


def partition_value(row_partition_cols: dict) -> str:
    """Hive-style partition path, e.g. {"year": 2026, "month": 12} -> 'year=2026/month=12'.

    EXPLORE: partition evolution (changing partition_by later) — out of scope unless
    time allows; mention as future work.
    """
    return "/".join(f"{k}={v}" for k, v in row_partition_cols.items())
