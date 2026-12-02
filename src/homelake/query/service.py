"""Unified SQL: one DuckDB session where every dataset is a view.

- Ingested datasets   -> view over the pinned snapshot's explicit file list (not a glob).
- Federated sources   -> view straight on the source (CSV/JSON/PG read in place).
- System tables       -> hl.* catalog tables exposed read-only (snapshots, schema history...).

So a single query can join Parquet + CSV + PostgreSQL + catalog metadata.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import duckdb

from homelake.catalog import Catalog
from homelake.models import Snapshot
from homelake.storage import ObjectStore


def snapshot_view_sql(name: str, snap: Snapshot, urls: list[str], schema_cols: list[str]) -> str:
    """CREATE VIEW over an explicit file list.

    union_by_name=true reconciles old files (lazy schema evolution): missing
    columns become NULL. INNOVATE(#5): defaults/casts per schema version could be
    applied here instead of only NULLs (e.g. renamed column -> COALESCE(new, old)).
    """
    files = ", ".join(f"'{u}'" for u in urls) or "''"
    cols = ", ".join(f'"{c}"' for c in schema_cols) or "*"
    return (
        f'CREATE OR REPLACE TEMP VIEW "{name}" AS '
        f"SELECT {cols} FROM read_parquet([{files}], union_by_name = true)"
    )


class QueryService:
    def __init__(self, catalog: Catalog, store: ObjectStore):
        self.catalog = catalog
        self.store = store

    @contextmanager
    def session(self, as_of: dict[str, int] | None = None) -> Iterator[duckdb.DuckDBPyConnection]:
        """A DuckDB connection with every dataset pinned to one snapshot.

        1. for each dataset: snap = catalog.snapshot(ds, as_of.get(ds)); lease = acquire_lease
        2. create views (snapshot_view_sql) + federated views + ATTACH catalog read-only as `hl`
        3. yield con; finally release leases.

        Guarantee (Req. 5): the file list is fixed for the whole session and GC
        cannot delete leased files -> compaction never breaks a running query.

        EXPLORE: cross-dataset consistency — pin all datasets at the same instant
        (one catalog read) so a join sees a consistent cut of the lake.
        """
        con = duckdb.connect()
        try:
            # TODO: steps 1-2
            yield con
        finally:
            # TODO: release leases
            con.close()

    def sql(self, query: str, as_of: dict[str, int] | None = None):
        """Run a query and return an Arrow table.

        INNOVATE: rewrite `FROM ds AS OF 42` -> pinned view (time travel in SQL).
        INNOVATE(#2): parse touched partitions (EXPLAIN / filter pushdown) and call
        catalog.record_read() so compaction learns the workload.
        """
        with self.session(as_of) as con:
            return con.sql(query).arrow()
