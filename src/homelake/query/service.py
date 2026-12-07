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
from homelake.connectors import SourceItem, connector_for
from homelake.models import Snapshot, SourceSpec
from homelake.storage import ObjectStore


def snapshot_view_sql(name: str, snap: Snapshot, urls: list[str], schema_cols: list[str]) -> str:
    """CREATE VIEW over an explicit file list.

    union_by_name=true reconciles old files (lazy schema evolution): missing
    columns become NULL. Defaults/casts per schema version could be
    applied here instead of only NULLs (e.g. renamed column -> COALESCE(new, old)).
    """
    files = ", ".join(f"'{u}'" for u in urls) or "''"
    cols = ", ".join(f'"{c}"' for c in schema_cols) or "*"
    return (
        f'CREATE OR REPLACE TEMP VIEW "{name}" AS '
        f"SELECT {cols} FROM read_parquet([{files}], union_by_name = true)"
    )


class QueryService:
    def __init__(
        self, catalog: Catalog, store: ObjectStore, federated: list[SourceSpec] | None = None
    ):
        self.catalog = catalog
        self.store = store
        self.federated = federated or []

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
        as_of = as_of or {}
        unknown = set(as_of) - set(self.catalog.datasets())
        if unknown:
            raise KeyError(f"unknown dataset(s) in as_of: {', '.join(sorted(unknown))}")

        con = duckdb.connect()
        leases = []
        try:
            for ds in self.catalog.datasets():
                snap = self.catalog.snapshot(ds, as_of.get(ds))
                leases.append(self.catalog.acquire_lease(ds, snap.snapshot_id))
                _, cols = self._schema_at(ds, snap)
                urls = [self.store.url(f.path) for f in snap.files]
                con.execute(snapshot_view_sql(ds, snap, urls, cols))
            self._federate_all(con)
            self._attach_catalog(con)
            yield con
        finally:
            for lease in leases:
                self.catalog.release_lease(lease)
            con.close()

    def _schema_at(self, dataset: str, snap: Snapshot) -> tuple[int, list[str]]:
        """Column names of the schema version the snapshot was written with."""
        version, schema = self.catalog.current_schema(dataset)
        if snap.schema_version != version:
            schema = self.catalog.schema_version(dataset, snap.schema_version)
        return snap.schema_version, [c for c, _ in schema]

    def _federate_all(self, con: duckdb.DuckDBPyConnection) -> None:
        """Federated sources -> read in place.

        PostgreSQL is ATTACHed as `<name>` (so `crm.public.customers` works). File
        sources become a view `<dataset>` over their glob; sources sharing a dataset
        are combined with UNION ALL BY NAME (missing columns -> NULL).
        """
        by_dataset: dict[str, list[str]] = {}
        for spec in self.federated:
            if spec.kind == "postgres":
                con.execute("INSTALL postgres; LOAD postgres;")
                con.execute(f"ATTACH '{spec.uri}' AS \"{spec.name}\" (TYPE postgres, READ_ONLY)")
                continue
            rel = connector_for(spec).relation(con, SourceItem(key=spec.uri, fingerprint=""))
            src_view = f"_src_{spec.name}"
            rel.create_view(src_view, replace=True)
            by_dataset.setdefault(spec.dataset, []).append(src_view)
        for ds, views in by_dataset.items():
            union = " UNION ALL BY NAME ".join(f'SELECT * FROM "{v}"' for v in views)
            con.execute(f'CREATE OR REPLACE TEMP VIEW "{ds}" AS {union}')

    def _attach_catalog(self, con: duckdb.DuckDBPyConnection) -> None:
        """Expose the catalog read-only as hl.<table> (snapshots, schema_versions...)."""
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{self.catalog.dsn}' AS _catalog (TYPE postgres, READ_ONLY)")
        con.execute("CREATE SCHEMA IF NOT EXISTS hl")
        tables = con.execute(
            "SELECT table_name FROM duckdb_tables() "
            "WHERE database_name = '_catalog' AND schema_name = 'hl'"
        ).fetchall()
        for (t,) in tables:
            con.execute(f'CREATE OR REPLACE VIEW hl."{t}" AS SELECT * FROM _catalog.hl."{t}"')

    def sql(self, query: str, as_of: dict[str, int] | None = None):
        """Run a query and return an Arrow table.

        Rewrite `FROM ds AS OF 42` -> pinned view (time travel in SQL).
        Parse touched partitions (EXPLAIN / filter pushdown) and call
        catalog.record_read() so compaction learns the workload.
        """
        with self.session(as_of) as con:
            return con.sql(query).arrow()
