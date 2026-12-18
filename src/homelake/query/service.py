"""Unified SQL: one DuckDB session where every dataset is a view.

- Ingested datasets   -> view over the pinned snapshot's explicit file list (not a glob).
- Federated sources   -> view straight on the source (CSV/JSON/PG read in place).
- System tables       -> hl.* catalog tables exposed read-only (snapshots, schema history...).

So a single query can join Parquet + CSV + PostgreSQL + catalog metadata.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import duckdb

from homelake.catalog import Catalog
from homelake.config import settings
from homelake.connectors import SourceItem, connector_for
from homelake.models import Layer, Snapshot, SourceSpec
from homelake.storage import ObjectStore, connect, uses_s3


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


# FROM/JOIN <dataset> AS OF <snapshot>, or a quoted string literal (skipped as is).
_AS_OF = re.compile(
    r"""('(?:[^']|'')*')|\b(from|join)(\s+)("?)(\w+)\4(?:\s+as\s+of\s+(\d+)\b)?""",
    re.IGNORECASE,
)


def split_as_of(query: str, as_of: dict[str, int] | None = None) -> tuple[str, dict[str, int]]:
    """Time travel in SQL: `FROM ev AS OF 3` -> (`FROM ev`, {"ev": 3}), merged with an
    explicit `as_of` (--as-of ev=3). DuckDB has no AS OF clause, so it is cut from the
    query before parsing and the snapshot is pinned as with --as-of. The session has
    one view per name, so a dataset read at two snapshots in one query (two AS OF
    values, or one reference with AS OF and one without) is an error."""
    pins = dict(as_of or {})
    clause: set[str] = set()  # pinned by an AS OF in the query
    plain: set[str] = set()  # referenced without one

    def cut(m: re.Match) -> str:
        if m.group(1):
            return m.group(1)
        ds = m.group(5).lower()
        if m.group(6) is None:
            plain.add(ds)
            return m.group(0)
        snap = int(m.group(6))
        if pins.get(ds, snap) != snap:
            raise ValueError(f"{ds}: pinned to snapshots {pins[ds]} and {snap}")
        pins[ds] = snap
        clause.add(ds)
        return f"{m.group(2)}{m.group(3)}{m.group(4)}{m.group(5)}{m.group(4)}"

    out = _AS_OF.sub(cut, query)
    if both := sorted(clause & plain):
        raise ValueError(
            f"{', '.join(both)}: read both with and without AS OF in one query; "
            "a query sees one snapshot per dataset"
        )
    return out, pins


def referenced_names(query: str) -> set[str] | None:
    """First name part of every table the query reads, lower-cased: `weather`,
    `crm` (for crm.public.customers), `hl` (for hl.snapshots). None if the query
    cannot be parsed (the caller then prepares everything and DuckDB reports the
    error) or only inspects the session (SHOW TABLES, information_schema, duckdb_*()),
    which must see every table.

    SELECTs are only parsed (json_serialize_sql), never bound: binding fails on valid
    queries whose tables do not exist yet, e.g. `JOIN ... USING (col)`. Other
    statements (CREATE TABLE AS ...) fall back to get_table_names.
    """
    con = duckdb.connect()
    names = _parsed_tables(con, query)
    if names is None:
        try:
            names = [_first_part(n) for n in con.get_table_names(query, qualified=True)]
        except duckdb.Error:
            return None
    out = {n.lower() for n in names}
    if not out or out & {"information_schema", "pg_catalog"}:
        return None
    return out


def _parsed_tables(con: duckdb.DuckDBPyConnection, query: str) -> list[str] | None:
    """First name part of every table in a SELECT's parse tree; None if not a SELECT."""
    try:
        ((tree,),) = con.execute("SELECT json_serialize_sql(?)", [query]).fetchall()
    except duckdb.Error:
        return None
    tree = json.loads(tree)
    if tree.get("error"):
        return None
    found: list[str] = []
    ctes: set[str] = set()  # WITH names are not tables

    def walk(node) -> None:
        if isinstance(node, dict):
            if node.get("type") == "BASE_TABLE":
                if node.get("catalog_name") or node.get("schema_name"):
                    found.append(node.get("catalog_name") or node["schema_name"])
                else:
                    found.append(node["table_name"])
            for entry in (node.get("cte_map") or {}).get("map", []):
                ctes.add(entry["key"].lower())
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(tree)
    return [n for n in found if n.lower() not in ctes]


def _first_part(name: str) -> str:
    """'crm.public.customers' -> 'crm'; '"My DS" AS x' -> 'My DS'."""
    name = name.split(" AS ")[0]
    return name[1:].split('"', 1)[0] if name.startswith('"') else name.split(".", 1)[0]


class QueryService:
    def __init__(
        self, catalog: Catalog, store: ObjectStore, federated: list[SourceSpec] | None = None
    ):
        self.catalog = catalog
        self.store = store
        self.federated = federated or []
        self.skipped: dict[str, str] = {}  # dataset/source -> why the session left it out

    @contextmanager
    def session(
        self, as_of: dict[str, int] | None = None, only: set[str] | None = None
    ) -> Iterator[duckdb.DuckDBPyConnection]:
        """A DuckDB connection with every dataset pinned to one snapshot.

        `only` (from referenced_names) limits the session to the names a query uses:
        no snapshot/lease for other datasets, no fetch from other federated sources
        (an API is not called, nor rate-limited, by queries that do not read it).
        None = prepare everything (interactive shell).

        1. for each dataset: lease the current snapshot (lease_current), then read its
           files; with as_of, read that snapshot and lease it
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

        def wanted(name: str) -> bool:
            return only is None or name.lower() in only

        con = connect(
            s3=uses_s3(
                self.store.location,
                *(s.uri for s in self.federated if wanted(s.dataset)),
            )
        )
        leases = []
        self.skipped = {}
        count = only is not None  # a query, not the shell: count native reads
        promoted = self.catalog.promoted()
        try:
            for ds in filter(wanted, self.catalog.datasets()):
                layer = self.catalog.layer(ds)
                if layer == Layer.NATIVE.value and ds not in as_of:
                    continue  # auto, promotion in progress: _federate_all reads it in place
                if ds in as_of:
                    snap = self.catalog.snapshot(ds, as_of[ds])
                    leases.append(self.catalog.acquire_lease(ds, snap.snapshot_id))
                else:  # lease first, then read: GC cannot delete files in between
                    lease, snap_id = self.catalog.lease_current(ds)
                    leases.append(lease)
                    snap = self.catalog.snapshot(ds, snap_id)
                _, cols = self._schema_at(ds, snap)

                # Lazy data: the dataset is still bronze, or this snapshot predates its
                # promotion (no Parquet then). Decided by snapshot, not by today's layer,
                # so time travel and a promotion landing meanwhile both read bronze.
                lazy = layer == Layer.BRONZE.value or (not snap.files and layer != Layer.GOLD.value)
                if lazy and self._bronze_view(con, ds, snap.snapshot_id, cols):
                    if count and ds not in as_of and layer == Layer.BRONZE.value:
                        self.catalog.record_native_read(ds, settings.reads_half_life_seconds)
                    continue

                urls = [self.store.url(f.path) for f in snap.files]
                try:
                    con.execute(snapshot_view_sql(ds, snap, urls, cols))
                    if only is not None and ds not in as_of:
                        # A query (not the shell) reads the current files: tell the
                        # compactor. The view lists files explicitly, so DuckDB opens
                        # every partition of the dataset; all of them count as read.
                        parts = sorted({f.partition for f in snap.files})
                        self.catalog.record_read(ds, parts, settings.reads_half_life_seconds)
                except duckdb.IOException as e:  # committed files gone (lake wiped/moved)
                    hint = (
                        f"`homelake rebuild {ds}` restores it"
                        if ds not in as_of
                        else "old snapshot files deleted (gc) or lost; rebuild restores only the current one"
                    )
                    self.skipped[ds] = f"{str(e).splitlines()[0]} ({hint})"
            self._federate_all(con, wanted, promoted, count)
            if wanted("hl"):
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

    def _bronze_view(self, con, ds: str, snapshot_id: int, cols: list[str]) -> bool:
        """A lazy dataset: view `ds` over its bronze copies, read in their native format
        with the connector that made them (as `homelake rebuild` does). Only the appends
        up to `snapshot_id`, so time travel works too; columns as in that schema."""
        by_source: dict[str, tuple[SourceSpec, list[str]]] = {}
        for _, s in self.catalog.ingest_log(ds, snapshot_id):
            if not s.get("bronze"):
                return False  # a database append: no copy to read, the Parquet answers
            spec = SourceSpec(name=s["source"], kind=s["kind"], uri="", options=s["options"])
            by_source.setdefault(spec.name, (spec, []))[1].append(s["bronze"])
        views = []
        for spec, keys in by_source.values():
            connector = connector_for(spec)
            rel = connector.replay_many(con, self.store, keys)
            rels = (
                [rel] if rel is not None else [connector.replay(con, self.store, k) for k in keys]
            )
            for rel in rels:
                view = f"_bronze_{ds}_{len(views)}"
                if spec.kind == "api":  # replay registers one table per source: copy it
                    con.register(view, rel.to_arrow_table())
                else:
                    rel.create_view(view)
                views.append(view)
        if not views:
            return False
        # UNION BY NAME: a column added by a later schema is NULL in older copies
        union = " UNION ALL BY NAME ".join(f'SELECT * FROM "{v}"' for v in views)
        select = ", ".join(f'"{c}"' for c in cols)
        con.execute(f'CREATE OR REPLACE TEMP VIEW "{ds}" AS SELECT {select} FROM ({union})')
        return True

    def _federate_all(
        self,
        con: duckdb.DuckDBPyConnection,
        wanted: Callable[[str], bool] = lambda _: True,
        promoted: set[str] = frozenset(),
        count: bool = False,
    ) -> None:
        """Federated sources -> read in place.

        PostgreSQL is ATTACHed as `<name>` (so `crm.public.customers` works). File
        sources become a view `<dataset>` over their glob; sources sharing a dataset
        are combined with UNION ALL BY NAME (missing columns -> NULL).

        A source that cannot be read (no files yet, API or DB down) is skipped and
        listed in `self.skipped`, so it does not break queries that never touch it.

        An auto source is read here only until promoted: once its dataset is in
        `promoted` (Catalog.promoted), the Parquet view of the same name answers the
        same SQL. Until then, with count, each query that reads it counts one native read.
        """
        by_dataset: dict[str, list[str]] = {}
        for spec in self.federated:
            if not wanted(spec.name if spec.kind == "postgres" else spec.dataset):
                continue
            try:
                if spec.kind == "postgres":
                    con.execute("INSTALL postgres; LOAD postgres;")
                    con.execute(
                        f"ATTACH '{spec.uri}' AS \"{spec.name}\" (TYPE postgres, READ_ONLY)"
                    )
                    continue
                if spec.mode == "auto" and spec.dataset in promoted:
                    continue  # promoted: read the Parquet copy instead

                rel = connector_for(spec).relation(con, SourceItem(key=spec.uri, fingerprint=""))
                src_view = f"_src_{spec.name}"
                rel.create_view(src_view, replace=True)
            except Exception as e:  # noqa: BLE001 - any failure: skip the source, report why
                self.skipped[spec.name] = str(e).splitlines()[0]
                continue
            by_dataset.setdefault(spec.dataset, []).append(src_view)

        if count:
            auto = {s.dataset for s in self.federated if s.mode == "auto"}
            for ds in auto & set(by_dataset):
                self.catalog.record_native_read(ds, settings.reads_half_life_seconds)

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

        `as_of` pins datasets to older snapshots ({"ds": 42}: time travel), as does
        `FROM ds AS OF 42` in the query (split_as_of).
        session() records a read of every partition of each referenced dataset
        (per-partition tracking of what the query actually scanned is future work).
        """
        query, as_of = split_as_of(query, as_of)
        with self.session(as_of, referenced_names(query)) as con:
            return con.sql(query).to_arrow_table()  # drained before the session closes
