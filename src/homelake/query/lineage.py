"""Row lineage: where a row of a dataset came from (`homelake why`, Studio).

Each silver row carries the hidden INGEST_ID column, kept by compaction and rebuild.
The catalog links it back: silver file -> snapshot that wrote it (hl.data_files);
ingest id -> the append that ingested it, its bronze copy and the original item
(hl.snapshots summary). Rows without an ingest id still in a file written by an append
were ingested by that append. Lineage stops at the original file, not the line in it.

A gold row has no ingest id: it was computed by a 'refresh', whose summary records the
SQL and the snapshot of every input. Its lineage is that SQL and those inputs; `why`
on an input, at that snapshot, continues from there.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime

import duckdb

from homelake.catalog import Catalog
from homelake.models import INGEST_ID
from homelake.storage import ObjectStore, connect, uses_s3

FILE_COL = "_hl_file"


@dataclass
class Origin:
    """One matching row and where it came from. Ingest fields are None when the row
    has no recorded origin: written before ingest ids and since compacted with rows of
    other appends (`homelake rebuild` adds one)."""

    row: dict
    file: str  # silver/ or gold/ key
    written: int  # snapshot that wrote the file
    written_op: str  # append | compact | rebuild | refresh (gold)
    ingest_id: str | None
    written_at: datetime | None = None
    ingested: int | None = None  # append snapshot
    ingested_at: datetime | None = None
    source: str | None = None
    kind: str | None = None
    bronze: str | None = None  # None: database source, nothing kept
    item: str | None = None  # original file/URL/table; None for appends before ingest ids
    # Gold only, from the refresh that wrote the file:
    sql: str | None = None
    inputs: dict[str, int] | None = None  # dataset -> snapshot the result was computed from
    live: list[str] | None = None  # federated sources read in place (no snapshot)


@dataclass
class Lineage:
    dataset: str
    snapshot_id: int
    layer: str  # silver | gold
    origins: list[Origin] = field(default_factory=list)
    more: bool = False  # more rows match than `limit`


def why(
    catalog: Catalog,
    store: ObjectStore,
    dataset: str,
    where: str,
    as_of: int | None = None,
    limit: int = 10,
    federated: Iterable[str] = (),
) -> Lineage:
    """Rows of `dataset` matching the SQL condition `where`, with their origin.

    Reads the files of the snapshot (current or `as_of`) under a read lease, so GC
    cannot delete them while they are read.
    """
    if limit < 1:
        raise ValueError("limit must be >= 1")
    if dataset not in catalog.datasets():
        if dataset in set(federated):
            raise ValueError(
                f"'{dataset}' is federated: it is read in place from its source, "
                "so HomeLake keeps no copy and no lineage of its rows"
            )
        raise ValueError(f"unknown dataset '{dataset}'")

    if as_of is None:  # lease first, then read: GC cannot delete files in between
        lease, snapshot_id = catalog.lease_current(dataset)
    else:
        snapshot_id = catalog.snapshot(dataset, as_of).snapshot_id  # ValueError if none
        lease = catalog.acquire_lease(dataset, snapshot_id)
    try:
        snap = catalog.snapshot(dataset, snapshot_id)
        out = Lineage(dataset, snap.snapshot_id, catalog.layer(dataset) or "silver")
        if not snap.files:
            return out
        cols = [c for c, _ in _schema_at(catalog, dataset, snap.schema_version)]
        by_url = {store.url(f.path): f.path for f in snap.files}
        con = connect(s3=uses_s3(store.location))
        scan = (
            f"read_parquet([{', '.join(_lit(u) for u in by_url)}], "
            f"union_by_name = true, filename = '{FILE_COL}')"
        )
        try:
            present = {c.lower() for c in con.sql(f"SELECT * FROM {scan}").columns}
            ingest = INGEST_ID if INGEST_ID in present else f"NULL::VARCHAR AS {INGEST_ID}"
            visible = ", ".join(f'"{c}"' for c in cols)
            rows = con.execute(
                f"SELECT * FROM (SELECT {visible}, {ingest}, {FILE_COL} FROM {scan}) "
                f"WHERE ({where}) LIMIT {limit + 1}"
            ).fetchall()
        except duckdb.IOException as e:
            raise FileNotFoundError(
                f"{dataset}: files of snapshot {snap.snapshot_id} cannot be read "
                f"({str(e).splitlines()[0]}); old snapshots lose them to gc, "
                f"`homelake rebuild {dataset}` restores only the current one"
            ) from e
    finally:
        catalog.release_lease(lease)

    out.more = len(rows) > limit
    rows = rows[:limit]
    if not rows:
        return out

    log = catalog.snapshot_log(dataset)
    added = catalog.added_in(dataset, sorted({by_url[r[-1]] for r in rows}))
    appends = {
        (s.get("ingest_id") or f"snapshot:{sid}"): sid
        for sid, (op, s, _) in log.items()
        if op in ("append", "replace")
    }
    for *values, ingest_id, url in rows:
        path = by_url[url]
        written = added[path]
        o = Origin(
            row=dict(zip(cols, values, strict=True)),
            file=path,
            written=written,
            written_op=log[written][0],
            ingest_id=ingest_id,
            written_at=log[written][2],
        )
        if out.layer == "gold":
            s = log[written][1]
            o.sql, o.inputs, o.live = s.get("sql"), s.get("inputs", {}), s.get("federated", [])
            out.origins.append(o)
            continue
        if ingest_id:
            sid = appends.get(ingest_id)
        else:  # no ingest id: the append that wrote the file is the one that ingested it
            sid = written if o.written_op == "append" else None
        if sid is not None:
            _, s, at = log[sid]
            o.ingested, o.ingested_at = sid, at
            o.source, o.kind, o.bronze, o.item = (
                s.get("source"),
                s.get("kind"),
                s.get("bronze"),
                s.get("item"),
            )
        out.origins.append(o)
    return out


def _schema_at(catalog: Catalog, dataset: str, version: int):
    current, schema = catalog.current_schema(dataset)
    return schema if version == current else catalog.schema_version(dataset, version)


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"
