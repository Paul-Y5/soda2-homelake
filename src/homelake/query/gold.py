"""Gold layer: curated datasets materialized from SQL over the lake.

A gold dataset is a named query (`homelake gold daily_energy "SELECT ..."`). Building
it runs the query on pinned snapshots of the datasets it reads and writes the result
as one Parquet file under gold/<name>/. The commit is a 'refresh' snapshot that
replaces the previous result, so snapshots, time travel, leases and GC work as for
silver, and readers never see a half-built gold table.

The snapshot summary records the SQL, the snapshot of every lake input and the
federated (live) sources it read, so a gold row can be traced to the exact state it
was computed from (lineage), a refresh can re-run the same SQL later, and `stale()`
can tell which gold datasets are behind their inputs.
"""

from __future__ import annotations

from dataclasses import dataclass

from homelake.catalog import Catalog, CommitConflict
from homelake.config import settings
from homelake.ingestion.pipeline import MAX_COMMIT_ATTEMPTS
from homelake.models import DataFile, Layer
from homelake.query.service import QueryService, referenced_names
from homelake.schema import diff_schemas
from homelake.storage import data_path

GOLD = Layer.GOLD.value
SAME_ROWS = {"compact", "rebuild"}  # operations that rewrite files, not rows


@dataclass
class GoldResult:
    name: str
    snapshot_id: int
    rows: int
    inputs: dict[str, int]  # dataset -> snapshot the result was computed from
    federated: list[str]  # live sources read in place (no snapshot to pin)


def build(qs: QueryService, name: str, sql: str | None = None) -> GoldResult:
    """Materialize `sql` as gold dataset `name`; without `sql`, refresh with the stored one."""
    catalog, store = qs.catalog, qs.store
    layer = catalog.layer(name)
    if layer not in (None, GOLD):
        raise ValueError(f"'{name}' is an ingested ({layer}) dataset; pick another gold name")
    if sql is None:
        sql = definition(catalog, name)

    refs = referenced_names(sql)
    if refs is not None and name.lower() in refs:
        raise ValueError(f"gold '{name}' cannot read itself")
    # Pin every input explicitly, so the summary names the snapshots actually read.
    inputs = {
        ds: catalog.current_snapshot_id(ds)
        for ds in catalog.datasets()
        if ds != name and (refs is None or ds.lower() in refs)
    }
    # Federated sources are queried as `<dataset>`, PostgreSQL as `<name>.schema.table`.
    live = {s.name if s.kind == "postgres" else s.dataset for s in qs.federated}
    federated = sorted(k for k in live if refs is None or k.lower() in refs)

    staging = data_path(Layer.GOLD, name, staging=True)
    final = staging.removeprefix("_staging/")
    with qs.session(inputs, refs) as con:
        rel = con.sql(sql)
        if rel is None:
            raise ValueError("gold SQL must be a query that returns rows")
        schema = [(c, str(t)) for c, t in zip(rel.columns, rel.types, strict=True)]
        rel.write_parquet(store.url(staging))
        ((rows,),) = con.execute(
            "SELECT count(*) FROM read_parquet(?)", [store.url(staging)]
        ).fetchall()
    try:
        ((_, size),) = store.list(staging)
        store.move(staging, final)
        # Only now: a query that fails must not leave the name reserved as gold.
        catalog.ensure_dataset(name, layer=GOLD)
        version = _schema_version(catalog, name, schema)
        snapshot_id = _commit(
            catalog,
            name,
            DataFile(final, "", size, rows, version),
            {"sql": sql, "inputs": inputs, "federated": federated},
        )
    except BaseException:
        store.delete([staging, final])
        raise
    # Pinned reads skip the session's workload stats; a refresh is a real read of
    # its inputs, so the compactor should count it.
    for ds, snap in inputs.items():
        parts = sorted({f.partition for f in catalog.snapshot(ds, snap).files})
        catalog.record_read(ds, parts, settings.reads_half_life_seconds)
    return GoldResult(name, snapshot_id, rows, inputs, federated)


def definition(catalog: Catalog, name: str) -> str:
    """The SQL a gold dataset was last built with."""
    if catalog.layer(name) != GOLD:
        raise KeyError(f"no gold dataset '{name}'")
    summary = catalog.last_summary(name, "refresh")
    if not summary or "sql" not in summary:
        raise KeyError(f"gold '{name}' has no stored SQL; build it with a query first")
    return summary["sql"]


def gold_datasets(catalog: Catalog) -> list[str]:
    return [ds for ds in catalog.datasets() if catalog.layer(ds) == GOLD]


def refresh_order(catalog: Catalog, names: list[str]) -> list[str]:
    """`names` with every gold dataset after the gold datasets it reads (its last
    build's inputs), so one pass of `gold --stale` refreshes a chain bottom-up."""
    deps = {
        n: set((catalog.last_summary(n, "refresh") or {}).get("inputs", {})) & set(names)
        for n in names
    }
    order: list[str] = []
    while deps:
        ready = sorted(n for n, d in deps.items() if not d - set(order))
        if not ready:  # a cycle (built at different times): keep the name order
            ready = sorted(deps)
        order += ready
        for n in ready:
            deps.pop(n)
    return order


def stale(catalog: Catalog, name: str) -> dict[str, tuple[int, int | None]]:
    """Inputs whose rows changed since the last build: {dataset: (built from, now)}.
    `now` is None if the input dataset is gone. Compaction and rebuild rewrite files
    but keep the rows, so snapshots made only by them do not count. Federated sources
    have no snapshot, so they never count as changed (refresh such gold datasets on a
    schedule)."""
    summary = catalog.last_summary(name, "refresh") or {}
    changed = {}
    for ds, built in summary.get("inputs", {}).items():
        try:
            now = catalog.current_snapshot_id(ds)
        except KeyError:
            now = None
        if now is None or (now != built and _rows_changed(catalog, ds, built, now)):
            changed[ds] = (built, now)
    return changed


def _rows_changed(catalog: Catalog, dataset: str, after: int, upto: int) -> bool:
    log = catalog.snapshot_log(dataset)
    return any(op not in SAME_ROWS for sid, (op, _, _) in log.items() if after < sid <= upto)


def _schema_version(catalog: Catalog, name: str, schema: list[tuple[str, str]]) -> int:
    """Current schema version, or a new one if the query's result columns changed."""
    version, current = catalog.current_schema(name)
    if current == schema:
        return version
    # Same classifier as ingestion, so `homelake history` explains what changed.
    return catalog.add_schema_version(name, schema, diff_schemas(current, schema))


def _commit(catalog: Catalog, name: str, file: DataFile, summary: dict) -> int:
    """One 'refresh' snapshot: the new result replaces every live file."""
    for _ in range(MAX_COMMIT_ATTEMPTS):
        base = catalog.current_snapshot_id(name)
        old = [f.path for f in catalog.snapshot(name, base).files]
        try:
            return catalog.commit(name, base, "refresh", add=[file], remove=old, summary=summary)
        except CommitConflict:
            continue  # another refresh won: replace its result instead
    raise CommitConflict(f"{name}: gave up after {MAX_COMMIT_ATTEMPTS} attempts")
