"""`homelake` command line. Each subcommand maps to one mechanism, so the demo
can be driven step by step from a terminal during the presentation.

    homelake init                 create catalog tables
    homelake sources              list declared sources (homelake.toml)
    homelake ingest [SOURCE]      run one ingestion pass (new/changed items only)
    homelake monitor              poll sources forever
    homelake compact [DATASET]    merge small files (--loop to keep running)
    homelake gc [--dry-run]       delete files no snapshot or reader needs anymore
    homelake sql "SELECT ..."     unified SQL (add --as-of ds=42 for time travel)
    homelake shell                interactive SQL REPL
    homelake history DATASET      schema versions + snapshots
    homelake rebuild DATASET      regenerate silver from the bronze copies
    homelake studio               launch the web UI
    homelake reset --yes          empty the catalog and delete the lake (start over)
"""

from __future__ import annotations

import argparse
import shutil
import sys

import duckdb

from homelake.catalog import Catalog, CommitConflict, LakeMismatch
from homelake.compaction.compactor import Compactor
from homelake.compaction.gc import collect
from homelake.config import settings
from homelake.connectors import connector_for
from homelake.ingestion import ingest_item, rebuild
from homelake.models import Layer, SourceSpec
from homelake.platform.sources import load_sources
from homelake.query import QueryService
from homelake.query.service import referenced_names
from homelake.storage import LocalStore, ObjectStore, make_store

MAX_ROWS = 40


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="homelake")
    p.add_argument("--config", default="homelake.toml")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init")
    sub.add_parser("sources")
    sub.add_parser("ingest").add_argument("source", nargs="?")
    sub.add_parser("monitor")
    c = sub.add_parser("compact")
    c.add_argument("dataset", nargs="?")
    c.add_argument("--loop", action="store_true", help="keep compacting every --interval s")
    c.add_argument("--interval", type=float, default=10.0, metavar="SECONDS")
    c.add_argument(
        "--min-files",
        type=int,
        default=5,
        metavar="N",
        help="compact a partition once it has N small files (default 5)",
    )
    c.add_argument(
        "--policy",
        choices=["workload", "baseline"],
        default="workload",
        help="workload: small files weighted by recent reads; baseline: small files only",
    )
    c.add_argument(
        "--max-mb",
        type=int,
        default=None,
        metavar="MB",
        help="rewrite at most MB of input per cycle, hottest first (default COMPACT_MAX_MB, 0 = no limit)",
    )
    gc = sub.add_parser("gc")
    gc.add_argument(
        "--retention",
        type=int,
        default=None,
        metavar="SECONDS",
        help="keep files removed less than this long ago (default GC_RETENTION_SECONDS)",
    )
    gc.add_argument("--dry-run", action="store_true", help="list what would be deleted")
    q = sub.add_parser("sql")
    q.add_argument("query")
    q.add_argument("--as-of", action="append", default=[], metavar="DATASET=SNAPSHOT")
    sub.add_parser("shell").add_argument(
        "--as-of", action="append", default=[], metavar="DATASET=SNAPSHOT"
    )
    sub.add_parser("history").add_argument("dataset")
    sub.add_parser("rebuild").add_argument("dataset")
    sub.add_parser("studio")
    sub.add_parser("reset").add_argument(
        "--yes", action="store_true", help="really delete the catalog contents and lake files"
    )

    args = p.parse_args(argv)
    handler = COMMANDS.get(args.cmd)
    if handler is None:
        print(f"'{args.cmd}' is not implemented yet", file=sys.stderr)
        return 2
    try:
        return handler(args)
    except (
        KeyError,
        ValueError,
        duckdb.Error,
        FileNotFoundError,
        LakeMismatch,
        CommitConflict,
    ) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1


# ---- commands ----------------------------------------------------------------


def cmd_init(args) -> int:
    Catalog(settings.pg_dsn).init_schema()
    _, store = _open()
    print(f"catalog ready ({settings.pg_dsn.rsplit('@', 1)[-1]}), lake: {store.location}")
    return 0


def cmd_reset(args) -> int:
    catalog, store = Catalog(settings.pg_dsn), make_store(settings)
    if not args.yes:
        print(
            f"this empties the catalog ({settings.pg_dsn.rsplit('@', 1)[-1]}) and deletes "
            f"{store.location}; run again with --yes",
            file=sys.stderr,
        )
        return 1
    catalog.reset()
    if isinstance(store, LocalStore):
        shutil.rmtree(store.root, ignore_errors=True)
        print(f"catalog emptied, {store.location} deleted")
    else:
        print(f"catalog emptied; delete the objects in {store.location} yourself")
    return 0


def cmd_sources(args) -> int:
    for s in load_sources(args.config):
        print(f"{s.name:20} {s.kind:10} {s.mode:9} {s.dataset:20} {s.uri}")
    return 0


def cmd_ingest(args) -> int:
    specs = [s for s in load_sources(args.config) if s.mode == "ingest"]
    if args.source:
        specs = [s for s in specs if s.name == args.source]
        if not specs:
            print(f"error: no ingest source named '{args.source}'", file=sys.stderr)
            return 1

    catalog, store = _open()
    for ds in {s.dataset for s in specs} & set(catalog.datasets()):
        _check_files(catalog, store, ds)
    con = duckdb.connect()
    for spec in specs:
        partition_by = spec.options.pop("partition_by", None)  # not a reader option
        connector = connector_for(spec)
        seen = catalog.seen_items(spec.name)
        new = [i for i in connector.discover() if seen.get(i.key) != i.fingerprint]
        print(f"{spec.name} -> {spec.dataset}: {len(new)} new item(s)")
        for item in new:
            res = ingest_item(con, catalog, store, connector, spec.dataset, item, partition_by)
            catalog.mark_seen(spec, item.key, item.fingerprint)
            snap = f"snapshot {res.snapshot_id}" if res.snapshot_id else "not committed"
            print(f"  {res.decision.value:10} {res.rows:>8} rows  {snap:14} {item.key}")
    return 0


def cmd_sql(args) -> int:
    qs = _query_service(args)
    with qs.session(_parse_as_of(args.as_of), referenced_names(args.query)) as con:
        _warn_skipped(qs)
        _run(con, args.query)
    return 0


def cmd_shell(args) -> int:
    qs = _query_service(args)
    with qs.session(_parse_as_of(args.as_of)) as con:
        _warn_skipped(qs)
        tables = con.execute(
            "SELECT DISTINCT table_schema || '.' || table_name FROM information_schema.tables "
            "WHERE table_catalog IN ('memory', 'temp') AND NOT starts_with(table_name, '_') "
            "ORDER BY 1"
        ).fetchall()
        print("tables:", ", ".join(t.removeprefix("main.") for (t,) in tables))
        dbs = con.execute(
            "SELECT database_name FROM duckdb_databases() "
            "WHERE NOT internal AND database_name NOT IN ('memory', '_catalog') ORDER BY 1"
        ).fetchall()
        print("attached:", ", ".join(d for (d,) in dbs) or "-")
        print("end statements with ';'  —  \\q or Ctrl-D to quit")
        buf: list[str] = []
        while True:
            try:
                line = input("homelake> " if not buf else "     ...> ")
            except (EOFError, KeyboardInterrupt):
                print()
                return 0
            if not buf and line.strip() in {"\\q", "exit", "quit"}:
                return 0
            buf.append(line)
            if line.rstrip().endswith(";"):
                try:
                    _run(con, "\n".join(buf))
                except duckdb.Error as e:
                    print(f"error: {e}", file=sys.stderr)
                buf.clear()


def cmd_history(args) -> int:
    with _query_service(args).session(only={"hl"}) as con:
        print("schema versions")
        _run(
            con,
            "SELECT v.version, v.created_at, v.changes, v.columns "
            "FROM hl.schema_versions v JOIN hl.datasets d USING (dataset_id) "
            f"WHERE d.name = {_lit(args.dataset)} ORDER BY v.version",
        )
        print("snapshots")
        _run(
            con,
            "SELECT s.snapshot_id, s.parent_id, s.operation, s.summary, s.created_at "
            "FROM hl.snapshots s JOIN hl.datasets d USING (dataset_id) "
            f"WHERE d.name = {_lit(args.dataset)} ORDER BY s.snapshot_id",
        )
    return 0


def cmd_rebuild(args) -> int:
    catalog, store = _open()
    res = rebuild(duckdb.connect(), catalog, store, args.dataset)
    print(
        f"{args.dataset}: replayed {res.items} bronze item(s) -> {res.files} file(s), "
        f"{res.rows} rows (was {res.rows_before}), snapshot {res.snapshot_id}"
    )
    return 0


def cmd_compact(args) -> int:
    catalog, store = _open()
    if args.min_files < 2:
        raise ValueError("--min-files must be >= 2")
    if args.max_mb is not None and args.max_mb < 0:
        raise ValueError("--max-mb must be >= 0")
    names = [args.dataset] if args.dataset else None
    if args.dataset:
        catalog.current_snapshot_id(args.dataset)  # KeyError if unknown
    compactor = Compactor(catalog, store, settings, args.min_files, args.policy, args.max_mb)
    cycles = (
        compactor.run_forever(args.interval, names) if args.loop else [compactor.run_once(names)]
    )
    failed = False
    try:
        for results in cycles:
            for r in results:
                later = f", {r.deferred} bin(s) left for the next cycle" if r.deferred else ""
                if r.error:
                    failed = True
                    print(f"{r.dataset}: {r.error}", file=sys.stderr)
                elif r.snapshot_id is not None:
                    print(
                        f"{r.dataset}: {r.inputs} file(s) in {r.partitions} partition(s) -> "
                        f"{r.outputs} file(s), {_kb(r.bytes_before)} -> {_kb(r.bytes_after)}, "
                        f"snapshot {r.snapshot_id}{later}"
                    )
                elif r.deferred:
                    print(f"{r.dataset}: over the --max-mb budget{later}")
                elif not args.loop:
                    print(f"{r.dataset}: nothing to compact")
    except KeyboardInterrupt:
        print()
    return 1 if failed and not args.loop else 0


def cmd_gc(args) -> int:
    catalog, store = _open()
    retention = settings.gc_retention_seconds if args.retention is None else args.retention
    if retention < 0:
        raise ValueError("--retention must be >= 0")
    res = collect(catalog, store, retention, dry_run=args.dry_run)
    verb = "would delete" if args.dry_run else "deleted"
    if args.dry_run:
        for key in res.tombstoned + res.orphans:
            print(f"  {key}")
    print(
        f"{verb} {len(res.tombstoned)} tombstoned and {len(res.orphans)} orphan file(s) "
        f"(retention {retention} s)"
    )
    return 0


def cmd_studio(args) -> int:
    import subprocess
    from pathlib import Path

    app = Path(__file__).with_name("studio.py")
    return subprocess.call([sys.executable, "-m", "streamlit", "run", str(app)])


COMMANDS = {
    "init": cmd_init,
    "sources": cmd_sources,
    "ingest": cmd_ingest,
    "sql": cmd_sql,
    "shell": cmd_shell,
    "history": cmd_history,
    "rebuild": cmd_rebuild,
    "compact": cmd_compact,
    "gc": cmd_gc,
    "studio": cmd_studio,
    "reset": cmd_reset,
}


# ---- helpers -----------------------------------------------------------------


def _query_service(args) -> QueryService:
    federated: list[SourceSpec] = []
    try:
        federated = [s for s in load_sources(args.config) if s.mode == "federate"]
    except FileNotFoundError:
        pass  # no homelake.toml: ingested datasets + hl.* only
    return QueryService(*_open(), federated)


def _open() -> tuple[Catalog, ObjectStore]:
    """Catalog + lake storage, checked to belong together (see hl.lake)."""
    catalog, store = Catalog(settings.pg_dsn), make_store(settings)
    catalog.bind_lake(store.location)
    return catalog, store


def _check_files(catalog: Catalog, store: ObjectStore, dataset: str) -> None:
    """Refuse to ingest on top of a dataset whose committed files are gone: the
    watermark would skip every item and the dataset could never be read again."""
    paths = [f.path for f in catalog.snapshot(dataset).files]
    present = {key for key, _ in store.list(f"{Layer.SILVER.value}/{dataset}")}
    missing = [p for p in paths if p not in present]
    if missing:
        raise LakeMismatch(
            f"dataset '{dataset}': {len(missing)} of {len(paths)} committed files are missing "
            f"from {store.location} (lake deleted or moved?). "
            f"Run `homelake rebuild {dataset}` to restore them from bronze, "
            "or `homelake reset --yes` to start over."
        )


def _warn_skipped(qs: QueryService) -> None:
    for name, why in qs.skipped.items():
        print(f"warning: '{name}' skipped: {why}", file=sys.stderr)


def _parse_as_of(pairs: list[str]) -> dict[str, int]:
    out = {}
    for pair in pairs:
        ds, sep, snap = pair.partition("=")
        if not sep or not snap.isdigit():
            raise ValueError(f"--as-of expects DATASET=SNAPSHOT, got '{pair}'")
        out[ds] = int(snap)
    return out


def _run(con: duckdb.DuckDBPyConnection, query: str) -> None:
    rel = con.sql(query)
    if rel is None:  # DDL / statements without a result
        print("ok")
        return
    rel.show(max_rows=MAX_ROWS)


def _kb(n: int) -> str:
    return f"{n / 1024:.1f} KB"


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


if __name__ == "__main__":
    raise SystemExit(main())
