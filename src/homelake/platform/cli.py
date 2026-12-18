"""`homelake` command line. Each subcommand maps to one mechanism, so the demo
can be driven step by step from a terminal during the presentation.

    homelake init                 create catalog tables
    homelake sources              list declared sources (homelake.toml)
    homelake ingest [SOURCE]      run one ingestion pass (new/changed items only)
    homelake monitor              ingest new/changed items as they appear (Ctrl-C to stop)
    homelake source add NAME URI  declare a source in homelake.toml (kind from the URI)
    homelake source remove NAME   delete a source declaration
    homelake compact [DATASET]    merge small files (--loop to keep running)
    homelake gc [--dry-run]       delete files no snapshot or reader needs anymore
    homelake sql "SELECT ..."     unified SQL (FROM ds AS OF 42 or --as-of ds=42: time travel)
    homelake shell                interactive SQL REPL
    homelake history DATASET      schema versions + snapshots
    homelake why DATASET "COND"   where matching rows came from (silver, bronze, source; gold: SQL, inputs)
    homelake rebuild DATASET      regenerate silver from the bronze copies (gold: re-run its SQL)
    homelake gold [NAME [SQL]]    list gold datasets, build NAME from SQL, or refresh NAME
    homelake gold --stale         refresh the gold datasets whose inputs changed
    homelake studio               launch the web UI
    homelake reset --yes          empty the catalog and delete the lake (start over)
"""

from __future__ import annotations

import argparse
import dataclasses
import shutil
import signal
import sys
import time

import duckdb

from homelake.catalog import Catalog, CommitConflict, LakeMismatch
from homelake.compaction.compactor import Compactor
from homelake.compaction.gc import ORPHAN_MIN_AGE_S, collect
from homelake.config import settings
from homelake.connectors import REGISTRY, connector_for
from homelake.ingestion import rebuild
from homelake.ingestion.monitor import API_INTERVAL_S, Monitor, ingest_source, ingested_specs
from homelake.ingestion.promotion import native, promote, promote_hot
from homelake.models import Layer, SourceSpec
from homelake.platform.sources import (
    add_source,
    infer_kind,
    load_sources,
    parse_option,
    remove_source,
)
from homelake.query import QueryService, gold, lineage
from homelake.query.service import referenced_names, split_as_of
from homelake.storage import LocalStore, ObjectStore, connect, make_store, uses_s3

MAX_ROWS = 40


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="homelake")
    p.add_argument("--config", default="homelake.toml")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init")
    sub.add_parser("sources")
    sub.add_parser("ingest").add_argument("source", nargs="?")
    m = sub.add_parser("monitor")
    m.add_argument("--interval", type=float, default=10.0, metavar="SECONDS", help="file sources")
    m.add_argument(
        "--api-interval", type=float, default=API_INTERVAL_S, metavar="SECONDS", help="API sources"
    )
    m.add_argument(
        "--no-events", action="store_true", help="poll local folders too, do not watch them"
    )
    src = sub.add_parser("source").add_subparsers(dest="action", required=True)
    add = src.add_parser("add", help="declare a source in the config file")
    add.add_argument("name")
    add.add_argument("uri", help="file, glob, folder, http(s) URL or postgresql:// DSN")
    add.add_argument("--kind", choices=sorted(REGISTRY), help="default: from the URI")
    add.add_argument("--mode", choices=["ingest", "federate", "auto", "lazy"], default="ingest")
    add.add_argument("--dataset", default="", help="dataset it feeds (default: NAME)")
    add.add_argument(
        "--option", action="append", default=[], metavar="KEY=VALUE", help="reader option"
    )
    add.add_argument("--no-check", action="store_true", help="do not read a sample first")
    src.add_parser("remove", help="delete a source declaration").add_argument("name")
    src.add_parser("list", help="same as `homelake sources`")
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
    w = sub.add_parser("why", help="where the rows matching CONDITION came from")
    w.add_argument("dataset")
    w.add_argument("condition", help='SQL condition, e.g. "id = 42"')
    w.add_argument("--as-of", type=int, default=None, metavar="SNAPSHOT")
    w.add_argument("--limit", type=int, default=10, metavar="N")
    sub.add_parser("rebuild").add_argument("dataset")
    pr = sub.add_parser("promote", help="convert hot auto/lazy datasets to Parquet")
    pr.add_argument("dataset", nargs="?", help="promote this one now, however few its reads")

    g = sub.add_parser("gold", help="curated datasets materialized from SQL")
    g.add_argument("name", nargs="?", help="omit to list gold datasets")
    g.add_argument("query", nargs="?", help="SELECT ... (omit to refresh with the stored SQL)")
    g.add_argument("--stale", action="store_true", help="refresh every out-of-date gold dataset")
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
    catalog, store = _open()
    specs = ingested_specs(load_sources(args.config), catalog.promoted())

    if args.source:
        specs = [s for s in specs if s.name == args.source]
        if not specs:
            print(f"error: no ingest source named '{args.source}'", file=sys.stderr)
            return 1

    for ds in {s.dataset for s in specs} & set(catalog.datasets()):
        _check_files(catalog, store, ds)
    con = connect(s3=uses_s3(store.location, *(s.uri for s in specs)))
    failed = 0
    for spec in specs:
        try:
            ingest_source(
                con,
                catalog,
                store,
                spec,
                on_new=lambda spec, n: print(f"{spec.name} -> {spec.dataset}: {n} new item(s)"),
                on_item=lambda item, res: print(f"  {_ingested(res)} {item.key}"),
                on_delete=lambda key, snap: print(f"  deleted ({_deleted(snap)}) {key}"),
            )
        except Exception as e:  # noqa: BLE001 - one bad source (API down) must not stop the rest
            failed += 1
            first = str(e).splitlines()[0] if str(e) else type(e).__name__
            print(f"{spec.name}: error: {first}", file=sys.stderr, flush=True)
    return 1 if failed else 0


def _deleted(snapshot_id: int | None) -> str:
    return f"snapshot {snapshot_id}" if snapshot_id is not None else "nothing live"


def cmd_monitor(args) -> int:
    catalog, store = _open()
    monitor = Monitor(
        lambda: load_sources(args.config),
        catalog,
        store,
        args.interval,
        args.api_interval,
        check=lambda ds: _check_files(catalog, store, ds),
        events=not args.no_events,
    )
    watched = "local folders on file events, " if not args.no_events else ""
    print(
        f"watching the ingest sources in {args.config}: {watched}files every "
        f"{args.interval:g} s, APIs every {args.api_interval:g} s (Ctrl-C to stop)",
        flush=True,
    )
    # Stop as cleanly on SIGTERM (docker stop, kill) as on Ctrl-C.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        for events in monitor.run_forever():
            for e in events:
                at = time.strftime("%H:%M:%S")
                if e.error:
                    print(f"{at} {e.source}: {e.error}", file=sys.stderr, flush=True)
                elif e.deleted:
                    print(f"{at} {e.source} -> {e.dataset}: deleted {e.item}", flush=True)
                elif e.result is None:  # a promotion
                    print(f"{at} {e.dataset}: {e.item}", flush=True)
                else:
                    print(
                        f"{at} {e.source} -> {e.dataset}: {_ingested(e.result)} {e.item}",
                        flush=True,  # a log file sees each item as it is ingested
                    )
    except KeyboardInterrupt:
        print()
    return 0


def cmd_source(args) -> int:
    if args.action == "list":
        return cmd_sources(args)
    if args.action == "remove":
        remove_source(args.config, args.name)
        print(
            f"removed '{args.name}' from {args.config}. Data already ingested stays queryable; "
            "`homelake reset --yes` drops everything"
        )
        return 0

    kind, uri = infer_kind(args.uri, args.kind)
    options = dict(parse_option(o) for o in args.option)
    spec = SourceSpec(args.name, kind, uri, options, args.mode, args.dataset)
    if not args.no_check:
        print(_sample(spec))
    add_source(args.config, spec)
    print(f"added '{spec.name}' to {args.config}: {kind} {uri}, {spec.mode} -> {spec.dataset}")
    if spec.mode in ("ingest", "lazy"):
        print(f"next: `homelake ingest {spec.name}` (or keep `homelake monitor` running)")
    else:
        print(
            f'next: homelake sql "SELECT * FROM {spec.dataset if kind != "postgres" else spec.name}"'
        )
    return 0


def cmd_sql(args) -> int:
    qs = _query_service(args)
    query, as_of = split_as_of(args.query, _parse_as_of(args.as_of))
    with qs.session(as_of, referenced_names(query)) as con:
        _warn_skipped(qs)
        _run(con, query)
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


def cmd_why(args) -> int:
    catalog, store = _open()
    try:
        federated = [s.dataset for s in load_sources(args.config) if s.mode in ("federate", "auto")]
    except FileNotFoundError:
        federated = []
    res = lineage.why(
        catalog, store, args.dataset, args.condition, args.as_of, args.limit, federated
    )
    if not res.origins:
        print(f"{args.dataset}: no row matches {args.condition} at snapshot {res.snapshot_id}")
        return 1
    if res.layer == "gold":
        _print_gold(res.origins)
    else:
        for i, o in enumerate(res.origins):
            if i:
                print()
            _print_origin(args.dataset, o)
    if res.more:
        print(f"\n(first {args.limit} rows of snapshot {res.snapshot_id}; use --limit for more)")
    return 0


def _print_gold(origins: list[lineage.Origin]) -> None:
    """A gold snapshot is one file from one refresh: the rows share their lineage."""
    for o in origins:
        print("  ".join(f"{k}={v}" for k, v in o.row.items()))
    o = origins[0]
    print(f"  gold      {o.file}")
    print(f"  written   snapshot {o.written} (refresh), {o.written_at.astimezone():%Y-%m-%d %H:%M}")
    print(f"  sql       {o.sql}")
    pins = ", ".join(f"{ds}@{snap}" for ds, snap in sorted(o.inputs.items()))
    print(f"  inputs    {pins or 'no lake dataset'}")
    if o.live:
        print(f"  live      {', '.join(o.live)} (federated, read in place: no snapshot)")
    for ds, snap in sorted(o.inputs.items()):
        print(f'  next      homelake why {ds} "CONDITION" --as-of {snap}')


def _print_origin(dataset: str, o: lineage.Origin) -> None:
    print("  ".join(f"{k}={v}" for k, v in o.row.items()))
    print(f"  silver    {o.file}")
    print(f"  written   snapshot {o.written} ({o.written_op})")
    if o.ingested is None:
        print(
            "  origin    not recorded (written before ingest ids, then compacted); "
            f"`homelake rebuild {dataset}` adds it"
        )
        return
    print(
        f"  ingested  snapshot {o.ingested} (append), {o.ingested_at.astimezone():%Y-%m-%d %H:%M}"
    )
    if o.bronze:
        print(f"  bronze    {o.bronze}")
    else:
        print("  bronze    none: database source, rows were read from the live table")
    item = o.item or "original item not recorded (ingested before ingest ids)"
    print(f"  source    {o.source} ({o.kind})  {item}")


def cmd_rebuild(args) -> int:
    catalog, store = _open()
    if catalog.layer(args.dataset) == "gold":
        return _gold_build(args, args.dataset, None)

    if catalog.layer(args.dataset) == Layer.BRONZE.value:
        raise ValueError(f"{args.dataset} is lazy (bronze only): `homelake promote {args.dataset}`")

    res = rebuild(connect(s3=uses_s3(store.location)), catalog, store, args.dataset)
    print(
        f"{args.dataset}: replayed {res.items} bronze item(s) -> {res.files} file(s), "
        f"{res.rows} rows (was {res.rows_before}), snapshot {res.snapshot_id}"
    )
    return 0


def cmd_promote(args) -> int:
    """Native auto/lazy datasets read often enough -> Parquet (ingestion.promotion)."""
    catalog, store = _open()
    specs = load_sources(args.config)
    con = connect(s3=uses_s3(store.location, *(s.uri for s in specs)))
    if args.dataset:
        promoted = catalog.promoted()
        spec = next(
            (s for s in specs if s.dataset == args.dataset and native(s, catalog, promoted)),
            None,
        )
        if spec is None:
            raise ValueError(f"{args.dataset}: no auto/lazy source still read natively")
        promote(con, catalog, store, specs, spec)
        print(f"{args.dataset}: promoted ({spec.mode})")
        return 0
    done = promote_hot(
        con,
        catalog,
        store,
        specs,
        on_promote=lambda p: print(
            f"{p.dataset}: promoted ({p.mode}), {p.reads:.1f} reads >= {p.threshold}"
        ),
    )
    if not done:
        print("nothing to promote")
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
        f"(retention {retention} s; orphans older than {max(retention, ORPHAN_MIN_AGE_S)} s)"
    )
    return 0


def cmd_gold(args) -> int:
    if args.name:
        return _gold_build(args, args.name, args.query)
    catalog, _ = _open()
    names = gold.gold_datasets(catalog)
    if args.stale:
        # Dependencies first; each is checked right before its turn, so a gold dataset
        # over one refreshed in this pass is seen as stale too.
        todo = []
        for name in gold.refresh_order(catalog, names):
            if gold.stale(catalog, name):
                _gold_build(args, name, None)
                todo.append(name)
        if not todo:
            print("every gold dataset is up to date")
        return 0
    for name in names:
        changed = gold.stale(catalog, name)
        status = (
            "stale: "
            + ", ".join(
                f"{ds} {a}->{b if b is not None else 'gone'}"
                for ds, (a, b) in sorted(changed.items())
            )
            if changed
            else "fresh"
        )
        print(f"{name:20} {status:30} {gold.definition(catalog, name)}")
    return 0


def _gold_build(args, name: str, query: str | None) -> int:
    qs = _query_service(args)
    res = gold.build(qs, name, query)
    _warn_skipped(qs)
    pins = [f"{ds}@{s}" for ds, s in sorted(res.inputs.items())] + [
        f"{src} (live)" for src in res.federated
    ]
    pins = ", ".join(pins) or "no lake dataset"
    print(f"gold {res.name}: {res.rows} rows, snapshot {res.snapshot_id} (from {pins})")
    return 0


def cmd_studio(args) -> int:
    import os
    import subprocess
    from pathlib import Path

    app = Path(__file__).with_name("studio.py")
    # localhost only: the SQL editor can read and write files on this machine
    # light theme by default (the viewer can still switch it in the app's settings)
    cmd = [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        str(app),
        "--server.address",
        "localhost",
        "--theme.base",
        "light",
    ]
    return subprocess.call(cmd, env={**os.environ, "HOMELAKE_CONFIG": args.config})


COMMANDS = {
    "init": cmd_init,
    "sources": cmd_sources,
    "ingest": cmd_ingest,
    "sql": cmd_sql,
    "shell": cmd_shell,
    "history": cmd_history,
    "why": cmd_why,
    "rebuild": cmd_rebuild,
    "promote": cmd_promote,
    "monitor": cmd_monitor,
    "source": cmd_source,
    "compact": cmd_compact,
    "gc": cmd_gc,
    "gold": cmd_gold,
    "studio": cmd_studio,
    "reset": cmd_reset,
}


# ---- helpers -----------------------------------------------------------------


def _query_service(args) -> QueryService:
    federated: list[SourceSpec] = []
    try:
        federated = [s for s in load_sources(args.config) if s.mode in ("federate", "auto")]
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
    if catalog.layer(dataset) == "gold":
        raise ValueError(f"'{dataset}' is a gold dataset; a source cannot feed it")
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


def _ingested(res) -> str:
    snap = f"snapshot {res.snapshot_id}" if res.snapshot_id else "not committed"
    return f"{res.decision.value:10} {res.rows:>8} rows  {snap:14}"


def _sample(spec: SourceSpec) -> str:
    """Read one item before writing the declaration, so a wrong path, URL or format
    fails now instead of at the next ingest. Returns one line saying what it read."""
    options = {k: v for k, v in spec.options.items() if k != "partition_by"}
    connector = connector_for(dataclasses.replace(spec, options=options))
    try:
        items = connector.discover()
        if not items:
            return f"warning: nothing matches {spec.uri} yet; the source is added anyway"
        rel = connector.relation(connect(s3=uses_s3(spec.uri)), items[0])
        cols = ", ".join(f"{c} {t}" for c, t in zip(rel.columns, rel.types, strict=True))
    except Exception as e:  # any reader error means a bad declaration
        raise ValueError(
            f"could not read {spec.uri} as {spec.kind}: {str(e).splitlines()[0]} "
            "(fix it, or add with --no-check)"
        ) from e
    return f"{len(items)} item(s), e.g. {items[0].key}: {cols}"


def _kb(n: int) -> str:
    return f"{n / 1024:.1f} KB"


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


if __name__ == "__main__":
    raise SystemExit(main())
