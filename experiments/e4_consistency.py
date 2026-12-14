"""E4 Consistency: queries keep running, and stay correct, while the lake changes under them.

    uv run python experiments/e4_consistency.py                     # 120 s per mode
    uv run python experiments/e4_consistency.py --seconds 10 --readers 8

For `--seconds`, at the same time on one dataset of small files:
  readers    R threads, each in a loop: open a session, run CHECK, wait --hold-ms
             (a longer query, or a dashboard running several), run CHECK again
  appender   ingests a new batch (4 small files, one per partition) every 0.2 s
  compactor  a throttled compaction cycle every 0.2 s (rebases on the appends)
  gc         deletes tombstoned files with retention 0 every 0.2 s (worst case)

A result is correct if it is a state the dataset really had: ids are 0..n-1 with no
gap, so (count, sum(id)) must be (n, n(n-1)/2) for an n some commit produced. Both
runs in one session must agree (repeatable read on the pinned snapshot).

Modes:
  leases     HomeLake as built: a session holds a read lease, GC skips its files
  no-leases  ablation: leases disabled, GC trusts retention alone (0 s here)

If a thread dies, the run stops and the script fails without writing results: "0 errors"
means nothing when the appender or the compactor was not running.

Writes experiments/results/e4_summary.csv and e4_timeline.csv (one row per query);
with STORE=s3, e4_summary_s3.csv and e4_timeline_s3.csv.
"""

from __future__ import annotations

import argparse
import threading
import time
import uuid
from dataclasses import dataclass, field

import common
import duckdb

from homelake.compaction.compactor import Compactor
from homelake.compaction.gc import collect
from homelake.config import settings
from homelake.ingestion.pipeline import _commit_append, write_files
from homelake.query import QueryService
from homelake.storage import connect, uses_s3

CHECK = "SELECT count(*), sum(id) FROM events"
PERIOD_S = 0.2


@dataclass
class Run:
    stop: threading.Event = field(default_factory=threading.Event)
    lock: threading.Lock = field(default_factory=threading.Lock)
    counts: set[int] = field(default_factory=set)  # row counts some commit produced
    queries: list[dict] = field(default_factory=list)
    appends: int = 0
    compactions: int = 0
    compact_errors: int = 0
    files_compacted: int = 0
    gc_deleted: int = 0
    crashes: list[tuple[str, Exception]] = field(default_factory=list)  # threads that died


def guarded(run: Run, fn, *args) -> None:
    """Thread body: record an unexpected exception and stop the run."""
    try:
        fn(*args)
    except Exception as e:  # noqa: BLE001 - re-raised by one_mode, in the main thread
        with run.lock:
            run.crashes.append((fn.__name__, e))
        run.stop.set()


def reader(qs: QueryService, run: Run, t0: float, rid: int, hold_s: float) -> None:
    while not run.stop.is_set():
        start = time.perf_counter()
        row = {"t_s": round(start - t0, 3), "reader": rid, "ms": 0.0, "rows": None, "error": ""}
        try:
            with qs.session(only={"events"}) as con:
                first = con.sql(CHECK).fetchall()[0]
                time.sleep(hold_s)
                second = con.sql(CHECK).fetchall()[0]
            row["rows"] = first[0]
            if first != second:
                row["error"] = f"session not repeatable: {first} then {second}"
            elif first[1] != first[0] * (first[0] - 1) // 2:
                row["error"] = f"torn read: {first}"
        except duckdb.Error as e:
            row["error"] = f"{type(e).__name__}: {str(e).splitlines()[0][:120]}"
        row["ms"] = round((time.perf_counter() - start) * 1000, 1)
        with run.lock:
            run.queries.append(row)


def appender(cat, store, run: Run, next_id: int, rows: int) -> None:
    con = connect(s3=uses_s3(store.location))
    version, schema = cat.current_schema("events")
    while not run.stop.wait(PERIOD_S):
        rel = con.sql(common.events_select(next_id, rows))
        files = write_files(con, store, "events", rel, dict(schema), ["room"], version)
        _commit_append(cat, "events", files, {"experiment": "e4"})
        next_id += rows
        with run.lock:
            run.counts.add(next_id)
            run.appends += 1


def compactor(cat, store, run: Run, max_mb: int) -> None:
    comp = Compactor(cat, store, settings, policy="baseline", max_mb=max_mb)
    while not run.stop.wait(PERIOD_S):
        (res,) = comp.run_once(["events"])
        with run.lock:
            run.compactions += res.snapshot_id is not None
            run.compact_errors += res.error is not None
            run.files_compacted += res.inputs


def gc(cat, store, run: Run) -> None:
    while not run.stop.wait(PERIOD_S):
        res = collect(cat, store, retention_s=0)
        with run.lock:
            run.gc_deleted += len(res.tombstoned)


def one_mode(args, mode: str, tpl) -> tuple[dict, list[dict]]:
    cat = common.catalog("homelake_exp_e4")
    store = common.load_lake(cat, f"e4-{mode}", {"events": tpl})
    if mode == "no-leases":
        cat.acquire_lease = lambda *a, **k: uuid.uuid4()  # nothing recorded: GC sees no reader
        cat.lease_current = lambda ds, *a, **k: (uuid.uuid4(), cat.current_snapshot_id(ds))
        cat.release_lease = lambda *a, **k: None
    run = Run(counts={args.files * args.rows})
    qs_files_before = len(cat.snapshot("events").files)
    t0 = time.perf_counter()
    threads = [
        threading.Thread(
            target=guarded,
            args=(run, reader, QueryService(cat, store), run, t0, i, args.hold_ms / 1000),
        )
        for i in range(args.readers)
    ]
    threads += [
        threading.Thread(target=guarded, args=(run, fn, cat, store, run, *extra))
        for fn, *extra in (
            (appender, args.files * args.rows, 50),
            (compactor, args.max_mb),
            (gc,),
        )
    ]
    for t in threads:
        t.start()
    run.stop.wait(args.seconds)  # returns early if a thread dies
    run.stop.set()
    for t in threads:
        t.join()
    if run.crashes:
        names = ", ".join(name for name, _ in run.crashes)
        raise RuntimeError(f"{mode}: thread died: {names}") from run.crashes[0][1]

    for q in run.queries:  # a count no commit produced = a state that never existed
        if not q["error"] and q["rows"] not in run.counts:
            q["error"] = f"phantom state: {q['rows']} rows"
    ok = [q["ms"] for q in run.queries if not q["error"]]
    errors = [q["error"] for q in run.queries if q["error"]]
    tenth = max(1, len(run.queries) // 10)
    summary = {
        "mode": mode,
        "seconds": args.seconds,
        "readers": args.readers,
        "hold_ms": args.hold_ms,
        "queries": len(run.queries),
        "errors": len(errors),
        "error_rate_pct": round(100 * len(errors) / max(1, len(run.queries)), 2),
        "appends": run.appends,
        "compactions": run.compactions,
        "compact_conflicts": run.compact_errors,
        "files_compacted": run.files_compacted,
        "gc_deleted": run.gc_deleted,
        "files_start": qs_files_before,
        "files_end": len(cat.snapshot("events").files),
        "p50_ms": round(common.p(ok, 50), 1) if ok else None,
        "p95_ms": round(common.p(ok, 95), 1) if ok else None,
        "first10pct_ms": round(sum(q["ms"] for q in run.queries[:tenth]) / tenth, 1),
        "last10pct_ms": round(sum(q["ms"] for q in run.queries[-tenth:]) / tenth, 1),
        "first_error": errors[0] if errors else "",
    }
    return summary, [{"mode": mode, **q} for q in run.queries]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--files", type=int, default=2000, help="small files at the start")
    ap.add_argument("--rows", type=int, default=200, help="rows per small file")
    ap.add_argument("--seconds", type=float, default=120)
    ap.add_argument("--readers", type=int, default=4)
    ap.add_argument("--hold-ms", type=int, default=100, help="pause inside each session")
    ap.add_argument("--max-mb", type=int, default=2, help="compaction budget per cycle")
    ap.add_argument("--modes", default="leases,no-leases")
    args = ap.parse_args()
    tpl = common.template("events", args.files, args.rows, partitioned=True)

    summaries, timeline = [], []
    for mode in args.modes.split(","):
        print(f"- {mode}: {args.seconds:g}s, {args.readers} readers")
        s, rows = one_mode(args, mode, tpl)
        summaries.append(s)
        timeline += rows
    print(common.table([{k: v for k, v in s.items() if k != "first_error"} for s in summaries]))
    for s in summaries:
        if s["first_error"]:
            print(f"  {s['mode']} first error: {s['first_error']}")
    print("->", common.write_csv("e4_summary.csv", summaries))
    print("->", common.write_csv("e4_timeline.csv", timeline))


if __name__ == "__main__":
    main()
