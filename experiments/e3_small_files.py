"""E3 Small files: query latency and file count before/after compaction, target sweep,
and workload-aware vs baseline policy under a per-cycle throttle.

    uv run python experiments/e3_small_files.py                 # 10k files, all parts
    uv run python experiments/e3_small_files.py --files 2000 --parts sweep

Parts:
  sweep   one lake of N small files, compacted with each target size (and not at all):
          files after, compaction time, latency of 4 queries (session prep + execution)
  policy  two datasets (hot: queried, cold: never queried, slightly more small files),
          one compaction cycle with a budget for half of the input: which one gets
          compacted, and what it does to the latency of the queries that matter

Writes experiments/results/e3_sweep.csv and e3_policy.csv; with STORE=s3,
e3_sweep_s3.csv and e3_policy_s3.csv.
"""

from __future__ import annotations

import argparse
import dataclasses
import time
from functools import partial

import common

from homelake.compaction.compactor import MB, Compactor
from homelake.config import settings
from homelake.query import QueryService

QUERIES = {
    "scan": "SELECT count(*), sum(value) FROM {ds}",
    "group": "SELECT device, avg(value) FROM {ds} GROUP BY device",
    "point": "SELECT * FROM {ds} WHERE id = 123457",
    "room": "SELECT avg(value) FROM {ds} WHERE room = 'kitchen'",
}
# Exact (no float summation order): the same rows before and after compaction.
CHECK = "SELECT count(*), sum(id), sum(value::DECIMAL(12, 2)) FROM {ds}"


def latency(qs: QueryService, ds: str, repeats: int) -> dict[str, float]:
    """Median end-to-end latency per query (`QueryService.sql`: catalog read, lease,
    view over the snapshot's files, execution), plus execution alone for `scan`."""
    out = {}
    for name, q in QUERIES.items():
        sql = q.format(ds=ds)
        out[f"{name}_ms"] = common.p(common.timed(lambda sql=sql: qs.sql(sql), repeats), 50)
    with qs.session(only={ds}) as con:
        sql = QUERIES["scan"].format(ds=ds)
        exec_ms = common.timed(lambda: con.sql(sql).fetchall(), repeats)
    out["scan_exec_ms"] = common.p(exec_ms, 50)
    return out


def sweep(args, cat) -> list[dict]:
    tpl = common.template("events", args.files, args.rows, partitioned=True)
    rows, expected = [], None
    for target in [None, *args.targets]:
        label = "none" if target is None else f"{target}MB"
        print(f"- sweep: target {label}")
        store = common.load_lake(cat, f"e3-{label}", {"events": tpl})
        qs = QueryService(cat, store)
        before = cat.snapshot("events")
        compact_s, res = 0.0, None
        if target is not None:
            s = dataclasses.replace(settings, target_file_mb=target)
            t0 = time.perf_counter()
            (res,) = Compactor(cat, store, s, policy="baseline").run_once(["events"])
            compact_s = time.perf_counter() - t0
        after = cat.snapshot("events")
        result = qs.sql(CHECK.format(ds="events")).to_pylist()
        expected = expected or result
        assert result == expected, f"{label}: query result changed by compaction"
        sizes = [f.size_bytes for f in after.files]
        rows.append(
            {
                "target_mb": label,
                "files_before": len(before.files),
                "files_after": len(after.files),
                "mb_total": round(sum(sizes) / MB, 2),
                "avg_file_kb": round(sum(sizes) / len(sizes) / 1024, 1),
                "compact_s": round(compact_s, 2),
                "rewritten_mb": round(res.bytes_before / MB, 2) if res else 0,
                **{k: round(v, 1) for k, v in latency(qs, "events", args.repeats).items()},
            }
        )
    return rows


def policy(args, cat) -> list[dict]:
    """Same bytes, same budget, one cycle: who gets compacted first?

    hot  = the dataset users query (reads recorded by QueryService)
    cold = never queried, but ~10% more small files: the baseline (small files
           only) ranks it first; the workload-aware score ranks `hot` first.
    """
    n_hot = args.files // 2
    n_cold = int(n_hot * 1.1)
    hot_dir, hot = common.template("hot", n_hot, args.rows, partitioned=True)
    cold_dir, cold = common.template("cold", n_cold, args.rows, partitioned=True)
    budget_mb = max(1, round(sum(e["size"] for e in hot + cold) / 2 / MB))
    rows = []
    for pol in ("baseline", "workload"):
        print(f"- policy: {pol} (budget {budget_mb} MB per cycle)")
        store = common.load_lake(
            cat, f"e3-policy-{pol}", {"hot": (hot_dir, hot), "cold": (cold_dir, cold)}
        )
        qs = QueryService(cat, store)
        hot_sql = QUERIES["scan"].format(ds="hot")
        before = common.p(common.timed(partial(qs.sql, hot_sql), args.repeats), 50)  # = reads
        results = Compactor(cat, store, settings, policy=pol, max_mb=budget_mb).run_once()
        after = common.p(common.timed(partial(qs.sql, hot_sql), args.repeats), 50)
        by_ds = {r.dataset: r for r in results}
        rows.append(
            {
                "policy": pol,
                "budget_mb": budget_mb,
                "hot_files": f"{len(hot)} -> {len(cat.snapshot('hot').files)}",
                "cold_files": f"{len(cold)} -> {len(cat.snapshot('cold').files)}",
                "hot_bins_done": by_ds["hot"].outputs,
                "cold_bins_done": by_ds["cold"].outputs,
                "hot_scan_before_ms": round(before, 1),
                "hot_scan_after_ms": round(after, 1),
            }
        )
    return rows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--files", type=int, default=10_000)
    ap.add_argument("--rows", type=int, default=200, help="rows per small file")
    ap.add_argument("--repeats", type=int, default=10)
    ap.add_argument("--targets", default="1,4,16,64,128", help="target sizes (MB) to sweep")
    ap.add_argument("--parts", default="sweep,policy")
    args = ap.parse_args()
    args.targets = [int(t) for t in args.targets.split(",")]
    parts = args.parts.split(",")
    cat = common.catalog()

    if "sweep" in parts:
        rows = sweep(args, cat)
        print(common.table(rows))
        print("->", common.write_csv("e3_sweep.csv", rows))
    if "policy" in parts:
        rows = policy(args, cat)
        print(common.table(rows))
        print("->", common.write_csv("e3_policy.csv", rows))


if __name__ == "__main__":
    main()
