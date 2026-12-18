"""E5 Adaptive materialization: when should native data be converted to Parquet?

    uv run python experiments/e5_adaptive.py
    uv run python experiments/e5_adaptive.py --rows 2000000 --queries 30 --cold 8
    uv run python experiments/e5_adaptive.py --repeats 5

A smart-home workload: one hot dataset the assistant reads all the time (home state)
and a tail of cold datasets read once (a log nobody looks at, a new source). Every
dataset is a folder of CSV files. Four strategies:

  native  federate: every query parses the CSV files (never converts)
  eager   ingest:   convert everything before the first query (Delta-style)
  auto    federate until hot, then ingest (promote_hot after each query)
  lazy    copy to bronze only, read bronze until hot, then rebuild silver

auto/lazy promote at promote_threshold("csv") reads (PROMOTE_READS_CSV, default
PROMOTE_READS). Every step records the query latency and the conversion work done at
that step (ingest, bronze copy, promotion), so the cumulative cost shows which strategy
wins and when: eager pays for the cold tail it never reads again, native pays on every
hot query, the adaptive ones should follow native at first and eager afterwards.

Each repetition runs the four strategies on a fresh lake, in a rotated order so no
strategy always runs first (cold caches). The figure uses the median per query.

Writes experiments/results/e5_adaptive.csv (one row per repeat, strategy and query).
"""

from __future__ import annotations

import argparse
import shutil
import time
from statistics import median

import common
import duckdb

from homelake.connectors import connector_for
from homelake.ingestion import ingest_item
from homelake.ingestion.promotion import promote_hot
from homelake.models import SourceSpec
from homelake.query import QueryService
from homelake.storage import connect, uses_s3

STRATEGIES = {"native": "federate", "eager": "ingest", "auto": "auto", "lazy": "lazy"}


def write_sources(rows: int, files: int, cold: int) -> dict[str, str]:
    """{dataset: glob}: `hot` with `rows` rows, cold_1..cold_N with rows/4 each."""
    src = common.EXP_DIR / "e5_src"
    shutil.rmtree(src, ignore_errors=True)
    con = duckdb.connect()
    out = {}
    for ds, n in [("hot", rows)] + [(f"cold_{i}", rows // 4) for i in range(1, cold + 1)]:
        (src / ds).mkdir(parents=True)
        per = n // files
        for f in range(files):
            sel = common.events_select(f * per, per)
            con.execute(f"COPY ({sel}) TO '{src / ds / f'part_{f}.csv'}' (HEADER)")
        out[ds] = str(src / ds / "*.csv")
    return out


def workload(queries: int, cold: int) -> list[str]:
    """Dataset read by each query: the hot one, with each cold one read once, spread out."""
    seq = ["hot"] * queries
    for i in range(1, cold + 1):
        seq.insert(i * len(seq) // (cold + 1), f"cold_{i}")
    return seq


def ingest_all(cat, store, specs: list[SourceSpec]) -> None:
    con = connect(s3=uses_s3(store.location))
    for spec in specs:
        conn = connector_for(spec)
        for item in conn.discover():
            ingest_item(con, cat, store, conn, spec.dataset, item, lazy=spec.mode == "lazy")


def run(cat, strategy: str, globs: dict[str, str], seq: list[str]) -> list[dict]:
    store = common.fresh_lake(cat, f"e5_{strategy}")
    mode = STRATEGIES[strategy]
    specs = [SourceSpec(ds, "csv", g, {}, mode, ds) for ds, g in globs.items()]
    qs = QueryService(cat, store, [s for s in specs if s.mode in ("federate", "auto")])
    con = connect(s3=uses_s3(store.location))

    t0 = time.perf_counter()
    if mode in ("ingest", "lazy"):  # eager converts, lazy copies to bronze
        ingest_all(cat, store, specs)
    setup_s = time.perf_counter() - t0

    rows, total = [], setup_s
    for i, ds in enumerate(seq, 1):
        t0 = time.perf_counter()
        qs.sql(f"SELECT room, count(*) AS n, avg(value) AS v FROM {ds} GROUP BY room")
        query_s = time.perf_counter() - t0
        t0 = time.perf_counter()
        promoted = []
        if mode in ("auto", "lazy"):
            promoted = [p.dataset for p in promote_hot(con, cat, store, specs)]
        promote_s = time.perf_counter() - t0
        total += query_s + promote_s
        rows.append(
            {
                "strategy": strategy,
                "query": i,
                "dataset": ds,
                "setup_s": round(setup_s if i == 1 else 0, 4),
                "query_ms": round(query_s * 1000, 2),
                "promote_s": round(promote_s, 4),
                "promoted": "+".join(promoted),
                "cumulative_s": round(total, 4),
            }
        )
    return rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=1_000_000)
    ap.add_argument("--files", type=int, default=10)
    ap.add_argument("--queries", type=int, default=20, help="reads of the hot dataset")
    ap.add_argument("--cold", type=int, default=3, help="datasets read only once")
    ap.add_argument("--repeats", type=int, default=5, help="runs per strategy (median)")
    args = ap.parse_args()

    cat = common.catalog("homelake_exp_e5")
    globs = write_sources(args.rows, args.files, args.cold)
    seq = workload(args.queries, args.cold)
    params = {
        "rows": args.rows,
        "files": args.files,
        "queries": args.queries,
        "cold": args.cold,
        "repeats": args.repeats,
    }
    names = list(STRATEGIES)
    out = []
    for rep in range(1, args.repeats + 1):
        k = (rep - 1) % len(names)
        for strategy in names[k:] + names[:k]:
            rows = run(cat, strategy, globs, seq)
            out += [{"repeat": rep, **r, **params} for r in rows]
            print(f"#{rep} {strategy:7} total {rows[-1]['cumulative_s']:7.2f} s", flush=True)
    last = [r for r in out if r["query"] == len(seq)]
    summary = [
        {
            "strategy": s,
            "median_s": round(median(r["cumulative_s"] for r in last if r["strategy"] == s), 2),
            "min_s": min(r["cumulative_s"] for r in last if r["strategy"] == s),
            "max_s": max(r["cumulative_s"] for r in last if r["strategy"] == s),
        }
        for s in names
    ]
    print(common.table(summary))
    print("wrote", common.write_csv("e5_adaptive.csv", out))


if __name__ == "__main__":
    main()
