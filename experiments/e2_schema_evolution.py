"""E2 Schema evolution: inject each kind of schema change, one batch at a time, and
check what the platform decided and that queries written for the first schema still run.

    uv run python experiments/e2_schema_evolution.py

One dataset `sensor` (v1: id BIGINT, ts TIMESTAMP, device VARCHAR, value INTEGER),
fed by Parquet batches of --rows rows (Parquet carries exact types: what changes is
what we injected, not a CSV sniffer's guess). Each batch injects one change:

  same          identical schema                        -> accept
  narrow        value SMALLINT (fits in INTEGER)        -> accept, cast on write
  add_column    + battery DOUBLE                        -> evolve (new version)
  widen         value BIGINT                            -> evolve
  reorder       columns in another order                -> accept (no new version)
  drop_column   battery missing                         -> accept (column kept, NULL)
  rename        device -> sensor_id (seen as drop+add)  -> evolve
  incompatible  value BOOLEAN                           -> quarantine (nothing committed)
  to_text       value VARCHAR                           -> quarantine (sum(value) would break)

After every batch: the decision, schema version, visible rows (quarantined batches add
none), each v1 query (ok / error), and time travel to the first snapshot (must still
return exactly what it returned then).

Writes experiments/results/e2_schema.csv.
"""

from __future__ import annotations

import argparse
import shutil
import time

import common
import duckdb

from homelake.connectors import SourceItem, connector_for
from homelake.ingestion import ingest_item
from homelake.models import SourceSpec
from homelake.query import QueryService
from homelake.storage import connect, uses_s3

TS = "TIMESTAMP '2026-01-01' + to_minutes(i) AS ts"
ID, DEV, VAL = "i::BIGINT AS id", "'dev-' || (i % 10) AS device", "(i % 100)::INTEGER AS value"
BAT = "(i % 100) / 100.0 AS battery"

# step -> (expected decision, columns of the batch)
STEPS = {
    "base": ("evolve", [ID, TS, DEV, VAL]),
    "same": ("accept", [ID, TS, DEV, VAL]),
    "narrow": ("accept", [ID, TS, DEV, "(i % 100)::SMALLINT AS value"]),
    "add_column": ("evolve", [ID, TS, DEV, VAL, BAT]),
    "widen": ("evolve", [ID, TS, DEV, "(i % 100)::BIGINT AS value", BAT]),
    "reorder": ("accept", [TS, ID, BAT, DEV, "(i % 100)::BIGINT AS value"]),
    "drop_column": ("accept", [ID, TS, DEV, "(i % 100)::BIGINT AS value"]),
    "rename": ("evolve", [ID, TS, "'dev-' || (i % 10) AS sensor_id", "(i % 100)::BIGINT AS value"]),
    "incompatible": ("quarantine", [ID, TS, DEV, "(i % 2 = 0) AS value"]),
    "to_text": ("quarantine", [ID, TS, DEV, "'v' || (i % 100) AS value"]),
}

# Queries written against v1, run unchanged after every batch.
V1_QUERIES = {
    "q_count": "SELECT count(*) FROM sensor",
    "q_sum_by_device": "SELECT device, sum(value) FROM sensor GROUP BY device ORDER BY device",
    "q_latest": "SELECT max(ts) FROM sensor",
}
TIME_TRAVEL = "SELECT count(*), sum(value) FROM sensor"


def scalar(qs: QueryService, sql: str):
    return qs.sql(sql).columns[0][0].as_py()


def run_query(qs: QueryService, sql: str, as_of=None) -> tuple[bool, str]:
    try:
        qs.sql(sql, as_of)
        return True, ""
    except duckdb.Error as e:
        return False, f"{type(e).__name__}: {str(e).splitlines()[0][:90]}"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--rows", type=int, default=10_000, help="rows per batch")
    args = ap.parse_args()

    cat = common.catalog("homelake_exp_e2")
    store = common.fresh_lake(cat, "e2")
    src = common.EXP_DIR / "e2-src"
    shutil.rmtree(src, ignore_errors=True)
    src.mkdir(parents=True)
    spec = SourceSpec("sensor", "parquet", str(src / "*.parquet"))
    conn = connector_for(spec)
    qs = QueryService(cat, store)
    con = connect(s3=uses_s3(store.location))

    rows, visible, first_snap, first_result = [], 0, None, None
    for n, (step, (expected, cols)) in enumerate(STEPS.items()):
        lo = n * args.rows
        path = src / f"{n:02d}-{step}.parquet"
        con.execute(
            f"COPY (SELECT {', '.join(cols)} FROM range({lo}, {lo + args.rows}) t(i)) "
            f"TO '{path}' (FORMAT parquet)"
        )
        t0 = time.perf_counter()
        res = ingest_item(con, cat, store, conn, "sensor", SourceItem(str(path), ""))
        ingest_ms = (time.perf_counter() - t0) * 1000
        visible += res.rows

        version, schema = cat.current_schema("sensor")
        if first_snap is None:
            first_snap = res.snapshot_id
            first_result = qs.sql(TIME_TRAVEL).to_pylist()
        count = scalar(qs, "SELECT count(*) FROM sensor")
        checks = {name: run_query(qs, sql) for name, sql in V1_QUERIES.items()}
        travel = qs.sql(TIME_TRAVEL, as_of={"sensor": first_snap}).to_pylist()
        quarantined = scalar(qs, "SELECT count(*) FROM hl.quarantine")
        rows.append(
            {
                "step": step,
                "incoming": ", ".join(c.rsplit(" AS ", 1)[1] for c in cols),
                "expected": expected,
                "decision": res.decision.value,
                "as_expected": res.decision.value == expected,
                "schema_version": version,
                "schema": ", ".join(f"{c} {t}" for c, t in schema),
                "rows_visible": count,
                "rows_ok": count == visible,
                **{name: ok for name, (ok, _) in checks.items()},
                "time_travel_ok": travel == first_result,
                "quarantined": quarantined,
                "ingest_ms": round(ingest_ms, 1),
                "error": next((err for ok, err in checks.values() if not ok), ""),
            }
        )

    print(
        common.table(
            [{k: v for k, v in r.items() if k not in ("schema", "incoming", "error")} for r in rows]
        )
    )
    for r in rows:
        if r["error"]:
            print(f"  {r['step']}: {r['error']}")
    print("final schema:", rows[-1]["schema"])
    print("->", common.write_csv("e2_schema.csv", rows))


if __name__ == "__main__":
    main()
