"""E6 Compaction vs DuckLake: the E3 small-file workload, compacted by our compactor
and by DuckLake's ducklake_merge_adjacent_files, same files and target size.

    uv run python experiments/e6_ducklake.py                    # 10k files
    uv run python experiments/e6_ducklake.py --files 2000

Both lakes get the same N small Parquet files (one template, not partitioned),
registered 100 files per snapshot, with their catalog in PostgreSQL. Per system:
file count before/after, compaction time, and query latency before/after:
  exec_ms  the query on an open session (HomeLake: views already over the snapshot;
           DuckLake: the attached catalog), so file count is all that differs
  e2e_ms   HomeLake only: QueryService.sql (catalog read, lease, view, execution)
Needs the ducklake and postgres DuckDB extensions (INSTALL once, with network).

Writes experiments/results/e6_ducklake.csv.
"""

from __future__ import annotations

import argparse
import shutil
import time

import common
import duckdb
import psycopg
from e3_small_files import CHECK, QUERIES

from homelake.compaction.compactor import MB, Compactor
from homelake.config import settings
from homelake.query import QueryService

DB = "homelake_exp_e6"


def exec_latency(con: duckdb.DuckDBPyConnection, ds: str, repeats: int) -> dict[str, float]:
    out = {}
    for name, q in QUERIES.items():
        sql = q.format(ds=ds)
        out[f"{name}_exec_ms"] = common.p(
            common.timed(lambda sql=sql: con.sql(sql).fetchall(), repeats), 50
        )
    return out


def homelake(args, tpl) -> list[dict]:
    cat = common.catalog(DB)
    store = common.load_lake(cat, "e6-homelake", {"events": tpl})
    qs = QueryService(cat, store)
    rows, expected = [], None
    for phase in ("before", "after"):
        compact_s = 0.0
        if phase == "after":
            t0 = time.perf_counter()
            Compactor(cat, store, settings, policy="baseline").run_once(["events"])
            compact_s = time.perf_counter() - t0
        result = qs.sql(CHECK.format(ds="events")).to_pylist()
        expected = expected or result
        assert result == expected, "compaction changed the result"
        with qs.session(only={"events"}) as con:
            lat = exec_latency(con, "events", args.repeats)
        e2e = common.p(
            common.timed(lambda: qs.sql(QUERIES["scan"].format(ds="events")), args.repeats), 50
        )
        rows.append(
            {
                "system": "homelake",
                "phase": phase,
                "files": len(cat.snapshot("events").files),
                "compact_s": round(compact_s, 2),
                **{k: round(v, 1) for k, v in lat.items()},
                "scan_e2e_ms": round(e2e, 1),
            }
        )
    return rows


def ducklake(args, tpl) -> list[dict]:
    tdir, entries = tpl
    common.catalog(DB)  # (re)creates the database; DuckLake's tables live beside hl.*
    with psycopg.connect(common.EXP_DSN.rsplit("/", 1)[0] + "/" + DB, autocommit=True) as pg:
        pg.execute("DROP SCHEMA IF EXISTS dl CASCADE")
        pg.execute("CREATE SCHEMA dl")
    root = common.EXP_DIR / "e6-ducklake"
    shutil.rmtree(root, ignore_errors=True)
    shutil.copytree(tdir / "silver", root / "silver")  # merge deletes inputs: copy the template
    files = [str(root / e["path"]) for e in entries]

    con = duckdb.connect()
    con.execute("LOAD ducklake")
    dsn = common.EXP_DSN.rsplit("/", 1)[0].removeprefix("postgresql://")
    user, _, host = dsn.partition("@")
    user, _, password = user.partition(":")
    host, _, port = host.partition(":")
    con.execute(
        f"ATTACH 'ducklake:postgres:dbname={DB} host={host} port={port or 5432} "
        f"user={user} password={password}' AS lake "
        f"(DATA_PATH '{root / 'data'}/', METADATA_SCHEMA 'dl')"
    )
    con.execute(f"CALL lake.set_option('target_file_size', '{settings.target_file_mb}MB')")
    cols = ", ".join(f"{c} {t}" for c, t in common.EVENTS_SCHEMA)
    con.execute(f"CREATE TABLE lake.events ({cols})")
    for i in range(0, len(files), 100):  # 100 files per snapshot, as load_lake commits
        con.execute("CALL ducklake_add_data_files('lake', 'events', ?)", [files[i : i + 100]])

    def count() -> int:
        ((n,),) = con.sql("SELECT count(*) FROM ducklake_list_files('lake', 'events')").fetchall()
        return n

    rows, expected = [], None
    for phase in ("before", "after"):
        compact_s = 0.0
        if phase == "after":
            t0 = time.perf_counter()
            con.sql("SELECT * FROM ducklake_merge_adjacent_files('lake')").fetchall()
            compact_s = time.perf_counter() - t0
        result = con.sql(CHECK.format(ds="lake.events")).fetchall()
        expected = expected or result
        assert result == expected, "merge changed the result"
        lat = exec_latency(con, "lake.events", args.repeats)
        rows.append(
            {
                "system": "ducklake",
                "phase": phase,
                "files": count(),
                "compact_s": round(compact_s, 2),
                **{k: round(v, 1) for k, v in lat.items()},
                "scan_e2e_ms": None,
            }
        )
    return rows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--files", type=int, default=10_000)
    ap.add_argument("--rows", type=int, default=200, help="rows per small file")
    ap.add_argument("--repeats", type=int, default=10)
    args = ap.parse_args()
    tpl = common.template("flat", args.files, args.rows, partitioned=False)
    mb = round(sum(e["size"] for e in tpl[1]) / MB, 1)
    print(f"- {args.files} files, {mb} MB, target {settings.target_file_mb} MB")
    rows = homelake(args, tpl) + ducklake(args, tpl)
    print(common.table(rows))
    print("->", common.write_csv("e6_ducklake.csv", rows))


if __name__ == "__main__":
    main()
