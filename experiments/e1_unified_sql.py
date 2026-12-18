"""E1 Unified SQL: one query over every source format, federated (read in place) vs
ingested (Parquet in the lake).

    uv run python experiments/e1_unified_sql.py
    uv run python experiments/e1_unified_sql.py --sizes 10000,100000 --repeats 5

A small smart home, one source per format:

  readings     JSON (N files)   device_id, ts, wh          <- grows in the scale part
  devices      CSV              device_id, room, owner_id
  tariffs      Parquet          hour, cents
  owners       PostgreSQL       owner_id, name
  rooms        Excel           room, floor
  alerts       XML              device_id, level
  maintenance  Avro             device_id, serviced
  firmware     ORC              device_id, version
  manuals      PDF              file, page, text (one page per device)

Parts:
  formats  one query joining all 9 sources: federated and ingested give the same rows
  scale    energy cost per owner (readings JSON x devices CSV x tariffs Parquet x
           owners PostgreSQL) as readings grow: latency federated vs ingested, the
           one-off ingestion cost, and after how many queries ingesting pays off

APIs are left out (network latency would dominate and is not reproducible); see the
README's federated API example.

Writes experiments/results/e1_formats.csv and e1_scale.csv.
"""

from __future__ import annotations

import argparse
import math
import shutil
import sys
import time
from functools import partial
from pathlib import Path

import common
import duckdb
import openpyxl
import psycopg
import pyarrow as pa
import pyarrow.orc

from homelake.connectors import connector_for
from homelake.ingestion import ingest_item
from homelake.models import SourceSpec
from homelake.query import QueryService
from homelake.storage import connect, uses_s3

sys.path.insert(0, str(common.ROOT / "tests"))
from test_connectors import minimal_pdf  # tests/ is not a package

DEVICES, OWNERS, ROOMS = 40, 5, ["kitchen", "bath", "living", "bedroom"]
PG_DB = "homelake_exp_e1_src"  # the "operational" database a federated query reads

# Readings are integers (Wh, cents): sums are exact, so both modes must match exactly.
SCALE_SQL = """
SELECT o.name, d.room, count(*) AS n, sum(r.wh * t.cents) AS cost
FROM readings r
JOIN devices d ON d.device_id = r.device_id
JOIN tariffs t ON t.hour = hour(r.ts)
JOIN {owners} o ON o.owner_id = d.owner_id
GROUP BY ALL ORDER BY ALL
"""

FORMATS_SQL = """
SELECT o.name, d.room, rm.floor, f.version, m.serviced, a.level,
       count(DISTINCT r.device_id) AS devices, sum(r.wh * t.cents) AS cost,
       count(DISTINCT mn.page) AS manual_pages
FROM readings r
JOIN devices d ON d.device_id = r.device_id
JOIN tariffs t ON t.hour = hour(r.ts)
JOIN {owners} o ON o.owner_id = d.owner_id
JOIN rooms rm ON rm.room = d.room
JOIN firmware f ON f.device_id = d.device_id
JOIN maintenance m ON m.device_id = d.device_id
LEFT JOIN alerts a ON a.device_id = d.device_id
JOIN manuals mn ON regexp_extract(mn.text, 'dev-[0-9]+') = d.device_id
GROUP BY ALL ORDER BY ALL
"""

# source name -> (connector kind, file name or None for PostgreSQL, extra options)
SOURCES = {
    "readings": ("json", "readings/*.json", {}),
    "devices": ("csv", "devices.csv", {}),
    "tariffs": ("parquet", "tariffs.parquet", {}),
    "owners": ("postgres", None, {"tables": ["public.owners"]}),
    "rooms": ("excel", "rooms.xlsx", {}),
    "alerts": ("xml", "alerts.xml", {"record_tag": "alert"}),
    "maintenance": ("avro", "maintenance.avro", {}),
    "firmware": ("orc", "firmware.orc", {}),
    "manuals": ("pdf", "manuals.pdf", {}),
}


def pg_dsn(db: str) -> str:
    return common.EXP_DSN.rsplit("/", 1)[0] + "/" + db


def write_sources(src: Path, readings: int, files: int) -> None:
    """Every source of the smart home, `readings` rows of readings in `files` JSON files."""
    shutil.rmtree(src, ignore_errors=True)
    (src / "readings").mkdir(parents=True)
    con = duckdb.connect()
    dev = f"'dev-' || (i % {DEVICES})"
    per = math.ceil(readings / files)
    for k in range(files):
        lo, hi = k * per, min(readings, (k + 1) * per)
        con.execute(
            f"COPY (SELECT {dev} AS device_id, TIMESTAMP '2026-01-01' + to_minutes(i) AS ts, "
            f"(hash(i) % 900 + 100)::INTEGER AS wh FROM range({lo}, {hi}) t(i)) "
            f"TO '{src}/readings/part-{k:04d}.json' (FORMAT json)"
        )
    rooms = ", ".join(f"'{r}'" for r in ROOMS)
    con.execute(
        f"COPY (SELECT 'dev-' || i AS device_id, ([{rooms}])[(i % 4) + 1] AS room, "
        f"i % {OWNERS} AS owner_id FROM range({DEVICES}) t(i)) TO '{src}/devices.csv'"
    )
    con.execute(
        "COPY (SELECT h::INTEGER AS hour, (CASE WHEN h BETWEEN 8 AND 21 THEN 25 ELSE 12 END)"
        f"::INTEGER AS cents FROM range(24) t(h)) TO '{src}/tariffs.parquet' (FORMAT parquet)"
    )
    con.execute(
        "COPY (SELECT 'dev-' || i AS device_id, DATE '2026-01-01' + (i % 30)::INTEGER AS serviced "
        f"FROM range({DEVICES}) t(i)) TO '{src}/maintenance.avro' (FORMAT avro)"
    )
    pyarrow.orc.write_table(
        pa.table(
            {
                "device_id": [f"dev-{i}" for i in range(DEVICES)],
                "version": [f"1.{i % 3}" for i in range(DEVICES)],
            }
        ),
        str(src / "firmware.orc"),
    )
    wb = openpyxl.Workbook()
    wb.active.append(["room", "floor"])
    for i, r in enumerate(ROOMS):
        wb.active.append([r, i % 2])
    wb.save(src / "rooms.xlsx")
    alerts = "".join(
        f'<alert device_id="dev-{i}"><level>{"high" if i % 2 else "low"}</level></alert>'
        for i in range(0, DEVICES, 3)
    )
    (src / "alerts.xml").write_text(f'<?xml version="1.0"?><alerts>{alerts}</alerts>')
    (src / "manuals.pdf").write_bytes(
        minimal_pdf([f"Manual for dev-{i}, model HL{i % 4}" for i in range(DEVICES)])
    )

    with psycopg.connect(common.DEV_DSN, autocommit=True) as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (PG_DB,)).fetchone():
            conn.execute(f'CREATE DATABASE "{PG_DB}"')
    with psycopg.connect(pg_dsn(PG_DB)) as conn:
        conn.execute("DROP TABLE IF EXISTS owners")
        conn.execute("CREATE TABLE owners (owner_id INTEGER PRIMARY KEY, name TEXT)")
        conn.cursor().executemany(
            "INSERT INTO owners VALUES (%s, %s)", [(i, f"owner-{i}") for i in range(OWNERS)]
        )


def specs(src: Path, names: list[str], mode: str) -> list[SourceSpec]:
    out = []
    for name in names:
        kind, file, opts = SOURCES[name]
        # Federated PostgreSQL is ATTACHed under the source name: crm.public.owners.
        sname = "crm" if kind == "postgres" and mode in ("federate", "auto") else name
        uri = pg_dsn(PG_DB) if file is None else str(src / file)
        out.append(SourceSpec(sname, kind, uri, opts, mode=mode, dataset=name))
    return out


def ingest(cat, store, specs_: list[SourceSpec]) -> float:
    """Ingest every item of every source; seconds taken."""
    con = connect(s3=uses_s3(store.location))
    t0 = time.perf_counter()
    for spec in specs_:
        conn = connector_for(spec)
        for item in conn.discover():
            ingest_item(con, cat, store, conn, spec.dataset, item)
    return time.perf_counter() - t0


def run_both(args, cat, names, readings, sql) -> dict:
    """Same sources federated and ingested: median latency and identical rows."""
    src = common.EXP_DIR / "e1-src"
    write_sources(src, readings, args.files)
    store = common.fresh_lake(cat, f"e1-{readings}")
    fed = QueryService(cat, store, federated=specs(src, names, "federate"))
    fed_sql = sql.format(owners="crm.public.owners")
    fed_rows = fed.sql(fed_sql).to_pylist()
    fed_ms = common.p(common.timed(partial(fed.sql, fed_sql), args.repeats), 50)

    ingest_s = ingest(cat, store, specs(src, names, "ingest"))
    ing = QueryService(cat, store)
    ing_sql = sql.format(owners="owners")
    ing_rows = ing.sql(ing_sql).to_pylist()
    ing_ms = common.p(common.timed(partial(ing.sql, ing_sql), args.repeats), 50)
    assert fed_rows == ing_rows, f"{readings} rows: federated and ingested results differ"
    saved = fed_ms - ing_ms
    return {
        "readings": readings,
        "sources": len(names),
        "result_rows": len(ing_rows),
        "same_result": fed_rows == ing_rows,
        "federated_ms": round(fed_ms, 1),
        "ingested_ms": round(ing_ms, 1),
        "speedup": round(fed_ms / ing_ms, 1),
        "ingest_s": round(ingest_s, 2),
        "breakeven_queries": math.ceil(ingest_s * 1000 / saved) if saved > 0 else None,
        "repeats": args.repeats,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--sizes", default="10000,100000,1000000", help="readings rows (scale)")
    ap.add_argument("--files", type=int, default=20, help="JSON files the readings arrive in")
    ap.add_argument("--repeats", type=int, default=10)
    ap.add_argument("--parts", default="formats,scale")
    args = ap.parse_args()
    parts = args.parts.split(",")
    cat = common.catalog("homelake_exp_e1")

    if "formats" in parts:
        print(f"- formats: {len(SOURCES)} sources, one query")
        row = run_both(args, cat, list(SOURCES), 10_000, FORMATS_SQL)
        kinds = {n: SOURCES[n][0] for n in SOURCES}
        rows = [{**row, "formats": " ".join(kinds.values())}]
        print(common.table(rows))
        print("->", common.write_csv("e1_formats.csv", rows))
    if "scale" in parts:
        rows = []
        for n in (int(s) for s in args.sizes.split(",")):
            print(f"- scale: {n} readings")
            rows.append(
                run_both(args, cat, ["readings", "devices", "tariffs", "owners"], n, SCALE_SQL)
            )
        print(common.table(rows))
        print("->", common.write_csv("e1_scale.csv", rows))


if __name__ == "__main__":
    main()
