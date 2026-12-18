"""Smart-home files for demos and manual runs: synthetic, or real with --real.

Experiments E1-E4 do not use this script: they generate their own data, for control.

    uv run python experiments/datagen.py --files 20 --out data/raw/events
    uv run python experiments/datagen.py --files 5 --drift add --out data/raw/events
    uv run python experiments/datagen.py --files 30 --every 2 --out data/raw/events

Each file is one ingestion batch of --rows readings:
    id BIGINT, ts TIMESTAMP, device VARCHAR, room VARCHAR, value BIGINT

Calls are incremental: ids and file numbers continue from the last call on the same
folder (kept in <out>/.datagen-state), so a demo can add files bit by bit. --drift
changes the schema of every file of this call:

  none     the base schema
  add      + battery DOUBLE                  -> evolve (new version)
  widen    value DOUBLE (was BIGINT)         -> evolve
  reorder  same columns, another order       -> accept
  drop     no room column                    -> accept (room NULL for new rows)
  rename   device -> sensor_id               -> evolve (seen as drop + add)
  break    value BOOLEAN                     -> quarantine
  text     value VARCHAR ('v42')             -> quarantine (sum(value) would break)

--every S writes one file every S seconds (watch `homelake monitor` pick them up).

--real downloads real household consumption instead (UCI, CC BY 4.0: G. Hebrail and
A. Berard, https://doi.org/10.24432/C58K54): one house in Sceaux, France, one reading
per minute, Dec 2006 - Nov 2010, ~2.07 M rows, ~20 MB download. It is cleaned (';',
dd/mm/yyyy, '?' -> NULL) but no value is changed, and written to four folders:

  household/household-YYYY-MM.csv  REAL  ts, active_power_kw, voltage, kitchen_wh,
                                         laundry_wh, climate_wh, other_wh (Wh/minute)
  household-meters/meters.csv      REAL  meter -> room, appliances (from the UCI
                                         description of the three sub-meters)
  household-tariffs/tariffs-synthetic.csv
                                   SYNTHETIC  hour -> cents per kWh (illustrative:
                                         peak 08-21h; not a real contract)
  household-daily/meter_daily.parquet
                                   REAL (aggregated)  kWh per day and meter, as an
                                         energy provider's export; federated: it is
                                         already Parquet, so copying it gains little

It also (re)creates home.device_state in PostgreSQL (PG_DSN): SYNTHETIC current
on/off state of the appliances on each real meter, like the database a home
automation hub keeps up to date. It is federated: the hub writes, HomeLake reads in
place. --state only re-randomizes it (no download), to show federated freshness.

other_wh is derived as the UCI description defines it:
active_power_kw * 1000 / 60 - kitchen_wh - laundry_wh - climate_wh.
The real data never gets generated values; generated data only describes it (keyed
by the real meter names and hours), so every join is meaningful and its origin clear.
--real and --state ignore --files, --rows, --format, --drift and --every.

Demo:
    uv run python experiments/datagen.py --files 20 --out data/raw/events
    uv run homelake source add events data/raw/events
    uv run homelake ingest events
    uv run python experiments/datagen.py --files 2 --drift add --out data/raw/events
    uv run homelake ingest events && uv run homelake history events

    uv run python experiments/datagen.py --real          # -> data/raw/household*/
    uv run homelake ingest
    uv run python experiments/datagen.py --state         # appliances change state
"""

from __future__ import annotations

import argparse
import json
import os
import random
import tempfile
import time
import urllib.request
import zipfile
from pathlib import Path

import duckdb
import psycopg

ROOMS = ["kitchen", "bath", "living", "bedroom"]
STATE = ".datagen-state"  # no data extension: `source add` on the folder ignores it

_ROOM = "([" + ", ".join(f"'{r}'" for r in ROOMS) + f"])[(i % {len(ROOMS)}) + 1]"
BASE = {
    "id": "i::BIGINT",
    "ts": "TIMESTAMP '2026-01-01' + to_seconds(i)",
    "device": "'dev-' || (i % 50)",
    "room": _ROOM,
    "value": "(hash(i) % 100)::BIGINT",
}


def columns(drift: str) -> dict[str, str]:
    """Column name -> SQL expression over i, for one kind of schema drift."""
    cols = dict(BASE)
    if drift == "add":
        cols["battery"] = "round((hash(i) % 1000) / 10.0, 1)"
    elif drift == "widen":
        cols["value"] = "(hash(i) % 10000) / 100.0"
    elif drift == "reorder":
        cols = {k: cols[k] for k in ["value", "room", "device", "ts", "id"]}
    elif drift == "drop":
        del cols["room"]
    elif drift == "rename":
        cols = {("sensor_id" if k == "device" else k): v for k, v in cols.items()}
    elif drift == "break":
        cols["value"] = "hash(i) % 2 = 0"
    elif drift == "text":
        cols["value"] = "'v' || (hash(i) % 100)"
    return cols


DRIFTS = ["none", "add", "widen", "reorder", "drop", "rename", "break", "text"]
FORMATS = {"csv": "(FORMAT csv, HEADER)", "json": "(FORMAT json)", "parquet": "(FORMAT parquet)"}


def generate(
    out: Path, files: int, rows: int, fmt: str, drift: str, every: float = 0
) -> list[Path]:
    """Write `files` files to `out`, continuing from the previous call's state."""
    out.mkdir(parents=True, exist_ok=True)
    state_path = out / STATE
    state = json.loads(state_path.read_text()) if state_path.exists() else {"id": 0, "file": 0}
    select = ", ".join(f"{expr} AS {name}" for name, expr in columns(drift).items())
    con = duckdb.connect()
    written = []
    for _ in range(files):
        lo = state["id"]
        tag = "" if drift == "none" else f"-{drift}"
        path = out / f"events-{state['file']:05d}{tag}.{fmt}"
        tmp = path.with_name(f".{path.name}.tmp")  # rename at the end: never half a file
        con.execute(
            f"COPY (SELECT {select} FROM range({lo}, {lo + rows}) t(i)) TO '{tmp}' {FORMATS[fmt]}"
        )
        tmp.rename(path)
        state = {"id": lo + rows, "file": state["file"] + 1}
        state_path.write_text(json.dumps(state))
        written.append(path)
        if every:
            print(f"  {path.name}  ({rows} rows, ids {lo}..{lo + rows - 1})", flush=True)
            time.sleep(every)
    return written


UCI_URL = (
    "https://archive.ics.uci.edu/static/public/235/"
    "individual+household+electric+power+consumption.zip"
)
UCI_CLEAN = """
    SELECT strptime(Date || ' ' || Time, '%d/%m/%Y %H:%M:%S') AS ts,
           TRY_CAST(NULLIF(Global_active_power, '?') AS DOUBLE) AS active_power_kw,
           TRY_CAST(NULLIF(Voltage, '?') AS DOUBLE) AS voltage,
           TRY_CAST(NULLIF(Sub_metering_1, '?') AS DOUBLE) AS kitchen_wh,
           TRY_CAST(NULLIF(Sub_metering_2, '?') AS DOUBLE) AS laundry_wh,
           TRY_CAST(NULLIF(Sub_metering_3, '?') AS DOUBLE) AS climate_wh
    FROM read_csv('{src}', delim=';', header=true, all_varchar=true)
"""
# From the UCI description of the dataset (real metadata, not generated).
METERS = [
    ("kitchen_wh", "kitchen", "dishwasher, oven, microwave"),
    ("laundry_wh", "laundry room", "washing machine, tumble drier, refrigerator, light"),
    ("climate_wh", "water heater + AC", "electric water heater, air conditioner"),
    ("other_wh", "rest of the house", "everything not on the three sub-meters"),
]


# SYNTHETIC: appliances on each real meter, with a typical power rating (W).
DEVICES = [
    ("climate_wh", "utility", "water heater", 2000),
    ("climate_wh", "utility", "air conditioner", 1500),
    ("kitchen_wh", "kitchen", "dishwasher", 1800),
    ("kitchen_wh", "kitchen", "oven", 2400),
    ("laundry_wh", "laundry room", "washing machine", 2000),
    ("laundry_wh", "laundry room", "refrigerator", 150),
]


def write_home_state(dsn: str) -> None:
    """(Re)create home.device_state: a random current on/off state per appliance."""
    rows = []
    for meter, room, device, watts in DEVICES:
        on = device == "refrigerator" or random.random() < 0.4
        rows.append((meter, room, device, on, watts if on else 0))
    with psycopg.connect(dsn, autocommit=True) as pg:
        pg.execute("CREATE SCHEMA IF NOT EXISTS home")
        pg.execute(
            "CREATE TABLE IF NOT EXISTS home.device_state (meter TEXT, room TEXT, "
            "device TEXT PRIMARY KEY, is_on BOOLEAN, power_w INTEGER, "
            "updated_at TIMESTAMPTZ DEFAULT now())"
        )
        pg.execute(
            "COMMENT ON TABLE home.device_state IS "
            "'SYNTHETIC demo data (experiments/datagen.py): appliance states'"
        )
        with pg.transaction():
            pg.execute("DELETE FROM home.device_state")
            with pg.cursor() as cur:
                cur.executemany(
                    "INSERT INTO home.device_state (meter, room, device, is_on, power_w) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    rows,
                )
    on = [d for _, _, d, is_on, _ in rows if is_on]
    print(f"synthetic: home.device_state ({len(rows)} appliances, on: {', '.join(on)})")


def fetch_real(root: Path, months: int = 0) -> None:
    """Download the UCI household data and write the real and descriptive files."""
    readings, meters, tariffs, daily = (
        root / "household",
        root / "household-meters",
        root / "household-tariffs",
        root / "household-daily",
    )
    for d in (readings, meters, tariffs, daily):
        d.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    with tempfile.TemporaryDirectory() as tmp:
        zpath = Path(tmp) / "household.zip"
        print(f"downloading {UCI_URL}")
        urllib.request.urlretrieve(UCI_URL, zpath)
        with zipfile.ZipFile(zpath) as z:
            z.extract("household_power_consumption.txt", tmp)
        src = Path(tmp) / "household_power_consumption.txt"
        con.execute(
            f"CREATE TABLE h AS SELECT *, round(active_power_kw * 1000 / 60 - kitchen_wh "
            f"- laundry_wh - climate_wh, 3) AS other_wh FROM ({UCI_CLEAN.format(src=src)})"
        )
    keep = [
        m
        for (m,) in con.execute(
            "SELECT DISTINCT strftime(ts, '%Y-%m') FROM h ORDER BY 1"
        ).fetchall()
    ]
    keep = keep[:months] if months else keep
    for m in keep:
        con.execute(
            f"COPY (SELECT * FROM h WHERE strftime(ts, '%Y-%m') = '{m}' ORDER BY ts) "
            f"TO '{readings}/household-{m}.csv' (FORMAT csv, HEADER)"
        )
    con.execute("CREATE TABLE meters (meter VARCHAR, room VARCHAR, appliances VARCHAR)")
    con.executemany("INSERT INTO meters VALUES (?, ?, ?)", METERS)
    con.execute(f"COPY meters TO '{meters}/meters.csv' (FORMAT csv, HEADER)")
    con.execute(
        "COPY (SELECT h::INTEGER AS hour, (CASE WHEN h BETWEEN 8 AND 21 THEN 25 ELSE 12 END)"
        f"::INTEGER AS cents_kwh FROM range(24) t(h)) "
        f"TO '{tariffs}/tariffs-synthetic.csv' (FORMAT csv, HEADER)"
    )
    con.execute(
        "COPY (SELECT CAST(ts AS DATE) AS day, round(sum(kitchen_wh) / 1000, 3) AS kitchen_kwh, "
        "round(sum(laundry_wh) / 1000, 3) AS laundry_kwh, "
        "round(sum(climate_wh) / 1000, 3) AS climate_kwh, "
        "round(sum(other_wh) / 1000, 3) AS other_kwh, "
        "round(sum(active_power_kw) / 60, 3) AS total_kwh "
        f"FROM h WHERE strftime(ts, '%Y-%m') IN ({', '.join(repr(m) for m in keep)}) "
        f"GROUP BY 1 ORDER BY 1) TO '{daily}/meter_daily.parquet' (FORMAT parquet)"
    )
    print(f"real: {len(keep)} monthly files -> {readings}; meters -> {meters}; daily -> {daily}")
    print(f"synthetic: tariffs -> {tariffs}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--files", type=int, default=10)
    p.add_argument("--rows", type=int, default=100, help="rows per file")
    p.add_argument("--format", choices=list(FORMATS), default="csv")
    p.add_argument("--drift", choices=DRIFTS, default="none", help="schema change to inject")
    p.add_argument("--every", type=float, default=0, help="seconds between files (0: all now)")
    p.add_argument("--out", default=None, help="default: data/raw/events (--real: data/raw)")
    p.add_argument("--reset", action="store_true", help="delete the folder's files first")
    p.add_argument("--real", action="store_true", help="download real UCI household data")
    p.add_argument("--months", type=int, default=0, help="--real: first N months only (0: all)")
    p.add_argument("--state", action="store_true", help="only re-randomize home.device_state")
    args = p.parse_args()

    dsn = os.getenv("PG_DSN", "postgresql://homelake:homelake@localhost:5432/homelake")
    if args.state:
        write_home_state(dsn)
        return
    if args.real:
        fetch_real(Path(args.out or "data/raw"), args.months)
        write_home_state(dsn)
        return
    out = Path(args.out or "data/raw/events")
    if args.reset and out.exists():
        for f in out.iterdir():
            if f.is_file() and (f.name == STATE or f.name.startswith("events-")):
                f.unlink()
    written = generate(out, args.files, args.rows, args.format, args.drift, args.every)
    if written:
        print(
            f"{len(written)} {args.format} files ({args.drift}) -> {out}: "
            f"{written[0].name} .. {written[-1].name}"
        )


if __name__ == "__main__":
    main()
