"""Synthetic smart-home sensor files for demos and manual runs (experiments make their own).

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

Demo:
    uv run python experiments/datagen.py --files 20 --out data/raw/events
    uv run homelake source add events data/raw/events
    uv run homelake ingest events
    uv run python experiments/datagen.py --files 2 --drift add --out data/raw/events
    uv run homelake ingest events && uv run homelake history events
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import duckdb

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


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--files", type=int, default=10)
    p.add_argument("--rows", type=int, default=100, help="rows per file")
    p.add_argument("--format", choices=list(FORMATS), default="csv")
    p.add_argument("--drift", choices=DRIFTS, default="none", help="schema change to inject")
    p.add_argument("--every", type=float, default=0, help="seconds between files (0: all now)")
    p.add_argument("--out", default="data/raw/events")
    p.add_argument("--reset", action="store_true", help="delete the folder's files first")
    args = p.parse_args()

    out = Path(args.out)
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
