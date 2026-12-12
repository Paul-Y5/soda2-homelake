"""Shared setup for the experiments: own catalog database, throwaway lakes, CSV output.

Experiments never touch the `homelake` catalog: they use the `homelake_exp` database
(PG_EXP_DSN) and lakes under data/exp/, or with STORE=s3 one homelake-exp-* bucket per
run. Set before homelake.config reads PG_DSN.
"""

from __future__ import annotations

import csv
import dataclasses
import json
import os
import shutil
import statistics
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

DEV_DSN = os.getenv("PG_DSN", "postgresql://homelake:homelake@localhost:5432/homelake")
EXP_DSN = os.getenv("PG_EXP_DSN", DEV_DSN.rsplit("/", 1)[0] + "/homelake_exp")
os.environ["PG_DSN"] = EXP_DSN

import duckdb
import psycopg

from homelake.catalog import Catalog
from homelake.config import settings
from homelake.models import DataFile
from homelake.storage import LocalStore, ObjectStore
from homelake.storage.store import S3Store

ROOT = Path(__file__).resolve().parent.parent
EXP_DIR = ROOT / "data" / "exp"
RESULTS = Path(__file__).resolve().parent / "results"
BUCKET_PREFIX = "homelake-exp-"

# Synthetic smart-home sensor readings: one small file = one ingestion batch.
EVENTS_SCHEMA = [
    ("id", "BIGINT"),
    ("ts", "TIMESTAMP"),
    ("device", "VARCHAR"),
    ("room", "VARCHAR"),
    ("value", "DOUBLE"),
]
ROOMS = ["kitchen", "bath", "living", "bedroom"]


def events_select(first_id: int, rows: int, room: str | None = None) -> str:
    """SELECT producing `rows` readings with ids first_id.. (deterministic)."""
    rooms = ", ".join(f"'{r}'" for r in ROOMS)
    room_sql = f"'{room}'" if room else f"([{rooms}])[(i % {len(ROOMS)}) + 1]"
    return (
        "SELECT i AS id, TIMESTAMP '2026-01-01' + to_seconds(i) AS ts, "
        "'dev-' || (i % 50) AS device, "
        f"{room_sql} AS room, "
        "round((hash(i) % 10000) / 100.0, 2) AS value "
        f"FROM range({first_id}, {first_id + rows}) t(i)"
    )


def catalog(db: str = EXP_DSN.rsplit("/", 1)[1]) -> Catalog:
    """Empty catalog in database `db` (created on first use). Experiments running at
    the same time need different databases: a run resets its catalog."""
    dsn = EXP_DSN.rsplit("/", 1)[0] + "/" + db
    with psycopg.connect(DEV_DSN, autocommit=True) as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db,)).fetchone():
            conn.execute(f'CREATE DATABASE "{db}"')
    cat = Catalog(dsn)
    cat.init_schema()
    cat.reset()
    return cat


def template(name: str, files: int, rows: int, partitioned: bool) -> tuple[Path, list[dict]]:
    """N small Parquet files written once and cached under data/exp/_templates/.

    Every run copies the template into a fresh lake, so each configuration starts
    from the same bytes. Files are written as ingestion writes them (one Parquet per
    arrival, partition folders, uuid names) but straight with DuckDB, which is much
    faster than 10k full ingestions (bronze copy + schema check per file).
    """
    tdir = EXP_DIR / "_templates" / f"{name}-{files}x{rows}{'-p' if partitioned else ''}"
    manifest = tdir / "manifest.json"
    if manifest.exists():
        return tdir, json.loads(manifest.read_text())
    shutil.rmtree(tdir, ignore_errors=True)
    con = duckdb.connect()
    entries = []
    t0 = time.perf_counter()
    for i in range(files):
        room = ROOMS[i % len(ROOMS)] if partitioned else None
        part = f"room={room}" if room else ""
        key = f"silver/{name}/{part + '/' if part else ''}{uuid.uuid4().hex}.parquet"
        path = tdir / key
        path.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY ({events_select(i * rows, rows, room)}) TO '{path}' (FORMAT parquet)")
        entries.append({"path": key, "partition": part, "size": path.stat().st_size, "rows": rows})
    manifest.write_text(json.dumps(entries))
    print(f"  template {tdir.name}: {files} files in {time.perf_counter() - t0:.1f}s")
    return tdir, entries


def empty_bucket(store: S3Store) -> None:
    """Delete every object, only ever in an experiment bucket (never the real lake)."""
    if not store.bucket.startswith(BUCKET_PREFIX):
        raise ValueError(f"refusing to empty bucket {store.bucket!r}: not {BUCKET_PREFIX}*")
    store.delete([key for key, _ in store.list("")])


def fresh_lake(cat: Catalog, run: str) -> ObjectStore:
    """Empty lake data/exp/<run> (STORE=s3: bucket homelake-exp-<run>), and the catalog
    emptied and bound to it."""
    if settings.store == "s3":
        bucket = BUCKET_PREFIX + run.lower()  # bucket names allow no upper case
        store = S3Store(dataclasses.replace(settings, s3_bucket=bucket))
        empty_bucket(store)
    else:
        root = EXP_DIR / run
        shutil.rmtree(root, ignore_errors=True)
        root.mkdir(parents=True)
        store = LocalStore(str(root))
    cat.reset()  # one catalog per run: it binds to one lake
    cat.bind_lake(store.location)
    return store


def load_lake(
    cat: Catalog, run: str, datasets: dict[str, tuple[Path, list[dict]]], batch: int = 100
) -> ObjectStore:
    """Fresh lake (and empty catalog) holding each template, committed `batch` files per
    append (as a stream of ingestions would)."""
    store = fresh_lake(cat, run)
    for ds, (tdir, entries) in datasets.items():
        if isinstance(store, LocalStore):
            shutil.copytree(tdir / "silver", store.root / "silver", dirs_exist_ok=True)
        else:
            keys = [e["path"] for e in entries]
            with ThreadPoolExecutor(max_workers=10) as pool:  # boto3's connection pool size
                list(pool.map(store.put, [str(tdir / k) for k in keys], keys))
        partitioned = any(e["partition"] for e in entries)
        cat.ensure_dataset(ds, ["room"] if partitioned else [])
        schema = [c for c in EVENTS_SCHEMA if not (partitioned and c[0] == "room")] + (
            [("room", "VARCHAR")] if partitioned else []
        )
        cat.add_schema_version(ds, schema, [])
        files = [DataFile(e["path"], e["partition"], e["size"], e["rows"], 1) for e in entries]
        for i in range(0, len(files), batch):
            base = cat.current_snapshot_id(ds)
            cat.commit(ds, base, "append", add=files[i : i + batch], remove=[])
    return store


def timed(fn, repeats: int) -> list[float]:
    """Wall time of `fn()` in ms, `repeats` times (after one warm-up run)."""
    fn()
    out = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        out.append((time.perf_counter() - t0) * 1000)
    return out


def p(values: list[float], q: float) -> float:
    if len(values) == 1:
        return values[0]
    return statistics.quantiles(values, n=100, method="inclusive")[int(q) - 1]


def write_csv(name: str, rows: list[dict]) -> Path:
    """Write results/<name>; with STORE=s3, results/<stem>_s3.csv (local runs are kept)."""
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / name
    if settings.store == "s3":
        path = path.with_stem(f"{path.stem}_s3")
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    return path


def table(rows: list[dict]) -> str:
    """Plain-text table for the console."""
    cols = list(rows[0])
    widths = [max(len(c), *(len(_fmt(r[c])) for r in rows)) for c in cols]
    lines = ["  ".join(c.ljust(w) for c, w in zip(cols, widths, strict=True))]
    lines += [
        "  ".join(_fmt(r[c]).ljust(w) for c, w in zip(cols, widths, strict=True)) for r in rows
    ]
    return "\n".join(lines)


def _fmt(v) -> str:
    return f"{v:.1f}" if isinstance(v, float) else str(v)
