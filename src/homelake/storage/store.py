"""Object storage. Files are immutable and named by UUID; never overwritten.

Layout: {layer}/{dataset}/{partition}/{uuid}.parquet   (+ _staging/ for uncommitted writes)
"""

from __future__ import annotations

import datetime as dt
import os
import shutil
import stat
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Protocol

import duckdb

from homelake.config import Settings, settings
from homelake.models import Layer


def data_path(layer: Layer, dataset: str, partition: str = "", staging: bool = False) -> str:
    prefix = "_staging/" if staging else ""
    part = f"{partition}/" if partition else ""
    return f"{prefix}{layer.value}/{dataset}/{part}{uuid.uuid4().hex}.parquet"


def uses_s3(*locations: str) -> bool:
    """True if any location (store.location, source uri) is on S3."""
    return any(loc.startswith("s3://") for loc in locations)


def connect(s3: bool | None = None, s: Settings = settings) -> duckdb.DuckDBPyConnection:
    """DuckDB connection; with s3, it can also read/write s3:// (RustFS).

    s3=None means "if the lake is on S3" (s.store). Loading httpfs costs ~18 ms per
    connection (doubles a plain connect), and the query service opens one per query,
    so local lakes with local sources skip it.
    """
    con = duckdb.connect()
    if s3 is None:
        s3 = s.store == "s3"
    if not s3:
        return con
    con.execute("INSTALL httpfs; LOAD httpfs")
    con.execute(f"""CREATE OR REPLACE SECRET rustfs (
        TYPE s3, KEY_ID '{s.s3_access_key}', SECRET '{s.s3_secret_key}',
        ENDPOINT '{s.s3_endpoint}', URL_STYLE 'path', USE_SSL false)""")
    return con


class ObjectStore(Protocol):
    location: str  # where the lake lives: absolute path or s3://bucket

    def url(self, key: str) -> str:
        """URL DuckDB can read (local path or s3://bucket/key)."""

    def list(self, prefix: str) -> list[tuple[str, int]]:
        """(key, size_bytes) under prefix."""

    def stale(self, prefix: str, older_than_s: int) -> list[str]:
        """Keys under prefix last written more than `older_than_s` seconds ago (GC)."""

    def put(self, local_path: str, key: str) -> None:
        """Upload a local file as `key` (bronze copies of raw sources)."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write `data` as `key` (bronze copies of API responses)."""

    def get_bytes(self, key: str) -> bytes:
        """Contents of `key` (replaying bronze copies)."""

    def move(self, src: str, dst: str) -> None: ...

    def delete(self, keys: list[str]) -> None: ...


def _stat(p: Path) -> os.stat_result | None:
    """stat of a regular file, None if it is not one or is gone: a writer may move a
    file out of _staging/ between listing and stat (GC runs next to ingestion)."""
    try:
        st = p.stat()
    except FileNotFoundError:
        return None
    return st if stat.S_ISREG(st.st_mode) else None


class LocalStore:
    """Folder-backed store, for tests and offline demos."""

    def __init__(self, root: str):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.location = str(self.root.resolve())

    def url(self, key: str) -> str:
        p = self.root / key
        p.parent.mkdir(parents=True, exist_ok=True)
        return str(p)

    def list(self, prefix: str) -> list[tuple[str, int]]:
        base = self.root / prefix
        if base.is_file():  # same as S3: a prefix can be a full key
            return [(prefix, base.stat().st_size)]
        if not base.exists():
            return []
        return [
            (str(p.relative_to(self.root)), st.st_size)
            for p in base.rglob("*")
            if (st := _stat(p)) is not None
        ]

    def stale(self, prefix: str, older_than_s: int) -> list[str]:
        cutoff = time.time() - older_than_s
        return [
            k
            for k, _ in self.list(prefix)
            if (st := _stat(self.root / k)) is not None and st.st_mtime <= cutoff
        ]

    def put(self, local_path: str, key: str) -> None:
        shutil.copyfile(local_path, self.url(key))

    def put_bytes(self, key: str, data: bytes) -> None:
        Path(self.url(key)).write_bytes(data)

    def get_bytes(self, key: str) -> bytes:
        return (self.root / key).read_bytes()

    def move(self, src: str, dst: str) -> None:
        (self.root / src).rename(self.url(dst))

    def delete(self, keys: list[str]) -> None:
        for k in keys:
            (self.root / k).unlink(missing_ok=True)


class S3Store:
    """RustFS / MinIO / AWS S3 via boto3 (DuckDB reads through httpfs)."""

    def __init__(self, s: Settings):
        self.bucket = s.s3_bucket
        self.location = f"s3://{s.s3_bucket}"
        self.s3 = s3_client(s)

        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except self.s3.exceptions.ClientError:
            self.s3.create_bucket(Bucket=self.bucket)

    def url(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    def _objects(self, prefix: str) -> Iterator[dict]:
        """Objects under prefix as a folder (see list), as list_objects_v2 returns them."""
        base = prefix.rstrip("/") + "/" if prefix else ""
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        for page in pages:
            for o in page.get("Contents", []):
                if o["Key"] == prefix or o["Key"].startswith(base):
                    yield o

    def list(self, prefix: str) -> list[tuple[str, int]]:
        return [(o["Key"], o["Size"]) for o in self._objects(prefix)]

    def stale(self, prefix: str, older_than_s: int) -> list[str]:
        cutoff = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=older_than_s)
        return [o["Key"] for o in self._objects(prefix) if o["LastModified"] <= cutoff]

    def put(self, local_path: str, key: str) -> None:
        self.s3.upload_file(local_path, self.bucket, key)

    def put_bytes(self, key: str, data: bytes) -> None:
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)

    def get_bytes(self, key: str) -> bytes:
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def move(self, src: str, dst: str) -> None:
        # S3 has no rename: copy + delete. Not atomic — that is fine, because
        # visibility is decided by the catalog commit, not by the object path.
        self.s3.copy_object(
            Bucket=self.bucket, Key=dst, CopySource={"Bucket": self.bucket, "Key": src}
        )
        self.s3.delete_object(Bucket=self.bucket, Key=src)

    def delete(self, keys: list[str]) -> None:
        for i in range(0, len(keys), 1000):
            lote = keys[i : i + 1000]

            self.s3.delete_objects(
                Bucket=self.bucket,
                Delete={"Objects": [{"Key": k} for k in lote], "Quiet": True},
            )


def read_url(url: str) -> bytes:
    """Bytes of an s3://bucket/key object."""
    bucket, _, key = url.removeprefix("s3://").partition("/")
    return s3_client().get_object(Bucket=bucket, Key=key)["Body"].read()


def s3_client(s: Settings = settings):
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=f"http://{s.s3_endpoint}",
        aws_access_key_id=s.s3_access_key,
        aws_secret_access_key=s.s3_secret_key,
    )


def make_store(s: Settings) -> ObjectStore:
    return S3Store(s) if s.store == "s3" else LocalStore(s.local_root)
