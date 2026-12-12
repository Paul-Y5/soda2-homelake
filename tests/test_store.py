"""ObjectStore contract: LocalStore and S3Store (RustFS) must behave the same."""

import dataclasses
import time
import uuid

import pytest

from homelake.config import settings
from homelake.storage import LocalStore, S3Store, connect, uses_s3


@pytest.fixture(params=["local", "s3"])
def store(request, tmp_path):
    if request.param == "local":
        yield LocalStore(str(tmp_path / "lake"))
        return
    import botocore.exceptions

    # Own bucket per test: never touches the real lake bucket.
    s = dataclasses.replace(settings, s3_bucket=f"homelake-test-{uuid.uuid4().hex[:12]}")
    try:
        st = S3Store(s)  # creates the bucket
    except botocore.exceptions.EndpointConnectionError:
        pytest.skip("rustfs down (docker compose up -d)")
    yield st
    pages = st.s3.get_paginator("list_objects_v2").paginate(Bucket=st.bucket)
    keys = [o["Key"] for page in pages for o in page.get("Contents", [])]  # not st.list
    for i in range(0, len(keys), 1000):
        st.s3.delete_objects(
            Bucket=st.bucket, Delete={"Objects": [{"Key": k} for k in keys[i : i + 1000]]}
        )
    st.s3.delete_bucket(Bucket=st.bucket)


def keys(store, prefix):
    return sorted(k for k, _ in store.list(prefix))


def test_put_bytes_get_bytes_roundtrip(store):
    store.put_bytes("bronze/d/a.json", b'{"x": 1}')
    assert store.get_bytes("bronze/d/a.json") == b'{"x": 1}'


def test_put_uploads_a_local_file(store, tmp_path):
    src = tmp_path / "in.csv"
    src.write_bytes(b"a,b\n1,2\n")
    store.put(str(src), "bronze/d/in.csv")
    assert store.get_bytes("bronze/d/in.csv") == b"a,b\n1,2\n"


def test_list_returns_keys_and_sizes(store):
    store.put_bytes("silver/d/p=1/a.parquet", b"12345")
    store.put_bytes("silver/d/p=2/b.parquet", b"123")
    assert sorted(store.list("silver/d")) == [
        ("silver/d/p=1/a.parquet", 5),
        ("silver/d/p=2/b.parquet", 3),
    ]


def test_list_prefix_is_a_folder_not_a_string_prefix(store):
    """'silver/sales' must not match the 'silver/sales_csv' dataset."""
    store.put_bytes("silver/sales/a.parquet", b"x")
    store.put_bytes("silver/sales_csv/b.parquet", b"x")
    assert keys(store, "silver/sales") == ["silver/sales/a.parquet"]
    assert keys(store, "silver/sales/") == ["silver/sales/a.parquet"]


def test_list_exact_key(store):
    """pipeline.py lists a staging file by its full key to read its size."""
    store.put_bytes("_staging/silver/d/f.parquet", b"abc")
    store.put_bytes("_staging/silver/d/f.parquet.bak", b"other")
    assert store.list("_staging/silver/d/f.parquet") == [("_staging/silver/d/f.parquet", 3)]


def test_list_missing_prefix_is_empty(store):
    assert store.list("silver/nothing") == []


def test_list_everything(store):
    store.put_bytes("bronze/d/a", b"x")
    store.put_bytes("silver/d/b", b"x")
    assert keys(store, "") == ["bronze/d/a", "silver/d/b"]


def test_move(store):
    store.put_bytes("_staging/silver/d/f.parquet", b"data")
    store.move("_staging/silver/d/f.parquet", "silver/d/f.parquet")
    assert store.list("_staging") == []
    assert store.get_bytes("silver/d/f.parquet") == b"data"


def test_stale_by_age(store):
    """GC orphan scan: only files written more than `older_than_s` ago."""
    store.put_bytes("silver/d/new.parquet", b"x")
    assert store.stale("silver/d", 3600) == []
    assert store.stale("silver/d", 0) == ["silver/d/new.parquet"]


def test_stale_splits_old_from_new(store):
    store.put_bytes("_staging/silver/d/old.parquet", b"x")
    time.sleep(2.1)  # S3 LastModified has one-second resolution
    store.put_bytes("_staging/silver/d/new.parquet", b"x")
    assert store.stale("_staging/", 1) == ["_staging/silver/d/old.parquet"]


def test_stale_prefix_is_a_folder(store):
    store.put_bytes("silver/sales/a.parquet", b"x")
    store.put_bytes("silver/sales_csv/b.parquet", b"x")
    assert store.stale("silver/sales", 0) == ["silver/sales/a.parquet"]


def test_stale_missing_prefix_is_empty(store):
    assert store.stale("silver/nothing", 0) == []


def test_delete_ignores_missing_and_empty(store):
    store.put_bytes("silver/d/a", b"x")
    store.put_bytes("silver/d/b", b"x")
    store.delete([])
    store.delete(["silver/d/a", "silver/d/never-existed"])
    assert keys(store, "silver/d") == ["silver/d/b"]


def test_delete_more_than_one_batch(store):
    """S3 delete_objects takes at most 1000 keys per request."""
    many = [f"silver/d/{i:04d}" for i in range(1001)]
    for k in many:
        store.put_bytes(k, b"")
    store.delete(many)
    assert store.list("silver/d") == []


def test_duckdb_reads_and_writes_store_urls(store):
    """url() is what the pipeline hands DuckDB (needs the httpfs secret for s3://)."""
    con = connect(s3=uses_s3(store.location))
    con.execute(f"COPY (SELECT 42 AS answer) TO '{store.url('silver/d/f.parquet')}'")
    assert con.sql(f"SELECT * FROM '{store.url('silver/d/f.parquet')}'").fetchall() == [(42,)]


def _httpfs_loaded(con) -> bool:
    sql = "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'httpfs'"
    return con.execute(sql).fetchone()[0]


def test_connect_loads_httpfs_only_when_asked():
    """httpfs doubles the cost of a connection: local lakes must not pay for it."""
    assert not _httpfs_loaded(connect(s3=False))
    con = connect(s3=True)
    assert _httpfs_loaded(con)
    assert (
        con.execute("SELECT count(*) FROM duckdb_secrets() WHERE name = 'rustfs'").fetchone()[0]
        == 1
    )


def test_uses_s3():
    assert uses_s3("/lake", "s3://src/sales/*.csv")
    assert not uses_s3("/lake", "data/*.csv", "https://api.example.org")
