"""Sources on S3 (RustFS): s3://bucket/pattern URIs for file connectors."""

import uuid

import pytest

from homelake.connectors import connector_for
from homelake.ingestion import ingest_item
from homelake.models import SourceSpec
from homelake.storage import LocalStore, connect, s3_client

XML = b'<r><p id="1"><name>apple</name></p><p id="2"><name>pear</name></p></r>'


@pytest.fixture
def bucket():
    """A throwaway source bucket; skips if RustFS is down."""
    import botocore.exceptions

    s3, name = s3_client(), f"src-test-{uuid.uuid4().hex[:12]}"
    try:
        s3.create_bucket(Bucket=name)
    except botocore.exceptions.EndpointConnectionError:
        pytest.skip("rustfs down (docker compose up -d)")

    def put(key: str, data: bytes) -> None:
        s3.put_object(Bucket=name, Key=key, Body=data)

    put.name = name
    yield put
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=name)
    keys = [o["Key"] for page in pages for o in page.get("Contents", [])]
    if keys:
        s3.delete_objects(Bucket=name, Delete={"Objects": [{"Key": k} for k in keys]})
    s3.delete_bucket(Bucket=name)


def discover(uri: str, kind: str = "csv", **options):
    return connector_for(SourceSpec(name="s", kind=kind, uri=uri, options=options)).discover()


def test_discover_matches_the_pattern(bucket):
    bucket("sales/a.csv", b"id\n1\n")
    bucket("sales/b.csv", b"id\n2\n")
    bucket("sales/notes.txt", b"not csv")
    bucket("sales_old/c.csv", b"id\n3\n")  # same string prefix, other folder
    bucket("other/d.csv", b"id\n4\n")

    items = discover(f"s3://{bucket.name}/sales/*.csv")

    assert [i.key for i in items] == [
        f"s3://{bucket.name}/sales/a.csv",
        f"s3://{bucket.name}/sales/b.csv",
    ]


def test_discover_a_single_key(bucket):
    bucket("sales/a.csv", b"id\n1\n")
    bucket("sales/a.csv.bak", b"id\n1\n")
    (item,) = discover(f"s3://{bucket.name}/sales/a.csv")
    assert item.key == f"s3://{bucket.name}/sales/a.csv"


def test_discover_nothing_matches(bucket):
    bucket("sales/a.json", b"{}")
    assert discover(f"s3://{bucket.name}/sales/*.csv") == []


def test_fingerprint_follows_the_content(bucket):
    """Same bytes -> same fingerprint (not re-ingested); new bytes -> new one."""
    uri = f"s3://{bucket.name}/sales/*.csv"
    bucket("sales/a.csv", b"id\n1\n")
    (first,) = discover(uri)
    bucket("sales/a.csv", b"id\n1\n")  # rewritten, unchanged
    (same,) = discover(uri)
    bucket("sales/a.csv", b"id\n1\n2\n")
    (changed,) = discover(uri)
    assert first.fingerprint == same.fingerprint != changed.fingerprint


def test_duckdb_connector_reads_s3_items(bucket):
    bucket("sales/a.csv", b"id,amount\n1,1.5\n2,2.5\n")
    conn = connector_for(SourceSpec(name="s", kind="csv", uri=f"s3://{bucket.name}/sales/*.csv"))
    (item,) = conn.discover()
    assert conn.relation(connect(s3=True), item).fetchall() == [(1, 1.5), (2, 2.5)]


def test_python_connector_reads_s3_items(bucket):
    bucket("cat/p.xml", XML)
    conn = connector_for(
        SourceSpec(
            name="s", kind="xml", uri=f"s3://{bucket.name}/cat/*.xml", options={"record_tag": "p"}
        )
    )
    (item,) = conn.discover()
    assert sorted(conn.relation(connect(s3=True), item).fetchall()) == [
        ("1", "apple"),
        ("2", "pear"),
    ]


@pytest.mark.integration
def test_ingest_keeps_a_bronze_copy_of_s3_items(bucket, catalog, tmp_path):
    bucket("sales/a.csv", b"id,amount\n1,1.5\n")
    conn = connector_for(SourceSpec(name="s", kind="csv", uri=f"s3://{bucket.name}/sales/*.csv"))
    store = LocalStore(str(tmp_path / "lake"))
    (item,) = conn.discover()

    res = ingest_item(connect(s3=True), catalog, store, conn, "sales", item)

    ((key, _),) = store.list("bronze/sales")
    assert res.rows == 1 and key.endswith("-a.csv")
    assert store.get_bytes(key) == b"id,amount\n1,1.5\n"


@pytest.mark.integration
@pytest.mark.parametrize(
    "kind, name, data, options",
    [("csv", "a.csv", b"id\n1\n2\n", {}), ("xml", "p.xml", XML, {"record_tag": "p"})],
)
def test_ingest_downloads_an_s3_item_once(
    bucket, catalog, tmp_path, monkeypatch, kind, name, data, options
):
    from homelake.connectors import files

    bucket(f"in/{name}", data)
    uri = f"s3://{bucket.name}/in/*"
    conn = connector_for(SourceSpec(name="s", kind=kind, uri=uri, options=options))
    (item,) = conn.discover()
    real_read, reads = files.read_url, []

    def read_once(url):
        reads.append(url)
        body = real_read(url)
        s3_client().delete_object(Bucket=bucket.name, Key=f"in/{name}")  # a 2nd read fails
        return body

    monkeypatch.setattr(files, "read_url", read_once)
    store = LocalStore(str(tmp_path / "lake"))
    res = ingest_item(connect(s3=True), catalog, store, conn, "d", item)

    assert res.rows == 2 and reads == [item.key]
