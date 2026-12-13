"""File connectors: Avro, Excel, ORC, XML, PDF — read, and replay of the bronze copy."""

from pathlib import Path

import duckdb
import openpyxl
import pyarrow as pa
import pyarrow.orc
import pytest

from homelake.connectors import connector_for
from homelake.ingestion import ingest_item, rebuild
from homelake.models import INGEST_ID, SourceSpec
from homelake.storage import LocalStore

XML = b"""<?xml version="1.0"?>
<catalog>
  <product id="1"><name>apple</name><price>0.5</price></product>
  <product id="2"><name>pear</name><price>0.7</price></product>
</catalog>
"""


def minimal_pdf(pages: list[str]) -> bytes:
    """A valid PDF with one line of Helvetica text per page (no PDF writer needed)."""
    n = len(pages)
    objs = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids ["
        + b" ".join(f"{4 + 2 * i} 0 R".encode() for i in range(n))
        + f"] /Count {n} >>".encode(),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    for i, text in enumerate(pages):
        stream = f"BT /F1 24 Tf 72 720 Td ({text}) Tj ET".encode()
        objs.append(
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            f"/Resources << /Font << /F1 3 0 R >> >> /Contents {5 + 2 * i} 0 R >>".encode()
        )
        objs.append(f"<< /Length {len(stream)} >>\nstream\n".encode() + stream + b"\nendstream")
    out, offsets = bytearray(b"%PDF-1.4\n"), []
    for num, body in enumerate(objs, start=1):
        offsets.append(len(out))
        out += f"{num} 0 obj\n".encode() + body + b"\nendobj\n"
    xref = len(out)
    out += f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n".encode()
    out += b"".join(f"{o:010d} 00000 n \n".encode() for o in offsets)
    out += f"trailer\n<< /Size {len(objs) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return bytes(out)


def write_sample(kind: str, path) -> None:
    if kind == "avro":
        duckdb.sql(
            f"COPY (SELECT 1 AS id, 'apple' AS name UNION ALL SELECT 2, 'pear') "
            f"TO '{path}' (FORMAT avro)"
        )
    elif kind == "excel":
        wb = openpyxl.Workbook()
        wb.active.append(["id", "name"])
        wb.active.append([1, "apple"])
        wb.active.append([2, "pear"])
        wb.save(path)
    elif kind == "orc":
        pyarrow.orc.write_table(pa.table({"id": [1, 2], "name": ["apple", "pear"]}), str(path))
    elif kind == "xml":
        path.write_bytes(XML)
    elif kind == "pdf":
        path.write_bytes(minimal_pdf(["Hello lake", "Second page"]))


CASES = {  # kind -> (file name, options, expected rows ordered by the first column)
    "avro": ("p.avro", {}, [(1, "apple"), (2, "pear")]),
    "excel": ("p.xlsx", {}, [(1.0, "apple"), (2.0, "pear")]),
    "orc": ("p.orc", {}, [(1, "apple"), (2, "pear")]),
    "xml": ("p.xml", {"record_tag": "product"}, [("1", "apple", "0.5"), ("2", "pear", "0.7")]),
    "pdf": (
        "my-report.pdf",
        {},
        [("my-report.pdf", 1, "Hello lake"), ("my-report.pdf", 2, "Second page")],
    ),
}


def source(kind, tmp_path):
    name, options, expected = CASES[kind]
    path = tmp_path / "src" / name
    path.parent.mkdir()
    write_sample(kind, path)
    spec = SourceSpec(name="p", kind=kind, uri=str(tmp_path / "src" / "*"), options=dict(options))
    return connector_for(spec), expected


def sorted_rows(rel: duckdb.DuckDBPyRelation) -> list[tuple]:
    return sorted(rel.fetchall())


@pytest.mark.parametrize("kind", CASES)
def test_relation_reads_the_file(kind, tmp_path):
    conn, expected = source(kind, tmp_path)
    (item,) = conn.discover()
    assert sorted_rows(conn.relation(duckdb.connect(), item)) == expected


@pytest.mark.parametrize("kind", ["orc", "xml", "pdf"])
def test_replay_reads_bytes_not_url(kind, tmp_path):
    """Python readers cannot open s3:// URLs: replay must go through get_bytes()."""
    conn, expected = source(kind, tmp_path)
    (item,) = conn.discover()
    data = Path(item.key).read_bytes()
    bronze_key = f"bronze/p/0123abcd-{CASES[kind][0]}"

    class S3Like:  # what S3Store gives: a URL nothing but DuckDB/boto3 can read
        def url(self, key):
            return f"s3://lake/{key}"

        def get_bytes(self, key):
            assert key == bronze_key
            return data

    assert sorted_rows(conn.replay(duckdb.connect(), S3Like(), bronze_key)) == expected


def test_xml_requires_record_tag(tmp_path):
    conn, _ = source("xml", tmp_path)
    conn.spec.options.pop("record_tag")
    (item,) = conn.discover()
    with pytest.raises(KeyError):
        conn.relation(duckdb.connect(), item)


@pytest.mark.integration
@pytest.mark.parametrize("kind", CASES)
def test_rebuild_from_bronze_matches_ingest(kind, catalog, tmp_path):
    """ingest -> lose silver and the source -> rebuild gives the same rows."""
    conn, expected = source(kind, tmp_path)
    store = LocalStore(str(tmp_path / "lake"))
    (item,) = conn.discover()
    ingest_item(duckdb.connect(), catalog, store, conn, "products", item)
    store.delete([f.path for f in catalog.snapshot("products").files])
    (tmp_path / "src" / CASES[kind][0]).unlink()  # rebuild reads bronze, never the source

    res = rebuild(duckdb.connect(), catalog, store, "products")

    paths = [f"'{store.url(f.path)}'" for f in catalog.snapshot("products").files]
    silver = f"read_parquet([{', '.join(paths)}])"
    got = sorted(duckdb.sql(f"SELECT * EXCLUDE ({INGEST_ID}) FROM {silver}").fetchall())
    assert res.rows == len(expected) and got == expected
