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
    return pdf_from_streams([f"BT /F1 24 Tf 72 720 Td ({text}) Tj ET" for text in pages])


def table_pdf(rows: list[list[str]], x=72, y=700, w=100, h=20, ruled=True) -> bytes:
    """One page with a table: text in a grid of cells, ruled (a line around every
    cell) or not (only the words' alignment shows the columns)."""
    ops = []
    for i in range(len(rows) + 1 if ruled else 0):  # horizontal rules
        ops.append(f"{x} {y - i * h} m {x + w * len(rows[0])} {y - i * h} l S")
    for j in range(len(rows[0]) + 1 if ruled else 0):  # vertical rules
        ops.append(f"{x + j * w} {y} m {x + j * w} {y - h * len(rows)} l S")
    for i, row in enumerate(rows):
        for j, text in enumerate(row):
            ops.append(f"BT /F1 10 Tf {x + j * w + 5} {y - (i + 1) * h + 6} Td ({text}) Tj ET")
    return pdf_from_streams(["\n".join(ops)])


def pdf_from_streams(streams: list[str]) -> bytes:
    """A valid PDF, one page per content stream (Helvetica as /F1)."""
    pages = streams
    n = len(pages)
    objs = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids ["
        + b" ".join(f"{4 + 2 * i} 0 R".encode() for i in range(n))
        + f"] /Count {n} >>".encode(),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    for i, text in enumerate(pages):
        stream = text.encode()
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


def test_pdf_tables(tmp_path):
    """tables = true: one row per table row, the first row names the columns."""
    path = tmp_path / "src" / "bill.pdf"
    path.parent.mkdir()
    path.write_bytes(table_pdf([["month", "kwh", ""], ["jan", "310", "x"], ["feb", "280", "y"]]))
    spec = SourceSpec(name="p", kind="pdf", uri=str(path), options={"tables": True})
    conn = connector_for(spec)
    (item,) = conn.discover()
    rel = conn.relation(duckdb.connect(), item)
    assert rel.columns == ["file", "page", "table", "row", "month", "kwh", "col_3"]
    assert sorted_rows(rel) == [
        ("bill.pdf", 1, 1, 1, "jan", "310", "x"),
        ("bill.pdf", 1, 1, 2, "feb", "280", "y"),
    ]
    # text only, no ruling lines: no table, no rows (not an error)
    path.write_bytes(minimal_pdf(["Hello lake"]))
    assert conn.relation(duckdb.connect(), item).fetchall() == []


def test_pdf_tables_without_ruling_lines(tmp_path):
    """tables = "text": columns found from the words' alignment, no lines needed."""
    rows = [
        ["month", "kwh", "eur"],
        ["jan", "310", "62"],
        ["feb", "280", "56"],
        ["mar", "295", "59"],
    ]
    path = tmp_path / "src" / "bill.pdf"
    path.parent.mkdir()
    path.write_bytes(table_pdf(rows, ruled=False))
    spec = SourceSpec(name="p", kind="pdf", uri=str(path), options={"tables": True})
    (item,) = connector_for(spec).discover()
    assert connector_for(spec).relation(duckdb.connect(), item).fetchall() == []  # no lines
    spec.options["tables"] = "text"
    rel = connector_for(spec).relation(duckdb.connect(), item)
    assert rel.columns == ["file", "page", "table", "row", "month", "kwh", "eur"]
    assert sorted_rows(rel)[0] == ("bill.pdf", 1, 1, 1, "jan", "310", "62")
    spec.options["tables"] = "grid"
    with pytest.raises(ValueError):
        connector_for(spec).relation(duckdb.connect(), item)
