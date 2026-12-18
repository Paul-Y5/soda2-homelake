"""File connectors: DuckDB readers (CSV, JSON, Parquet, Avro, Excel) and Python readers (ORC, XML, PDF)"""

from __future__ import annotations

import fnmatch
import glob
import io
import os
import re
import xml.etree.ElementTree as ET

import duckdb
import pdfplumber
import pyarrow as pa
import pyarrow.orc

from homelake.connectors.base import Connector, SourceItem
from homelake.storage import read_url, s3_client


class _GlobFileConnector(Connector):
    reader: str = ""
    extension: str = ""

    def discover(self) -> list[SourceItem]:
        items = []

        # S3
        if self.spec.uri.startswith("s3://"):
            s3 = s3_client()
            bucket, _, pattern = self.spec.uri.removeprefix("s3://").partition("/")
            prefix = re.split(r"[*?\[]", pattern, maxsplit=1)[0]

            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
                for o in page.get("Contents", []):
                    if fnmatch.fnmatchcase(o["Key"], pattern):
                        items.append(
                            SourceItem(
                                key=f"s3://{bucket}/{o['Key']}",
                                fingerprint=f"{o['ETag']}:{o['Size']}",
                            )
                        )

        # LocalStorage
        else:
            for path in sorted(glob.glob(self.spec.uri, recursive=True)):
                st = os.stat(path)
                items.append(SourceItem(key=path, fingerprint=f"{st.st_mtime_ns}:{st.st_size}"))
        return items

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        if self.extension:
            con.execute(f"INSTALL {self.extension}; LOAD {self.extension}")

        opts = "".join(f", {k} = {v!r}" for k, v in self.spec.options.items())
        return con.sql(f"SELECT * FROM {self.reader}('{item.key}'{opts})")

    def replay(self, con: duckdb.DuckDBPyConnection, store, key: str) -> duckdb.DuckDBPyRelation:
        return self.relation(con, SourceItem(key=store.url(key), fingerprint=""))

    def raw(self, item: SourceItem) -> tuple[str, bytes] | None:
        """S3 objects have no local file to copy: hand the bytes to the bronze copy."""
        if item.key.startswith("s3://"):
            return os.path.basename(item.key), read_url(item.key)
        return None

    def replay_many(self, con: duckdb.DuckDBPyConnection, store, keys: list[str]):
        """Several bronze copies in ONE reader call: DuckDB scans the files in parallel
        and sniffs once, as for the source's own glob (a lazy dataset's query)."""
        if type(self).relation is not _GlobFileConnector.relation:
            return None  # read in Python (Excel, PDF, ...): one replay per copy
        if self.extension:
            con.execute(f"INSTALL {self.extension}; LOAD {self.extension}")
        urls = ", ".join(f"'{store.url(k)}'" for k in keys)
        opts = {"union_by_name": True, **self.spec.options}
        args = "".join(f", {k} = {v!r}" for k, v in opts.items())
        return con.sql(f"SELECT * FROM {self.reader}([{urls}]{args})")



class _PyFileConnector(_GlobFileConnector):
    """Files read in Python (not by DuckDB). src: local path or file-like."""

    def _read(self, con, src, name: str) -> duckdb.DuckDBPyRelation:
        raise NotImplementedError

    def relation(self, con, item):
        src = io.BytesIO(read_url(item.key)) if item.key.startswith("s3://") else item.key
        return self._read(con, src, os.path.basename(item.key))

    def replay(self, con, store, key):
        name = os.path.basename(key).split("-", 1)[-1]  # drop the bronze uuid prefix
        return self._read(con, io.BytesIO(store.get_bytes(key)), name)


class CsvConnector(_GlobFileConnector):
    kind = "csv"
    reader = "read_csv"
    # EXPLORE: CSV type sniffing drifts between files (e.g. "1" vs "1.0") and fakes a
    # schema change. Pin types from the current schema version, or sniff on more rows?


class JsonConnector(_GlobFileConnector):
    kind = "json"
    reader = "read_json_auto"


class ParquetConnector(_GlobFileConnector):
    kind = "parquet"
    reader = "read_parquet"


class AvroConnector(_GlobFileConnector):
    kind, reader, extension = "avro", "read_avro", "avro"


class ExcelConnector(_GlobFileConnector):
    kind, reader, extension = "excel", "read_xlsx", "excel"  # options: sheet, header


class OrcConnector(_PyFileConnector):
    kind = "orc"  # pyarrow.orc.read_table(...) -> con.from_arrow(...)

    def _read(self, con, src, name: str) -> duckdb.DuckDBPyRelation:
        tabela = pyarrow.orc.read_table(src)
        return con.from_arrow(tabela)


class XmlConnector(_PyFileConnector):
    kind = "xml"

    def _read(self, con, src, name: str) -> duckdb.DuckDBPyRelation:
        # xml.etree iterparse over a repeated element (spec.options["record_tag"]).

        tag = self.spec.options["record_tag"]
        rows = []
        for _, elem in ET.iterparse(src):
            if elem.tag == tag:
                row = dict(elem.attrib)  # attributes: {"id": "1"}
                for child in elem:  # children: <name>, <price>
                    row[child.tag] = child.text
                rows.append(row)
                elem.clear()  # free memory
        return con.from_arrow(pa.Table.from_pylist(rows))


class PdfConnector(_PyFileConnector):
    """PDF -> one row per page: (file, page, text), for full-text-style SQL.
    Extracting tables inside the PDF (pdfplumber.extract_tables) is future work.
    """

    kind = "pdf"

    def _read(self, con, src, name: str) -> duckdb.DuckDBPyRelation:
        rows = []
        with pdfplumber.open(src) as pdf:
            for i, page in enumerate(pdf.pages, start=1):
                rows.append(
                    {
                        "file": name,
                        "page": i,
                        "text": page.extract_text() or "",
                    }
                )
        return con.from_arrow(pa.Table.from_pylist(rows))
