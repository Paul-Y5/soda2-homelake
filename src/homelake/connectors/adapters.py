"""Thin adapters for the other formats (Excel, XML, Avro, ORC, PDF, REST API).

Each is a thin adapter that turns the source into an Arrow table / DuckDB relation.
Priority order suggested by effort vs. demo value: Excel > API > XML > PDF > Avro/ORC.
"""

from __future__ import annotations

import duckdb

from homelake.connectors.base import Connector, SourceItem


class ExcelConnector(Connector):
    kind = "excel"

    def discover(self) -> list[SourceItem]:
        raise NotImplementedError  # TODO: same glob logic as files.py

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        # DuckDB `excel` extension: read_xlsx(path, sheet=...). One dataset per sheet?
        raise NotImplementedError  # TODO


class ApiConnector(Connector):
    """REST/JSON API. spec.options: {"records_path": "data.items", "paginate": "cursor"}."""

    kind = "api"

    def discover(self) -> list[SourceItem]:
        raise NotImplementedError  # TODO: one item per page / time window

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        # httpx GET -> list[dict] -> pyarrow.Table.from_pylist -> con.from_arrow(...)
        # EXPLORE: APIs change schema silently (new fields) — the best live demo of
        # schema evolution: point at a mock API and add a field while the monitor runs.
        raise NotImplementedError  # TODO


class XmlConnector(Connector):
    kind = "xml"

    def discover(self) -> list[SourceItem]:
        raise NotImplementedError  # TODO

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        # xml.etree iterparse over a repeated element (spec.options["record_tag"]).
        raise NotImplementedError  # TODO


class PdfConnector(Connector):
    """PDF -> rows. Two possible meanings, pick one and say so in the report:
    (a) tables inside the PDF (pdfplumber.extract_tables), or
    (b) one row per page: (file, page, text) — enables SQL full-text-ish queries.
    """

    kind = "pdf"

    def discover(self) -> list[SourceItem]:
        raise NotImplementedError  # TODO

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        raise NotImplementedError  # TODO


class AvroConnector(Connector):
    kind = "avro"  # DuckDB `avro` extension: read_avro(...)

    def discover(self) -> list[SourceItem]:
        raise NotImplementedError  # TODO

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        raise NotImplementedError  # TODO


class OrcConnector(Connector):
    kind = "orc"  # pyarrow.orc.read_table(...) -> con.from_arrow(...)

    def discover(self) -> list[SourceItem]:
        raise NotImplementedError  # TODO

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        raise NotImplementedError  # TODO
