"""Thin adapters for the other formats (Excel, XML, Avro, ORC, PDF, REST API).

Each is a thin adapter that turns the source into an Arrow table / DuckDB relation.
Priority order suggested by effort vs. demo value: Excel > API > XML > PDF > Avro/ORC.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json

import duckdb
import httpx
import pyarrow as pa

from homelake.connectors.base import Connector, SourceItem


class ExcelConnector(Connector):
    kind = "excel"

    def discover(self) -> list[SourceItem]:
        raise NotImplementedError  # TODO: same glob logic as files.py

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        # DuckDB `excel` extension: read_xlsx(path, sheet=...). One dataset per sheet?
        raise NotImplementedError  # TODO


class ApiConnector(Connector):
    """REST/JSON API: one GET of spec.uri is one item.

    spec.options:
        records_path  dotted path to the records, e.g. "hourly" (default: the body)
        time_column   column turned into a UTC TIMESTAMP named `time`: ISO strings
                      are cast, integers are read as unix seconds
        params        extra query parameters

    Records can be a list of objects (row-wise) or an object of equal-length arrays
    (column-wise, e.g. Open-Meteo `hourly`). Scalars next to the arrays (units,
    licence text) are dropped.

    The fingerprint hashes the records, not the whole body (APIs add volatile fields
    such as `generationtime_ms`), so an unchanged response is not re-ingested.
    EXPLORE: overlapping windows (e.g. past_days=1) append duplicate rows; an
    incremental watermark on `time` would ingest only new rows.
    """

    kind = "api"

    def __init__(self, spec):
        super().__init__(spec)
        self._cache: dict[str, pa.Table] = {}
        self._raw: dict[str, tuple[str, bytes]] = {}

    def discover(self) -> list[SourceItem]:
        table = self._fetch(self.spec.uri)
        digest = hashlib.sha256(json.dumps(table.to_pylist(), default=str).encode()).hexdigest()
        return [SourceItem(key=self.spec.uri, fingerprint=digest[:16])]

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        return self._typed(con, self._fetch(item.key))

    def replay(self, con: duckdb.DuckDBPyConnection, store, key: str) -> duckdb.DuckDBPyRelation:
        body = json.loads(store.get_bytes(key))
        return self._typed(con, records_table(body, self.spec.options.get("records_path", "")))

    def _typed(self, con: duckdb.DuckDBPyConnection, table: pa.Table) -> duckdb.DuckDBPyRelation:
        name = f"_api_{self.spec.name}"
        con.register(name, table)  # registered: views over it stay valid
        rel = con.table(name)
        col = self.spec.options.get("time_column")
        if not col:
            return rel
        types = dict(zip(rel.columns, rel.types, strict=True))
        if col not in types:
            raise ValueError(f"{self.spec.name}: time_column '{col}' not in {rel.columns}")
        if str(types[col]) == "VARCHAR":
            ts = f'CAST("{col}" AS TIMESTAMP)'
        else:  # unix seconds -> naive UTC (to_timestamp would use the session time zone)
            ts = f'make_timestamp(CAST("{col}" AS BIGINT) * 1000000)'
        rest = ", ".join(f'"{c}"' for c in rel.columns if c not in (col, "time"))
        return rel.project(f"{ts} AS time" + (f", {rest}" if rest else ""))

    def _fetch(self, url: str) -> pa.Table:
        if url not in self._cache:
            r = httpx.get(
                url, params=self.spec.options.get("params"), timeout=30, follow_redirects=True
            )
            r.raise_for_status()
            self._cache[url] = records_table(r.json(), self.spec.options.get("records_path", ""))
            stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%S")
            self._raw[url] = (f"{stamp}-{self.spec.name}.json", r.content)
        return self._cache[url]

    def raw(self, item: SourceItem) -> tuple[str, bytes] | None:
        self._fetch(item.key)  # same response that discover()/relation() used
        return self._raw[item.key]


def records_table(body, records_path: str = "") -> pa.Table:
    """JSON body -> Arrow table (row-wise list or column-wise object of arrays)."""
    node = body
    for key in filter(None, records_path.split(".")):
        node = node[key]
    if isinstance(node, list):
        return pa.Table.from_pylist(node)
    if isinstance(node, dict):
        arrays = {k: v for k, v in node.items() if isinstance(v, list)}
        if arrays:
            n = max(len(v) for v in arrays.values())
            return pa.Table.from_pydict({k: v for k, v in arrays.items() if len(v) == n})
    raise ValueError(f"no records at '{records_path or '<body>'}'")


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
