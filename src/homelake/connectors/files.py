"""File connectors that DuckDB reads natively: CSV, JSON, Parquet (local or s3://)."""

from __future__ import annotations

import glob
import os

import duckdb

from homelake.connectors.base import Connector, SourceItem


class _GlobFileConnector(Connector):
    reader: str = ""

    def discover(self) -> list[SourceItem]:
        # TODO: s3:// URIs -> use duckdb `glob()` table function or the ObjectStore.
        items = []
        for path in sorted(glob.glob(self.spec.uri, recursive=True)):
            st = os.stat(path)
            items.append(SourceItem(key=path, fingerprint=f"{st.st_mtime_ns}:{st.st_size}"))
        return items

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        opts = "".join(f", {k} = {v!r}" for k, v in self.spec.options.items())
        return con.sql(f"SELECT * FROM {self.reader}('{item.key}'{opts})")

    def replay(self, con: duckdb.DuckDBPyConnection, store, key: str) -> duckdb.DuckDBPyRelation:
        return self.relation(con, SourceItem(key=store.url(key), fingerprint=""))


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
