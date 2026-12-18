"""Connector contract: every source format implements discover() + relation()."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass

import duckdb

from homelake.models import Schema, SourceSpec
from homelake.storage import ObjectStore


@dataclass
class SourceItem:
    """One unit the monitor can detect as new/changed (a file, a table, an API page)."""

    key: str  # path, table name, URL
    fingerprint: str  # etag / mtime+size / max(updated_at) — used to detect change


class Connector(ABC):
    kind: str = ""

    def __init__(self, spec: SourceSpec):
        self.spec = spec

    @abstractmethod
    def discover(self) -> list[SourceItem]:
        """List items currently in the source."""

    @abstractmethod
    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        """A DuckDB relation over one item, read in place: federation, and ingestion of
        items without a bronze copy."""

    def raw(self, item: SourceItem) -> tuple[str, bytes] | None:
        """(file name, bytes) of what the source returned, for the bronze copy.

        Only needed for non-file items (API responses...): file items are copied
        straight from disk. Ingestion reads that copy back with replay().
        None = nothing to keep (e.g. a database table): ingestion uses relation().
        """
        return None

    def replay(
        self, con: duckdb.DuckDBPyConnection, store: ObjectStore, key: str
    ) -> duckdb.DuckDBPyRelation:
        """A relation over a bronze copy this connector made, read exactly as
        relation() reads the original (ingestion and `homelake rebuild`)."""
        raise NotImplementedError(f"{self.kind}: no bronze copy to replay")

    def replay_many(
        self, con: duckdb.DuckDBPyConnection, store: ObjectStore, keys: list[str]
    ) -> duckdb.DuckDBPyRelation | None:
        """Several bronze copies as one relation, columns matched by name; None if
        this connector can only replay them one by one."""
        return None

    def schema(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> Schema:
        rel = self.relation(con, item)
        return list(zip(rel.columns, [str(t) for t in rel.types], strict=True))

    # EXPLORE: semi-structured sources (JSON, XML, API) — infer schema from a sample
    # vs. full scan; nested structs flattened or kept as STRUCT? Affects schema evolution.
