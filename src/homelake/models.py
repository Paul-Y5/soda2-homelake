"""Core domain objects shared by every module."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

# A schema is an ordered list of (column name, DuckDB type), e.g. [("id", "BIGINT")].
Schema = list[tuple[str, str]]

# Hidden column of every silver file: the ingestion each row came from. Its value is the
# `ingest_id` in that append's hl.snapshots summary. Never part of a registered schema,
# so the query views do not show it.
INGEST_ID = "_hl_ingest_id"


class Layer(str, Enum):
    """Medallion layers, used as the top-level storage prefix."""

    BRONZE = "bronze"  # raw copy of what arrived
    SILVER = "silver"  # typed Parquet, schema-reconciled
    GOLD = "gold"  # curated / aggregated views
    # Not a storage prefix: an auto dataset being promoted, still read in place until
    # its ingestion completes (then silver).
    NATIVE = "native"


class ChangeKind(str, Enum):
    """Schema change classes (docs/architecture.md, 'Schema evolution')."""

    NONE = "none"
    ADD_COLUMN = "add_column"
    WIDEN_TYPE = "widen_type"
    REORDER = "reorder"
    RENAME = "rename"
    DROP_COLUMN = "drop_column"
    INCOMPATIBLE_TYPE = "incompatible_type"

    @property
    def breaking(self) -> bool:
        return self is ChangeKind.INCOMPATIBLE_TYPE


@dataclass
class SchemaChange:
    kind: ChangeKind
    column: str | None = None
    old: str | None = None
    new: str | None = None


@dataclass
class DataFile:
    path: str
    partition: str
    size_bytes: int
    row_count: int
    schema_version: int


@dataclass
class Snapshot:
    """An immutable, complete list of files that a query reads."""

    dataset: str
    snapshot_id: int
    schema_version: int
    files: list[DataFile] = field(default_factory=list)


@dataclass
class SourceSpec:
    """Where a dataset comes from. `kind` selects the connector."""

    name: str
    kind: str  # csv | json | parquet | postgres | excel | xml | avro | orc | pdf | api
    uri: str  # path/glob, s3://..., DSN, URL
    options: dict = field(default_factory=dict)
    mode: str = "ingest"
    # "ingest" (materialize to Parquet) | "federate" (query in place) | "auto" (federate,
    # ingest once hot) | "lazy" (copy to bronze only, rebuild silver once hot)
    # Dataset the source feeds (default: its own name). Several sources can share one,
    # e.g. CSV + JSON files of the same entity; schema evolution reconciles them.
    dataset: str = ""

    def __post_init__(self) -> None:
        self.dataset = self.dataset or self.name
