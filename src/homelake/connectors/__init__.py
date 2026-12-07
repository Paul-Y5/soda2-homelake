"""Connector registry: SourceSpec.kind -> Connector class."""

from homelake.connectors.adapters import (
    ApiConnector,
    AvroConnector,
    ExcelConnector,
    OrcConnector,
    PdfConnector,
    XmlConnector,
)
from homelake.connectors.base import Connector, SourceItem
from homelake.connectors.files import CsvConnector, JsonConnector, ParquetConnector
from homelake.connectors.postgres import PostgresConnector
from homelake.models import SourceSpec

REGISTRY: dict[str, type[Connector]] = {
    c.kind: c
    for c in (
        CsvConnector,
        JsonConnector,
        ParquetConnector,
        PostgresConnector,
        ExcelConnector,
        ApiConnector,
        XmlConnector,
        PdfConnector,
        AvroConnector,
        OrcConnector,
    )
}


def connector_for(spec: SourceSpec) -> Connector:
    return REGISTRY[spec.kind](spec)


__all__ = ["REGISTRY", "Connector", "SourceItem", "connector_for"]
