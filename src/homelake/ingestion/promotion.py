"""Adaptive materialization: keep data native until reading it costs more than
converting it, then convert (Dremio's reflections, decided by the workload).

Two modes start native (SourceSpec.mode):
  - auto  the source is read in place, like federate; promoting it ingests it.
  - lazy  each item is copied to bronze only; promoting it rebuilds silver from bronze.

Every query that reads a dataset natively counts one read (QueryService, decayed with
settings.reads_half_life_seconds). A dataset is promoted once its reads reach
promote_threshold(kind): ski rental, keep paying a native read until the reads paid
equal one conversion, then convert. After promotion the same SQL reads Parquet,
because the Parquet dataset has the same name as the native view.
"""

from dataclasses import dataclass

import duckdb

from homelake.catalog.catalog import Catalog
from homelake.config import promote_threshold, settings
from homelake.ingestion.monitor import ingest_source
from homelake.ingestion.pipeline import rebuild
from homelake.models import Layer, SourceSpec
from homelake.storage.store import ObjectStore


@dataclass
class Promotion:
    dataset: str
    mode: str  # auto | lazy
    reads: float
    threshold: int


def native(spec: SourceSpec, catalog: Catalog, promoted: set[str]) -> bool:
    """Is this source's dataset still read in its native format? (promoted:
    Catalog.promoted(), the datasets queries read as Parquet)"""
    if spec.mode == "auto":
        return spec.dataset not in promoted
    if spec.mode == "lazy":
        return catalog.layer(spec.dataset) == Layer.BRONZE.value
    return False


def hot(catalog: Catalog, specs: list[SourceSpec]) -> list[tuple[SourceSpec, Promotion]]:
    """Native auto/lazy datasets whose reads reached their kind's threshold."""
    promoted = catalog.promoted()
    out, seen = [], set()
    for spec in specs:
        if spec.dataset in seen or not native(spec, catalog, promoted):
            continue
        seen.add(spec.dataset)
        reads = catalog.native_reads(spec.dataset, settings.reads_half_life_seconds)
        need = promote_threshold(spec.kind)
        if reads >= need - 0.01:  # decay makes 4 quick reads 3.999...
            out.append((spec, Promotion(spec.dataset, spec.mode, reads, need)))
    return out


def promote(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    specs: list[SourceSpec],
    spec: SourceSpec,
) -> None:
    """Convert one native dataset to silver Parquet.

    Queries never see a half-promoted dataset:
    lazy: rebuild silver from every bronze copy as one snapshot; that commit also
    moves the dataset to silver, so queries read bronze until it lands. A lazy
    append committing meanwhile fails the rebuild (retried on the next poll), one
    committing after it fails itself and is ingested again into silver.
    auto: the dataset is `native` while its sources are ingested (queries keep
    reading them in place), and silver once all of them are. If one fails, it stays
    native; the next promotion ingests only the items not ingested yet.
    """
    if spec.mode == "lazy":
        rebuild(con, catalog, store, spec.dataset, layer=Layer.SILVER.value)
        return
    auto = [s for s in specs if s.dataset == spec.dataset and s.mode == "auto"]
    partition_by = next(
        (s.options["partition_by"] for s in auto if "partition_by" in s.options), None
    )
    catalog.ensure_dataset(spec.dataset, partition_by, Layer.NATIVE.value)
    for s in auto:
        ingest_source(con, catalog, store, s)
    if catalog.layer(spec.dataset) == Layer.NATIVE.value:
        catalog.set_layer(spec.dataset, Layer.SILVER.value)


def promote_hot(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    specs: list[SourceSpec],
    on_promote=lambda p: None,
) -> list[Promotion]:
    """Promote every hot dataset; `homelake promote` and the monitor call this."""
    done = []
    for spec, p in hot(catalog, specs):
        promote(con, catalog, store, specs, spec)
        on_promote(p)
        done.append(p)
    return done
