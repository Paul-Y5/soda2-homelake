"""Garbage collection of tombstoned files and orphan staging files."""

from __future__ import annotations

from homelake.catalog import Catalog
from homelake.storage import ObjectStore


def collect(catalog: Catalog, store: ObjectStore, retention_s: int) -> int:
    """Delete files that are (a) tombstoned, (b) older than retention, (c) not leased.

    Also remove _staging/ files older than retention that no commit references
    (crashed ingestions/compactions).

    Safety argument for the report: a file is deleted only if no snapshot that a
    live lease pins contains it -> no running query can lose a file.
    """
    keys = catalog.gc_candidates(retention_s)
    store.delete(keys)
    # TODO: mark deleted_at in hl.data_files; sweep _staging/
    return len(keys)
