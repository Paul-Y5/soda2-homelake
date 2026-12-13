"""Garbage collection of tombstoned files and orphan files."""

from __future__ import annotations

from dataclasses import dataclass, field

from homelake.catalog import Catalog
from homelake.models import Layer
from homelake.storage import ObjectStore

# Orphans have no lease to protect them: an ingestion or compaction that is still
# writing has files in _staging/ or silver/ that no commit references yet. Only age
# tells them apart from leftovers of a crash, so never go below an hour, whatever
# the retention (Iceberg's remove_orphan_files and Delta's VACUUM do the same).
ORPHAN_MIN_AGE_S = 3600


@dataclass
class GcResult:
    tombstoned: list[str] = field(default_factory=list)  # removed by a commit, now unreachable
    orphans: list[str] = field(default_factory=list)  # written but never committed


def collect(
    catalog: Catalog,
    store: ObjectStore,
    retention_s: int,
    dry_run: bool = False,
    orphan_age_s: int | None = None,
) -> GcResult:
    """Delete files no reader can reach anymore.

    1. tombstoned: removed by a commit (rebuild, compaction) more than `retention_s`
       ago and not in a snapshot that a live read lease pins.
    2. orphans: files in _staging/ or silver/ that no commit references (crashed
       ingestions/rebuilds), older than `orphan_age_s` (default: retention, at
       least ORPHAN_MIN_AGE_S) so a running writer that has not committed yet keeps
       its files. E4 found this the hard way: with retention 0, GC deleted the
       outputs of a compaction between its write and its commit.

    Safety argument for the report: a file is deleted only if no snapshot that a
    live lease pins contains it -> no running query can lose a file. Time travel
    to snapshots older than the retention is given up for the space (as Iceberg's
    expire_snapshots). Bronze is never touched: it is the source of truth.
    """
    res = GcResult(tombstoned=catalog.gc_candidates(retention_s))
    if orphan_age_s is None:
        orphan_age_s = max(retention_s, ORPHAN_MIN_AGE_S)
    known = catalog.known_paths()
    for prefix in ("_staging/", f"{Layer.SILVER.value}/", f"{Layer.GOLD.value}/"):
        res.orphans += [k for k in store.stale(prefix, orphan_age_s) if k not in known]
    if not dry_run:
        # Delete, then record: a crash in between only means deleting again next time.
        store.delete(res.tombstoned + res.orphans)
        catalog.mark_deleted(res.tombstoned)
    return res
