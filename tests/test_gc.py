"""GC: tombstoned files go after retention unless leased; orphans go; bronze stays."""

import os

from homelake.compaction.gc import collect
from homelake.models import DataFile
from homelake.storage import LocalStore


def _file(store, key, age_s=0):
    p = store.root / key
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b"x")
    t = p.stat().st_mtime - age_s
    os.utime(p, (t, t))
    return key


def _lake(catalog, tmp_path):
    """s1 = {a}, s2 = {b}: `a` is tombstoned at s2."""
    store = LocalStore(str(tmp_path / "lake"))
    a, b = _file(store, "silver/ds/a.parquet"), _file(store, "silver/ds/b.parquet")
    catalog.ensure_dataset("ds")
    catalog.commit("ds", 0, "append", add=[DataFile(a, "", 1, 1, 1)], remove=[])
    catalog.commit("ds", 1, "rebuild", add=[DataFile(b, "", 1, 1, 1)], remove=[a])
    return store, a, b


def test_gc_deletes_tombstoned_and_orphans_only(catalog, tmp_path):
    store, a, b = _lake(catalog, tmp_path)
    staged = _file(store, "_staging/silver/ds/c.parquet", age_s=7200)
    stray = _file(store, "silver/ds/d.parquet", age_s=7200)
    fresh = _file(store, "silver/ds/e.parquet")  # a running ingestion's, not committed yet
    bronze = _file(store, "bronze/ds/raw.csv", age_s=3600)

    dry = collect(catalog, store, 0, dry_run=True)
    assert dry.tombstoned == [a] and (store.root / a).exists()

    res = collect(catalog, store, 60)
    assert res.tombstoned == []  # removed just now: still within retention
    assert sorted(res.orphans) == [staged, stray]

    res = collect(catalog, store, 0)
    assert res.tombstoned == [a] and res.orphans == []  # a writer may still commit `fresh`
    assert collect(catalog, store, 0, orphan_age_s=0).orphans == [fresh]
    left = {k for k, _ in store.list("")}
    assert left == {b, bronze}
    assert collect(catalog, store, 0).tombstoned == []  # marked deleted


def test_gc_keeps_files_a_reader_still_needs(catalog, tmp_path):
    store, a, _ = _lake(catalog, tmp_path)
    lease = catalog.acquire_lease("ds", 1)  # query running on s1, which still has `a`
    assert collect(catalog, store, 0).tombstoned == []
    assert (store.root / a).exists()
    catalog.release_lease(lease)
    assert collect(catalog, store, 0).tombstoned == [a]
