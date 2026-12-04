import psycopg
import pytest

from homelake.catalog import Catalog, CommitConflict
from homelake.config import settings
from homelake.models import DataFile
from homelake.schema import diff_schemas

pytestmark = pytest.mark.integration


@pytest.fixture
def catalog():
    try:
        with psycopg.connect(settings.pg_dsn) as conn:
            conn.execute(
                "TRUNCATE hl.datasets, hl.schema_versions, hl.snapshots, hl.data_files, "
                "hl.read_leases, hl.quarantine, hl.partition_stats RESTART IDENTITY CASCADE"
            )
    except psycopg.OperationalError:
        pytest.skip("postgres down (docker compose up -d)")
    return Catalog(settings.pg_dsn)


def test_new_dataset_has_no_schema(catalog):
    catalog.ensure_dataset("ds")
    assert catalog.current_schema("ds") == (0, [])


def test_schema_versions_increment(catalog):
    catalog.ensure_dataset("ds")
    v1 = [("id", "INTEGER")]
    v2 = [*v1, ("email", "VARCHAR")]

    assert catalog.add_schema_version("ds", v1, diff_schemas([], v1)) == 1
    assert catalog.add_schema_version("ds", v2, diff_schemas(v1, v2)) == 2
    assert catalog.current_schema("ds") == (2, v2)


def test_add_schema_version_unknown_dataset(catalog):
    with pytest.raises(KeyError):
        catalog.add_schema_version("nope", [("id", "INTEGER")], [])


# ---- snapshots & commit --------------------------------------------------------


def df(path):
    return DataFile(path=path, partition="", size_bytes=10, row_count=1, schema_version=1)


def paths(snap):
    return {f.path for f in snap.files}


def test_new_dataset_snapshot_is_empty(catalog):
    catalog.ensure_dataset("ds")
    snap = catalog.snapshot("ds")
    assert snap.snapshot_id == 0
    assert snap.files == []


def test_commit_and_time_travel(catalog):
    catalog.ensure_dataset("ds")
    assert catalog.commit("ds", 0, "append", add=[df("a"), df("b")], remove=[]) == 1
    assert catalog.commit("ds", 1, "compact", add=[df("c")], remove=["a"]) == 2
    assert paths(catalog.snapshot("ds")) == {"b", "c"}
    assert paths(catalog.snapshot("ds", 1)) == {"a", "b"}


def test_stale_base_conflicts(catalog):
    catalog.ensure_dataset("ds")
    catalog.commit("ds", 0, "append", add=[df("a")], remove=[])
    with pytest.raises(CommitConflict):
        catalog.commit("ds", 0, "append", add=[df("b")], remove=[])


def test_double_remove_conflicts(catalog):
    catalog.ensure_dataset("ds")
    catalog.commit("ds", 0, "append", add=[df("a")], remove=[])
    catalog.commit("ds", 1, "compact", add=[df("b")], remove=["a"])
    with pytest.raises(CommitConflict):
        catalog.commit("ds", 2, "compact", add=[df("c")], remove=["a"])
    snap = catalog.snapshot("ds")  # rollback: nothing changed
    assert snap.snapshot_id == 2
    assert paths(snap) == {"b"}


# ---- leases, GC, workload stats -------------------------------------------------


def _remove_a(catalog):
    """s1 = {a}, s2 = {b}: `a` is tombstoned at s2."""
    catalog.ensure_dataset("ds")
    catalog.commit("ds", 0, "append", add=[df("a")], remove=[])
    catalog.commit("ds", 1, "compact", add=[df("b")], remove=["a"])


def test_lease_protects_tombstoned_files(catalog):
    _remove_a(catalog)
    lease = catalog.acquire_lease("ds", 1)  # a reader still on s1 sees `a`
    assert "a" not in catalog.gc_candidates(0)
    catalog.release_lease(lease)
    assert catalog.gc_candidates(0) == ["a"]


def test_lease_on_newer_snapshot_does_not_block(catalog):
    _remove_a(catalog)
    catalog.acquire_lease("ds", 2)  # s2 no longer contains `a`
    assert catalog.gc_candidates(0) == ["a"]


def test_expired_lease_does_not_block(catalog):
    _remove_a(catalog)
    catalog.acquire_lease("ds", 1, ttl_s=-1)
    assert catalog.gc_candidates(0) == ["a"]


def test_retention_keeps_recent_tombstones(catalog):
    _remove_a(catalog)
    assert catalog.gc_candidates(3600) == []


def test_mark_deleted_removes_candidate(catalog):
    _remove_a(catalog)
    catalog.mark_deleted(["a"])
    assert catalog.gc_candidates(0) == []


def test_acquire_lease_unknown_dataset(catalog):
    with pytest.raises(KeyError):
        catalog.acquire_lease("nope", 1)


def test_record_read_counts(catalog):
    catalog.ensure_dataset("ds")
    catalog.record_read("ds", ["p1", "p2"])
    catalog.record_read("ds", ["p1"])
    with psycopg.connect(settings.pg_dsn) as conn:
        rows = conn.execute(
            "SELECT partition, reads FROM hl.partition_stats ORDER BY partition"
        ).fetchall()
    assert rows == [("p1", 2), ("p2", 1)]


# ---- edge cases (review fixes) ---------------------------------------------------


def test_duplicate_remove_is_not_a_conflict(catalog):
    catalog.ensure_dataset("ds")
    catalog.commit("ds", 0, "append", add=[df("a")], remove=[])
    assert catalog.commit("ds", 1, "compact", add=[df("b")], remove=["a", "a"]) == 2
    assert paths(catalog.snapshot("ds")) == {"b"}


def test_commit_many_files(catalog):
    catalog.ensure_dataset("ds")
    catalog.commit("ds", 0, "append", add=[df(f"f{i}") for i in range(1000)], remove=[])
    assert len(catalog.snapshot("ds").files) == 1000


@pytest.mark.parametrize("snapshot_id", [-1, 5])
def test_snapshot_out_of_range(catalog, snapshot_id):
    catalog.ensure_dataset("ds")
    catalog.commit("ds", 0, "append", add=[df("a")], remove=[])
    with pytest.raises(ValueError):
        catalog.snapshot("ds", snapshot_id)


def test_time_travel_reports_old_schema_version(catalog):
    catalog.ensure_dataset("ds")
    v1 = [("id", "INTEGER")]
    v2 = [*v1, ("email", "VARCHAR")]
    catalog.add_schema_version("ds", v1, diff_schemas([], v1))
    catalog.commit("ds", 0, "append", add=[df("a")], remove=[])  # files at v1
    catalog.add_schema_version("ds", v2, diff_schemas(v1, v2))
    new = DataFile(path="b", partition="", size_bytes=10, row_count=1, schema_version=2)
    catalog.commit("ds", 1, "append", add=[new], remove=[])
    assert catalog.snapshot("ds", 1).schema_version == 1
    assert catalog.snapshot("ds").schema_version == 2


def test_record_read_unknown_dataset(catalog):
    with pytest.raises(KeyError):
        catalog.record_read("nope", ["p1"])
