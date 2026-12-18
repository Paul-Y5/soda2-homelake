"""Ingestion pipeline: source file -> bronze copy -> Parquet -> catalog commit."""

import duckdb
import psycopg
import pytest

from homelake.catalog import CommitConflict
from homelake.config import settings
from homelake.connectors import SourceItem, connector_for
from homelake.ingestion import ingest_item, rebuild
from homelake.models import INGEST_ID, SourceSpec
from homelake.schema import Decision
from homelake.storage import LocalStore

pytestmark = pytest.mark.integration


@pytest.fixture
def env(catalog, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    store = LocalStore(str(tmp_path / "lake"))
    con = duckdb.connect()

    def ingest(name, text, dataset="sales", partition_by=None):
        path = raw / name
        path.write_text(text)
        spec = SourceSpec(name="src", kind="csv", uri=str(raw / "*.csv"))
        item = SourceItem(key=str(path), fingerprint="x")
        return ingest_item(
            con, catalog, store, connector_for(spec), dataset, item, partition_by=partition_by
        )

    def rows(dataset="sales"):
        snap = catalog.snapshot(dataset)
        urls = [store.url(f.path) for f in snap.files]
        return con.sql(
            f"SELECT * EXCLUDE ({INGEST_ID}) "
            f"FROM read_parquet({urls}, union_by_name = true) ORDER BY id"
        ).fetchall()

    return ingest, rows, catalog, store


def test_first_ingest_creates_schema_and_snapshot(env):
    ingest, rows, catalog, store = env
    res = ingest("a.csv", "id,amount\n1,1.5\n2,2.5\n")

    assert res.decision is Decision.EVOLVE  # new dataset -> schema v1
    assert (res.snapshot_id, res.rows) == (1, 2)
    assert catalog.current_schema("sales") == (1, [("id", "BIGINT"), ("amount", "DOUBLE")])
    (f,) = catalog.snapshot("sales").files
    assert f.path.startswith("silver/sales/") and f.row_count == 2 and f.size_bytes > 0
    assert rows() == [(1, 1.5), (2, 2.5)]
    assert [k for k, _ in store.list("bronze/sales")]  # raw copy kept
    assert store.list("_staging") == []  # nothing left behind


def test_same_schema_appends_without_new_version(env):
    ingest, rows, catalog, _ = env
    ingest("a.csv", "id,amount\n1,1.5\n")
    res = ingest("b.csv", "id,amount\n2,2.5\n")

    assert res.decision is Decision.ACCEPT
    assert catalog.current_schema("sales")[0] == 1
    assert len(rows()) == 2


def test_narrower_type_is_cast_to_current(env):
    ingest, rows, _, _ = env
    ingest("a.csv", "id,amount\n1,1.5\n")
    res = ingest("b.csv", "id,amount\n2,3\n")  # sniffed as BIGINT

    assert res.decision is Decision.ACCEPT
    assert rows() == [(1, 1.5), (2, 3.0)]


def test_added_column_evolves_and_old_rows_stay_queryable(env):
    ingest, rows, catalog, _ = env
    ingest("a.csv", "id,amount\n1,1.5\n")
    res = ingest("b.csv", "id,amount,email\n2,2.5,x@y.pt\n")

    assert res.decision is Decision.EVOLVE
    version, schema = catalog.current_schema("sales")
    assert version == 2 and ("email", "VARCHAR") in schema
    assert rows() == [(1, 1.5, None), (2, 2.5, "x@y.pt")]
    assert {f.schema_version for f in catalog.snapshot("sales").files} == {1, 2}


def test_reorder_only_does_not_create_a_version(env):
    ingest, rows, catalog, _ = env
    ingest("a.csv", "id,amount\n1,1.5\n")
    ingest("b.csv", "amount,id\n2.5,2\n")

    assert catalog.current_schema("sales")[0] == 1
    assert rows() == [(1, 1.5), (2, 2.5)]


def test_incompatible_type_is_quarantined(env):
    ingest, rows, catalog, store = env
    ingest("a.csv", "id,amount\n1,1.5\n")
    res = ingest("b.csv", "id,amount\n2,2026-01-01\n")  # DATE into DOUBLE

    assert res.decision is Decision.QUARANTINE and res.snapshot_id is None
    assert catalog.snapshot("sales").snapshot_id == 1  # nothing committed
    assert rows() == [(1, 1.5)]
    with psycopg.connect(settings.pg_dsn) as conn:
        (path, reason) = conn.execute("SELECT path, reason FROM hl.quarantine").fetchone()
    assert path.endswith("b.csv")
    assert reason["changes"][0]["kind"] == "incompatible_type"
    assert len(store.list("bronze/sales")) == 2  # the raw file is kept for inspection
    assert store.list("_staging") == []


def test_partitioned_ingest_writes_one_file_per_partition(env):
    ingest, _, catalog, _ = env
    res = ingest(
        "a.csv", "id,amount,year\n1,1.5,2025\n2,2.5,2026\n3,3.5,2026\n", partition_by=["year"]
    )

    files = catalog.snapshot("sales").files
    assert sorted((f.partition, f.row_count) for f in files) == [("year=2025", 1), ("year=2026", 2)]
    assert all(f.path.startswith(f"silver/sales/{f.partition}/") for f in files)
    assert res.rows == 3


def test_commit_conflict_is_retried(env, monkeypatch):
    ingest, rows, catalog, _ = env
    ingest("a.csv", "id,amount\n1,1.5\n")
    real_commit, calls = catalog.commit, []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            real_commit("sales", 1, "append", add=[], remove=[])  # another writer wins
            raise CommitConflict("sales")
        return real_commit(*args, **kwargs)

    monkeypatch.setattr(catalog, "commit", flaky)
    res = ingest("b.csv", "id,amount\n2,2.5\n")

    assert res.snapshot_id == 3 and len(calls) == 2
    assert len(rows()) == 2


def test_rebuild_regenerates_silver_from_bronze(env):
    """Silver is derived data: delete it and the bronze copies bring it back,
    schema evolution, partitions and quarantine included."""
    ingest, rows, catalog, store = env
    part = ["year"]
    ingest("a.csv", "id,amount,year\n1,1.5,2025\n2,2.5,2026\n", partition_by=part)
    ingest("b.csv", "id,amount,year,email\n3,3,2026,x@y.pt\n", partition_by=part)
    ingest("c.csv", "id,amount,year\n4,2026-01-01,2026\n", partition_by=part)  # quarantined
    before, versions = rows(), catalog.current_schema("sales")
    old = catalog.snapshot("sales")
    store.delete([f.path for f in old.files])  # silver lost

    res = rebuild(duckdb.connect(), catalog, store, "sales")

    assert (res.items, res.rows, res.rows_before) == (2, 3, 3)
    assert (
        rows() == before == [(1, 1.5, 2025, None), (2, 2.5, 2026, None), (3, 3.0, 2026, "x@y.pt")]
    )
    assert catalog.current_schema("sales") == versions  # history kept, no new version
    snap = catalog.snapshot("sales")
    assert snap.snapshot_id == res.snapshot_id == old.snapshot_id + 1
    assert sorted(f.partition for f in snap.files) == ["year=2025", "year=2026", "year=2026"]
    assert not {f.path for f in snap.files} & {f.path for f in old.files}
    assert store.list("_staging") == []


def test_rebuild_needs_the_bronze_copies(env):
    ingest, _, catalog, store = env
    ingest("a.csv", "id\n1\n")
    store.delete([k for k, _ in store.list("bronze/sales")])

    with pytest.raises(FileNotFoundError, match="bronze copies are missing"):
        rebuild(duckdb.connect(), catalog, store, "sales")
    assert catalog.current_snapshot_id("sales") == 1  # nothing committed


def test_silver_matches_bronze_if_the_source_changes_meanwhile(env, tmp_path, monkeypatch):
    ingest, rows, _, store = env
    real_put = store.put

    def put_then_change(local_path, key):
        real_put(local_path, key)
        (tmp_path / "raw" / "a.csv").write_text("id,amount\n1,99.5\n")

    monkeypatch.setattr(store, "put", put_then_change)
    ingest("a.csv", "id,amount\n1,1.5\n")

    ((key, _),) = store.list("bronze/sales")
    assert store.get_bytes(key) == b"id,amount\n1,1.5\n"
    assert rows() == [(1, 1.5)]


def test_failed_ingest_leaves_no_bronze_copy(env, tmp_path):
    _, _, catalog, store = env
    bad = tmp_path / "raw" / "bad.json"
    bad.write_text("{ not json")
    conn = connector_for(SourceSpec(name="src", kind="json", uri=str(bad)))

    with pytest.raises(duckdb.Error) as err:
        ingest_item(duckdb.connect(), catalog, store, conn, "sales", SourceItem(str(bad), "x"))
    assert str(bad) in str(err.value) and "bronze" not in str(err.value)
    assert store.list("bronze/sales") == []


def test_hive_folders_of_the_source_stay_columns(env, tmp_path):
    ingest, rows, catalog, store = env
    (tmp_path / "raw" / "year=2026").mkdir()
    ingest("year=2026/a.csv", "id,amount\n1,1.5\n")

    assert rows() == [(1, 1.5, 2026)]
    rebuild(duckdb.connect(), catalog, store, "sales")
    assert rows() == [(1, 1.5, 2026)]


def test_ingest_records_where_the_rows_came_from(env, tmp_path):
    ingest, _, catalog, store = env
    ingest("a.csv", "id\n1\n2\n")

    ((_, summary),) = catalog.ingest_log("sales")
    assert summary["item"] == str(tmp_path / "raw" / "a.csv")
    assert summary["fingerprint"] == "x"
    (f,) = catalog.snapshot("sales").files
    ids = duckdb.sql(f"SELECT DISTINCT {INGEST_ID} FROM '{store.url(f.path)}'").fetchall()
    assert ids == [(summary["ingest_id"],)]


@pytest.mark.parametrize("column", [INGEST_ID, INGEST_ID.upper()])
def test_reserved_column_is_refused(env, column):
    ingest, _, catalog, store = env
    with pytest.raises(ValueError, match="reserved"):
        ingest("a.csv", f"id,{column}\n1,x\n")
    assert catalog.current_schema("sales") == (0, [])
    assert store.list("bronze/sales") == []


BIG = 2**53 + 1  # first integer a DOUBLE cannot hold


def test_bigint_too_large_for_double_column_is_quarantined(env):
    ingest, rows, _, _ = env
    ingest("a.csv", "id,amount\n1,1.5\n")
    res = ingest("b.csv", f"id,amount\n2,{BIG}\n")  # BIGINT into DOUBLE: would round

    assert res.decision is Decision.QUARANTINE
    assert rows() == [(1, 1.5)]
    assert ingest("c.csv", "id,amount\n3,3\n").decision is Decision.ACCEPT  # small: cast


def test_widening_bigint_with_large_values_to_double_is_quarantined(env):
    ingest, rows, catalog, _ = env
    ingest("a.csv", f"id,n\n1,{BIG}\n")
    res = ingest("b.csv", "id,n\n2,1.5\n")  # widening would round the stored value

    assert res.decision is Decision.QUARANTINE
    assert catalog.current_schema("sales") == (1, [("id", "BIGINT"), ("n", "BIGINT")])
    assert rows() == [(1, BIG)]


def test_widening_small_bigint_to_double_still_evolves(env):
    ingest, rows, _, _ = env
    ingest("a.csv", "id,n\n1,7\n")
    assert ingest("b.csv", "id,n\n2,1.5\n").decision is Decision.EVOLVE
    assert rows() == [(1, 7.0), (2, 1.5)]
