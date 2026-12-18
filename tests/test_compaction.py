import dataclasses

import duckdb
import pytest

from homelake.catalog import CommitConflict
from homelake.compaction import PartitionStats, first_fit_decreasing, score
from homelake.compaction.compactor import Bin, Compactor
from homelake.compaction.gc import collect
from homelake.config import settings
from homelake.connectors import SourceItem, connector_for
from homelake.ingestion import ingest_item, pipeline, rebuild
from homelake.models import INGEST_ID, DataFile, SourceSpec
from homelake.query import QueryService
from homelake.query.lineage import why
from homelake.storage import LocalStore

MB = 1024 * 1024


def test_ffd_respects_target():
    sizes = {f"f{i}": 10 * MB for i in range(25)}
    bins = first_fit_decreasing(sizes, target=64 * MB)
    assert all(sum(sizes[f] for f in b) <= 64 * MB for b in bins)
    assert sum(len(b) for b in bins) == 24  # 4 bins of 6, last singleton dropped


def test_ffd_drops_singletons():
    assert first_fit_decreasing({"big": 100 * MB, "small": 1 * MB}, target=64 * MB) == []


def test_score_threshold():
    p = PartitionStats("ds", "year=2026", small_files=3, total_files=3, total_bytes=3 * MB)
    assert score(p) == 0.0


def test_score_weights_recent_reads():
    cold = PartitionStats("ds", "a", small_files=6, total_files=6, total_bytes=6 * MB)
    hot = dataclasses.replace(cold, reads_recent=20)
    assert score(hot) > score(cold) == 6.0
    assert score(hot, policy="baseline") == score(cold, policy="baseline") == 6.0
    with pytest.raises(ValueError):
        score(cold, policy="nope")


def test_throttle_takes_best_bins_within_budget(catalog):
    c = Compactor(catalog, None, settings, max_mb=10)
    files = [DataFile(f"f{i}", "", 4 * MB, 1, 1) for i in range(4)]
    bins = [
        Bin("cold", 1.0, files[:1]),
        Bin("hot", 9.0, files[1:2]),
        Bin("big", 5.0, files[2:4]),  # 8 MB: no longer fits after `hot`
    ]
    assert [b.dataset for b in c.throttle(bins)] == ["hot", "cold"]
    c.max_bytes = 1  # smaller than any bin: the best one still runs
    assert [b.dataset for b in c.throttle(bins)] == ["hot"]
    c.max_bytes = 0  # no limit
    assert len(c.throttle(bins)) == 3


@pytest.fixture
def lake(catalog, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    store = LocalStore(str(tmp_path / "lake"))
    con = duckdb.connect()
    spec = SourceSpec(name="src", kind="csv", uri=str(raw / "*.csv"))

    def ingest(name, text, partition_by=None, dataset="ev"):
        (raw / name).write_text(text)
        item = SourceItem(key=str(raw / name), fingerprint="x")
        ingest_item(con, catalog, store, connector_for(spec), dataset, item, partition_by)

    def rows(snapshot=None):
        files = catalog.snapshot("ev", snapshot).files
        urls = [store.url(f.path) for f in files]
        return con.sql(
            f"SELECT * EXCLUDE ({INGEST_ID}) "
            f"FROM read_parquet({urls}, union_by_name = true) ORDER BY id"
        ).fetchall()

    return ingest, rows, catalog, store


def compactor(catalog, store, min_files=2):
    return Compactor(catalog, store, settings, min_small_files=min_files)


@pytest.mark.integration
def test_compact_merges_small_files_per_partition(lake):
    ingest, rows, catalog, store = lake
    for i in range(3):
        ingest(f"a{i}.csv", f"id,room\n{i},kitchen\n{10 + i},bath\n", partition_by=["room"])
    ingest("b.csv", "id,room,temp\n20,kitchen,21.5\n", partition_by=["room"])  # schema v2
    before = rows()
    assert len(catalog.snapshot("ev").files) == 7

    res = compactor(catalog, store).compact("ev")
    assert (res.snapshot_id, res.inputs, res.outputs, res.partitions) == (5, 7, 2, 2)
    files = catalog.snapshot("ev").files
    assert sorted(f.partition for f in files) == ["room=bath", "room=kitchen"]
    assert {f.schema_version for f in files} == {2}  # old files migrated to the latest schema
    assert rows() == before
    assert rows(4) == before  # time travel to before compaction still works
    assert compactor(catalog, store).compact("ev").snapshot_id is None  # nothing left


@pytest.mark.integration
def test_compact_waits_for_enough_small_files(lake):
    ingest, _, catalog, store = lake
    ingest("a.csv", "id\n1\n")
    ingest("b.csv", "id\n2\n")
    assert compactor(catalog, store, min_files=3).compact("ev").snapshot_id is None
    assert compactor(catalog, store, min_files=2).compact("ev").snapshot_id == 3


@pytest.mark.integration
def test_compact_rebases_over_a_concurrent_append(lake, monkeypatch):
    ingest, rows, catalog, store = lake
    ingest("a.csv", "id\n1\n")
    ingest("b.csv", "id\n2\n")
    real_commit = catalog.commit

    def append_first(*a, **kw):  # another writer commits while compaction rewrites
        monkeypatch.setattr(catalog, "commit", real_commit)
        ingest("c.csv", "id\n3\n")
        return real_commit(*a, **kw)

    monkeypatch.setattr(catalog, "commit", append_first)
    res = compactor(catalog, store).compact("ev")
    assert res.snapshot_id == 4  # on top of the append (3), not a conflict
    assert rows() == [(1,), (2,), (3,)]
    assert len(catalog.snapshot("ev").files) == 2


@pytest.mark.integration
def test_compact_gives_up_if_inputs_were_replaced(lake, monkeypatch):
    ingest, _, catalog, store = lake
    ingest("a.csv", "id\n1\n")
    ingest("b.csv", "id\n2\n")
    real_commit = catalog.commit

    def other_compaction_first(*a, **kw):
        monkeypatch.setattr(catalog, "commit", real_commit)
        compactor(catalog, store).compact("ev")
        return real_commit(*a, **kw)

    monkeypatch.setattr(catalog, "commit", other_compaction_first)
    with pytest.raises(CommitConflict):
        compactor(catalog, store).compact("ev")
    committed = catalog.known_paths()
    assert {k for k, _ in store.list("silver/ev")} <= committed  # loser's outputs cleaned up


@pytest.mark.integration
def test_compaction_does_not_disrupt_queries(lake):
    """E4: a query running during compaction + GC keeps its snapshot and its files."""
    ingest, _, catalog, store = lake
    for i in range(4):
        ingest(f"a{i}.csv", f"id,v\n{i},{i * 1.5}\n")
    qs = QueryService(catalog, store, [])
    with qs.session() as con:
        expected = con.sql("SELECT sum(v), count(*) FROM ev").fetchall()
        compactor(catalog, store).compact("ev")
        assert collect(catalog, store, 0).tombstoned == []  # the lease pins the inputs
        assert con.sql("SELECT sum(v), count(*) FROM ev").fetchall() == expected
    assert len(collect(catalog, store, 0).tombstoned) == 4  # query done: inputs can go
    with qs.session() as con:
        assert con.sql("SELECT sum(v), count(*) FROM ev").fetchall() == expected


@pytest.mark.integration
def test_queries_feed_the_workload_stats(lake):
    ingest, _, catalog, store = lake
    ingest("a.csv", "id,room\n1,kitchen\n2,bath\n", partition_by=["room"])
    qs = QueryService(catalog, store, [])
    with qs.session(only={"ev"}):
        pass
    with qs.session(only={"ev"}):
        pass
    with qs.session():  # the shell prepares everything but has not read anything yet
        pass
    with qs.session({"ev": 1}, only={"ev"}):  # time travel reads old files, not current ones
        pass
    reads = catalog.partition_reads("ev", 3600)
    assert reads == pytest.approx({"room=bath": 2, "room=kitchen": 2}, rel=1e-3)


@pytest.mark.integration
def test_old_reads_fade(catalog):
    catalog.ensure_dataset("ds")
    catalog.record_read("ds", ["p"])
    with catalog._tx() as cur:  # pretend: 8 reads, the last one an hour ago
        cur.execute("UPDATE hl.partition_stats SET reads = 8, last_read = now() - interval '1h'")
    assert catalog.partition_reads("ds", 3600)["p"] == pytest.approx(4, rel=1e-3)
    catalog.record_read("ds", ["p"], half_life_s=3600)  # 8 halved, plus this read
    assert catalog.partition_reads("ds", 3600)["p"] == pytest.approx(5, rel=1e-3)


@pytest.mark.integration
def test_throttle_compacts_the_hot_dataset_first(lake):
    ingest, _, catalog, store = lake
    for ds in ("cold", "hot"):
        for i in range(2):
            ingest(f"{ds}{i}.csv", f"id\n{i}\n", dataset=ds)
    catalog.record_read("hot", [""])

    c = compactor(catalog, store)
    c.max_bytes = 1  # room for one bin per cycle
    first = {r.dataset: r for r in c.run_once()}
    assert first["hot"].snapshot_id == 3 and first["cold"].snapshot_id is None
    assert first["cold"].deferred == 1
    second = {r.dataset: r for r in c.run_once()}
    assert second["cold"].snapshot_id == 3 and second["hot"].snapshot_id is None

    baseline = Compactor(catalog, store, settings, 2, policy="baseline")
    assert baseline.plan("cold", 3) == []  # already compacted: one file left


def origins(catalog, store):
    """{row id: ingest id} read from the live silver files."""
    urls = [store.url(f.path) for f in catalog.snapshot("ev").files]
    return dict(
        duckdb.sql(
            f"SELECT id, {INGEST_ID} FROM read_parquet({urls}, union_by_name = true)"
        ).fetchall()
    )


@pytest.mark.integration
def test_rows_keep_their_ingest_id_after_compaction_and_rebuild(lake):
    ingest, _, catalog, store = lake
    for i in range(3):
        ingest(f"a{i}.csv", f"id,room\n{i},kitchen\n{10 + i},bath\n", partition_by=["room"])
    ids = [s["ingest_id"] for _, s in catalog.ingest_log("ev")]
    assert len(set(ids)) == 3
    expected = {i + d: ids[i] for i in range(3) for d in (0, 10)}

    assert origins(catalog, store) == expected
    assert compactor(catalog, store).compact("ev").outputs == 2
    assert origins(catalog, store) == expected
    rebuild(duckdb.connect(), catalog, store, "ev")
    assert origins(catalog, store) == expected


@pytest.mark.integration
def test_ingest_id_is_hidden_from_queries(lake):
    ingest, _, catalog, store = lake
    ingest("a.csv", "id\n1\n")
    ingest("b.csv", "id\n2\n")
    compactor(catalog, store).compact("ev")

    assert catalog.current_schema("ev") == (1, [("id", "BIGINT")])
    with QueryService(catalog, store, []).session() as con:
        assert con.sql("SELECT * FROM ev").columns == ["id"]


@pytest.mark.integration
def test_files_from_before_ingest_ids(lake, monkeypatch):
    """Compaction mixes them with new files (NULL origin); rebuild gives them one."""
    ingest, rows, catalog, store = lake
    real_write, real_commit = pipeline.write_files, pipeline._commit_append
    with monkeypatch.context() as m:  # an append as it was before ingest ids
        m.setattr(pipeline, "write_files", lambda *a: real_write(*a[:7]))
        new = {"ingest_id", "item", "fingerprint"}
        m.setattr(
            pipeline,
            "_commit_append",
            lambda c, d, f, s, *a: real_commit(c, d, f, {k: s[k] for k in s.keys() - new}, *a),
        )
        ingest("old.csv", "id\n1\n")
    ingest("new.csv", "id\n2\n")
    new_id = catalog.ingest_log("ev")[1][1]["ingest_id"]

    compactor(catalog, store).compact("ev")
    assert origins(catalog, store) == {1: None, 2: new_id}
    assert rows() == [(1,), (2,)]

    rebuild(duckdb.connect(), catalog, store, "ev")
    assert origins(catalog, store) == {1: "snapshot:1", 2: new_id}


@pytest.mark.integration
def test_why_follows_a_row_through_compaction(lake):
    ingest, _, catalog, store = lake
    for i in range(3):
        ingest(f"a{i}.csv", f"id\n{i}\n")
    before = why(catalog, store, "ev", "id = 1").origins
    assert len(before) == 1
    o = before[0]
    assert o.row == {"id": 1}
    assert (o.written, o.written_op, o.ingested) == (2, "append", 2)
    assert (o.source, o.kind) == ("src", "csv")
    assert o.item.endswith("a1.csv") and o.bronze.startswith("bronze/ev/")

    compactor(catalog, store).compact("ev")
    (after,) = why(catalog, store, "ev", "id = 1").origins
    assert (after.written, after.written_op) == (4, "compact")
    assert after.file != o.file
    assert (after.ingest_id, after.ingested, after.bronze, after.item) == (
        o.ingest_id,
        o.ingested,
        o.bronze,
        o.item,
    )
    (old,) = why(catalog, store, "ev", "id = 1", as_of=3).origins
    assert (old.file, old.written) == (o.file, 2)
    assert o.file in catalog.gc_candidates(0)  # the lease of the read was released


@pytest.mark.integration
def test_why_limit_and_no_match(lake):
    ingest, _, catalog, store = lake
    ingest("a.csv", "id\n1\n2\n3\n")
    res = why(catalog, store, "ev", "id > 1", limit=1)
    assert len(res.origins) == 1 and res.more
    assert why(catalog, store, "ev", "id > 1").more is False
    assert why(catalog, store, "ev", "id = 99").origins == []
    with pytest.raises(ValueError, match="federated"):
        why(catalog, store, "crm", "true", federated=["crm"])
    with pytest.raises(ValueError, match="unknown dataset"):
        why(catalog, store, "nope", "true")


@pytest.mark.integration
def test_why_rows_from_before_ingest_ids(lake, monkeypatch):
    """The append that wrote the file is the origin; compaction loses it, rebuild
    restores it, without the original item."""
    ingest, _, catalog, store = lake
    real_write, real_commit = pipeline.write_files, pipeline._commit_append
    with monkeypatch.context() as m:
        m.setattr(pipeline, "write_files", lambda *a: real_write(*a[:7]))
        new = {"ingest_id", "item", "fingerprint"}
        m.setattr(
            pipeline,
            "_commit_append",
            lambda c, d, f, s, *a: real_commit(c, d, f, {k: s[k] for k in s.keys() - new}, *a),
        )
        ingest("old.csv", "id\n1\n")

    (o,) = why(catalog, store, "ev", "id = 1").origins
    assert (o.ingest_id, o.ingested, o.written_op, o.item) == (None, 1, "append", None)
    assert o.bronze.startswith("bronze/ev/")

    ingest("new.csv", "id\n2\n")
    compactor(catalog, store).compact("ev")
    (o,) = why(catalog, store, "ev", "id = 1").origins
    assert (o.ingest_id, o.ingested, o.written_op) == (None, None, "compact")

    rebuild(duckdb.connect(), catalog, store, "ev")
    (o,) = why(catalog, store, "ev", "id = 1").origins
    assert (o.ingest_id, o.ingested, o.written_op, o.item) == ("snapshot:1", 1, "rebuild", None)
    assert o.bronze.startswith("bronze/ev/")


@pytest.mark.integration
def test_why_database_source_has_no_bronze(catalog, tmp_path):
    import psycopg

    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        pg.execute("DROP TABLE IF EXISTS public.why_orders")
        pg.execute("CREATE TABLE public.why_orders AS SELECT 7 AS id")
    store = LocalStore(str(tmp_path / "lake"))
    spec = SourceSpec(
        name="crm", kind="postgres", uri=settings.pg_dsn, options={"tables": ["public.why_orders"]}
    )
    item = SourceItem(key="public.why_orders", fingerprint="")
    ingest_item(duckdb.connect(), catalog, store, connector_for(spec), "orders", item)

    (o,) = why(catalog, store, "orders", "id = 7").origins
    assert o.ingested == 1 and o.bronze is None
    assert (o.source, o.kind, o.item) == ("crm", "postgres", "public.why_orders")


@pytest.mark.integration
@pytest.mark.parametrize("reader", ["session", "why"])
def test_compaction_and_gc_right_after_the_file_list_is_read(lake, monkeypatch, reader):
    """The lease must exist before the file list is read: a compaction and a GC with
    retention 0 in between must not delete the files the reader is about to open."""
    ingest, _, catalog, store = lake
    ingest("a.csv", "id\n1\n")
    ingest("b.csv", "id\n2\n")
    real, raced = catalog.snapshot, []

    def racing(ds, snapshot_id=None):
        snap = real(ds, snapshot_id)
        if not raced:
            raced.append(True)  # compact() reads snapshots too
            assert compactor(catalog, store).compact("ev").snapshot_id == 3
            assert collect(catalog, store, 0).tombstoned == []  # leased: kept
        return snap

    monkeypatch.setattr(catalog, "snapshot", racing)
    if reader == "session":
        qs = QueryService(catalog, store, [])
        with qs.session(only={"ev"}) as con:
            assert con.sql("SELECT count(*) FROM ev").fetchall() == [(2,)]
        assert qs.skipped == {}
    else:
        assert len(why(catalog, store, "ev", "true").origins) == 2
    assert raced and len(collect(catalog, store, 0).tombstoned) == 2  # released: now they go


@pytest.mark.integration
def test_replace_rewrites_compacted_files_and_survives_rebuild(lake):
    """A changed item's old rows go even after compaction mixed them with others."""
    ingest, rows, catalog, store = lake
    ingest("a.csv", "id,v\n1,1.0\n2,2.0\n")
    ingest("b.csv", "id,v\n9,9.0\n")
    compactor(catalog, store).compact("ev")  # one file: rows of a and b
    ingest("a.csv", "id,v\n1,1.5\n3,3.0\n")  # a.csv rewritten at the source
    assert rows() == [(1, 1.5), (3, 3.0), (9, 9.0)]
    assert catalog.snapshot_log("ev")[4][0] == "replace"
    assert rows(3) == [(1, 1.0), (2, 2.0), (9, 9.0)]  # time travel still sees the old rows
    pipeline.rebuild(duckdb.connect(), catalog, store, "ev")  # replays a's new copy only
    assert rows() == [(1, 1.5), (3, 3.0), (9, 9.0)]


@pytest.mark.integration
def test_deleted_item_drops_its_rows_from_compacted_files(lake, tmp_path):
    """An item gone from the source takes its rows with it, even mixed by compaction."""
    ingest, rows, catalog, store = lake
    ingest("a.csv", "id,v\n1,1.0\n2,2.0\n")
    ingest("b.csv", "id,v\n9,9.0\n")
    compactor(catalog, store).compact("ev")  # one file: rows of a and b
    key = str(tmp_path / "raw" / "a.csv")
    assert pipeline.delete_item(duckdb.connect(), catalog, store, "ev", "src", key) == 4
    assert rows() == [(9, 9.0)]
    assert catalog.snapshot_log("ev")[4][0] == "delete"
    assert rows(3) == [(1, 1.0), (2, 2.0), (9, 9.0)]  # time travel still sees them
    assert pipeline.delete_item(duckdb.connect(), catalog, store, "ev", "src", key) is None
    pipeline.rebuild(duckdb.connect(), catalog, store, "ev")  # does not replay a
    assert rows() == [(9, 9.0)]
