"""Adaptive materialization: auto and lazy datasets stay native until hot."""

import dataclasses
import os

import pytest

from homelake.platform import cli


@pytest.fixture
def lake(catalog, tmp_path, monkeypatch):
    """A local lake and a CSV folder; returns (run, set_mode, raw folder)."""
    s = dataclasses.replace(cli.settings, local_root=str(tmp_path / "lake"), store="local")
    monkeypatch.setattr(cli, "settings", s)
    monkeypatch.setenv("PROMOTE_READS_CSV", "2")  # read at each call, unlike settings
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "a.csv").write_text("room,kwh\nkitchen,1.5\nbath,1.0\n")
    cfg = tmp_path / "homelake.toml"

    def set_mode(mode: str):
        cfg.write_text(f'[sources.readings]\nkind = "csv"\nuri = "{raw}/*.csv"\nmode = "{mode}"\n')

    def run(*a):
        return cli.main(["--config", str(cfg), *a])

    return run, set_mode, raw


def _total(run, capsys) -> str:
    capsys.readouterr()
    assert run("sql", "SELECT sum(kwh) AS total FROM readings") == 0
    return capsys.readouterr().out


def test_auto_reads_in_place_then_parquet(lake, catalog, capsys):
    run, set_mode, raw = lake
    set_mode("auto")
    assert "2.5" in _total(run, capsys)
    assert catalog.datasets() == []  # nothing converted yet
    assert catalog.native_reads("readings") == pytest.approx(1, abs=0.01)

    run("promote")
    assert "nothing to promote" in capsys.readouterr().out  # 1 read < 2
    _total(run, capsys)
    run("promote")
    assert "promoted (auto)" in capsys.readouterr().out
    assert catalog.datasets() == ["readings"]

    assert "2.5" in _total(run, capsys)  # same SQL, now Parquet
    assert catalog.native_reads("readings") < 2.01  # Parquet reads are not counted
    (raw / "b.csv").write_text("room,kwh\nhall,0.5\n")
    run("ingest")  # a promoted auto source keeps ingesting new items
    assert "3.0" in _total(run, capsys)


def test_lazy_reads_bronze_then_rebuilds_silver(lake, catalog, capsys):
    run, set_mode, raw = lake
    set_mode("lazy")
    run("ingest")
    assert catalog.layer("readings") == "bronze"
    assert catalog.snapshot("readings").files == []  # bronze copy only, no Parquet
    (raw / "b.csv").write_text("room,kwh,floor\nhall,0.5,1\n")  # the schema evolves
    run("ingest")
    assert "3.0" in _total(run, capsys)  # both bronze copies, read natively
    capsys.readouterr()
    run("sql", "SELECT count(floor) AS n FROM readings")
    assert "1" in capsys.readouterr().out  # the older copy has floor NULL

    _total(run, capsys)
    run("promote")
    assert "promoted (lazy)" in capsys.readouterr().out
    assert catalog.layer("readings") == "silver"
    assert len(catalog.snapshot("readings").files) > 0
    assert "3.0" in _total(run, capsys)  # same SQL, now Parquet

    (raw / "c.csv").write_text("room,kwh,floor\nattic,1.0,2\n")
    run("ingest")  # after promotion items go straight to silver
    assert "4.0" in _total(run, capsys)


def test_promote_named_dataset_and_rebuild_guard(lake, catalog):
    run, set_mode, _ = lake
    set_mode("lazy")
    run("ingest")
    assert run("rebuild", "readings") == 1  # lazy: promote, not rebuild
    assert run("promote", "readings") == 0  # forced, with no reads
    assert catalog.layer("readings") == "silver"
    assert run("promote", "readings") == 1  # nothing native left


def _lazy_two_versions(run, set_mode, raw, catalog):
    """A lazy dataset with two appends; the second adds a column. Returns snapshot 1."""
    set_mode("lazy")
    run("ingest")
    first = catalog.current_snapshot_id("readings")
    (raw / "b.csv").write_text("room,kwh,floor\nhall,0.5,1\n")
    run("ingest")
    return first


def _sql(run, capsys, *args) -> tuple[int, str]:
    capsys.readouterr()
    rc = run("sql", *args)
    out = capsys.readouterr()
    return rc, out.out + out.err


def test_lazy_time_travel_before_and_after_promotion(lake, catalog, capsys):
    run, set_mode, raw = lake
    first = _lazy_two_versions(run, set_mode, raw, catalog)
    q = ("--as-of", f"readings={first}", "SELECT sum(kwh) AS total FROM readings")
    rc, out = _sql(run, capsys, *q)
    assert rc == 0 and "2.5" in out, out  # bronze, older schema
    run("promote", "readings")
    rc, out = _sql(run, capsys, *q)
    assert rc == 0 and "2.5" in out, out  # the old snapshot has no Parquet: still bronze


def test_queries_work_while_lazy_promotes(lake, catalog, capsys, monkeypatch):
    """The layer switches with the rebuild commit, never before it."""
    run, set_mode, raw = lake
    _lazy_two_versions(run, set_mode, raw, catalog)
    seen = []
    real_commit = type(catalog).commit

    def commit(self, dataset, base, operation, *a, **kw):
        if operation == "rebuild":  # files written, not yet committed
            seen.append(_sql(run, capsys, "SELECT sum(kwh) AS total FROM readings"))
        return real_commit(self, dataset, base, operation, *a, **kw)

    monkeypatch.setattr(type(catalog), "commit", commit)
    assert run("promote", "readings") == 0
    rc, out = seen[0]
    assert rc == 0 and "3.0" in out, out


def test_lazy_append_after_promotion_is_not_lost(lake, catalog, capsys, monkeypatch):
    """A lazy append that commits after the promotion must not hide its rows."""
    from homelake.ingestion import pipeline

    run, set_mode, raw = lake
    set_mode("lazy")
    run("ingest")
    (raw / "b.csv").write_text("room,kwh\nhall,0.5\n")
    real = pipeline._commit_append

    def late(*a):  # the promotion lands just before this append commits
        monkeypatch.setattr(pipeline, "_commit_append", real)
        assert run("promote", "readings") == 0
        return real(*a)

    monkeypatch.setattr(pipeline, "_commit_append", late)
    run("ingest")  # fails: the dataset left bronze meanwhile; the item is not marked seen
    run("ingest")  # retried, now straight to silver
    rc, out = _sql(run, capsys, "SELECT sum(kwh) AS total FROM readings")
    assert rc == 0 and "3.0" in out, out


def test_auto_promotion_failing_midway_keeps_reading_in_place(lake, catalog, capsys, monkeypatch):
    from homelake.ingestion import monitor

    run, set_mode, raw = lake
    (raw / "b.csv").write_text("room,kwh\nhall,0.5\n")
    set_mode("auto")
    real = monitor.ingest_item
    calls = []

    def flaky(*a, **kw):
        calls.append(1)
        if len(calls) == 2:
            raise ValueError("bad file")
        return real(*a, **kw)

    monkeypatch.setattr(monitor, "ingest_item", flaky)
    assert run("promote", "readings") == 1  # the second file failed
    rc, out = _sql(run, capsys, "SELECT sum(kwh) AS total FROM readings")
    assert rc == 0 and "3.0" in out, out  # not the half-ingested Parquet (2.5)
    assert run("promote", "readings") == 0  # retry finishes it
    rc, out = _sql(run, capsys, "SELECT sum(kwh) AS total FROM readings")
    assert rc == 0 and "3.0" in out, out
    assert catalog.layer("readings") == "silver"


def test_lazy_replaced_item_drops_its_old_bronze_copy(lake, catalog, capsys):
    run, set_mode, raw = lake
    set_mode("lazy")
    run("ingest")  # a.csv: total 2.5
    first = catalog.current_snapshot_id("readings")
    (raw / "a.csv").write_text("room,kwh\nkitchen,4.0\n")
    os.utime(raw / "a.csv", (1, 1))  # a new fingerprint, even on a coarse mtime clock
    run("ingest")
    assert "4.0" in _total(run, capsys)  # the new copy only, not 6.5
    _, out = _sql(run, capsys, "--as-of", f"readings={first}", "SELECT sum(kwh) AS t FROM readings")
    assert "2.5" in out  # time travel still reads the old copy
    run("promote")
    assert "4.0" in _total(run, capsys)  # the rebuild replays the new copy only


def test_as_of_clause_in_sql(lake, catalog, capsys):
    run, set_mode, raw = lake
    first = _lazy_two_versions(run, set_mode, raw, catalog)
    rc, out = _sql(run, capsys, f"SELECT sum(kwh) AS total FROM readings AS OF {first}")
    assert rc == 0 and "2.5" in out, out  # same as --as-of readings=<first>


def test_lazy_deleted_item_drops_its_bronze_copy(lake, catalog, capsys):
    run, set_mode, raw = lake
    set_mode("lazy")
    (raw / "b.csv").write_text("room,kwh\nhall,4.0\n")
    run("ingest")  # total 6.5
    (raw / "a.csv").unlink()
    run("ingest")
    assert "4.0" in _total(run, capsys)
    run("promote")
    assert "4.0" in _total(run, capsys)  # the rebuild does not replay a.csv
