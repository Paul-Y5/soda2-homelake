"""Adaptive materialization: auto and lazy datasets stay native until hot."""

import dataclasses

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
