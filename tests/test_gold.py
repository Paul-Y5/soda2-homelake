"""Gold: SQL over silver materialized as Parquet, refreshed atomically, with lineage."""

import dataclasses
import uuid

import pytest

from homelake.platform import cli
from homelake.storage import S3Store


@pytest.fixture(params=["local", "s3"])
def lake(request, catalog, tmp_path, monkeypatch):
    """One CSV source ingested into a local lake, or into a throwaway RustFS bucket."""
    s = dataclasses.replace(cli.settings, local_root=str(tmp_path / "lake"), store="local")
    if request.param == "s3":
        import botocore.exceptions

        s = dataclasses.replace(s, store="s3", s3_bucket=f"homelake-test-{uuid.uuid4().hex[:12]}")
        try:
            bucket = S3Store(s)  # creates the bucket
        except botocore.exceptions.EndpointConnectionError:
            pytest.skip("rustfs down (docker compose up -d)")

        def drop_bucket():
            keys = [k for k, _ in bucket.list("")]
            bucket.delete(keys)
            bucket.s3.delete_bucket(Bucket=bucket.bucket)

        request.addfinalizer(drop_bucket)
    monkeypatch.setattr(cli, "settings", s)
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "a.csv").write_text("room,kwh\nkitchen,1.5\nkitchen,2.5\nbath,1.0\n")
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(f'[sources.readings]\nkind = "csv"\nuri = "{raw}/*.csv"\n')

    def run(*a):
        return cli.main(["--config", str(cfg), *a])

    def query(sql):
        args = type("Args", (), {"config": str(cfg)})
        with cli._query_service(args).session() as con:
            return con.sql(sql).fetchall()

    assert run("ingest") == 0
    return run, query, raw, cfg


SQL = "SELECT room, sum(kwh) AS kwh FROM readings GROUP BY room"


def test_gold_build_refresh_and_lineage(lake, catalog, capsys):
    run, query, raw, _ = lake
    assert run("gold", "energy_by_room", SQL) == 0
    assert "2 rows, snapshot 1 (from readings@1)" in capsys.readouterr().out
    assert catalog.layer("energy_by_room") == "gold"
    (f,) = catalog.snapshot("energy_by_room").files
    assert f.path.startswith("gold/energy_by_room/")
    assert catalog.partition_reads("readings", 3600)  # the build counts as a read
    assert query("SELECT * FROM energy_by_room ORDER BY room") == [
        ("bath", 1.0),
        ("kitchen", 4.0),
    ]

    # New silver data: gold is stale until refreshed with its stored SQL.
    (raw / "b.csv").write_text("room,kwh\nbath,2.0\n")
    assert run("ingest") == 0
    assert query("SELECT kwh FROM energy_by_room WHERE room = 'bath'") == [(1.0,)]
    capsys.readouterr()
    assert run("gold") == 0
    assert "stale: readings 1->2" in capsys.readouterr().out
    assert run("gold", "--stale") == 0
    assert "(from readings@2)" in capsys.readouterr().out
    assert run("gold", "--stale") == 0
    assert "up to date" in capsys.readouterr().out
    assert query("SELECT kwh FROM energy_by_room WHERE room = 'bath'") == [(3.0,)]

    # One live file; the previous result is tombstoned but still readable by time travel.
    snap = catalog.snapshot("energy_by_room")
    assert snap.snapshot_id == 2 and len(snap.files) == 1
    assert catalog.last_summary("energy_by_room", "refresh") == {
        "sql": SQL,
        "inputs": {"readings": 2},
        "federated": [],
        "added": 1,
        "removed": 1,
    }
    with cli._query_service(type("A", (), {"config": "none"})).session(
        {"energy_by_room": 1}
    ) as con:
        assert con.sql("SELECT kwh FROM energy_by_room WHERE room = 'bath'").fetchall() == [(1.0,)]

    # rebuild = refresh for gold; list shows the stored SQL.
    assert run("rebuild", "energy_by_room") == 0
    capsys.readouterr()
    assert run("gold") == 0
    out = capsys.readouterr().out
    assert SQL in out and "fresh" in out


def test_gold_lineage_names_live_sources_and_schema_changes(lake, catalog, tmp_path, capsys):
    run, _, _, cfg = lake
    prices = tmp_path / "prices"
    prices.mkdir()
    (prices / "p.csv").write_text("room,eur\nkitchen,0.2\nbath,0.3\n")
    cfg.write_text(
        cfg.read_text()
        + f'[sources.prices]\nkind = "csv"\nuri = "{prices}/*.csv"\nmode = "federate"\n'
    )
    assert run("gold", "cost", SQL) == 0
    cost = (
        "SELECT r.room, sum(r.kwh * p.eur) AS eur, count(*) AS n "
        "FROM readings r JOIN prices p USING (room) GROUP BY r.room"
    )
    capsys.readouterr()
    assert run("gold", "cost", cost) == 0
    assert "readings@1, prices (live)" in capsys.readouterr().out
    summary = catalog.last_summary("cost", "refresh")
    assert summary["inputs"] == {"readings": 1} and summary["federated"] == ["prices"]

    # The result's columns changed: classified like an ingested schema change.
    version, schema = catalog.current_schema("cost")
    assert version == 2 and [c for c, _ in schema] == ["room", "eur", "n"]
    assert run("history", "cost") == 0
    assert "add_column" in capsys.readouterr().out


def test_gold_is_kept_apart_from_silver(lake, catalog, capsys):
    run, _, _, _ = lake
    assert run("gold", "readings", "SELECT 1 AS x") == 1  # silver name
    assert "ingested (silver) dataset" in capsys.readouterr().err
    assert run("gold", "loop", "SELECT * FROM loop") == 1
    assert run("gold", "nothing") == 1  # no stored SQL to refresh with

    assert run("gold", "g", SQL) == 0
    assert run("compact", "--min-files", "2") == 0  # gold is never compacted
    assert catalog.current_snapshot_id("g") == 1


def test_failed_gold_build_does_not_claim_the_name(lake, catalog, tmp_path):
    run, _, raw, cfg = lake
    assert run("gold", "x", "SELECT nope FROM readings") == 1
    assert catalog.layer("x") is None

    cfg.write_text(cfg.read_text() + f'[sources.x]\nkind = "csv"\nuri = "{raw}/*.csv"\n')
    assert run("ingest", "x") == 0
    (raw / "c.csv").write_text("room,kwh\nhall,1.0\n")
    assert run("ingest", "x") == 0
    assert catalog.layer("x") == "silver"


def test_why_on_gold_shows_its_sql_and_inputs(lake, catalog, capsys):
    run, _, raw, _ = lake
    (raw / "b.csv").write_text("room,kwh\nbath,2.0\n")
    assert run("ingest") == 0
    assert run("gold", "energy_by_room", SQL) == 0
    capsys.readouterr()

    assert run("why", "energy_by_room", "room = 'bath'") == 0
    out = capsys.readouterr().out
    assert out.startswith("room=bath  kwh=3.0\n  gold      gold/energy_by_room/")
    assert "written   snapshot 1 (refresh), " in out
    assert f"sql       {SQL}\n" in out
    assert "inputs    readings@2\n" in out
    assert 'next      homelake why readings "CONDITION" --as-of 2' in out
    assert "ingested" not in out and "not recorded" not in out

    # The hint works: the input rows, as the gold build read them.
    assert run("why", "readings", "room = 'bath'", "--as-of", "2") == 0
    out = capsys.readouterr().out
    assert out.count("source    readings (csv)") == 2
    assert "a.csv" in out and "b.csv" in out


def test_compacting_an_input_does_not_make_gold_stale(lake, catalog, capsys):
    run, _, raw, _ = lake
    (raw / "b.csv").write_text("room,kwh\nbath,2.0\n")
    assert run("ingest") == 0
    assert run("gold", "energy_by_room", SQL) == 0
    assert run("compact", "readings", "--min-files", "2") == 0
    assert run("rebuild", "readings") == 0
    assert catalog.current_snapshot_id("readings") == 4
    capsys.readouterr()
    assert run("gold") == 0
    assert "fresh" in capsys.readouterr().out

    (raw / "c.csv").write_text("room,kwh\nbath,1.0\n")
    assert run("ingest") == 0  # new rows: stale, measured from the build
    capsys.readouterr()
    assert run("gold") == 0
    assert "stale: readings 2->5" in capsys.readouterr().out


def test_stale_refresh_follows_dependencies(lake, catalog, capsys):
    """a_top reads z_base (gold over gold): one `gold --stale` refreshes z_base first,
    then a_top, although a_top sorts first, so both end up fresh."""
    run, query, raw, _ = lake
    assert run("gold", "z_base", SQL) == 0
    assert run("gold", "a_top", "SELECT sum(kwh) AS total FROM z_base") == 0
    (raw / "b.csv").write_text("room,kwh\nbath,2.0\n")
    assert run("ingest") == 0
    capsys.readouterr()
    assert run("gold", "--stale") == 0
    out = capsys.readouterr().out
    assert out.index("gold z_base") < out.index("gold a_top")
    assert query("SELECT total FROM a_top") == [(7.0,)]
    assert run("gold", "--stale") == 0
    assert "up to date" in capsys.readouterr().out
