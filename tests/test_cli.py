"""CLI end to end: ingest from homelake.toml, then query through `homelake sql`."""

import dataclasses
import shutil
from datetime import datetime

import pytest

from homelake.platform import cli
from homelake.query.lineage import Origin


def test_parse_as_of():
    assert cli._parse_as_of(["sales=2", "ev=10"]) == {"sales": 2, "ev": 10}
    with pytest.raises(ValueError):
        cli._parse_as_of(["sales"])


@pytest.mark.integration
def test_ingest_then_sql(catalog, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        cli,
        "settings",
        dataclasses.replace(cli.settings, local_root=str(tmp_path / "lake"), store="local"),
    )
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "a.csv").write_text("id,amount\n1,1.5\n2,2.5\n")
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(f'[sources.sales]\nkind = "csv"\nuri = "{raw}/*.csv"\n')
    args = type("Args", (), {"config": str(cfg)})

    def run(*a):
        return cli.main(["--config", str(cfg), *a])

    assert run("ingest") == 0
    assert run("ingest") == 0  # unchanged file is skipped
    assert catalog.current_snapshot_id("sales") == 1

    (raw / "b.csv").write_text("id,amount,note\n3,3.5,x\n")
    assert run("ingest", "sales") == 0
    capsys.readouterr()

    assert run("sql", "SELECT count(note) AS notes FROM sales") == 0
    assert "notes" in capsys.readouterr().out
    with cli._query_service(args).session() as con:
        assert con.sql("SELECT count(*), count(note) FROM sales").fetchall() == [(3, 1)]
    with cli._query_service(args).session({"sales": 1}) as con:
        assert con.sql("SELECT count(*) FROM sales").fetchall() == [(2,)]
        assert con.sql("SELECT count(*) FROM hl.snapshots").fetchall() == [(2,)]
    assert run("sql", "SELECT * FROM missing") == 1


@pytest.mark.integration
def test_sources_share_a_dataset(catalog, tmp_path, monkeypatch):
    """CSV + JSON sources feed one dataset, both ingested and federated."""
    monkeypatch.setattr(
        cli,
        "settings",
        dataclasses.replace(cli.settings, local_root=str(tmp_path / "lake"), store="local"),
    )
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "a.csv").write_text("id,amount\n1,1.5\n")
    (raw / "b.json").write_text('[{"id": 2, "amount": 2.5, "tag": "x"}]')
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(
        "".join(
            f'[sources.{name}_{kind}]\nkind = "{kind}"\nuri = "{raw}/*.{ext}"\n'
            f'dataset = "{name}"\nmode = "{mode}"\n'
            for name, mode in (("events", "ingest"), ("live", "federate"))
            for kind, ext in (("csv", "csv"), ("json", "json"))
        )
    )
    assert cli.main(["--config", str(cfg), "ingest"]) == 0
    assert catalog.current_snapshot_id("events") == 2
    assert catalog.datasets() == ["events"]

    args = type("Args", (), {"config": str(cfg)})
    query = "SELECT id, amount, tag FROM {} ORDER BY id"
    with cli._query_service(args).session() as con:
        expected = [(1, 1.5, None), (2, 2.5, "x")]
        assert con.sql(query.format("events")).fetchall() == expected
        assert con.sql(query.format("live")).fetchall() == expected


@pytest.mark.integration
def test_query_prepares_only_what_it_reads(catalog, tmp_path, capsys):
    """An unreadable federated source is not touched by queries that do not read it,
    and skipped with a warning (not a crash) when the session prepares everything."""
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "a.csv").write_text("id\n1\n")
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(
        f'[sources.ok]\nkind = "csv"\nuri = "{raw}/*.csv"\nmode = "federate"\n'
        f'[sources.gone]\nkind = "parquet"\nuri = "{tmp_path}/none/*.parquet"\n'
        'mode = "federate"\n'
    )

    def run(*a):
        return cli.main(["--config", str(cfg), *a])

    assert run("sql", "SELECT id FROM ok") == 0
    out = capsys.readouterr()
    assert "1" in out.out and out.err == ""  # 'gone' never read

    assert run("sql", "SELECT 42 AS answer") == 0  # no table: prepare everything
    out = capsys.readouterr()
    assert "42" in out.out and "'gone' skipped" in out.err

    assert run("sql", "SELECT * FROM gone") == 1
    assert "'gone' skipped" in capsys.readouterr().err


@pytest.fixture
def lake_cli(catalog, tmp_path, monkeypatch):
    """cli.main with homelake.toml = one CSV source; use_lake(name) switches LOCAL_ROOT."""
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "a.csv").write_text("id\n1\n")
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(f'[sources.s]\nkind = "csv"\nuri = "{raw}/*.csv"\n')

    def use_lake(name):
        root = tmp_path / name
        monkeypatch.setattr(
            cli, "settings", dataclasses.replace(cli.settings, local_root=str(root), store="local")
        )
        return root

    def run(*a):
        return cli.main(["--config", str(cfg), *a])

    return run, use_lake


@pytest.mark.integration
def test_why(lake_cli, tmp_path, capsys):
    run, use_lake = lake_cli
    use_lake("lake")
    assert run("ingest") == 0
    capsys.readouterr()

    assert run("why", "s", "id = 1") == 0
    out = capsys.readouterr().out
    assert out.startswith("id=1\n  silver    silver/s/")
    assert "written   snapshot 1 (append)" in out
    assert "ingested  snapshot 1 (append), " in out
    assert "bronze    bronze/s/" in out
    assert f"source    s (csv)  {tmp_path}/raw/a.csv" in out

    assert run("why", "s", "id = 2") == 1
    assert "no row matches id = 2 at snapshot 1" in capsys.readouterr().out
    assert run("why", "s", "nope = 1") == 1
    assert "error:" in capsys.readouterr().err
    assert run("why", "s", "true", "--as-of", "5") == 1
    assert "snapshot 5 does not exist" in capsys.readouterr().err


def test_why_messages_without_origin_or_bronze(capsys):
    o = Origin(
        row={"id": 1}, file="silver/x/f.parquet", written=2, written_op="compact", ingest_id=None
    )
    cli._print_origin("x", o)
    assert (
        "not recorded (written before ingest ids, then compacted); `homelake rebuild x` adds it"
        in (capsys.readouterr().out)
    )
    o.ingest_id, o.ingested = "abc", 1
    o.ingested_at = datetime(2026, 12, 13, 15, 4)
    o.source, o.kind = "crm", "postgres"
    cli._print_origin("x", o)
    out = capsys.readouterr().out
    assert "ingested  snapshot 1 (append), 2026-12-13 15:04" in out
    assert "bronze    none: database source" in out
    assert "original item not recorded" in out


def test_catalog_refuses_another_lake(lake_cli, capsys):
    run, use_lake = lake_cli
    use_lake("lake_a")
    assert run("ingest") == 0
    use_lake("lake_b")
    capsys.readouterr()
    assert run("sql", "SELECT 1") == 1
    assert "belongs to the lake at" in capsys.readouterr().err


def test_missing_files_block_ingest_until_reset(lake_cli, capsys):
    run, use_lake = lake_cli
    root = use_lake("lake")
    assert run("ingest") == 0
    shutil.rmtree(root / "silver")  # lake lost, catalog still references it
    capsys.readouterr()

    assert run("ingest") == 1
    assert "1 of 1 committed files are missing" in capsys.readouterr().err

    assert run("reset") == 1 and root.exists()  # needs --yes
    assert run("reset", "--yes") == 0 and not root.exists()
    assert run("ingest") == 0
    assert run("sql", "SELECT count(*) FROM s") == 0


def test_rebuild_restores_lost_silver(lake_cli, capsys):
    run, use_lake = lake_cli
    root = use_lake("lake")
    assert run("ingest") == 0
    shutil.rmtree(root / "silver")
    capsys.readouterr()

    assert run("sql", "SELECT count(*) FROM s") == 1
    assert "homelake rebuild s" in capsys.readouterr().err

    assert run("rebuild", "s") == 0
    assert "1 rows (was 1)" in capsys.readouterr().out
    assert run("ingest") == 0  # files present again: no longer blocked
    assert run("sql", "SELECT count(*) AS n FROM s") == 0
    assert "1" in capsys.readouterr().out
    assert run("rebuild", "nope") == 1


def test_gc_after_rebuild(lake_cli, capsys):
    run, use_lake = lake_cli
    root = use_lake("lake")
    assert run("ingest") == 0
    old = {p for p in (root / "silver").rglob("*.parquet")}
    assert run("rebuild", "s") == 0
    capsys.readouterr()

    assert run("gc") == 0  # default retention keeps the replaced file
    assert "deleted 0 tombstoned" in capsys.readouterr().out
    assert run("gc", "--retention", "0", "--dry-run") == 0
    assert "would delete 1 tombstoned" in capsys.readouterr().out
    assert all(p.exists() for p in old)

    assert run("gc", "--retention", "0") == 0
    assert not any(p.exists() for p in old)
    assert any((root / "bronze").rglob("*.csv"))
    assert run("sql", "SELECT count(*) FROM s") == 0
    capsys.readouterr()
    assert run("sql", "SELECT count(*) FROM s", "--as-of", "s=1") == 1  # time travel gone
    assert "deleted (gc)" in capsys.readouterr().err


def test_source_add_folder_then_ingest(lake_cli, tmp_path, capsys):
    run, use_lake = lake_cli
    use_lake("lake")
    cfg = tmp_path / "homelake.toml"
    folder = tmp_path / "sensors"
    (folder / "2026-12").mkdir(parents=True)
    (folder / "2026-12" / "a.csv").write_text("room,temp\nkitchen,21.5\n")
    before = cfg.read_text()

    assert run("source", "add", "sensors", str(folder), "--option", 'partition_by=["room"]') == 0
    out = capsys.readouterr().out
    assert "1 item(s)" in out and "temp DOUBLE" in out and "homelake ingest sensors" in out
    assert run("ingest", "sensors") == 0
    assert run("sql", "SELECT room, temp FROM sensors") == 0
    assert "kitchen" in capsys.readouterr().out

    (folder / "bad.json").write_text("{ nope")
    assert run("source", "add", "broken", str(folder / "bad.json")) == 1
    assert "could not read" in capsys.readouterr().err
    assert run("source", "add", "sensors", str(folder)) == 1  # name taken
    assert run("source", "remove", "sensors") == 0
    assert cfg.read_text() == before
    assert run("sql", "SELECT count(*) FROM sensors") == 0  # ingested data stays


@pytest.mark.integration
def test_ingest_reports_a_failing_source_and_goes_on(catalog, tmp_path, monkeypatch, capsys):
    """An API timing out must not stop the other sources (as in the monitor)."""
    monkeypatch.setattr(
        cli,
        "settings",
        dataclasses.replace(cli.settings, local_root=str(tmp_path / "lake"), store="local"),
    )
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "a.csv").write_text("id\n1\n")
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(
        '[sources.api]\nkind = "api"\nuri = "http://127.0.0.1:9/down"\n'
        f'\n[sources.sales]\nkind = "csv"\nuri = "{raw}/*.csv"\n'
    )
    assert cli.main(["--config", str(cfg), "ingest"]) == 1
    err = capsys.readouterr().err
    assert "api:" in err and "Traceback" not in err
    assert catalog.current_snapshot_id("sales") == 1  # ingested after the failure
