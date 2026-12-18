"""Monitor: polls the config's sources and ingests what is new, one bad source at a time."""

import os

import pytest

from homelake.ingestion.monitor import Monitor
from homelake.models import SourceSpec
from homelake.platform.sources import load_sources
from homelake.query import QueryService
from homelake.storage import LocalStore

pytestmark = pytest.mark.integration


@pytest.fixture
def setup(catalog, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(f'[sources.s]\nkind = "csv"\nuri = "{raw}/*.csv"\n')
    store = LocalStore(str(tmp_path / "lake"))
    monitor = Monitor(lambda: load_sources(cfg), catalog, store, interval_s=10, api_interval_s=300)
    return monitor, raw, cfg, catalog


def test_monitor_ingests_new_files_as_they_land(setup):
    monitor, raw, _, catalog = setup
    assert monitor.poll_once(now=0) == []  # nothing yet
    (raw / "a.csv").write_text("id\n1\n")
    assert monitor.poll_once(now=5) == []  # not due: files are polled every 10 s
    (e,) = monitor.poll_once(now=10)
    assert (e.source, e.dataset, e.result.rows, e.result.snapshot_id) == ("s", "s", 1, 1)
    assert monitor.poll_once(now=20) == []  # unchanged: watermark
    (raw / "b.csv").write_text("id\n2\n")
    assert [e.item for e in monitor.poll_once(now=30)] == [str(raw / "b.csv")]
    assert catalog.current_snapshot_id("s") == 2


def test_monitor_picks_up_sources_added_while_running(setup, tmp_path):
    monitor, _, cfg, catalog = setup
    monitor.poll_once(now=0)
    other = tmp_path / "other"
    other.mkdir()
    (other / "x.json").write_text('[{"k": 1}]')
    cfg.write_text(cfg.read_text() + f'\n[sources.t]\nkind = "json"\nuri = "{other}/*.json"\n')
    (e,) = monitor.poll_once(now=10)
    assert e.source == "t" and catalog.current_snapshot_id("t") == 1


def test_a_broken_source_is_reported_once_and_does_not_stop_others(setup, tmp_path):
    monitor, raw, cfg, _ = setup
    bad = tmp_path / "bad"
    bad.mkdir()
    (bad / "x.json").write_text("{ not json")
    cfg.write_text(cfg.read_text() + f'\n[sources.bad]\nkind = "json"\nuri = "{bad}/*.json"\n')
    (raw / "a.csv").write_text("id\n1\n")

    events = monitor.poll_once(now=0)
    assert [(e.source, bool(e.error)) for e in events] == [("s", False), ("bad", True)]
    assert monitor.poll_once(now=10) == []  # same error: not repeated
    (bad / "x.json").write_text('[{"k": 1}]')
    (e,) = monitor.poll_once(now=20)
    assert e.source == "bad" and e.error is None  # fixed: retried and ingested

    cfg.write_text("[sources.s\n")  # half-saved config
    (err,) = monitor.poll_once(now=30)
    assert err.source == "<config>" and err.error
    (raw / "b.csv").write_text("id\n2\n")
    (e,) = monitor.poll_once(now=40)  # keeps polling the last good source list
    assert e.source == "s"


def test_apis_are_polled_less_often(setup):
    monitor, *_ = setup
    api = SourceSpec("p", "api", "https://x")
    monitor.last_poll["p"] = 0
    assert not monitor.due(api, 299) and monitor.due(api, 300)
    assert monitor.due(SourceSpec("f", "csv", "x"), 0)  # never polled yet


def test_file_events_make_a_local_source_due_at_once(catalog, tmp_path):
    """events=True: a file landing in a watched folder is ingested on the next cycle,
    not after the polling interval; files outside the glob do not wake it."""
    raw = tmp_path / "raw"
    raw.mkdir()
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(f'[sources.s]\nkind = "csv"\nuri = "{raw}/*.csv"\n')
    store = LocalStore(str(tmp_path / "lake"))
    monitor = Monitor(lambda: load_sources(cfg), catalog, store, interval_s=3600, events=True)
    try:
        assert monitor.poll_once(now=0) == []  # starts watching raw/
        (raw / "notes.txt").write_text("not a csv")
        assert not monitor.wake.wait(1.0)  # outside the glob: ignored
        (raw / "a.csv").write_text("id\n1\n")
        assert monitor.wake.wait(5.0)  # the watcher saw it
        (e,) = monitor.poll_once(now=1)  # the interval (3600 s) has not elapsed
        assert e.result.rows == 1 and catalog.current_snapshot_id("s") == 1
        assert monitor.poll_once(now=2) == []  # handled: no longer due
    finally:
        monitor.close()


def test_a_rewritten_file_replaces_its_rows(setup, tmp_path):
    """A changed file is re-ingested in place of its old rows, not appended twice."""
    monitor, raw, _, catalog = setup
    (raw / "a.csv").write_text("id\n1\n2\n")
    (raw / "b.csv").write_text("id\n9\n")
    monitor.poll_once(now=0)
    (raw / "a.csv").write_text("id\n1\n3\n")
    os.utime(raw / "a.csv", (1, 1))  # a new fingerprint, even on a coarse mtime clock
    monitor.poll_once(now=10)
    qs = QueryService(catalog, LocalStore(str(tmp_path / "lake")), [])
    ids = qs.sql("SELECT id FROM s ORDER BY id").column("id").to_pylist()
    assert ids == [1, 3, 9]


def test_a_changed_database_table_replaces_its_rows(catalog, tmp_path):
    """Postgres tables are fingerprinted, so an UPDATE at the source reaches the lake."""
    import psycopg

    from homelake.config import settings

    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        pg.execute("DROP TABLE IF EXISTS public.mon_orders")
        pg.execute(
            "CREATE TABLE public.mon_orders AS SELECT g AS id, 1 AS qty FROM generate_series(1, 3) g"
        )
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(
        f'[sources.crm]\nkind = "postgres"\nuri = "{settings.pg_dsn}"\n'
        'options = { tables = ["public.mon_orders"] }\n'
    )
    store = LocalStore(str(tmp_path / "lake"))
    monitor = Monitor(lambda: load_sources(cfg), catalog, store, interval_s=10, api_interval_s=300)
    assert len(monitor.poll_once(now=0)) == 1
    assert monitor.poll_once(now=10) == []  # unchanged: not ingested again
    with psycopg.connect(settings.pg_dsn, autocommit=True) as pg:
        pg.execute("UPDATE public.mon_orders SET qty = 5 WHERE id = 2")
    assert len(monitor.poll_once(now=20)) == 1
    qs = QueryService(catalog, store, [])
    assert qs.sql("SELECT sum(qty) AS q, count(*) AS n FROM crm").to_pylist() == [{"q": 7, "n": 3}]


def test_a_deleted_file_drops_its_rows(setup, tmp_path):
    monitor, raw, _, catalog = setup
    (raw / "a.csv").write_text("id\n1\n2\n")
    (raw / "b.csv").write_text("id\n9\n")
    monitor.poll_once(now=0)
    (raw / "a.csv").unlink()
    (e,) = monitor.poll_once(now=10)
    assert (e.item, e.deleted, e.error) == (str(raw / "a.csv"), True, None)
    qs = QueryService(catalog, LocalStore(str(tmp_path / "lake")), [])
    assert qs.sql("SELECT id FROM s ORDER BY id").column("id").to_pylist() == [9]
    old = qs.sql("SELECT id FROM s AS OF 2 ORDER BY id").column("id").to_pylist()
    assert old == [1, 2, 9]  # time travel still sees them
    assert str(raw / "a.csv") not in catalog.seen_items("s")
    assert monitor.poll_once(now=20) == []
    (raw / "a.csv").write_text("id\n3\n")  # back at the source: ingested again
    monitor.poll_once(now=30)
    assert qs.sql("SELECT id FROM s ORDER BY id").column("id").to_pylist() == [3, 9]


def test_a_missing_folder_deletes_nothing(setup, tmp_path):
    """A folder that is gone (unmounted, renamed) is not read as every file deleted."""
    monitor, raw, _, catalog = setup
    (raw / "a.csv").write_text("id\n1\n")
    monitor.poll_once(now=0)
    raw.rename(tmp_path / "away")
    assert monitor.poll_once(now=10) == []
    assert catalog.current_snapshot_id("s") == 1
