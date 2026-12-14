"""Studio: the query loop and compaction job (plain Python), then the page via AppTest."""

import dataclasses
import os
import time
from pathlib import Path

import pytest

pytest.importorskip("streamlit")

import streamlit as st
from streamlit.testing.v1 import AppTest

from homelake.compaction.compactor import Compactor
from homelake.platform import cli, live
from homelake.platform.live import CompactJob, QueryLoop

APP = str(Path(cli.__file__).with_name("studio.py"))
FILES = 6  # one small file per CSV: above the default minimum of 5


@pytest.fixture
def lake(catalog, tmp_path, monkeypatch):
    """Dataset `s` ingested from FILES small CSVs, HOMELAKE_CONFIG set to its toml.
    Yields the query loops the Studio creates (stopped at the end)."""
    monkeypatch.setattr(
        cli,
        "settings",
        dataclasses.replace(cli.settings, local_root=str(tmp_path / "lake"), store="local"),
    )
    raw = tmp_path / "raw"
    raw.mkdir()
    for i in range(FILES):
        (raw / f"{i}.csv").write_text(f"id,v\n{i},{i * 1.5}\n")
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(
        f'[sources.s]\nkind = "csv"\nuri = "{raw}/*.csv"\n\n'
        f'[sources.gone]\nkind = "csv"\nuri = "{tmp_path}/none/*.csv"\nmode = "federate"\n'
    )
    assert cli.main(["--config", str(cfg), "ingest", "s"]) == 0
    monkeypatch.setenv("HOMELAKE_CONFIG", str(cfg))
    # The Studio keeps its loop in st.cache_resource, out of the test's reach: record
    # the loops it makes (the page imports QueryLoop from `live` on every run).
    made: list[QueryLoop] = []

    class Tracked(QueryLoop):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            made.append(self)

    monkeypatch.setattr(live, "QueryLoop", Tracked)
    st.cache_resource.clear()  # catalog, store and loop of an earlier test
    yield made
    for loop in made:
        loop.stop()
    st.cache_resource.clear()


def _qs():
    return cli._query_service(type("Args", (), {"config": "missing.toml"}))


def _wait(cond, timeout=20.0):
    end = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < end, "timed out"
        time.sleep(0.05)


@pytest.mark.integration
def test_query_loop_survives_compaction(lake, catalog):
    loop, job = QueryLoop(_qs, interval_s=0.01), CompactJob()
    loop.start("s")
    try:
        _wait(lambda: loop.stats().queries >= 5)
        assert loop.stats().files == FILES
        catalog_, store = cli._open()
        job.start(Compactor(catalog_, store, cli.settings), "s", loop.event)
        job.join(30)
        assert job.result.snapshot_id is not None and job.result.error is None
        done = loop.stats().queries
        _wait(lambda: loop.stats().queries >= done + 5)
    finally:
        loop.stop()
    s = loop.stats()
    assert s.errors == 0, s.last_error
    assert s.rows == {FILES}  # every query saw every row, before and after
    assert s.files == 1
    assert s.p50_ms is not None and s.p95_ms >= s.p50_ms
    text = [t for _, t in loop.events()]
    assert f"s: {FILES} file(s) in 1 partition(s) -> 1 file(s)" in text[2]
    assert text[-1].startswith("query loop stopped") and "0 errors" in text[-1]

    loop.start("s")  # a second run starts from clean stats
    _wait(lambda: loop.stats().queries >= 1)
    loop.stop()
    assert loop.events()[0][1] == "query loop started on s"


@pytest.mark.integration
def test_query_loop_counts_errors(lake):
    loop = QueryLoop(_qs, interval_s=0.01)
    loop.start("nope")
    _wait(lambda: loop.stats().errors >= 2)
    loop.stop()
    s = loop.stats()
    assert s.queries == s.errors and not s.rows
    assert "nope" in s.last_error


@pytest.mark.integration
def test_studio_sql(lake):
    at = AppTest.from_file(APP, default_timeout=30).run()
    assert not at.exception
    assert [t.label for t in at.tabs] == ["SQL", "Compaction", "Lineage"]
    kinds = at.dataframe[0].value.set_index("name")["kind"].to_dict()
    assert kinds == {"s": "silver", "gone": "federated (csv)", "hl.*": "catalog (read-only)"}

    at.text_area[0].set_value("SELECT count(*) AS n FROM s")
    at.button[0].click().run()
    assert at.success[0].value.startswith("1 rows · ")
    assert at.dataframe[1].value["n"].tolist() == [FILES]

    at.text_area[0].set_value("SELECT * FROM gone")  # federated source with no files
    at.button[0].click().run()
    assert "Skipped `gone`" in at.warning[0].value
    assert "gone" in at.error[0].value
    assert not at.success


@pytest.mark.integration
def test_studio_compaction(lake):
    made = lake
    at = AppTest.from_file(APP, default_timeout=30).run()
    plan = at.dataframe[1].value
    assert plan["small files / min"].tolist() == [f"{FILES} / 5"]
    assert plan["compact?"].tolist() == ["yes (1)"]

    at.number_input(key="c_interval").set_value(50)
    at.button(key="c_start").click().run()
    (loop,) = made
    assert loop.running and loop.dataset == "s"
    assert at.button(key="c_start").disabled
    _wait(lambda: loop.stats().queries >= 3)

    at.button(key="c_compact").click().run()
    _wait(lambda: any("-> 1 file(s)" in t for _, t in loop.events()), 30)
    at.button(key="c_stop").click().run()
    assert not loop.running

    s = loop.stats()
    assert s.errors == 0 and s.rows == {FILES} and s.files == 1
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Files"] == "1" and metrics["Errors"] == "0"
    assert metrics["Row count"] == str(FILES)
    plan = at.dataframe[1].value  # the one output file is still small, but alone
    assert plan["small files / min"].tolist() == ["1 / 5"]
    assert plan["compact?"].tolist() == ["no: below the minimum"]
    assert "query loop stopped" in at.code[0].value


def test_studio_without_catalog(monkeypatch):
    monkeypatch.setattr(cli, "_open", lambda: (_ for _ in ()).throw(OSError("connection refused")))
    st.cache_resource.clear()
    at = AppTest.from_file(APP, default_timeout=30).run()
    assert "Cannot open the lake: connection refused" in at.error[0].value
    assert not at.tabs
    st.cache_resource.clear()


def _trace(at, dataset, condition, as_of=""):
    at.selectbox(key="l_dataset").set_value(dataset)
    at.text_input(key="l_condition").set_value(condition)
    at.text_input(key="l_asof").set_value(as_of)
    return at.button(key="l_trace").click().run()


@pytest.mark.integration
def test_studio_lineage_survives_compaction(lake, tmp_path):
    at = AppTest.from_file(APP, default_timeout=30).run()

    _trace(at, "s", "id = 3")  # one append per CSV: 3.csv is snapshot 4
    assert at.code[0].value == "id=3  v=4.5"
    before = [m.value for m in at.markdown]
    assert any(v.startswith("`silver/s/") for v in before)
    assert "written by snapshot 4 (append)" in before
    assert "snapshot 4 (append)" in before
    assert any(v.startswith("`bronze/s/") for v in before)
    assert "s (csv)" in before and f"`{tmp_path}/raw/3.csv`" in before

    catalog, store = cli._open()
    Compactor(catalog, store, cli.settings).compact("s")
    _trace(at, "s", "id = 3")
    after = [m.value for m in at.markdown]
    assert f"written by snapshot {FILES + 1} (compact)" in after
    silver = [v for v in after if v.startswith("`silver/s/")]
    assert silver and silver[0] not in before  # another file, ...
    assert [v for v in after if v.startswith("`bronze/s/")] == [
        v for v in before if v.startswith("`bronze/s/")
    ]  # ... same origin
    assert f"`{tmp_path}/raw/3.csv`" in after

    _trace(at, "s", "id = 99")
    assert at.warning[0].value == f"No row of s matches id = 99 at snapshot {FILES + 1}."
    _trace(at, "s", "nope = 1")
    assert "nope" in at.error[0].value
    _trace(at, "s", "true", as_of="99")
    assert "snapshot 99" in at.error[0].value


@pytest.mark.integration
def test_studio_lineage_gold_follows_inputs(lake):
    cfg = os.environ["HOMELAKE_CONFIG"]  # set by the fixture
    query = "SELECT count(*) AS n FROM s"
    assert cli.main(["--config", cfg, "gold", "g", query]) == 0

    at = AppTest.from_file(APP, default_timeout=30).run()
    _trace(at, "g", "true")
    assert at.dataframe[-1].value["n"].tolist() == [FILES]
    assert query in [c.value for c in at.code]
    assert any(m.value.startswith("`gold/g/") for m in at.markdown)

    at.button(key="l_follow_s").click().run()  # go to the input, at the pinned snapshot
    assert at.selectbox(key="l_dataset").value == "s"
    assert at.text_input(key="l_asof").value == str(FILES)
    at.text_input(key="l_condition").set_value("id = 0")
    at.button(key="l_trace").click().run()
    assert at.code[0].value == "id=0  v=0.0"
