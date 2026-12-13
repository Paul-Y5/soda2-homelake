"""REST/JSON connector: row-wise and column-wise bodies, time column, fingerprint."""

import datetime as dt
import json

import duckdb
import httpx
import pytest

from homelake.connectors import adapters, connector_for
from homelake.ingestion import ingest_item, rebuild
from homelake.models import INGEST_ID, SourceSpec
from homelake.storage import LocalStore

OPEN_METEO = {  # column-wise under "hourly", volatile + scalar fields around it
    "generationtime_ms": 0.04,
    "hourly_units": {"time": "iso8601", "temperature_2m": "°C"},
    "hourly": {"time": ["2026-12-06T00:00", "2026-12-06T01:00"], "temperature_2m": [9.5, 9.1]},
}
ENERGY_CHARTS = {  # column-wise at the root, unix seconds
    "license_info": "internal use only",
    "unix_seconds": [1796598000, 1796598900],
    "price": [101.2, 98.7],
    "unit": "EUR / MWh",
}


@pytest.fixture
def serve(monkeypatch):
    def install(body):
        def fake_get(url, **kw):
            return httpx.Response(200, json=body, request=httpx.Request("GET", url))

        monkeypatch.setattr(adapters.httpx, "get", fake_get)

    return install


def rows(options, body, serve):
    serve(body)
    conn = connector_for(SourceSpec(name="t", kind="api", uri="http://x", options=options))
    (item,) = conn.discover()
    return conn.relation(duckdb.connect(), item).fetchall(), item


def test_column_wise_with_iso_time(serve):
    got, _ = rows({"records_path": "hourly", "time_column": "time"}, OPEN_METEO, serve)
    assert got == [(dt.datetime(2026, 12, 6, 0), 9.5), (dt.datetime(2026, 12, 6, 1), 9.1)]


def test_root_arrays_with_unix_time_drop_scalars(serve):
    got, _ = rows({"time_column": "unix_seconds"}, ENERGY_CHARTS, serve)
    assert got == [
        (dt.datetime(2026, 12, 6, 23, 0), 101.2),
        (dt.datetime(2026, 12, 6, 23, 15), 98.7),
    ]


def test_row_wise_list(serve):
    got, _ = rows({"records_path": "data"}, {"data": [{"id": 1}, {"id": 2}]}, serve)
    assert got == [(1,), (2,)]


def test_fingerprint_ignores_volatile_fields(serve):
    opts = {"records_path": "hourly"}
    _, a = rows(opts, OPEN_METEO, serve)
    _, b = rows(opts, {**OPEN_METEO, "generationtime_ms": 9.9}, serve)
    changed = {**OPEN_METEO, "hourly": {**OPEN_METEO["hourly"], "temperature_2m": [1.0, 2.0]}}
    _, c = rows(opts, changed, serve)
    assert a.fingerprint == b.fingerprint != c.fingerprint


def test_missing_records_path(serve):
    with pytest.raises(KeyError):
        rows({"records_path": "nope"}, OPEN_METEO, serve)


def test_raw_is_the_parsed_response(serve):
    serve(OPEN_METEO)
    spec = SourceSpec(name="w", kind="api", uri="http://x", options={"records_path": "hourly"})
    conn = connector_for(spec)
    (item,) = conn.discover()
    serve({"changed": "after discover"})  # raw() must reuse the discovered response
    name, data = conn.raw(item)
    assert name.endswith("-w.json") and json.loads(data) == OPEN_METEO


@pytest.mark.integration
def test_ingest_keeps_response_in_bronze(catalog, tmp_path, serve):
    serve(OPEN_METEO)
    store = LocalStore(str(tmp_path / "lake"))
    conn = connector_for(
        SourceSpec(name="w", kind="api", uri="http://x", options={"records_path": "hourly"})
    )
    (item,) = conn.discover()
    serve({"changed": "after discover"})  # must not leak into bronze or silver
    res = ingest_item(duckdb.connect(), catalog, store, conn, "weather", item)

    assert res.rows == 2
    ((key, _),) = store.list("bronze/weather")
    assert key.endswith("-w.json")
    assert json.loads((tmp_path / "lake" / key).read_bytes()) == OPEN_METEO


@pytest.mark.integration
def test_rebuild_replays_the_api_response(catalog, tmp_path, serve):
    serve(OPEN_METEO)
    store = LocalStore(str(tmp_path / "lake"))
    opts = {"records_path": "hourly", "time_column": "time"}
    conn = connector_for(SourceSpec(name="w", kind="api", uri="http://x", options=opts))
    (item,) = conn.discover()
    ingest_item(duckdb.connect(), catalog, store, conn, "weather", item)
    store.delete([f.path for f in catalog.snapshot("weather").files])
    serve({"api": "down"})  # rebuild reads bronze, never the API

    res = rebuild(duckdb.connect(), catalog, store, "weather")

    ((path,),) = [(f.path,) for f in catalog.snapshot("weather").files]
    got = duckdb.sql(
        f"SELECT * EXCLUDE ({INGEST_ID}) FROM '{store.url(path)}' ORDER BY time"
    ).fetchall()
    assert res.rows == 2 and got == [
        (dt.datetime(2026, 12, 6, 0), 9.5),
        (dt.datetime(2026, 12, 6, 1), 9.1),
    ]
