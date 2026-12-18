"""Monitor: polls the declared sources, ingests new/changed items as they appear.

`homelake ingest` is one pass of the same code (ingest_source) over every source.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, replace

import duckdb

from homelake.catalog import Catalog
from homelake.connectors import SourceItem, connector_for
from homelake.ingestion.pipeline import IngestResult, ingest_item
from homelake.models import SourceSpec
from homelake.storage import ObjectStore, connect

API_INTERVAL_S = 300.0  # APIs change slowly and may rate-limit: do not call them every cycle


def changed_items(spec: SourceSpec, last_seen: dict[str, str]) -> list[SourceItem]:
    """Items whose fingerprint differs from the watermark stored in hl.sources.last_seen."""
    items = connector_for(spec).discover()
    return [i for i in items if last_seen.get(i.key) != i.fingerprint]


def ingested_specs(specs: list[SourceSpec], ingested: set[str]) -> list[SourceSpec]:
    """Sources whose new items get ingested: ingest and lazy ones, and auto ones
    already promoted (their dataset exists), so promoted data stays fresh."""
    return [
        s
        for s in specs
        if s.mode in ("ingest", "lazy") or (s.mode == "auto" and s.dataset in ingested)
    ]


def ingest_source(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    spec: SourceSpec,
    on_new: Callable[[SourceSpec, int], None] = lambda spec, n: None,
    on_item: Callable[[SourceItem, IngestResult], None] = lambda item, res: None,
) -> list[IngestResult]:
    """Ingest every new or changed item of one source, then advance its watermark.

    The watermark moves item by item, after the commit: a crash re-ingests at most
    the item in flight (append is idempotent per item only up to that point).
    """
    options = dict(spec.options)
    partition_by = options.pop("partition_by", None)  # not a reader option
    spec = replace(spec, options=options)
    new = changed_items(spec, catalog.seen_items(spec.name))
    on_new(spec, len(new))
    connector = connector_for(spec)
    results = []
    for item in new:
        lazy = spec.mode == "lazy"
        res = ingest_item(con, catalog, store, connector, spec.dataset, item, partition_by, lazy)
        catalog.mark_seen(spec, item.key, item.fingerprint)
        on_item(item, res)
        results.append(res)
    return results


@dataclass
class Event:
    source: str
    dataset: str
    item: str = ""
    result: IngestResult | None = None
    error: str | None = None


class Monitor:
    """Fixed-interval polling (baseline).

    Files are polled every `interval_s`, APIs every `api_interval_s`. The source
    list is re-read every cycle, so `homelake source add` takes effect without a
    restart. A failing source (API down, bad file) is reported once per new error
    and retried next time; the others keep going.

    EXPLORE: event-driven instead of polling — S3 bucket notifications (RustFS/MinIO
    support webhooks), inotify for local folders, LISTEN/NOTIFY for PostgreSQL.
    Measure freshness (time from file landing to queryable) for both.
    """

    def __init__(
        self,
        load_specs: Callable[[], list[SourceSpec]],
        catalog: Catalog,
        store: ObjectStore,
        interval_s: float = 10.0,
        api_interval_s: float = API_INTERVAL_S,
        check: Callable[[str], None] = lambda dataset: None,
    ):
        self.load_specs = load_specs
        self.catalog = catalog
        self.store = store
        self.interval_s = interval_s
        self.api_interval_s = api_interval_s
        self.check = check  # raises if a dataset cannot take appends (files missing)
        self.specs: list[SourceSpec] = []  # sources this monitor ingests
        self.all_specs: list[SourceSpec] = []  # also auto/federate: for promotion
        self.last_poll: dict[str, float] = {}
        self.last_error: dict[str, str] = {}
        self.con = connect(s3=True)  # long-lived and specs reload: pay httpfs once

    def due(self, spec: SourceSpec, now: float) -> bool:
        period = self.api_interval_s if spec.kind == "api" else self.interval_s
        return now - self.last_poll.get(spec.name, -float("inf")) >= period

    def poll_once(self, now: float | None = None) -> list[Event]:
        now = time.monotonic() if now is None else now
        events: list[Event] = []
        try:
            self.all_specs = self.load_specs()
            self.specs = ingested_specs(self.all_specs, set(self.catalog.datasets()))
            self.last_error.pop("<config>", None)
        except Exception as e:  # noqa: BLE001 - config being edited: keep the old list
            events += self._error("<config>", "", e)
        for spec in self.specs:
            if self.due(spec, now):
                self.last_poll[spec.name] = now
                events += self._poll(spec)
        return events + self._promote()

    def _poll(self, spec: SourceSpec) -> list[Event]:
        events: list[Event] = []

        def done(item: SourceItem, res: IngestResult) -> None:
            events.append(Event(spec.name, spec.dataset, item.key, res))

        try:
            if spec.dataset in self.catalog.datasets():
                self.check(spec.dataset)
            ingest_source(self.con, self.catalog, self.store, spec, on_item=done)
            self.last_error.pop(spec.name, None)
        except Exception as e:  # noqa: BLE001 - a daemon: one bad source must not stop the rest
            events += self._error(spec.name, spec.dataset, e)
        return events

    def run_forever(self):
        while True:
            yield self.poll_once()
            time.sleep(min(self.interval_s, self.api_interval_s))

    def _error(self, source: str, dataset: str, e: Exception) -> list[Event]:
        msg = str(e).splitlines()[0] if str(e) else type(e).__name__
        if self.last_error.get(source) == msg:
            return []  # same problem as last poll: already reported
        self.last_error[source] = msg
        return [Event(source, dataset, error=msg)]

    def _promote(self) -> list[Event]:
        """Convert the auto/lazy datasets that queries made hot (ingestion.promotion)."""
        from homelake.ingestion.promotion import promote_hot  # import here so it's not circular

        try:
            done = promote_hot(self.con, self.catalog, self.store, self.all_specs)
        except Exception as e:  # noqa: BLE001 - retried next poll
            return self._error("<promote>", "", e)
        self.last_error.pop("<promote>", None)
        return [
            Event(
                "<promote>", p.dataset, f"promoted ({p.mode}): {p.reads:.1f} reads >= {p.threshold}"
            )
            for p in done
        ]
