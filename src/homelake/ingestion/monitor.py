"""Monitor: ingests new/changed items of the declared sources as they appear.

Local folders are watched (watchdog: inotify on Linux), so a file is ingested as soon
as it lands; S3 and APIs are polled. `homelake ingest` is one pass of the same code
(ingest_source) over every source.
"""

from __future__ import annotations

import fnmatch
import glob
import os
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace

import duckdb

from homelake.catalog import Catalog
from homelake.connectors import SourceItem, connector_for
from homelake.ingestion.pipeline import IngestResult, delete_item, ingest_item
from homelake.models import SourceSpec
from homelake.storage import ObjectStore, connect

API_INTERVAL_S = 300.0  # APIs change slowly and may rate-limit: do not call them every cycle
SETTLE_S = 0.5  # after a file event, wait this long without events: the writer is done
NOT_FILES = ("api", "postgres")  # kinds without a folder to watch


def watch_dir(spec: SourceSpec) -> str | None:
    """The local folder a file source's glob reads from (None: S3, API, database, or a
    folder that does not exist yet; those are polled)."""
    if spec.kind in NOT_FILES or spec.uri.startswith("s3://"):
        return None
    root = re.split(r"[*?\[]", spec.uri, maxsplit=1)[0]
    root = root if root.endswith(os.sep) else os.path.dirname(root)
    root = os.path.abspath(root or ".")
    return root if os.path.isdir(root) else None


def matches(spec: SourceSpec, path: str) -> bool:
    """Is `path` one of the files the source's glob would discover?"""
    uri = os.path.abspath(spec.uri)
    return fnmatch.fnmatch(path, uri) or path in glob.glob(uri, recursive=True)


def scan(spec: SourceSpec, last_seen: dict[str, str]) -> tuple[list[SourceItem], list[str]]:
    """(new or changed items, keys of ingested items gone from the source), against
    the watermark stored in hl.sources.last_seen ({item key: fingerprint}).

    A local folder that does not exist is not read as every file deleted (unmounted
    disk, renamed folder): nothing is gone until it is back. A failed listing (S3,
    database down) raises, so it deletes nothing either."""
    items = connector_for(spec).discover()
    new = [i for i in items if last_seen.get(i.key) != i.fingerprint]
    local = spec.kind not in NOT_FILES and not spec.uri.startswith("s3://")
    if local and watch_dir(spec) is None:
        return new, []
    keys = {i.key for i in items}
    return new, [k for k in last_seen if k not in keys]


def ingested_specs(specs: list[SourceSpec], promoted: set[str]) -> list[SourceSpec]:
    """Sources whose new items get ingested: ingest and lazy ones, and auto ones
    already promoted (Catalog.promoted), so promoted data stays fresh."""
    return [
        s
        for s in specs
        if s.mode in ("ingest", "lazy") or (s.mode == "auto" and s.dataset in promoted)
    ]


def ingest_source(
    con: duckdb.DuckDBPyConnection,
    catalog: Catalog,
    store: ObjectStore,
    spec: SourceSpec,
    on_new: Callable[[SourceSpec, int], None] = lambda spec, n: None,
    on_item: Callable[[SourceItem, IngestResult], None] = lambda item, res: None,
    on_delete: Callable[[str, int | None], None] = lambda key, snapshot_id: None,
) -> list[IngestResult]:
    """Ingest every new or changed item of one source, then advance its watermark.
    Items gone from the source get a 'delete' snapshot (pipeline.delete_item) and
    leave the watermark, so a file put back is ingested again.

    The watermark moves item by item, after the commit: a crash re-ingests at most
    the item in flight (append is idempotent per item only up to that point).
    """
    options = dict(spec.options)
    partition_by = options.pop("partition_by", None)  # not a reader option
    spec = replace(spec, options=options)
    new, gone = scan(spec, catalog.seen_items(spec.name))
    for key in gone:
        snapshot_id = None
        if spec.dataset in catalog.datasets():
            snapshot_id = delete_item(con, catalog, store, spec.dataset, spec.name, key)
        catalog.forget_seen(spec.name, key)
        on_delete(key, snapshot_id)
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
    deleted: bool = False  # the item is gone from the source: its rows were dropped


class Monitor:
    """Polling, plus file events for local folders.

    Files are polled every `interval_s`, APIs every `api_interval_s`. With `events`,
    each local source's folder is also watched (watchdog): a file created, written
    or moved there that matches the source's glob makes that source due at once, so
    run_forever() ingests it within SETTLE_S instead of up to `interval_s` later.
    Polling stays as the safety net (missed events, S3, APIs). The source list is
    re-read every cycle, so `homelake source add` takes effect without a restart. A
    failing source (API down, bad file) is reported once per new error and retried
    next time; the others keep going.

    EXPLORE: S3 bucket notifications (RustFS/MinIO webhooks) and LISTEN/NOTIFY for
    PostgreSQL would make those event-driven too.
    """

    def __init__(
        self,
        load_specs: Callable[[], list[SourceSpec]],
        catalog: Catalog,
        store: ObjectStore,
        interval_s: float = 10.0,
        api_interval_s: float = API_INTERVAL_S,
        check: Callable[[str], None] = lambda dataset: None,
        events: bool = False,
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
        self.events = events
        self.wake = threading.Event()  # set by the watcher thread on a matching file event
        self.dirty: set[str] = set()  # sources with a file event since their last poll
        self._lock = threading.Lock()
        self._observer = None
        self._watched: dict[str, list[SourceSpec]] = {}  # folder -> sources reading it

    def due(self, spec: SourceSpec, now: float) -> bool:
        if spec.name in self.dirty:
            return True
        period = self.api_interval_s if spec.kind == "api" else self.interval_s
        return now - self.last_poll.get(spec.name, -float("inf")) >= period

    def _watch(self) -> None:
        """Watch the folders of the current local sources (re-scheduled when they change)."""
        if not self.events:
            return
        folders: dict[str, list[SourceSpec]] = {}
        for spec in self.specs:
            if (folder := watch_dir(spec)) is not None:
                folders.setdefault(folder, []).append(spec)
        if folders.keys() == self._watched.keys():
            self._watched = folders  # same folders, maybe new globs
            return
        from watchdog.events import FileSystemEventHandler
        from watchdog.observers import Observer

        monitor = self

        class Handler(FileSystemEventHandler):
            def on_any_event(self, event) -> None:
                if event.is_directory or event.event_type not in (
                    "created",
                    "modified",
                    "moved",
                    "closed",
                ):
                    return
                path = os.fsdecode(event.dest_path or event.src_path)
                monitor._file_event(os.path.abspath(path))

        if self._observer is None:
            self._observer = Observer()
            self._observer.start()
        self._observer.unschedule_all()
        for folder in folders:
            self._observer.schedule(Handler(), folder, recursive=True)
        self._watched = folders

    def _file_event(self, path: str) -> None:
        """Watcher thread: a file changed under a watched folder."""
        hit = {
            spec.name
            for folder, specs in list(self._watched.items())
            if path.startswith(folder)
            for spec in specs
            if matches(spec, path)
        }
        if hit:
            with self._lock:
                self.dirty |= hit
            self.wake.set()

    def close(self) -> None:
        if self._observer is not None:
            self._observer.stop()
            self._observer.join()
            self._observer = None

    def poll_once(self, now: float | None = None) -> list[Event]:
        now = time.monotonic() if now is None else now
        events: list[Event] = []
        try:
            self.all_specs = self.load_specs()
            self.specs = ingested_specs(self.all_specs, self.catalog.promoted())
            self.last_error.pop("<config>", None)
        except Exception as e:  # noqa: BLE001 - config being edited: keep the old list
            events += self._error("<config>", "", e)
        self._watch()
        for spec in self.specs:
            if self.due(spec, now):
                self.last_poll[spec.name] = now
                with self._lock:  # an event during the poll makes it due again
                    self.dirty.discard(spec.name)
                events += self._poll(spec)
        return events + self._promote()

    def _poll(self, spec: SourceSpec) -> list[Event]:
        events: list[Event] = []

        def done(item: SourceItem, res: IngestResult) -> None:
            events.append(Event(spec.name, spec.dataset, item.key, res))

        def gone(key: str, _snapshot_id: int | None) -> None:
            events.append(Event(spec.name, spec.dataset, key, deleted=True))

        try:
            if spec.dataset in self.catalog.datasets():
                self.check(spec.dataset)
            ingest_source(self.con, self.catalog, self.store, spec, on_item=done, on_delete=gone)
            self.last_error.pop(spec.name, None)
        except Exception as e:  # noqa: BLE001 - a daemon: one bad source must not stop the rest
            events += self._error(spec.name, spec.dataset, e)
        return events

    def run_forever(self):
        try:
            while True:
                yield self.poll_once()
                if self.wake.wait(min(self.interval_s, self.api_interval_s)):
                    # A file landed: wait until its events stop (the copy is done),
                    # but not forever if a file is written continuously.
                    until = time.monotonic() + 10 * SETTLE_S
                    while self.wake.wait(SETTLE_S) and time.monotonic() < until:
                        self.wake.clear()
                    self.wake.clear()
        finally:
            self.close()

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
