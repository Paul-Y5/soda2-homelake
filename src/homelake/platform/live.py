"""Background jobs for the Studio: the query loop and compaction (Compaction tab)
and one-shot ingestion (Ingest tab).

Plain Python, no Streamlit: the thread must never call st.*, and keeping it apart
lets the tests drive it directly. The Studio keeps one loop in st.cache_resource
and only reads `stats()` / `samples()` from the page.
"""

from __future__ import annotations

import statistics
import threading
import time
from collections import deque
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field

from homelake.catalog import Catalog
from homelake.compaction.compactor import Compactor, CompactResult
from homelake.ingestion.monitor import ingest_source
from homelake.models import SourceSpec
from homelake.query import QueryService
from homelake.storage import ObjectStore, connect, uses_s3


@dataclass
class Sample:
    t: float  # seconds since start()
    latency_ms: float
    rows: int | None  # count(*) the query returned; None on error
    files: int | None  # files in the current snapshot right after the query
    error: str | None = None


@dataclass
class Stats:
    queries: int = 0
    errors: int = 0
    rows: set[int] = field(default_factory=set)  # distinct counts seen: one = stable
    files: int | None = None
    p50_ms: float | None = None
    p95_ms: float | None = None
    last_error: str | None = None


class QueryLoop:
    """Runs `SELECT count(*) FROM <dataset>` again and again on its own thread.

    Each query is a normal QueryService query: it leases the current snapshot before
    reading it, so a compaction committed meanwhile must not break it (Req. 5). The
    loop records latency, the row count (must never change while only compaction
    runs) and any exception.
    """

    def __init__(
        self,
        make_qs: Callable[[], QueryService],
        interval_s: float = 0.25,
        keep: int = 2000,
        window_s: float = 30.0,
    ):
        self._make_qs = make_qs
        self.interval_s = interval_s
        self.window_s = window_s
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._samples: deque[Sample] = deque(maxlen=keep)
        self._events: list[tuple[float, str]] = []
        self._stats = Stats()
        self._t0 = time.monotonic()
        self.dataset: str | None = None

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self, dataset: str) -> None:
        """Start on `dataset`, from clean stats (so a demo can be run twice)."""
        self.stop()
        with self._lock:
            self._samples.clear()
            self._events.clear()
            self._stats = Stats()
            self._t0 = time.monotonic()
            self.dataset = dataset
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, args=(dataset,), name="homelake-query-loop", daemon=True
        )
        self._thread.start()
        self.event(f"query loop started on {dataset}")

    def stop(self) -> None:
        if not self.running:
            return
        self._stop.set()
        self._thread.join()
        s = self.stats()
        rows = ", ".join(str(r) for r in sorted(s.rows)) or "-"
        self.event(f"query loop stopped: {s.queries} queries, {s.errors} errors, rows {rows}")

    def event(self, text: str) -> None:
        with self._lock:
            self._events.append((time.monotonic() - self._t0, text))

    def events(self) -> list[tuple[float, str]]:
        with self._lock:
            return list(self._events)

    def samples(self) -> list[Sample]:
        with self._lock:
            return list(self._samples)

    def stats(self) -> Stats:
        with self._lock:
            s = self._stats
            now = time.monotonic() - self._t0
            recent = [
                x.latency_ms
                for x in self._samples
                if x.error is None and x.t >= now - self.window_s
            ]
            out = Stats(s.queries, s.errors, set(s.rows), s.files, None, None, s.last_error)
        if recent:
            out.p50_ms = statistics.median(recent)
            out.p95_ms = statistics.quantiles(recent, n=20)[-1] if len(recent) > 1 else recent[0]
        return out

    def _run(self, dataset: str) -> None:
        qs = self._make_qs()
        query = f'SELECT count(*) AS n FROM "{dataset}"'
        while not self._stop.is_set():
            t = time.monotonic()
            rows = files = err = None
            try:
                rows = qs.sql(query).column(0)[0].as_py()
            except Exception as e:  # noqa: BLE001 - every failure is the measurement
                err = f"{type(e).__name__}: {str(e).splitlines()[0] if str(e) else ''}"
            latency = (time.monotonic() - t) * 1000
            with suppress(Exception):  # only the file count is lost
                files = len(qs.catalog.snapshot(dataset).files)
            with self._lock:
                self._samples.append(Sample(t - self._t0, latency, rows, files, err))
                st = self._stats
                st.queries += 1
                if err:
                    st.errors += 1
                    st.last_error = err
                else:
                    st.rows.add(rows)
                if files is not None:
                    st.files = files
            self._stop.wait(self.interval_s)


class CompactJob:
    """One compaction at a time, on its own thread, so the page keeps refreshing
    (and the query loop keeps running) while it rewrites and commits."""

    def __init__(self):
        self._thread: threading.Thread | None = None
        self.result: CompactResult | None = None

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self, compactor: Compactor, dataset: str, report: Callable[[str], None]) -> None:
        if self.running:
            return
        self.result = None
        self._thread = threading.Thread(
            target=self._run,
            args=(compactor, dataset, report),
            name="homelake-compact",
            daemon=True,
        )
        self._thread.start()

    def join(self, timeout: float | None = None) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def _run(self, compactor: Compactor, dataset: str, report: Callable[[str], None]) -> None:
        report(f"compacting {dataset}…")
        try:
            (r,) = compactor.run_once([dataset])
        except Exception as e:  # noqa: BLE001 - reported, the page stays up
            r = CompactResult(dataset, None, error=f"{type(e).__name__}: {e}")
        self.result = r
        report(describe(r))


class IngestJob:
    """Ingest the new items of some sources once, on its own thread (like
    `homelake ingest`), logging one line per source and per item. A failing source
    (file gone, API rate limit) is logged and the next one still runs."""

    def __init__(self):
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._events: list[tuple[float, str]] = []
        self._t0 = time.monotonic()

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(
        self,
        catalog: Catalog,
        store: ObjectStore,
        specs: list[SourceSpec],
        check: Callable[[str], None] = lambda dataset: None,
    ) -> None:
        """`check(dataset)` raises if the dataset cannot take appends (files missing)."""
        if self.running:
            return
        with self._lock:  # a fresh log per run, timed from its start
            self._events.clear()
            self._t0 = time.monotonic()
        self._thread = threading.Thread(
            target=self._run,
            args=(catalog, store, specs, check),
            name="homelake-ingest",
            daemon=True,
        )
        self._thread.start()

    def join(self, timeout: float | None = None) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def event(self, text: str) -> None:
        with self._lock:
            self._events.append((time.monotonic() - self._t0, text))

    def events(self) -> list[tuple[float, str]]:
        with self._lock:
            return list(self._events)

    def _run(self, catalog, store, specs, check) -> None:
        self.event(f"ingesting {', '.join(s.name for s in specs)}…")
        try:
            con = connect(s3=uses_s3(store.location, *(s.uri for s in specs)))
        except Exception as e:  # noqa: BLE001 - reported, the page stays up
            self.event(f"error: {_first_line(e)}")
            return
        for spec in specs:
            try:
                if spec.dataset in catalog.datasets():
                    check(spec.dataset)
                ingest_source(
                    con,
                    catalog,
                    store,
                    spec,
                    on_new=lambda spec, n: self.event(
                        f"{spec.name} -> {spec.dataset}: {n} new item(s)"
                    ),
                    on_item=lambda item, res, spec=spec: self.event(
                        f"{spec.name}: {res.decision.value} {res.rows} rows, "
                        f"{_snapshot(res.snapshot_id)}  {item.key}"
                    ),
                    on_delete=lambda key, snap, spec=spec: self.event(
                        f"{spec.name}: deleted, {_snapshot(snap)}  {key}"
                    ),
                )
            except Exception as e:  # noqa: BLE001 - one bad source must not stop the rest
                self.event(f"{spec.name}: error: {_first_line(e)}")
        self.event("done")


def _first_line(e: Exception) -> str:
    return str(e).splitlines()[0] if str(e) else type(e).__name__


def _snapshot(snapshot_id: int | None) -> str:
    return f"snapshot {snapshot_id}" if snapshot_id else "not committed"


def describe(r: CompactResult) -> str:
    """One line per result, worded like `homelake compact`."""
    later = f", {r.deferred} bin(s) left for the next cycle" if r.deferred else ""
    if r.error:
        return f"{r.dataset}: compaction failed: {r.error}"
    if r.snapshot_id is not None:
        return (
            f"{r.dataset}: {r.inputs} file(s) in {r.partitions} partition(s) -> "
            f"{r.outputs} file(s), {r.bytes_before / 1024:.0f} KB -> "
            f"{r.bytes_after / 1024:.0f} KB, snapshot {r.snapshot_id}{later}"
        )
    if r.deferred:
        return f"{r.dataset}: over the max-MB budget{later}"
    return f"{r.dataset}: nothing to compact"
