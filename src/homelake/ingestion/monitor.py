"""Monitor: polls registered sources, detects new/changed items, triggers ingestion."""

from __future__ import annotations

import time

from homelake.connectors import SourceItem, connector_for
from homelake.models import SourceSpec


def changed_items(spec: SourceSpec, last_seen: dict[str, str]) -> list[SourceItem]:
    """Items whose fingerprint differs from the watermark stored in hl.sources.last_seen."""
    items = connector_for(spec).discover()
    return [i for i in items if last_seen.get(i.key) != i.fingerprint]


def run_forever(specs: list[SourceSpec], interval_s: float = 5.0) -> None:
    """Baseline: fixed-interval polling.

    EXPLORE: event-driven instead of polling — S3 bucket notifications (RustFS/MinIO
    support webhooks), inotify for local folders, LISTEN/NOTIFY for PostgreSQL.
    Measure freshness (time from file landing to queryable) for both.
    """
    while True:
        for spec in specs:
            for _item in changed_items(spec, last_seen={}):  # TODO: load/save watermark
                pass  # TODO: ingest_item(...)
        time.sleep(interval_s)
