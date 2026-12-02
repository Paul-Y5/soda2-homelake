"""Compaction middleware: background loop, never blocks readers.

Cycle:
  1. stats   = small-file stats per live partition (from hl.data_files)
  2. pick    = partitions with highest score()
  3. plan    = first_fit_decreasing(sizes, target)
  4. rewrite = for each bin: COPY (SELECT <latest schema cols> FROM read_parquet(bin,
               union_by_name=true)) TO staging (FORMAT parquet, ROW_GROUP_SIZE ...)
  5. commit  = catalog.commit(base, "compact", add=outputs, remove=bin inputs)
               CommitConflict -> retry/rebase (see Catalog.commit)
  6. inputs are tombstoned; gc.py deletes them later.
"""

from __future__ import annotations

import time

from homelake.catalog import Catalog
from homelake.config import Settings
from homelake.storage import ObjectStore


class Compactor:
    def __init__(self, catalog: Catalog, store: ObjectStore, settings: Settings):
        self.catalog = catalog
        self.store = store
        self.s = settings

    def run_once(self) -> dict:
        """One cycle. Returns a summary for logs / Studio dashboard."""
        # INNOVATE(#5): step 4 casts old files to the latest schema version ->
        # compaction doubles as eager schema migration. EXPLORE: lazy vs eager
        # (query latency and storage over time).
        raise NotImplementedError  # TODO

    def run_forever(self, interval_s: float = 10.0) -> None:
        # EXPLORE: throttle (max bytes per cycle) so compaction does not starve queries
        # on a laptop; or trigger by threshold (N small files) instead of a timer.
        while True:
            self.run_once()
            time.sleep(interval_s)
