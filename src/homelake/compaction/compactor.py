"""Compaction middleware: merges small files, never blocks readers.

Cycle, per dataset:
  1. stats   = small-file stats per partition of the current snapshot
  2. score   = small files, weighted by recent reads (workload policy)
  3. plan    = first_fit_decreasing(sizes of the small files, target)
  3b.throttle= highest-scoring bins of ALL datasets until COMPACT_MAX_MB of input
  4. rewrite = each bin -> one Parquet file, columns cast to the latest schema
  5. commit  = ONE "compact" snapshot: add outputs, remove bin inputs
  6. inputs are tombstoned; `homelake gc` deletes them later.

Readers pinned to an older snapshot keep reading the inputs (leases stop GC from
deleting them), so a running query never sees a half-compacted dataset.
"""

from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass

from homelake.catalog import Catalog, CommitConflict
from homelake.compaction.binpack import first_fit_decreasing
from homelake.compaction.scorer import PartitionStats, score
from homelake.config import Settings
from homelake.ingestion.pipeline import MAX_COMMIT_ATTEMPTS, write_files
from homelake.models import DataFile
from homelake.storage import ObjectStore, connect, uses_s3

MB = 1024 * 1024


@dataclass
class CompactResult:
    dataset: str
    snapshot_id: int | None  # None: nothing compacted (nothing worth it, or error)
    partitions: int = 0
    inputs: int = 0
    outputs: int = 0
    bytes_before: int = 0
    bytes_after: int = 0
    deferred: int = 0  # bins left for a later cycle by the throttle
    error: str | None = None


@dataclass
class Bin:
    dataset: str
    score: float
    files: list[DataFile]

    @property
    def size(self) -> int:
        return sum(f.size_bytes for f in self.files)


class Compactor:
    def __init__(
        self,
        catalog: Catalog,
        store: ObjectStore,
        settings: Settings,
        min_small_files: int = 5,
        policy: str = "workload",
        max_mb: int | None = None,
    ):
        self.catalog = catalog
        self.store = store
        self.s = settings
        self.min_small_files = min_small_files
        self.policy = policy
        max_mb = settings.compact_max_mb if max_mb is None else max_mb
        self.max_bytes = max_mb * MB  # throttle budget per cycle, 0 = no limit
        score(PartitionStats("", "", 0, 0, 0), policy=policy)  # reject unknown policy early

    def run_once(self, datasets: list[str] | None = None) -> list[CompactResult]:
        """One cycle over `datasets` (default: all).

        Bins of every dataset compete for one budget (`max_mb` of input per cycle):
        the highest-scoring ones run now, the rest wait for the next cycle. One
        commit per dataset. A failure in one dataset does not stop the others.
        """
        names = self.catalog.datasets() if datasets is None else datasets
        # Gold is rewritten whole by every refresh: one file, nothing to merge.
        names = [ds for ds in names if self.catalog.layer(ds) != "gold"]
        bases = {ds: self.catalog.current_snapshot_id(ds) for ds in names}
        bins = [b for ds in names for b in self.plan(ds, bases[ds])]
        chosen = self.throttle(bins)
        results = []
        for ds in names:
            mine = [b for b in chosen if b.dataset == ds]
            deferred = sum(1 for b in bins if b.dataset == ds) - len(mine)
            if not mine:
                results.append(CompactResult(ds, None, deferred=deferred))
                continue
            try:
                res = self._rewrite(ds, bases[ds], [b.files for b in mine])
            except CommitConflict as e:
                res = CompactResult(ds, None, error=str(e))
            res.deferred = deferred
            results.append(res)
        return results

    def run_forever(self, interval_s: float = 10.0, datasets: list[str] | None = None):
        """Timer loop; the throttle bounds the I/O of each cycle so compaction does
        not starve queries. EXPLORE: trigger by threshold (N small files) instead."""
        while True:
            yield self.run_once(datasets)
            time.sleep(interval_s)

    def plan(self, dataset: str, snapshot_id: int) -> list[Bin]:
        """Bins of small files to merge in one dataset, each with its partition's score."""
        bins = []
        for stats, smalls in self._partitions(dataset, snapshot_id):
            s = score(stats, self.min_small_files, self.policy)
            if s <= 0:
                continue
            by_path = {f.path: f for f in smalls}
            sizes = {f.path: f.size_bytes for f in smalls}
            for b in first_fit_decreasing(sizes, self.s.target_file_mb * MB):
                bins.append(Bin(dataset, s, [by_path[p] for p in b]))
        return bins

    def partition_stats(self, dataset: str, snapshot_id: int) -> list[PartitionStats]:
        """What the scorer sees for each partition, including those it leaves alone."""
        return [stats for stats, _ in self._partitions(dataset, snapshot_id)]

    def _partitions(
        self, dataset: str, snapshot_id: int
    ) -> list[tuple[PartitionStats, list[DataFile]]]:
        files = self.catalog.snapshot(dataset, snapshot_id).files
        reads = (
            self.catalog.partition_reads(dataset, self.s.reads_half_life_seconds)
            if self.policy == "workload"
            else {}
        )
        small = self.s.small_file_mb * MB
        by_part: dict[str, list[DataFile]] = defaultdict(list)
        for f in files:
            by_part[f.partition].append(f)
        out = []
        for part, fs in by_part.items():
            smalls = [f for f in fs if f.size_bytes < small]
            stats = PartitionStats(
                dataset,
                part,
                len(smalls),
                len(fs),
                sum(f.size_bytes for f in fs),
                reads.get(part, 0.0),
            )
            out.append((stats, smalls))
        return out

    def throttle(self, bins: list[Bin]) -> list[Bin]:
        """Highest score first, until `max_mb` of input is used (0 = no limit). The
        first bin always runs, so a bin bigger than the budget is not stuck forever."""
        ranked = sorted(bins, key=lambda b: b.score, reverse=True)
        if not self.max_bytes:
            return ranked
        budget, chosen = self.max_bytes, []
        for b in ranked:
            if chosen and b.size > budget:
                continue  # a smaller, lower-scoring bin may still fit
            chosen.append(b)
            budget -= b.size
        return chosen

    def compact(self, dataset: str) -> CompactResult:
        """Compact one dataset; CommitConflict is raised, not reported."""
        (res,) = self.run_once([dataset])
        if res.error:
            raise CommitConflict(res.error)
        return res

    def _rewrite(self, dataset: str, base: int, bins: list[list[DataFile]]) -> CompactResult:
        # Old files are cast to the latest schema -> compaction doubles as eager
        # schema migration. EXPLORE: lazy vs eager (query latency, storage over time).
        version, schema = self.catalog.current_schema(dataset)
        partition_by = self.catalog.partition_by(dataset)
        con = connect(s3=uses_s3(self.store.location))
        inputs = [f for b in bins for f in b]
        outputs: list[DataFile] = []
        try:
            for b in bins:
                rel = con.read_parquet([self.store.url(f.path) for f in b], union_by_name=True)
                out = write_files(
                    con, self.store, dataset, rel, dict(schema), partition_by, version
                )
                outputs += out
                if sum(f.row_count for f in out) != sum(f.row_count for f in b):
                    raise RuntimeError(f"{dataset}: row count changed while compacting")
            snapshot_id = self._commit(dataset, base, outputs, [f.path for f in inputs], len(bins))
        except BaseException:
            self.store.delete([f.path for f in outputs])
            raise
        finally:
            con.close()
        return CompactResult(
            dataset,
            snapshot_id,
            len({f.partition for f in inputs}),
            len(inputs),
            len(outputs),
            sum(f.size_bytes for f in inputs),
            sum(f.size_bytes for f in outputs),
        )

    def _commit(
        self, dataset: str, base: int, add: list[DataFile], remove: list[str], bins: int
    ) -> int:
        """Rebase instead of fail: an append committed meanwhile only added files, so
        the compaction still applies on top of it as long as its inputs are live."""
        summary = {"bins": bins}
        for _ in range(MAX_COMMIT_ATTEMPTS):
            try:
                return self.catalog.commit(dataset, base, "compact", add, remove, summary)
            except CommitConflict:
                base = self.catalog.current_snapshot_id(dataset)
                live = {f.path for f in self.catalog.snapshot(dataset, base).files}
                if not live.issuperset(remove):
                    raise CommitConflict(
                        f"{dataset}: files being compacted were replaced meanwhile; try again"
                    ) from None
        raise CommitConflict(f"{dataset}: gave up after {MAX_COMMIT_ATTEMPTS} attempts")
