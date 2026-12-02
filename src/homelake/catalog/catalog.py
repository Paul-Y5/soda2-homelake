"""PostgreSQL catalog: the lakehouse transaction log.

Every visible change (append, compaction, schema evolution) is ONE commit:
a new snapshot row + data_files changes + a compare-and-swap on
datasets.current_snapshot. If another writer committed first, we get
CommitConflict and the caller retries on top of the new snapshot.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg

from homelake.models import DataFile, Schema, SchemaChange, Snapshot


class CommitConflict(Exception):
    """Base snapshot is no longer current (another writer won)."""


class Catalog:
    def __init__(self, dsn: str):
        self.dsn = dsn

    @contextmanager
    def _tx(self) -> Iterator[psycopg.Cursor]:
        with psycopg.connect(self.dsn) as conn, conn.cursor() as cur:
            yield cur  # commits on clean exit, rolls back on exception

    # ---- datasets & schema ---------------------------------------------------

    def ensure_dataset(self, name: str, partition_by: list[str] | None = None) -> int:
        with self._tx() as cur:
            cur.execute(
                "INSERT INTO hl.datasets (name, partition_by) VALUES (%s, %s) "
                "ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING dataset_id",
                (name, partition_by or []),
            )
            return cur.fetchone()[0]

    def current_schema(self, dataset: str) -> tuple[int, Schema]:
        """Return (version, columns). Version 0 + [] if the dataset is new."""
        raise NotImplementedError  # TODO

    def add_schema_version(self, dataset: str, schema: Schema, changes: list[SchemaChange]) -> int:
        raise NotImplementedError  # TODO

    # ---- snapshots ------------------------------------------------------------

    def snapshot(self, dataset: str, snapshot_id: int | None = None) -> Snapshot:
        """Files visible at `snapshot_id` (default: current).

        INNOVATE: passing an older id gives time travel for free
        (`SELECT ... AS OF <snapshot>` in the platform).
        """
        raise NotImplementedError  # TODO

    def commit(
        self,
        dataset: str,
        base_snapshot: int,
        operation: str,
        add: list[DataFile],
        remove: list[str],
    ) -> int:
        """Atomically: new snapshot = files(base) - remove + add.

        Sketch:
            UPDATE hl.datasets SET current_snapshot = base + 1
             WHERE name = %s AND current_snapshot = base     -- CAS
            -> rowcount 0 => raise CommitConflict
            INSERT hl.snapshots, INSERT hl.data_files (add),
            UPDATE hl.data_files SET removed_snapshot = base + 1 WHERE path IN remove

        INNOVATE(#1): compaction commits must not conflict with appends that
        touched *other* partitions. EXPLORE: rebase instead of fail — if the
        concurrent commit only added files and none of `remove` was removed,
        re-apply on top of the new snapshot (Iceberg-style conflict resolution).
        """
        raise NotImplementedError  # TODO

    # ---- read leases (snapshot isolation for readers) -------------------------

    def acquire_lease(self, dataset: str, snapshot_id: int, ttl_s: int = 300) -> uuid.UUID:
        raise NotImplementedError  # TODO

    def release_lease(self, lease_id: uuid.UUID) -> None:
        raise NotImplementedError  # TODO

    def gc_candidates(self, retention_s: int) -> list[str]:
        """Tombstoned files older than retention and not referenced by any live lease."""
        raise NotImplementedError  # TODO

    # ---- workload stats ---------------------------------------------------------

    def record_read(self, dataset: str, partitions: list[str]) -> None:
        """INNOVATE(#2): feed partition_stats so compaction knows what is hot."""
        raise NotImplementedError  # TODO
