"""PostgreSQL catalog: the lakehouse transaction log.

Every visible change (append, compaction, schema evolution) is ONE commit:
a new snapshot row + data_files changes + a compare-and-swap on
datasets.current_snapshot. If another writer committed first, we get
CommitConflict and the caller retries on top of the new snapshot.
"""

from __future__ import annotations

import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from homelake.models import DataFile, Schema, SchemaChange, Snapshot, SourceSpec


def _change_json(c: SchemaChange) -> dict:
    return {"kind": c.kind.value, "column": c.column, "old": c.old, "new": c.new}


class CommitConflict(Exception):
    """Base snapshot is no longer current (another writer won)."""


class LayerChanged(CommitConflict):
    """The dataset changed layer since the commit was prepared (a lazy append whose
    dataset was promoted meanwhile). Retrying with a new base does not help: the
    files must be prepared again for the new layer."""


class LakeMismatch(Exception):
    """The catalog and the lake storage do not belong together."""


ALL_TABLES = (
    "hl.lake, hl.sources, hl.datasets, hl.schema_versions, hl.snapshots, hl.data_files, "
    "hl.read_leases, hl.quarantine, hl.partition_stats, hl.native_reads"
)


class Catalog:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self._local = threading.local()  # one connection per thread, reused

    def _conn(self) -> psycopg.Connection:
        """This thread's connection. Opening one costs ~7-10 ms and a query session
        makes ~5 catalog calls per dataset, so a new connection per call was most of
        a query's latency (E1). Autocommit: each _tx is an explicit transaction, and
        an idle connection holds no locks (TRUNCATE in reset() is not blocked)."""
        conn = getattr(self._local, "conn", None)
        if conn is None or conn.closed or conn.broken:
            conn = psycopg.connect(self.dsn, autocommit=True)
            self._local.conn = conn
        return conn

    @contextmanager
    def _tx(self) -> Iterator[psycopg.Cursor]:
        conn = self._conn()
        with conn.transaction(), conn.cursor() as cur:
            yield cur  # commits on clean exit, rolls back on exception

    def init_schema(self) -> None:
        """Create the catalog tables (idempotent: schema.sql uses IF NOT EXISTS)."""
        sql = (Path(__file__).with_name("schema.sql")).read_text()
        with self._tx() as cur:
            cur.execute(sql)  # no params -> psycopg allows several statements

    def bind_lake(self, location: str) -> None:
        """Tie the catalog to the lake location on first use; refuse any other later."""
        try:
            with self._tx() as cur:
                cur.execute(
                    "INSERT INTO hl.lake (location) VALUES (%s) ON CONFLICT DO NOTHING",
                    (location,),
                )
                cur.execute("SELECT location FROM hl.lake")
                (bound,) = cur.fetchone()
        except psycopg.errors.UndefinedTable as e:
            raise LakeMismatch("catalog tables missing or outdated: run `homelake init`") from e
        if bound != location:
            raise LakeMismatch(
                f"this catalog belongs to the lake at {bound}, not {location}. "
                "Run from the same folder / LOCAL_ROOT, or `homelake reset --yes` to start over."
            )

    def reset(self) -> None:
        """Empty every catalog table (datasets, history, sources, lake binding). Tables
        a newer version added are created first, so an older catalog resets too."""
        self.init_schema()
        with self._tx() as cur:
            cur.execute(f"TRUNCATE {ALL_TABLES} RESTART IDENTITY CASCADE")

    # ---- sources (monitor watermark) --------------------------------------------

    def seen_items(self, source: str) -> dict[str, str]:
        """{item key: fingerprint} already ingested from `source`."""
        with self._tx() as cur:
            cur.execute("SELECT last_seen FROM hl.sources WHERE name = %s", (source,))
            row = cur.fetchone()
            return (row[0] or {}) if row else {}

    def forget_seen(self, source: str, key: str) -> None:
        """Drop an item from the watermark (it is gone from the source)."""
        with self._tx() as cur:
            cur.execute(
                "UPDATE hl.sources SET last_seen = last_seen - %s WHERE name = %s",
                (key, source),
            )

    def mark_seen(self, spec: SourceSpec, key: str, fingerprint: str) -> None:
        with self._tx() as cur:
            cur.execute(
                "INSERT INTO hl.sources (name, kind, uri, options, mode, last_seen) "
                "VALUES (%s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (name) DO UPDATE SET "
                "kind = EXCLUDED.kind, uri = EXCLUDED.uri, options = EXCLUDED.options, "
                "mode = EXCLUDED.mode, "
                "last_seen = COALESCE(hl.sources.last_seen, '{}'::jsonb) || EXCLUDED.last_seen",
                (
                    spec.name,
                    spec.kind,
                    spec.uri,
                    Jsonb(spec.options),
                    spec.mode,
                    Jsonb({key: fingerprint}),
                ),
            )

    # ---- datasets & schema ---------------------------------------------------

    def datasets(self) -> list[str]:
        """Datasets that have at least one committed snapshot."""
        with self._tx() as cur:
            cur.execute("SELECT name FROM hl.datasets WHERE current_snapshot > 0 ORDER BY name")
            return [r[0] for r in cur.fetchall()]

    def promoted(self) -> set[str]:
        """Datasets queries read as Parquet (silver or gold, with a snapshot): an auto
        source of one of them is no longer read in place."""
        with self._tx() as cur:
            cur.execute(
                "SELECT name FROM hl.datasets "
                "WHERE current_snapshot > 0 AND layer IN ('silver', 'gold')"
            )
            return {r[0] for r in cur.fetchall()}

    def ensure_dataset(
        self, name: str, partition_by: list[str] | None = None, layer: str = "silver"
    ) -> int:
        """Create the dataset if new. An existing dataset keeps its layer."""
        with self._tx() as cur:
            cur.execute(
                "INSERT INTO hl.datasets (name, partition_by, layer) VALUES (%s, %s, %s) "
                "ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING dataset_id",
                (name, partition_by or [], layer),
            )
            return cur.fetchone()[0]

    def layer(self, dataset: str) -> str | None:
        """'bronze' (lazy, not promoted) or 'silver' or 'gold'; None if the dataset does not exist."""
        with self._tx() as cur:
            cur.execute("SELECT layer FROM hl.datasets WHERE name = %s", (dataset,))
            row = cur.fetchone()
            return row[0] if row else None

    def set_layer(self, dataset: str, layer: str) -> None:
        with self._tx() as cur:
            cur.execute("UPDATE hl.datasets SET layer = %s WHERE name = %s", (layer, dataset))
            if cur.rowcount == 0:
                raise KeyError(dataset)

    def current_schema(self, dataset: str) -> tuple[int, Schema]:
        """Return (version, columns). Version 0 + [] if the dataset is new."""
        with self._tx() as cur:
            cur.execute(
                "SELECT v.version, v.columns "
                "FROM hl.datasets as d "
                "LEFT JOIN hl.schema_versions as v "
                "ON v.dataset_id = d.dataset_id AND v.version = d.current_schema_version "
                "WHERE d.name = %s",
                (dataset,),
            )
            row = cur.fetchone()
            if row is None or row[0] is None:
                return 0, []
            return row[0], [tuple(c) for c in row[1]]

    def schema_version(self, dataset: str, version: int) -> Schema:
        """Columns of one schema version (time travel reads an old one)."""
        with self._tx() as cur:
            cur.execute(
                "SELECT v.columns FROM hl.schema_versions v "
                "JOIN hl.datasets d USING (dataset_id) WHERE d.name = %s AND v.version = %s",
                (dataset, version),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"{dataset}: schema version {version}")
            return [tuple(c) for c in row[0]]

    def add_schema_version(self, dataset: str, schema: Schema, changes: list[SchemaChange]) -> int:
        with self._tx() as cur:
            cur.execute(
                "SELECT dataset_id, current_schema_version "
                "FROM hl.datasets "
                "WHERE name = %s FOR UPDATE ",
                (dataset,),
            )

            row = cur.fetchone()
            if row is None:
                raise KeyError(dataset)
            ds_id, version = row
            version = version + 1

            schema = Jsonb(schema)
            changes = Jsonb([_change_json(c) for c in changes])

            # INSERT
            cur.execute(
                "INSERT INTO hl.schema_versions (dataset_id, version, columns, changes) "
                "VALUES (%s, %s, %s, %s)",
                (ds_id, version, schema, changes),
            )

            # UPDATE
            cur.execute(
                "UPDATE hl.datasets SET current_schema_version = %s WHERE dataset_id = %s",
                (version, ds_id),
            )
            return version

    def quarantine(self, dataset: str, path: str, changes: list[SchemaChange]) -> None:
        """Park a source item whose schema change is breaking. Nothing is committed."""
        reason = {"changes": [_change_json(c) for c in changes]}
        with self._tx() as cur:
            cur.execute(
                "INSERT INTO hl.quarantine (dataset_id, path, reason) "
                "SELECT dataset_id, %s, %s FROM hl.datasets WHERE name = %s",
                (path, Jsonb(reason), dataset),
            )
            if cur.rowcount == 0:
                raise KeyError(dataset)

    # ---- snapshots ------------------------------------------------------------

    def current_snapshot_id(self, dataset: str) -> int:
        """Cheap read of the current snapshot id (no file list), e.g. as a commit base."""
        with self._tx() as cur:
            cur.execute("SELECT current_snapshot FROM hl.datasets WHERE name = %s", (dataset,))
            row = cur.fetchone()
            if row is None:
                raise KeyError(dataset)
            return row[0]

    def snapshot(self, dataset: str, snapshot_id: int | None = None) -> Snapshot:
        """Files visible at `snapshot_id` (default: current).

        Passing an older id gives time travel for free
        (`homelake sql --as-of DATASET=SNAPSHOT`, the Studio "As of" box).
        """
        with self._tx() as cur:
            cur.execute(
                "SELECT dataset_id, current_snapshot, current_schema_version "
                "FROM hl.datasets "
                "WHERE name = %s",
                (dataset,),
            )

            row = cur.fetchone()
            if row is None:
                raise KeyError(dataset)
            dataset_id, current_snapshot, current_schema = row

            S = snapshot_id if snapshot_id is not None else current_snapshot

            if not 0 <= S <= current_snapshot:
                raise ValueError(f"{dataset}: snapshot {S} does not exist")

            cur.execute(
                "SELECT f.path, f.partition, f.size_bytes, f.row_count, f.schema_version "
                "FROM hl.data_files as f "
                "WHERE f.dataset_id = %s "
                "AND f.added_snapshot <= %s "
                "AND (f.removed_snapshot IS NULL OR f.removed_snapshot > %s) "
                "ORDER BY path",
                (dataset_id, S, S),
            )

            files = [DataFile(*r) for r in cur.fetchall()]
            # Time travel: an old snapshot reports the newest schema its files were
            # written with, not today's schema. A lazy append has no files: its
            # summary records the schema it was checked against.
            if S < current_snapshot:
                cur.execute(
                    "SELECT max((summary->>'schema_version')::int) FROM hl.snapshots "
                    "WHERE dataset_id = %s AND snapshot_id <= %s",
                    (dataset_id, S),
                )
                logged = cur.fetchone()[0] or 0
                current_schema = max((f.schema_version for f in files), default=logged)
            return Snapshot(dataset, S, current_schema, files)

    def commit(
        self,
        dataset: str,
        base_snapshot: int,
        operation: str,
        add: list[DataFile],
        remove: list[str],
        summary: dict | None = None,
        layer: str | None = None,
        expect_layer: str | None = None,
    ) -> int:
        """Atomically: new snapshot = files(base) - remove + add.

        layer: also move the dataset to this layer, in the same transaction (a lazy
        dataset's promotion: queries switch to Parquet exactly when it is committed).
        expect_layer: raise LayerChanged unless the dataset is still in this layer.

        Sketch:
            UPDATE hl.datasets SET current_snapshot = base + 1
             WHERE name = %s AND current_snapshot = base     -- CAS
            -> rowcount 0 => raise CommitConflict
            INSERT hl.snapshots, INSERT hl.data_files (add),
            UPDATE hl.data_files SET removed_snapshot = base + 1 WHERE path IN remove

        Raises CommitConflict if `base` is no longer current. Callers that only
        add files, or whose `remove` files are all still live, rebase and retry
        (see compactor._commit).
        """
        remove = list(dict.fromkeys(remove))  # duplicates would fake a conflict below
        with self._tx() as cur:
            new = base_snapshot + 1

            cur.execute(
                "SELECT dataset_id, layer FROM hl.datasets WHERE name = %s FOR UPDATE", (dataset,)
            )

            row = cur.fetchone()
            if row is None:
                raise KeyError(dataset)
            dataset_id, current_layer = row
            if expect_layer is not None and current_layer != expect_layer:
                raise LayerChanged(f"{dataset}: now {current_layer}, not {expect_layer}")

            cur.execute(
                "UPDATE hl.datasets "
                "SET current_snapshot = %s, layer = COALESCE(%s, layer) "
                "WHERE name = %s AND current_snapshot = %s "
                "RETURNING dataset_id",
                (new, layer, dataset, base_snapshot),
            )

            row = cur.fetchone()
            if row is None:
                raise CommitConflict(dataset)

            summary = {"added": len(add), "removed": len(remove), **(summary or {})}
            cur.execute(
                "INSERT INTO hl.snapshots (dataset_id, snapshot_id, parent_id, operation, summary) "
                "VALUES (%s, %s, %s, %s, %s)",
                (
                    dataset_id,
                    new,
                    base_snapshot,
                    operation,
                    Jsonb(summary),
                ),
            )

            # One batched statement: ingesting thousands of small files must not
            # cost one round-trip per file inside the commit transaction.
            cur.executemany(
                "INSERT INTO hl.data_files (dataset_id, path, partition, size_bytes, row_count, schema_version, added_snapshot) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                [
                    (
                        dataset_id,
                        f.path,
                        f.partition,
                        f.size_bytes,
                        f.row_count,
                        f.schema_version,
                        new,
                    )
                    for f in add
                ],
            )

            if remove:
                cur.execute(
                    "UPDATE hl.data_files SET removed_snapshot = %s "
                    "WHERE dataset_id = %s AND path = ANY(%s) AND removed_snapshot IS NULL",
                    (new, dataset_id, remove),
                )
                if cur.rowcount != len(remove):
                    raise CommitConflict(f"{dataset}: some files in remove are no longer live")

        return new

    def ingest_log(self, dataset: str, upto: int | None = None) -> list[tuple[int, dict]]:
        """(snapshot_id, summary) of every live ingestion (append or replace), oldest
        first: what was ingested, from which source and where its bronze copy is.
        `homelake rebuild` replays it.

        upto: as of that snapshot (time travel). An ingestion superseded by a later
        'replace' (its item changed at the source) or 'delete' (its item is gone from
        the source) is left out from that point on.
        """
        with self._tx() as cur:
            cur.execute(
                "SELECT s.snapshot_id, s.summary, s.operation FROM hl.snapshots s "
                "JOIN hl.datasets d USING (dataset_id) "
                "WHERE d.name = %s AND s.operation IN ('append', 'replace', 'delete') "
                "AND (%s::bigint IS NULL OR s.snapshot_id <= %s) ORDER BY s.snapshot_id",
                (dataset, upto, upto),
            )
            log = cur.fetchall()
        gone = {i for _, s, _ in log for i in s.get("replaces", [])}
        return [
            (sid, s) for sid, s, op in log if op != "delete" and ingest_id_of(sid, s) not in gone
        ]

    def last_summary(self, dataset: str, operation: str) -> dict | None:
        """Summary of the newest snapshot with this operation (gold: its SQL)."""
        with self._tx() as cur:
            cur.execute(
                "SELECT s.summary FROM hl.snapshots s JOIN hl.datasets d USING (dataset_id) "
                "WHERE d.name = %s AND s.operation = %s ORDER BY s.snapshot_id DESC LIMIT 1",
                (dataset, operation),
            )
            row = cur.fetchone()
            return row[0] if row else None

    def snapshot_log(self, dataset: str) -> dict[int, tuple[str, dict, datetime]]:
        """snapshot_id -> (operation, summary, created_at) of every snapshot."""
        with self._tx() as cur:
            cur.execute(
                "SELECT s.snapshot_id, s.operation, s.summary, s.created_at FROM hl.snapshots s "
                "JOIN hl.datasets d USING (dataset_id) WHERE d.name = %s",
                (dataset,),
            )
            return {sid: (op, summary, at) for sid, op, summary, at in cur.fetchall()}

    def added_in(self, dataset: str, paths: list[str]) -> dict[str, int]:
        """path -> snapshot that wrote the file."""
        with self._tx() as cur:
            cur.execute(
                "SELECT f.path, f.added_snapshot FROM hl.data_files f "
                "JOIN hl.datasets d USING (dataset_id) WHERE d.name = %s AND f.path = ANY(%s)",
                (dataset, paths),
            )
            return dict(cur.fetchall())

    def partition_by(self, dataset: str) -> list[str]:
        with self._tx() as cur:
            cur.execute("SELECT partition_by FROM hl.datasets WHERE name = %s", (dataset,))
            row = cur.fetchone()
            if row is None:
                raise KeyError(dataset)
            return list(row[0])

    # ---- read leases (snapshot isolation for readers) -------------------------

    def acquire_lease(self, dataset: str, snapshot_id: int, ttl_s: int = 300) -> uuid.UUID:

        lease_id = uuid.uuid4()

        with self._tx() as cur:
            cur.execute(
                "INSERT INTO hl.read_leases (lease_id, dataset_id, snapshot_id, expires_at) "
                "SELECT %s, dataset_id, %s, now() + make_interval(secs => %s) "
                "FROM hl.datasets WHERE name = %s",
                (lease_id, snapshot_id, ttl_s, dataset),
            )

            if cur.rowcount == 0:
                raise KeyError("Dataset does not exist")

            return lease_id

    def lease_current(self, dataset: str, ttl_s: int = 300) -> tuple[uuid.UUID, int]:
        """Lease the current snapshot and return (lease id, snapshot id), in one step.

        Reading the snapshot first and leasing it afterwards leaves a gap: a compaction
        can commit, and GC with a short retention delete files of the snapshot just
        read, before the lease exists (E4 saw it). FOR SHARE also makes a concurrent
        commit, which updates this row, wait until the lease is committed, so GC never
        sees the new snapshot without the lease."""
        lease_id = uuid.uuid4()
        with self._tx() as cur:
            cur.execute(
                "SELECT dataset_id, current_snapshot FROM hl.datasets WHERE name = %s FOR SHARE",
                (dataset,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(dataset)
            dataset_id, snapshot_id = row
            cur.execute(
                "INSERT INTO hl.read_leases (lease_id, dataset_id, snapshot_id, expires_at) "
                "VALUES (%s, %s, %s, now() + make_interval(secs => %s))",
                (lease_id, dataset_id, snapshot_id, ttl_s),
            )
        return lease_id, snapshot_id

    def release_lease(self, lease_id: uuid.UUID) -> None:
        with self._tx() as cur:
            cur.execute("DELETE FROM hl.read_leases WHERE lease_id = %s", (lease_id,))

    def gc_candidates(self, retention_s: int) -> list[str]:
        """Tombstoned files older than retention and not referenced by any live lease."""
        with self._tx() as cur:
            cur.execute(
                "SELECT path "
                "FROM hl.data_files f "
                "JOIN  hl.snapshots s "
                "ON s.dataset_id = f.dataset_id AND s.snapshot_id = f.removed_snapshot AND s.created_at < now() - make_interval(secs => %s) "
                "WHERE NOT EXISTS ("
                "SELECT 1 FROM hl.read_leases l "
                "WHERE l.dataset_id = f.dataset_id "
                "AND l.expires_at > now() "
                "AND l.snapshot_id < f.removed_snapshot"
                ") "
                "AND f.removed_snapshot IS NOT NULL AND f.deleted_at IS NULL ",
                (retention_s,),
            )

            return [r[0] for r in cur.fetchall()]

    def mark_deleted(self, paths: list[str]) -> None:
        with self._tx() as cur:
            cur.execute(
                "UPDATE hl.data_files SET deleted_at = now() WHERE path = ANY(%s)", (paths,)
            )

    def known_paths(self) -> set[str]:
        """Every file any commit ever added; anything else in the lake is an orphan."""
        with self._tx() as cur:
            cur.execute("SELECT path FROM hl.data_files")
            return {r[0] for r in cur.fetchall()}

    # ---- workload stats ---------------------------------------------------------

    def record_read(self, dataset: str, partitions: list[str], half_life_s: float = 3600) -> None:
        """Feed partition_stats so compaction knows what is hot. Older reads are
        decayed first (same half-life as partition_reads), so the count tracks the
        recent workload, not the all-time one."""
        with self._tx() as cur:
            cur.execute("SELECT dataset_id FROM hl.datasets WHERE name = %s", (dataset,))
            row = cur.fetchone()
            if row is None:
                raise KeyError(dataset)
            cur.executemany(
                "INSERT INTO hl.partition_stats (dataset_id, partition, reads, last_read) "
                "VALUES (%s, %s, 1, now()) "
                "ON CONFLICT (dataset_id, partition) DO UPDATE SET "
                "reads = round(hl.partition_stats.reads * power(0.5, "
                "  extract(epoch FROM now() - hl.partition_stats.last_read) / %s)) + 1, "
                "last_read = now()",
                [(row[0], p, half_life_s) for p in partitions],
            )

    def partition_reads(self, dataset: str, half_life_s: float) -> dict[str, float]:
        """{partition: reads}, decayed by the time since the last read: a partition
        read 100 times last week counts less than one read 10 times this hour."""
        with self._tx() as cur:
            cur.execute(
                "SELECT p.partition, p.reads * power(0.5, "
                "  extract(epoch FROM now() - p.last_read) / %s) "
                "FROM hl.partition_stats p JOIN hl.datasets d USING (dataset_id) "
                "WHERE d.name = %s",
                (half_life_s, dataset),
            )
            return {part: float(r) for part, r in cur.fetchall()}

    def record_native_read(self, dataset: str, half_life_s: float = 3600) -> None:
        """One query read `dataset` in its native format (decayed, as record_read)."""
        with self._tx() as cur:
            cur.execute(
                "INSERT INTO hl.native_reads (dataset, reads, last_read) VALUES (%s, 1, now()) "
                "ON CONFLICT (dataset) DO UPDATE SET "
                "reads = hl.native_reads.reads * power(0.5, "
                "  extract(epoch FROM now() - hl.native_reads.last_read) / %s) + 1, "
                "last_read = now()",
                (dataset, half_life_s),
            )

    def native_reads(self, dataset: str, half_life_s: float = 3600) -> float:
        """Decayed native reads of `dataset`; 0 if never read in place."""
        with self._tx() as cur:
            cur.execute(
                "SELECT reads * power(0.5, extract(epoch FROM now() - last_read) / %s) "
                "FROM hl.native_reads WHERE dataset = %s",
                (half_life_s, dataset),
            )
            row = cur.fetchone()
            return float(row[0]) if row else 0.0


def ingest_id_of(snapshot_id: int, summary: dict) -> str:
    """Id an ingestion's rows carry in INGEST_ID ('snapshot:<id>' for appends from
    before ingest ids, as `homelake rebuild` writes them)."""
    return summary.get("ingest_id") or f"snapshot:{snapshot_id}"
