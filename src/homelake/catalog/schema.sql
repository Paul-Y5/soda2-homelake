-- HomeLake catalog = transaction log (PostgreSQL).
-- A snapshot is the set of data_files with added_snapshot <= S < removed_snapshot.
-- Commit = one SQL transaction + optimistic check on datasets.current_snapshot.

CREATE SCHEMA IF NOT EXISTS hl;

CREATE TABLE IF NOT EXISTS hl.sources (
    source_id   SERIAL PRIMARY KEY,
    name        TEXT UNIQUE NOT NULL,
    kind        TEXT NOT NULL,          -- csv | json | parquet | postgres | ...
    uri         TEXT NOT NULL,
    options     JSONB NOT NULL DEFAULT '{}',
    mode        TEXT NOT NULL DEFAULT 'ingest',  -- ingest | federate
    last_seen   JSONB                   -- monitor watermark (fingerprints of seen items)
);

CREATE TABLE IF NOT EXISTS hl.datasets (
    dataset_id       SERIAL PRIMARY KEY,
    name             TEXT UNIQUE NOT NULL,
    source_id        INT REFERENCES hl.sources,
    layer            TEXT NOT NULL DEFAULT 'silver',  -- silver (ingested) | gold (materialized SQL) | bronze (lazy: native copies only) | native (auto, being promoted: still read in place)
    partition_by     TEXT[] NOT NULL DEFAULT '{}',
    current_snapshot BIGINT NOT NULL DEFAULT 0,
    current_schema_version   INT NOT NULL DEFAULT 0
);

-- Schema history is queryable with plain SQL (demo: list versions + diffs).
CREATE TABLE IF NOT EXISTS hl.schema_versions (
    dataset_id  INT REFERENCES hl.datasets,
    version     INT NOT NULL,
    columns     JSONB NOT NULL,         -- [[name, type], ...]
    changes     JSONB NOT NULL DEFAULT '[]',  -- classified diff vs previous version
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset_id, version)
);

CREATE TABLE IF NOT EXISTS hl.snapshots (
    dataset_id  INT REFERENCES hl.datasets,
    snapshot_id BIGINT NOT NULL,
    parent_id   BIGINT,
    operation   TEXT NOT NULL,          -- append | replace | delete | compact | rebuild | refresh (gold)
    summary     JSONB NOT NULL DEFAULT '{}',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset_id, snapshot_id)
);

CREATE TABLE IF NOT EXISTS hl.data_files (
    file_id          BIGSERIAL PRIMARY KEY,
    dataset_id       INT REFERENCES hl.datasets,
    path             TEXT UNIQUE NOT NULL,
    partition        TEXT NOT NULL DEFAULT '',
    size_bytes       BIGINT NOT NULL,
    row_count        BIGINT NOT NULL,
    schema_version   INT NOT NULL,
    added_snapshot   BIGINT NOT NULL,
    removed_snapshot BIGINT,            -- NULL = live; set = tombstoned
    deleted_at       TIMESTAMPTZ        -- physically removed by GC
);
CREATE INDEX IF NOT EXISTS data_files_live ON hl.data_files (dataset_id, partition)
    WHERE removed_snapshot IS NULL;

-- Read leases: a running query holds its snapshot; GC never deletes files it references.
-- E4 compares leases with retention-time-only GC.
CREATE TABLE IF NOT EXISTS hl.read_leases (
    lease_id    UUID PRIMARY KEY,
    dataset_id  INT REFERENCES hl.datasets,
    snapshot_id BIGINT NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL
);

-- Breaking schema changes land here instead of being committed.
CREATE TABLE IF NOT EXISTS hl.quarantine (
    id          BIGSERIAL PRIMARY KEY,
    dataset_id  INT REFERENCES hl.datasets,
    path        TEXT NOT NULL,
    reason      JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Per-partition query stats feed the workload-aware compaction score.
CREATE TABLE IF NOT EXISTS hl.partition_stats (
    dataset_id  INT REFERENCES hl.datasets,
    partition   TEXT NOT NULL,
    reads       BIGINT NOT NULL DEFAULT 0,
    last_read   TIMESTAMPTZ,
    PRIMARY KEY (dataset_id, partition)
);

-- Reads of data still in its native format (auto: the source in place; lazy: its
-- bronze copies), decayed like partition_stats. `homelake promote` reads it.
CREATE TABLE IF NOT EXISTS hl.native_reads (
    dataset     TEXT PRIMARY KEY,
    reads       DOUBLE PRECISION NOT NULL DEFAULT 0,
    last_read   TIMESTAMPTZ
);

-- One catalog describes one lake: the storage location it was first used with.
-- Using it with another location would point at files that are not there.
CREATE TABLE IF NOT EXISTS hl.lake (
    id          BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),  -- single row
    location    TEXT NOT NULL,          -- absolute local path or s3://bucket
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
