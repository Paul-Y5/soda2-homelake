"""Runtime settings, read from environment variables (see docker-compose.yml)."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    pg_dsn: str = os.getenv("PG_DSN", "postgresql://homelake:homelake@localhost:5432/homelake")

    store: str = os.getenv("STORE", "local")  # "local" | "s3"
    local_root: str = os.getenv("LOCAL_ROOT", "./data/lake")
    s3_endpoint: str = os.getenv("S3_ENDPOINT", "localhost:9000")
    s3_bucket: str = os.getenv("S3_BUCKET", "homelake")
    s3_access_key: str = os.getenv("S3_ACCESS_KEY", "homelake")
    s3_secret_key: str = os.getenv("S3_SECRET_KEY", "homelake123")

    # EXPLORE: fixed target size is the baseline. Idea: adaptive target per dataset
    # (row width, query pattern) — see "Segment-Level Adaptive Data Layout" in state-of-art.
    target_file_mb: int = int(os.getenv("TARGET_FILE_MB", "128"))
    small_file_mb: int = int(os.getenv("SMALL_FILE_MB", "16"))
    # Compaction throttle: input MB rewritten per cycle, 0 = no limit.
    compact_max_mb: int = int(os.getenv("COMPACT_MAX_MB", "0"))
    # How fast past reads stop counting in the workload-aware score.
    reads_half_life_seconds: int = int(os.getenv("READS_HALF_LIFE_SECONDS", "3600"))
    gc_retention_seconds: int = int(os.getenv("GC_RETENTION_SECONDS", "600"))


settings = Settings()
