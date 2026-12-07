import psycopg
import pytest

from homelake.catalog import Catalog
from homelake.config import settings


@pytest.fixture
def catalog():
    """Empty catalog on the PostgreSQL from docker compose (skips if it is down)."""
    try:
        with psycopg.connect(settings.pg_dsn) as conn:
            conn.execute(
                "TRUNCATE hl.sources, hl.datasets, hl.schema_versions, hl.snapshots, hl.data_files, "
                "hl.read_leases, hl.quarantine, hl.partition_stats RESTART IDENTITY CASCADE"
            )
    except psycopg.OperationalError:
        pytest.skip("postgres down (docker compose up -d)")
    return Catalog(settings.pg_dsn)
