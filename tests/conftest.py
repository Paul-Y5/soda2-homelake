import os

# Tests get their own database, so they never wipe (or leave broken datasets in) the
# catalog used by `homelake`. Set before homelake.config reads PG_DSN.
DEV_DSN = os.getenv("PG_DSN", "postgresql://homelake:homelake@localhost:5432/homelake")
TEST_DSN = os.getenv("PG_TEST_DSN", DEV_DSN.rsplit("/", 1)[0] + "/homelake_test")
os.environ["PG_DSN"] = TEST_DSN
os.environ["S3_BUCKET"] = os.getenv("S3_TEST_BUCKET", "homelake-test")
os.environ["READ_SAMPLE"] = "1"  # exact read counts (sampling has its own test)

import psycopg
import pytest

from homelake.catalog import Catalog
from homelake.config import settings

_ready = False


def _create_test_db() -> None:
    """CREATE DATABASE homelake_test + catalog tables, once per run."""
    global _ready
    if _ready:
        return
    name = TEST_DSN.rsplit("/", 1)[1]
    with psycopg.connect(DEV_DSN, autocommit=True) as conn:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone()
        if not exists:
            conn.execute(f'CREATE DATABASE "{name}"')
    Catalog(TEST_DSN).init_schema()
    _ready = True


@pytest.fixture
def catalog():
    """Empty catalog in the test database (skips if PostgreSQL is down)."""
    try:
        _create_test_db()
        Catalog(settings.pg_dsn).reset()
    except psycopg.OperationalError:
        pytest.skip("postgres down (docker compose up -d)")
    return Catalog(settings.pg_dsn)
