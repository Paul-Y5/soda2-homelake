"""PostgreSQL source via the DuckDB `postgres` extension (no data copy needed)."""

from __future__ import annotations

import duckdb
import psycopg
from psycopg import sql

from homelake.connectors.base import Connector, SourceItem


class PostgresConnector(Connector):
    """spec.uri = DSN, spec.options = {"tables": ["public.orders", ...]}."""

    kind = "postgres"

    def _attach(self, con: duckdb.DuckDBPyConnection) -> str:
        alias = f"pg_{self.spec.name}"
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH IF NOT EXISTS '{self.spec.uri}' AS {alias} (TYPE postgres, READ_ONLY)")
        return alias

    def discover(self) -> list[SourceItem]:
        """One item per table, fingerprinted by row count and newest xmin.

        An insert or update writes a row version with a newer xmin; a delete lowers
        the count. So any committed change moves the fingerprint and the monitor
        re-ingests the table, which replaces its earlier rows (a 'replace' commit).
        Exact, unlike pg_stat_user_tables counters (updated asynchronously), at the
        cost of a scan per poll. EXPLORE: CDC (logical replication) for large tables.
        For mode="federate" the query reads the live table, so this is not used.
        """
        tables = self.spec.options.get("tables", [])
        if not tables:
            return []
        with psycopg.connect(self.spec.uri) as pg:
            return [SourceItem(key=t, fingerprint=_fingerprint(pg, t)) for t in tables]

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        alias = self._attach(con)
        return con.sql(f"SELECT * FROM {alias}.{item.key}")
        # EXPLORE: incremental ingest (WHERE updated_at > watermark) vs full snapshot;
        # CDC via logical replication is out of scope but worth one sentence in the report.


def _fingerprint(pg: psycopg.Connection, table: str) -> str:
    name = sql.Identifier(*table.split("."))
    query = sql.SQL("SELECT count(*), max(xmin::text::bigint) FROM {}").format(name)
    count, newest = pg.execute(query).fetchone()
    return f"{count}:{newest}"
