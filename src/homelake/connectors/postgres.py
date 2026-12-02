"""PostgreSQL source via the DuckDB `postgres` extension (no data copy needed)."""

from __future__ import annotations

import duckdb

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
        # TODO: fingerprint per table. Options: max(updated_at), xmin, row count, or
        # pg_stat_user_tables.n_tup_ins/upd/del.
        # INNOVATE(#7): for mode="federate" the monitor only needs schema changes,
        # not data changes — the query reads the live table.
        return [SourceItem(key=t, fingerprint="") for t in self.spec.options.get("tables", [])]

    def relation(self, con: duckdb.DuckDBPyConnection, item: SourceItem) -> duckdb.DuckDBPyRelation:
        alias = self._attach(con)
        return con.sql(f"SELECT * FROM {alias}.{item.key}")
        # EXPLORE: incremental ingest (WHERE updated_at > watermark) vs full snapshot;
        # CDC via logical replication is out of scope but worth one sentence in the report.
