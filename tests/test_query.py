"""Unified SQL session helpers."""

from homelake.query.service import referenced_names


def test_referenced_names():
    assert referenced_names(
        'WITH x AS (SELECT * FROM "Weather") SELECT * FROM x '
        "JOIN crm.public.customers ON true JOIN hl.snapshots ON true"
    ) == {"weather", "crm", "hl"}
    # parsed, not bound: USING on tables that do not exist must not fall back to "all"
    assert referenced_names(
        "SELECT p.reads FROM hl.partition_stats p JOIN hl.datasets d USING (dataset_id) "
        "WHERE p.x IN (SELECT 1 FROM weather)"
    ) == {"hl", "weather"}
    assert "sales" in referenced_names("CREATE TABLE t AS SELECT * FROM sales")  # fallback
    for q in ("SHOW TABLES", "SELECT 42", "SELECT * FROM information_schema.tables", "SELEC"):
        assert referenced_names(q) is None
