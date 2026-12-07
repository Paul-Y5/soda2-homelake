"""Unified SQL session helpers."""

from homelake.query.service import referenced_names


def test_referenced_names():
    assert referenced_names(
        'WITH x AS (SELECT * FROM "Weather") SELECT * FROM x '
        "JOIN crm.public.customers ON true JOIN hl.snapshots ON true"
    ) == {"weather", "crm", "hl"}
    for q in ("SHOW TABLES", "SELECT 42", "SELECT * FROM information_schema.tables", "SELEC"):
        assert referenced_names(q) is None
