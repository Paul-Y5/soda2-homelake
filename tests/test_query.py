"""Unified SQL session helpers."""

import pytest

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


def test_split_as_of():
    from homelake.query.service import split_as_of

    q, pins = split_as_of("SELECT * FROM ev AS OF 3 JOIN w as of 10 USING (ts)")
    assert pins == {"ev": 3, "w": 10}
    assert q == "SELECT * FROM ev JOIN w USING (ts)"
    q, pins = split_as_of("SELECT 'FROM ev AS OF 3' FROM ev")  # a string, not a clause
    assert (q, pins) == ("SELECT 'FROM ev AS OF 3' FROM ev", {})
    assert split_as_of('SELECT * FROM "ev" AS OF 2')[1] == {"ev": 2}
    with pytest.raises(ValueError, match="ev"):
        split_as_of("SELECT * FROM ev AS OF 1 JOIN ev AS OF 2 USING (id)")
    with pytest.raises(ValueError, match="ev"):
        split_as_of("SELECT * FROM ev AS OF 1", {"ev": 2})
    assert split_as_of("SELECT 1", {"ev": 2}) == ("SELECT 1", {"ev": 2})


def test_split_as_of_rejects_a_dataset_read_both_current_and_old():
    from homelake.query.service import split_as_of

    with pytest.raises(ValueError, match="ev"):  # one view per name: both would be pinned
        split_as_of("SELECT * FROM ev UNION ALL SELECT * FROM ev AS OF 1")
    assert split_as_of("SELECT * FROM ev AS OF 1 JOIN w USING (id)")[1] == {"ev": 1}
