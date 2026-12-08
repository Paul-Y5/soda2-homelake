from homelake.models import ChangeKind
from homelake.schema import decide, diff_schemas
from homelake.schema.policy import Decision

BASE = [("id", "INTEGER"), ("name", "VARCHAR")]


def kinds(changes):
    return [c.kind for c in changes]


def test_no_change():
    assert diff_schemas(BASE, BASE) == []


def test_add_column_evolves():
    new = [*BASE, ("email", "VARCHAR")]
    changes = diff_schemas(BASE, new)
    assert kinds(changes) == [ChangeKind.ADD_COLUMN]
    plan = decide(BASE, changes, new)
    assert plan.decision is Decision.EVOLVE
    assert plan.merged == new


def test_widen_type():
    changes = diff_schemas(BASE, [("id", "BIGINT"), ("name", "VARCHAR")])
    assert kinds(changes) == [ChangeKind.WIDEN_TYPE]


def test_incompatible_type_quarantines():
    new = [("id", "DATE"), ("name", "VARCHAR")]
    plan = decide(BASE, diff_schemas(BASE, new), new)
    assert plan.decision is Decision.QUARANTINE


def test_drop_keeps_column():
    new = [("id", "INTEGER")]
    plan = decide(BASE, diff_schemas(BASE, new), new)
    assert plan.decision is Decision.EVOLVE
    assert ("name", "VARCHAR") in plan.merged


def test_reorder():
    assert kinds(diff_schemas(BASE, list(reversed(BASE)))) == [ChangeKind.REORDER]


def test_rename_is_drop_plus_add_in_baseline():
    # Once rename detection exists, this should become [RENAME].
    changes = diff_schemas(BASE, [("id", "INTEGER"), ("full_name", "VARCHAR")])
    assert sorted(kinds(changes)) == sorted([ChangeKind.ADD_COLUMN, ChangeKind.DROP_COLUMN])


def test_narrower_incoming_type_is_not_a_change():
    # A CSV with only whole numbers sniffs as BIGINT for a DOUBLE column: it still fits.
    current = [("id", "BIGINT"), ("amount", "DOUBLE")]
    assert diff_schemas(current, [("id", "BIGINT"), ("amount", "BIGINT")]) == []


def test_typed_to_text_is_incompatible_but_text_column_takes_any_type():
    # Promoting value INTEGER -> VARCHAR would break sum(value) in existing queries.
    (change,) = diff_schemas([("value", "INTEGER")], [("value", "VARCHAR")])
    assert change.kind is ChangeKind.INCOMPATIBLE_TYPE
    # A typed batch for a VARCHAR column is cast on write: no change.
    assert diff_schemas([("value", "VARCHAR")], [("value", "BIGINT")]) == []
