"""Schema Inspector: compare incoming vs current schema and classify each change.

The classification itself is a contribution — most lakehouses only
allow "add column" automatically. We classify every change and attach a policy.
"""

from __future__ import annotations

from homelake.models import ChangeKind, Schema, SchemaChange

# Safe (lossless) type promotions. Baseline list — extend as needed.
_WIDENING: dict[str, set[str]] = {
    "TINYINT": {"SMALLINT", "INTEGER", "BIGINT", "DOUBLE"},
    "SMALLINT": {"INTEGER", "BIGINT", "DOUBLE"},
    "INTEGER": {"BIGINT", "DOUBLE"},
    "BIGINT": {"DOUBLE"},  # exact only up to 2^53: ingestion quarantines larger values
    "FLOAT": {"DOUBLE"},
    "DATE": {"TIMESTAMP"},
}


def is_widening(old: str, new: str) -> bool:
    """Lossless promotion of a column's type. Not X -> VARCHAR: every value can be
    stored as text, but queries written for the typed column (sum(value), ts > ...)
    stop binding, so it breaks compatibility (found by experiment E2)."""
    old, new = old.upper(), new.upper()
    return new in _WIDENING.get(old, set())


def fits(incoming: str, column: str) -> bool:
    """A value of type `incoming` can be written to a `column` column without
    changing it: same type, a narrower one, or any type into a VARCHAR column."""
    return (
        incoming.upper() == column.upper()
        or column.upper() == "VARCHAR"
        or is_widening(incoming, column)
    )


def diff_schemas(current: Schema, incoming: Schema) -> list[SchemaChange]:
    """Classify the differences between two schemas.

    Baseline: name-based matching. Renames are NOT detected here, so a rename
    shows up as DROP_COLUMN + ADD_COLUMN.

    Rename detection heuristics, e.g.
      - same type + same position + one drop/one add in the same diff
      - name similarity (Levenshtein / token overlap: "cust_id" ~ "customer_id")
      - value overlap: sample the dropped and added columns, compare distributions
    Output a RENAME with a confidence score; below a threshold, ask the user (Studio UI).
    """
    if current == incoming:
        return []
    if not current:
        return [SchemaChange(ChangeKind.ADD_COLUMN, c, None, t) for c, t in incoming]

    cur, inc = dict(current), dict(incoming)
    changes: list[SchemaChange] = []

    for col, new_t in incoming:
        if col not in cur:
            changes.append(SchemaChange(ChangeKind.ADD_COLUMN, col, None, new_t))
        elif cur[col] != new_t:
            if fits(new_t, cur[col]):
                # Narrower incoming type still fits the current column (e.g. a CSV
                # with only whole numbers sniffs as BIGINT for a DOUBLE column).
                # Not a change: ingestion casts it to the current type.
                continue
            kind = (
                ChangeKind.WIDEN_TYPE
                if is_widening(cur[col], new_t)
                else ChangeKind.INCOMPATIBLE_TYPE
            )
            changes.append(SchemaChange(kind, col, cur[col], new_t))

    for col, old_t in current:
        if col not in inc:
            changes.append(SchemaChange(ChangeKind.DROP_COLUMN, col, old_t, None))

    same_cols = [c for c, _ in current if c in inc]
    if not changes and same_cols != [c for c, _ in incoming if c in cur]:
        changes.append(SchemaChange(ChangeKind.REORDER))

    return changes
