"""Turn classified schema changes into an action for the ingestion pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from homelake.models import ChangeKind, Schema, SchemaChange


class Decision(str, Enum):
    ACCEPT = "accept"  # same schema, just append
    EVOLVE = "evolve"  # compatible: create new schema version, then append
    QUARANTINE = "quarantine"  # breaking: do not commit, park the file


@dataclass
class Plan:
    decision: Decision
    changes: list[SchemaChange]
    merged: Schema  # the schema of the next version (if EVOLVE)


def decide(current: Schema, changes: list[SchemaChange], incoming: Schema) -> Plan:
    """Baseline policy from docs/architecture.md.

    EXPLORE: make the policy configurable per dataset (strict / permissive), e.g.
    a "strict" dataset quarantines even drops; a "permissive" one casts incompatible
    types to VARCHAR instead of quarantining.
    """
    if not changes:
        return Plan(Decision.ACCEPT, [], current)
    if any(c.kind.breaking for c in changes):
        return Plan(Decision.QUARANTINE, changes, current)

    merged = dict(current)
    for c in changes:
        if c.kind in (ChangeKind.ADD_COLUMN, ChangeKind.WIDEN_TYPE):
            merged[c.column] = c.new
        # DROP_COLUMN: keep the column (nullable) so old queries still work.
    order = [col for col, _ in current] + [col for col, _ in incoming if col not in dict(current)]
    return Plan(Decision.EVOLVE, changes, [(col, merged[col]) for col in order])
