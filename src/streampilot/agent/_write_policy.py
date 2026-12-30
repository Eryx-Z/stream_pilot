"""Live eligibility for the one action sealed to the initial goal.

Model declarations are advisory. The runtime checks the same rule against
its own state, even for calls a model makes without seeing a declaration.
"""

from .protocol import Turn, WriteOutcome


def write_rejection(revision: int, outcome: WriteOutcome | None) -> str | None:
    if revision != 1:
        return "WRITE_REVOKED"
    if outcome is not None:
        return "WRITE_ALREADY_REQUESTED"
    return None


def offered_write(
    turn: Turn, declaration: dict[str, str] | None
) -> dict[str, str] | None:
    if (
        declaration is None
        or turn.pending
        or write_rejection(turn.revision, turn.write)
    ):
        return None
    return declaration
