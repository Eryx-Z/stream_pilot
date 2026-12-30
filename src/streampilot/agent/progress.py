"""Explicit application task IDs, independent of goal and result text."""

from collections.abc import Callable
from dataclasses import dataclass

from ._callbacks import require_sync
from .protocol import ToolCall, Turn, freeze


@dataclass(frozen=True, slots=True)
class TaskProgress:
    """Application scope for one snapshot. Only the application can verify a task."""

    active: tuple[str, ...]
    task_id: Callable[[ToolCall], str | None]
    cancelled: tuple[str, ...] = ()
    verified: tuple[str, ...] = ()

    def __post_init__(self):
        require_sync(self.task_id, "task_id callback")

    def states(self, turn: Turn) -> dict[str, str]:
        ids = self.active + self.cancelled
        if (
            not all(isinstance(key, str) and key.strip() for key in ids)
            or len(set(ids)) != len(ids)
            or not set(self.verified) <= set(self.active)
        ):
            raise ValueError("invalid task scope")
        states = dict.fromkeys(self.active, "not_started")

        for read in turn.pending:
            key = self.task_id(read.call)
            if isinstance(key, str) and key in states:
                states[key] = "in_progress"
        for receipt in turn.receipts:
            if receipt.error is None:
                key = self.task_id(receipt.call)
                if isinstance(key, str) and key in states:
                    states[key] = "has_receipts"
        states.update(dict.fromkeys(self.verified, "verified"))
        states.update(dict.fromkeys(self.cancelled, "cancelled"))
        return states


type ReadKey = tuple[str, str, str, str]


def call_key(call: ToolCall) -> tuple[str, str]:
    """Ignore keyword order, preserving the order of data supplied in each value."""
    return call.name, freeze(dict(sorted(call.arguments.items())), sort_keys=False)


def read_key(call: ToolCall, scope: tuple[str, str] | None) -> ReadKey | None:
    """Capture the dependency stamp at dispatch, never recompute it for an old read."""
    if scope is None:
        return None
    if (
        not isinstance(scope, tuple)
        or len(scope) != 2
        or not all(isinstance(s, str) and s.strip() for s in scope)
    ):
        raise ValueError("expected a task ID and dependency version")
    return scope[0], scope[1], *call_key(call)
