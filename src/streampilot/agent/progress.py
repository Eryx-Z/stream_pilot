"""Explicit application task IDs, independent of goal and result text."""

from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass

from ._callbacks import require_sync
from .protocol import ReadTool, ToolCall, Turn, freeze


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

        for receipt in turn.receipts:
            if receipt.error is None:
                key = self.task_id(receipt.call)
                if isinstance(key, str) and key in states:
                    states[key] = "has_receipts"
        states.update(dict.fromkeys(self.verified, "verified"))
        states.update(dict.fromkeys(self.cancelled, "cancelled"))
        return states


type ReadKey = tuple[str, str, str, str]


def read_key(
    tool: ReadTool, view: Callable[[], Turn], call: ToolCall
) -> ReadKey | None:
    """Capture the dependency stamp at dispatch, never recompute it for an old read."""
    if tool.deduplicate is None or tool.allow_repeated:
        return None
    scope = tool.deduplicate(view(), deepcopy(call))
    if scope is None:
        return None
    if (
        not isinstance(scope, tuple)
        or len(scope) != 2
        or not all(isinstance(s, str) and s.strip() for s in scope)
    ):
        raise ValueError("expected a task ID and dependency version")
    # Only the top-level keyword names are unordered. A nested object can
    # be ordered input data, so keep the order in which the tool saw it.
    arguments = freeze(dict(sorted(call.arguments.items())), sort_keys=False)
    return scope[0], scope[1], call.name, arguments
