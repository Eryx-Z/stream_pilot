"""Participant factory. A planner must stay independent from the evaluation driver."""

from collections.abc import Callable
from dataclasses import dataclass

from streampilot.execution.semantic import Planner


@dataclass(frozen=True)
class Provider:
    """Public, pinned configuration and a lazy factory for an isolated participant."""

    profile: dict
    factory: Callable[[], Planner]
