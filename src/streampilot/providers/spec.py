"""Participant factory. A planner must stay independent from the evaluation driver."""

from collections.abc import Callable
from dataclasses import dataclass, field

from streampilot.core.journal import digest
from streampilot.execution.semantic import Planner


@dataclass(frozen=True)
class Provider:
    """Public, pinned configuration and a lazy factory for an isolated participant."""

    profile: dict
    factory: Callable[[], Planner]
    profile_id: str = field(init=False)

    def __post_init__(self) -> None:
        # The public JSON copy is mutable. Bind the factory before exposing it.
        object.__setattr__(self, "profile_id", digest(self.profile))
