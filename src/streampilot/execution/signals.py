"""Passive integration points. No control, permit or result can originate here."""

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable

type Checkpoint = Callable[[str, dict], Awaitable[None]]


class ReplayProgress(ABC):
    """Offline synchronization only. A released worker must recheck authority."""

    @abstractmethod
    async def before_attempt(self, revision: int, index: int) -> None:
        """Wait for work observed before a recorded transmission was denied."""

    @abstractmethod
    async def before_execution(self, epoch: int) -> None: ...

    @abstractmethod
    async def during_validation(self, revision: int, index: int) -> bool:
        """Wait for actual intervening work. Did a held delivery expire first?"""


async def immediate(_name: str, _fields: dict) -> None:
    pass
