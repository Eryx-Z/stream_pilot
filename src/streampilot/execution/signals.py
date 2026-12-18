"""Passive integration points. No control, permit or result can originate here."""

from abc import ABC, abstractmethod
from asyncio import Timeout
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

type Checkpoint = Callable[[str, dict], Awaitable[None]]


@dataclass(frozen=True)
class ReadFault:
    phase: str
    reason: str | None
    returned_after_cancel: bool = False

    @property
    def waits(self) -> bool:
        return self.phase in {"pending", "cancelled"} or self.returned_after_cancel


class ReplayProgress(ABC):
    """Offline synchronization only. A released worker must recheck authority."""

    @abstractmethod
    async def before_attempt(self, revision: int, index: int) -> None:
        """Wait for work observed before a recorded transmission was denied."""

    @abstractmethod
    async def before_execution(self, epoch: int) -> bool:
        """Did the scheduler observe the task cutoff before a pending read?"""

    @abstractmethod
    async def during_validation(self, revision: int, index: int) -> bool:
        """Wait for actual intervening work. Did a held delivery expire first?"""

    @abstractmethod
    def read_fault(self, envelope: dict) -> ReadFault | None:
        """Match a read at handoff, including a refusal before any transmission."""

    @abstractmethod
    async def pending_read(
        self, attempt: str, timer: Timeout, driver_timer: Timeout | None
    ) -> None:
        """Wait inside a simulated read until the runtime cancels it."""


async def immediate(_name: str, _fields: dict) -> None:
    pass
