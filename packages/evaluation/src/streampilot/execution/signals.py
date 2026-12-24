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
    async def before_action(self, epoch: int, stage: str = "action.ready") -> bool:
        """Wait for earlier work. If we waited, the frontier must be refreshed."""

    @abstractmethod
    async def validated(self, revision: int, index: int) -> None:
        """Wait for concurrent work seen before a validation finished."""

    @abstractmethod
    async def during_validation(self, revision: int, index: int) -> bool:
        """Wait for actual intervening work. Did a held delivery expire first?"""

    @abstractmethod
    async def work_stage(self, stage: str, count: int = 1) -> None:
        """Account for an observed operation after leaving its transaction."""

    @abstractmethod
    def reservation_expired(self, permit: dict) -> bool:
        """Was this precise permit rejected before registering an attempt?"""

    @abstractmethod
    def compute_expired(self, permit: dict) -> bool:
        """Did this calculation reach the original task deadline on receipt?"""

    @abstractmethod
    async def before_receipt(self, attempt: str, kind: str) -> None:
        """Order independent receipts and subsequent worker notification on replay."""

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
