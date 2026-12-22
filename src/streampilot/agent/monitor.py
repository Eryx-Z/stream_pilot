"""Optional read-only observation of an event stream, outside the driver."""

import asyncio
import json
import math
from collections.abc import AsyncIterator
from dataclasses import dataclass
from enum import StrEnum
from time import monotonic_ns
from typing import Literal

from .protocol import Event
from .session import Chat


class HealthStatus(StrEnum):
    HEALTHY = "HEALTHY"
    UNKNOWN = "UNKNOWN"
    SUSPECTED_STALL = "SUSPECTED_STALL"


@dataclass(frozen=True, slots=True)
class HealthSample:
    revision: int
    seq: int
    phase: Literal["user", "write", "inference", "tool", "cleanup", "other"]
    quiet_ms: int
    inferences: int
    pending: int
    outcomes: tuple[str, ...]

    @property
    def uncertain(self) -> bool:
        return self.phase in ("inference", "tool") and (
            self.quiet_ms >= 2000 or self.inferences >= 5 or self._retries
        )

    @property
    def _retries(self) -> bool:
        return (
            self.inferences >= 4
            and len(self.outcomes) >= 3
            and "completed" not in self.outcomes[-3:]
        )

    @property
    def rule(self) -> HealthStatus:
        if self.phase == "cleanup":
            return HealthStatus.UNKNOWN
        if not self.uncertain:
            return HealthStatus.HEALTHY
        if self._retries:
            return HealthStatus.SUSPECTED_STALL
        return HealthStatus.UNKNOWN


class RuntimeMonitor:
    """One observer per session. Sample with the same clock as the events."""

    def __init__(self):
        self._seq = self._revision = self._last_ns = 0
        self._checking = self._closed = False
        self._reset()

    def _reset(self):
        self._question = self._active = self._cleaning = False
        self._pending = self._inferences = 0
        self._outcomes = ()

    @property
    def closed(self) -> bool:
        return self._closed

    def observe(self, event: Event) -> None:
        kind = event.kind
        if self._closed:
            return
        if kind in ("user.cancel", "run.completed", "run.cancelled", "run.blocked"):
            self._closed = True
            return
        if kind in ("user.message", "user.amendment", "user.revision", "user.reply"):
            self._reset()
            self._revision = event.revision
        elif kind == "write.resolved":
            # Reconciliation can outlive the revision that initiated it.
            self._checking = False
        elif event.revision != self._revision or kind == "tool.retired":
            return
        elif kind == "write.checking":
            self._checking = True
        elif kind == "question":
            self._question = True
        elif kind == "park.start":
            # A withdrawn inference may still occupy the only model slot.
            self._cleaning = not self._active
        elif kind == "park.end":
            self._cleaning = False
        elif kind == "inference.started":
            self._active = True
            self._inferences += 1
        elif kind.startswith("inference."):
            self._active = False
        elif kind == "tool.proposed":
            self._pending += 1
        elif kind == "tool.discarded":
            self._pending -= 1
        elif kind in (
            "tool.completed",
            "tool.denied",
            "tool.duplicate",
            "tool.failed",
            "tool.timeout",
        ):
            self._pending -= 1
            self._outcomes = (*self._outcomes[-7:], kind.removeprefix("tool."))
        self._seq, self._last_ns = event.seq, event.at_ns

    def sample(self, at_ns: int) -> HealthSample | None:
        if self._closed or not self._seq:
            return None
        if at_ns < self._last_ns:
            raise ValueError("sample precedes event")
        if self._checking:
            phase = "write"
        elif self._question:
            phase = "user"
        elif self._cleaning:
            phase = "cleanup"
        elif self._active:
            phase = "inference"
        elif self._pending:
            phase = "tool"
        else:
            phase = "other"
        return HealthSample(
            self._revision,
            self._seq,
            phase,
            (at_ns - self._last_ns) // 1_000_000,
            self._inferences,
            self._pending,
            self._outcomes,
        )


@dataclass(frozen=True, slots=True)
class HealthCheck:
    sample: HealthSample
    status: HealthStatus


_PROMPT = """Is an asynchronous agent making meaningful progress?
You see only a snapshot of the current work. phase is what is running now.
quiet_ms is time without a runtime event. inferences counts model turns including
an active one. pending counts outstanding reads. outcomes lists up to eight recent
read outcomes, oldest first. A completed read need not advance the goal.
Return exactly one label, no explanation:
HEALTHY if there is evidence of progress.
UNKNOWN if evidence is insufficient. Slow work or many steps can be normal.
SUSPECTED_STALL if there is strong evidence of a loop without progress."""


def heartbeat_messages(sample: HealthSample) -> list[dict[str, str]]:
    """Do not forward event details, identifiers, absolute times or rule decisions."""
    summary = {
        "phase": sample.phase,
        "quiet_ms": sample.quiet_ms,
        "inferences": sample.inferences,
        "pending": sample.pending,
        "outcomes": sample.outcomes,
    }
    return [
        {"role": "system", "content": _PROMPT},
        {"role": "user", "content": json.dumps(summary, separators=(",", ":"))},
    ]


async def _request(sample: HealthSample, chat: Chat) -> HealthStatus:
    stream = chat(heartbeat_messages(sample))
    output = ""
    try:
        async for chunk in stream:
            output += chunk
            if len(output) > 64:
                return HealthStatus.UNKNOWN
    finally:
        if hasattr(stream, "aclose"):
            await stream.aclose()
    return HealthStatus(output.strip())


# Retain cancelled service requests until their transport finishes cleanup.
_retiring: set[asyncio.Task] = set()


def _retire(task):
    _retiring.discard(task)
    if not task.cancelled():
        task.exception()


def _positive(seconds):
    if type(seconds) not in (float, int) or not math.isfinite(seconds) or seconds <= 0:
        raise ValueError("positive finite monitor interval required")


async def assess(
    sample: HealthSample, chat: Chat, *, timeout_s: float = 2
) -> HealthStatus:
    """Service failures abstain. Transport cleanup cannot extend the decision window."""
    _positive(timeout_s)
    if not sample.uncertain:
        return sample.rule
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    request = asyncio.create_task(_request(sample, chat))
    try:
        done, _ = await asyncio.wait({request}, timeout=timeout_s)
        if not done or request.cancelled() or loop.time() >= deadline:
            return HealthStatus.UNKNOWN
        return request.result()
    except Exception:  # noqa: BLE001 - the provider may also fail after a partial label
        return HealthStatus.UNKNOWN
    finally:
        if not request.done():
            _retiring.add(request)
            request.cancel()
        request.add_done_callback(_retire)


async def watch(
    events: AsyncIterator[Event],
    *,
    chat: Chat | None = None,
    interval_s: float = 0.25,
    timeout_s: float = 2,
) -> HealthCheck | None:
    """Probe the first uncertain window once. Return None for stale or absent windows."""
    _positive(interval_s)
    _positive(timeout_s)
    monitor = RuntimeMonitor()

    async def follow():
        try:
            async for event in events:
                monitor.observe(event)
                if monitor.closed:
                    return
        finally:
            if hasattr(events, "aclose"):
                await events.aclose()

    reader = asyncio.create_task(follow())
    tasks = [reader]
    try:
        while True:
            # Never put a timer around anext(). A timeout would close the stream.
            done, _ = await asyncio.wait({reader}, timeout=interval_s)
            if done:
                reader.result()
                return None
            sample = monitor.sample(monotonic_ns())
            if sample and sample.uncertain:
                break
        if chat is None:
            return HealthCheck(sample, sample.rule)
        probe = asyncio.create_task(assess(sample, chat, timeout_s=timeout_s))
        tasks.append(probe)
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        if reader.done():
            reader.result()
            return None
        current = monitor.sample(monotonic_ns())
        if current and (current.revision, current.seq) == (sample.revision, sample.seq):
            return HealthCheck(sample, probe.result())
        return None
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
