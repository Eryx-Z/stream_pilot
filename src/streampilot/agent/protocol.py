"""Business-neutral proposals, accepted inputs and tool results."""

import json
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from typing import Literal, Protocol, Self

from streampilot._json import load_object

from ._callbacks import require_sync

type JSON = None | bool | int | float | str | list[JSON] | dict[str, JSON]


@dataclass(frozen=True, slots=True)
class ToolCall:
    name: str
    arguments: dict[str, JSON] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class PendingRead:
    """Unsettled proposal, possibly still queued. It grants no authority or evidence."""

    call_id: str
    call: ToolCall


@dataclass(frozen=True, slots=True)
class Text:
    text: str
    question: bool = False


@dataclass(frozen=True, slots=True)
class Finish:
    """A candidate. Only the runtime can publish after a clean end of stream."""


@dataclass(frozen=True, slots=True)
class Wait:
    """End a partial turn without requesting more work."""


type Proposal = ToolCall | Text | Finish | Wait


@dataclass(frozen=True, slots=True)
class Incomplete:
    """Public unmet requirements. Limits.max_retries_per_missing_set defaults to one."""

    missing: tuple[str, ...]

    def __post_init__(self):
        if (
            type(self.missing) is not tuple
            or not self.missing
            or any(type(k) is not str or not k.strip() for k in self.missing)
            or len(set(self.missing)) != len(self.missing)
        ):
            raise ValueError("expected distinct public requirement labels")
        freeze(list(self.missing), size=4096)


@dataclass(frozen=True, slots=True)
class Receipt:
    call_id: str
    call: ToolCall
    value: JSON = None
    error: Literal["FAILED", "TIMEOUT", "DENIED", "DUPLICATE"] | None = None


@dataclass(frozen=True, slots=True)
class WriteOutcome:
    """A journal observation. Even a withdrawn operation can have a real effect."""

    revision: int
    call_id: str
    name: str
    operation_id: str
    attempt_id: str | None
    state: Literal["POSSIBLE", "APPLIED", "UNKNOWN", "ABSENT", "CONFLICT", "RECHECK"]
    secondary_failures: tuple[str, ...] = ()
    residual: bool = False


@dataclass(frozen=True, slots=True)
class Clarification:
    seq: int
    question: str
    reply: str
    after_amendments: int = 0


@dataclass(frozen=True, slots=True)
class Turn:
    """Private copy for one inference. input_seq covers only inputs seen by the model."""

    revision: int
    inference_id: str
    input_seq: int
    messages: tuple[str, ...]
    receipts: tuple[Receipt, ...]
    clarifications: tuple[Clarification, ...]
    amendments: tuple[str, ...] = ()
    write: WriteOutcome | None = None
    progress: dict[str, str] | None = None
    incomplete: Incomplete | None = None
    # Earlier revisions of this goal, never current read or authorization records.
    previous_receipts: tuple[Receipt, ...] = ()
    pending: tuple[PendingRead, ...] = ()


class SessionModel(ABC):
    """Opt a stateful backend into one fresh model per Agent binding."""

    __slots__ = ()

    @abstractmethod
    def for_session(self) -> Self:
        """Return a fresh model with the same configuration for all turns in a session."""


class ModelAdapter(Protocol):
    """A bound inference stream. Runtime alone decides how to act on proposals."""

    def __call__(self, turn: Turn, /) -> AsyncIterator[Proposal]: ...


@dataclass(frozen=True, slots=True)
class ObservedAdapter:
    """Explicitly opt a bound model into one callback per idle read batch."""

    generate: ModelAdapter
    on_read_wait: Callable[[tuple[Receipt, ...]], Coroutine[None, None, None]]

    def __call__(self, turn: Turn, /) -> AsyncIterator[Proposal]:
        return self.generate(turn)


class ModelProtocol[Model](Protocol):
    """Bind one provider and detached, public tool descriptions to one session."""

    def bind(
        self,
        model: Model,
        tools: list[dict],
        *,
        instructions: str,
        write: dict[str, str] | None,
    ) -> ModelAdapter: ...


@dataclass(frozen=True, slots=True)
class ReadTool:
    """A read or computation. Only authorize grants access, never the model schema."""

    execute: Callable[[ToolCall], Awaitable[JSON]]
    authorize: Callable[[Turn, ToolCall], bool]
    allow_repeated: bool = field(default=False, kw_only=True)
    description: str = field(default="", kw_only=True)
    parameters: dict[str, JSON] | None = field(default=None, kw_only=True)
    # Opt in per read with (task ID, dependency version). None permits execution.
    deduplicate: Callable[[Turn, ToolCall], tuple[str, str] | None] | None = field(
        default=None, kw_only=True
    )

    def __post_init__(self):
        require_sync(self.authorize, "authorizer")
        if self.deduplicate is not None:
            require_sync(self.deduplicate, "deduplicate callback")


# Only these outcomes deliver a receipt. Discard and retirement are cleanup.
TOOL_OUTCOMES = frozenset(
    {
        "tool.completed",
        "tool.denied",
        "tool.duplicate",
        "tool.failed",
        "tool.timeout",
    }
)
USER_INPUTS = frozenset(
    {"user.message", "user.reply", "user.revision", "user.amendment"}
)
RUN_ENDS = frozenset({"run.completed", "run.cancelled", "run.blocked"})


@dataclass(frozen=True, slots=True)
class Event:
    seq: int
    at_ns: int
    kind: str
    revision: int
    source: str
    detail: str = ""


@dataclass(frozen=True, slots=True)
class Result:
    status: Literal["COMPLETED", "CANCELLED", "BLOCKED"]
    reason: str
    revision: int
    text: str | None
    receipts: tuple[Receipt, ...]
    events: tuple[Event, ...]
    write: WriteOutcome | None = None


def freeze(value: JSON, *, size: int = 65536, sort_keys: bool = True) -> str:
    """Validate finite JSON and size. Use canonical order for identity by default."""
    data = json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=sort_keys)
    if len(data.encode()) > size or json.loads(data) != value:
        raise ValueError("invalid or oversized JSON")
    return data


def detach[T: JSON](value: T, *, sort_keys: bool = True) -> T:
    """Keep the validated tree private, even from a nested object's __eq__."""
    # An application's equality method can retain the object used by freeze.
    return json.loads(freeze(value, sort_keys=sort_keys))


def checked(frame: Proposal) -> Proposal:
    if type(frame) is ToolCall:
        if (
            isinstance(frame.name, str)
            and frame.name.strip()
            and len(frame.name) <= 128
            and isinstance(frame.arguments, dict)
        ):
            freeze(frame.name)
            # A tool may iterate its input. Sorting for duplicate detection must
            # never change the detached data sent to the authorizer and executor.
            arguments = detach(frame.arguments, sort_keys=False)
            return ToolCall(frame.name, arguments)
    elif type(frame) is Text:
        if isinstance(frame.text, str) and frame.text and type(frame.question) is bool:
            freeze(frame.text)
            return frame
    elif type(frame) is Finish or type(frame) is Wait:
        return frame
    raise ValueError("invalid proposal")


def parse_proposal(line: str, *, allow_wait: bool = False) -> Proposal:
    """Validate one complete JSON proposal frame."""
    obj = load_object(line)
    if isinstance(obj, dict):
        kind = obj.pop("type", None)
        if kind == "TOOL_CALL" and obj.keys() == {"name", "arguments"}:
            return checked(ToolCall(**obj))
        if kind == "TEXT" and obj.keys() in ({"text"}, {"text", "question"}):
            return checked(Text(**obj))
        if kind == "FINISH" and not obj:
            return Finish()
        if allow_wait and kind == "WAIT" and not obj:
            return Wait()
    raise ValueError("unknown or malformed frame")


async def decode(
    chunks: AsyncIterator[str], *, max_chars: int = 8192, allow_wait: bool = False
) -> AsyncIterator[Proposal]:
    """Decode newline-delimited JSON. Only a clean EOS seals an unterminated last line."""
    pending = ""
    try:
        async for chunk in chunks:
            if not isinstance(chunk, str):
                raise TypeError("expected decoded text")
            start = 0
            while start < len(chunk):
                end = chunk.find("\n", start)
                stop = len(chunk) if end < 0 else end
                if len(pending) + stop - start > max_chars:
                    raise ValueError("oversized frame")
                pending += chunk[start:stop]
                if end < 0:
                    break
                if pending.strip():
                    yield parse_proposal(pending, allow_wait=allow_wait)
                pending = ""
                start = end + 1
    finally:
        if hasattr(chunks, "aclose"):
            await chunks.aclose()
    if pending.strip():
        yield parse_proposal(pending, allow_wait=allow_wait)
