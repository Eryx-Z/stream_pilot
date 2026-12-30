"""Accepted inputs and per-inference snapshots for one session."""

from collections import Counter
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass

from .progress import ReadKey
from .protocol import (
    JSON,
    Clarification,
    Event,
    Incomplete,
    PendingRead,
    Receipt,
    ToolCall,
    Turn,
    WriteOutcome,
)


def _capture[T: JSON](value: T) -> Callable[[], T]:
    """Plan copies of a private JSON tree already detached by json.loads."""
    if not isinstance(value, (list, dict)):
        return lambda: value
    # Visit containers in breadth-first order. Each step records only the slots
    # containing another container. Scalar elements never need a Python loop again.
    nodes = [value]
    steps = []
    for index, node in enumerate(nodes):
        items = enumerate(node) if isinstance(node, list) else node.items()
        keys = []
        for key, child in items:
            if isinstance(child, (list, dict)):
                keys.append(key)
                nodes.append(child)
        if keys:
            steps.append((index, keys))
    if not steps:
        return value.copy

    def copy():
        copies = [value.copy()]
        for index, keys in steps:
            parent = copies[index]
            for key in keys:
                parent[key] = parent[key].copy()
                copies.append(parent[key])
        return copies[0]

    return copy


def capture_call(call: ToolCall) -> Callable[[], ToolCall]:
    """Produce isolated calls for authorization, deduplication and execution."""
    arguments = _capture(call.arguments)
    return lambda: ToolCall(deepcopy(call.name), arguments())


class _Entry:
    def __init__(self, receipt: Receipt):
        self.receipt = receipt
        self._call = capture_call(receipt.call)
        self._value = _capture(receipt.value)

    def view(self) -> Receipt:
        receipt = self.receipt
        return Receipt(receipt.call_id, self._call(), self._value(), receipt.error)


@dataclass(frozen=True, slots=True)
class Snapshot:
    """The evidence visible when one inference started, shared by its workers."""

    revision: int
    inference_id: str
    input_seq: int
    messages: tuple[str, ...]
    receipts: tuple[_Entry, ...]
    clarifications: tuple[Clarification, ...]
    amendments: tuple[str, ...]
    write: WriteOutcome | None
    previous_receipts: tuple[_Entry, ...]
    read_keys: tuple[ReadKey, ...]
    pending: tuple[PendingRead, ...]

    def view(self, *, incomplete: Incomplete | None = None) -> Turn:
        """Expose fresh JSON containers to each application callback."""
        messages, clarifications, amendments, write = deepcopy(
            (self.messages, self.clarifications, self.amendments, self.write)
        )
        return Turn(
            self.revision,
            self.inference_id,
            self.input_seq,
            messages,
            tuple(entry.view() for entry in self.receipts),
            clarifications,
            amendments,
            write,
            incomplete=incomplete,
            previous_receipts=tuple(entry.view() for entry in self.previous_receipts),
            pending=tuple(
                PendingRead(p.call_id, capture_call(p.call)()) for p in self.pending
            ),
        )


class History:
    """Own user input, accepted results and feedback for the current goal."""

    def __init__(self):
        self._messages: list[str] = []
        self._amendments: list[str] = []
        self._clarifications: list[Clarification] = []
        self._previous: list[_Entry] = []
        self._current: list[_Entry] = []
        self._keys: list[ReadKey] = []
        self._reported: Counter[frozenset[str]] = Counter()
        self._feedback: Incomplete | None = None

    def edit(self, message: str, *, replace: bool):
        if replace:
            self._messages.clear()
            self._amendments.clear()
            self._clarifications.clear()
            self._previous.clear()
        else:
            self._amendments.append(message)
            self._previous.extend(self._current)
        self._messages.append(message)
        self._current.clear()
        self._keys.clear()
        self._reported.clear()
        self._feedback = None

    def reply(self, question: Event, message: str):
        self._clarifications.append(
            Clarification(question.seq, question.detail, message, len(self._amendments))
        )
        self._messages.append(message)

    def accept(self, receipt: Receipt, key: ReadKey | None):
        self._current.append(_Entry(receipt))
        if receipt.error is None and key is not None:
            self._keys.append(key)

    @property
    def count(self) -> int:
        return len(self._current)

    def batch(self, start: int) -> tuple[Receipt, ...]:
        return tuple(entry.view() for entry in self._current[start:])

    def final_receipts(self) -> tuple[Receipt, ...]:
        """Once the session ends, the result can own the original receipts."""
        return tuple(entry.receipt for entry in self._current)

    def report(self, verdict: Incomplete, limit: int) -> bool:
        missing = frozenset(verdict.missing)
        if self._reported[missing] >= limit:
            return False
        self._reported[missing] += 1
        self._feedback = verdict
        return True

    def take_feedback(self) -> Incomplete | None:
        feedback, self._feedback = self._feedback, None
        return feedback

    def snapshot(
        self,
        revision: int,
        inference_id: str,
        input_seq: int,
        write: WriteOutcome | None,
        pending: tuple[PendingRead, ...] = (),
    ) -> Snapshot:
        return Snapshot(
            revision,
            inference_id,
            input_seq,
            tuple(self._messages),
            tuple(self._current),
            tuple(self._clarifications),
            tuple(self._amendments),
            write,
            tuple(self._previous),
            tuple(self._keys),
            pending,
        )
