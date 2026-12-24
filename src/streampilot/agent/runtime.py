"""Single-loop, single-run agent. Only the owner consumes proposals and commits answers."""

import asyncio
import json
import math
from collections import deque
from collections.abc import AsyncIterator, Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace
from time import monotonic_ns
from typing import NamedTuple

from streampilot.execution.limits import Limits

from ._append import AppendAdapter, PrefillStats
from .progress import ReadKey, TaskProgress, read_key
from .protocol import (
    Clarification,
    Event,
    Finish,
    Incomplete,
    ModelAdapter,
    Pending,
    ReadTool,
    Receipt,
    Result,
    Text,
    ToolCall,
    Turn,
    WriteOutcome,
    checked,
    freeze,
)
from .writes import Binding, WriteTool


@dataclass
class _Stream:
    turn: Turn
    deadline: float
    text: str = ""
    terminal: Text | Finish | Pending | None = None
    calls: set[tuple[str, str]] = field(default_factory=set)
    call_count: int = 0


class _Input(NamedTuple):
    # The unique arrival number keeps the priority queue from comparing payloads.
    priority: int
    arrival: int
    kind: str
    revision: int
    source: str
    value: object


def _finite(seconds):
    return type(seconds) in (int, float) and math.isfinite(seconds)


class AgentRuntime:
    """One goal with revisions. Invoke controls on the same asyncio event loop.

    Models and reads must be nonblocking and cooperate with cancellation.
    Authorizers and the completion verifier are synchronous application code.
    """

    def __init__(
        self,
        model: ModelAdapter,
        tools: Mapping[str, ReadTool],
        *,
        verify: Callable[[Turn, str], bool | Incomplete],
        progress: Callable[[Turn], TaskProgress | None] | None = None,
        write: WriteTool | None = None,
        concurrency: int = 4,
        capacity: int = 8,
        wake_on_partial: bool = False,
        partial_grace_s: float = 0,
        limits: Limits | None = None,
    ):
        if any(type(i) is not int or i < 1 for i in (capacity, concurrency)):
            raise ValueError("positive capacity and concurrency required")
        if not _finite(partial_grace_s) or partial_grace_s < 0:
            raise ValueError("partial grace must be finite and nonnegative")
        self._model, self._verify, self._tools = model, verify, dict(tools)
        if not all(isinstance(tool, ReadTool) for tool in self._tools.values()):
            raise TypeError("only registered ReadTool adapters are supported")
        if write is not None and (
            type(write) is not WriteTool or write.name in self._tools
        ):
            raise ValueError("a dedicated write needs a distinct name")
        self._prefill_enabled = (
            isinstance(model, AppendAdapter) and model.enabled and write is None
        )
        self._warming: asyncio.Task | None = None
        self._progress = progress
        self._read_keys: dict[str, ReadKey] = {}
        self._action = write
        self._binding: Binding | None = None
        self._write: WriteOutcome | None = None
        self._settling: asyncio.Task | None = None
        self._handing_off = False
        self._write_error: str | None = None
        self._limits = limits if limits is not None else Limits()
        self._partial_grace = partial_grace_s if wake_on_partial else None
        self._slots = concurrency
        # Proposals retain a credit until dispatched or discarded. Controls and
        # one completion per worker never compete for these credits.
        self._credits = asyncio.Semaphore(capacity)
        self._queue = asyncio.PriorityQueue[_Input]()
        self._arrival = 0
        self._loop = None
        self._closed = self._cancelled = False
        self._revision = 1
        self._messages: list[str] = []
        self._amendments: list[str] = []
        self._previous_receipts: list[Receipt] = []
        self._clarifications = []
        self._receipts: list[Receipt] = []
        # Only an unconsumed input can start a turn or invalidate a draft.
        self._input_seq: int | None = None
        self._feedback: Incomplete | None = None
        self._reported: set[frozenset[str]] = set()
        self._requests = self._calls = 0
        self._active: _Stream | None = None
        self._question = None
        self._ready: deque[tuple[Turn, Pending]] = deque()
        self._pending: dict[str, Pending] = {}
        self._running: dict[str, asyncio.Task] = {}
        self._retiring: set[asyncio.Task] = set()
        self._events: list[Event] = []
        self._changed = asyncio.Event()

    def _log(self, kind, source="", detail="", *, revision=None):
        event = Event(
            len(self._events) + 1,
            monotonic_ns(),
            kind,
            revision or self._revision,
            source,
            detail,
        )
        self._events.append(event)
        self._changed.set()
        return event

    async def listen(self) -> AsyncIterator[Event]:
        """Replay the trace then follow it live. No provisional answer is exposed."""
        i = 0
        while True:
            while i < len(self._events):
                yield self._events[i]
                i += 1
            if self._closed:
                return
            self._changed.clear()
            await self._changed.wait()

    def _post(self, kind, rev, source, value=None):
        if not self._closed:
            self._arrival += 1
            self._queue.put_nowait(
                _Input(int(source != "user"), self._arrival, kind, rev, source, value)
            )

    def _control(self):
        if (
            self._handing_off
            or self._loop is not asyncio.get_running_loop()
            or not self._current(self._revision)
        ):
            raise RuntimeError("run is not active on this event loop")

    @property
    def prefill_stats(self) -> PrefillStats:
        return replace(self._model.stats) if self._prefill_enabled else PrefillStats()

    def _cancel_prefill(self):
        if self._warming and not self._warming.cancelling():
            self._warming.cancel()

    def _offer_prefill(self, start, offered):
        if (
            not self._prefill_enabled
            or len(self._receipts) <= offered
            or self._requests >= self._limits.max_requests
            or (self._warming and not self._warming.done())
            or not any(
                k in self._pending and not t.done() for k, t in self._running.items()
            )
        ):
            return offered
        self._warming = asyncio.create_task(self._prefill(self._revision, start))
        return len(self._receipts)

    async def _prefill(self, revision, start):
        await asyncio.sleep(0)
        if not self._current(revision) or not self._queue.empty() or self._active:
            return
        receipts = tuple(self._receipts[start:])
        if receipts and all(r.error is None for r in receipts):
            await self._model.warm(receipts)

    def _user(self, kind, message):
        self._messages.append(message)
        self._question = None
        self._cancel_prefill()
        self._input_seq = self._log(kind, "user").seq
        self._post(kind, self._revision, "user")

    @staticmethod
    def _message(text):
        if not isinstance(text, str) or not text.strip():
            raise ValueError("expected a nonempty user message")
        freeze(text)

    def revise(self, message: str) -> int:
        """Replace the request. Revoke old handoffs before the event can queue."""
        return self._edit(message, replace=True)

    def amend(self, message: str) -> int:
        """Append an instruction, keeping answered questions and prior observations."""
        return self._edit(message, replace=False)

    def _edit(self, message: str, *, replace: bool) -> int:
        self._control()
        self._message(message)
        previous = self._revision
        self._revision += 1
        if self._write_error == "WRITE_UNCONFIRMED":
            self._write_error = None
        # Preserve accepted inputs in arrival order even if several edits
        # coalesce. History never counts as a read in the new revision.
        if replace:
            self._messages.clear()
            self._amendments.clear()
            self._clarifications.clear()
            self._previous_receipts.clear()
        else:
            self._amendments.append(message)
            self._previous_receipts.extend(self._receipts)
        self._receipts.clear()
        self._read_keys.clear()
        self._feedback = None
        self._reported.clear()
        self._user("user.revision" if replace else "user.amendment", message)
        self._withdraw()
        self._discard_pending("REVISION", previous)
        return self._revision

    def cancel(self) -> None:
        self._control()
        self._cancelled = True
        self._cancel_prefill()
        self._log("user.cancel", "user")
        self._withdraw()
        if self._settling:
            self._settling.cancel()
        self._post("cancel", self._revision, "user")

    def reply(self, question_seq: int, message: str) -> None:
        self._control()
        question = self._question
        if (
            type(question_seq) is not int
            or not question
            or question_seq != question.seq
        ):
            raise ValueError("question is no longer open")
        self._message(message)
        self._clarifications.append(
            Clarification(question.seq, question.detail, message, len(self._amendments))
        )
        self._user("user.reply", message)

    def _current(self, revision):
        return (
            not self._cancelled
            and not self._closed
            and self._revision == revision
            and self._loop.time() < self._deadline
        )

    def _valid(self, turn):
        return (
            not self._write_error
            and self._current(turn.revision)
            and (
                not self._active
                or self._active.turn is not turn
                or self._loop.time() < self._active.deadline
            )
        )

    def _check_turn(self, turn: Turn) -> bool:
        if turn.write and self._valid(turn) and not self._binding.current(turn.write):
            self._write_error = "WRITE_UNCONFIRMED"
        # Journal access can consume the rest of the deadline.
        return self._valid(turn)

    async def _generate(self, turn):
        if not self._check_turn(turn):
            return
        # Model-only metadata must never feed back into authorization or verification.
        view = replace(deepcopy(turn), incomplete=self._feedback)
        self._feedback = None
        if self._progress is not None:
            scope = self._progress(deepcopy(turn))
            if scope is not None:
                view = replace(view, progress=scope.states(deepcopy(turn)))
            if not self._check_turn(turn):
                return
        stream = self._model(view)
        try:
            async for proposal in stream:
                if not self._valid(turn):
                    break
                frame = checked(proposal)
                await self._credits.acquire()
                if not self._valid(turn):
                    self._credits.release()
                    break
                self._post("proposal", turn.revision, turn.inference_id, frame)
        finally:
            if hasattr(stream, "aclose"):
                await stream.aclose()

    async def _read(self, turn: Turn, work: Pending, deadline: float):
        call = work.call
        tool = self._tools.get(call.name)
        if not self._check_turn(turn) or self._loop.time() >= deadline:
            return
        if not tool or tool.authorize(deepcopy(turn), deepcopy(call)) is not True:
            return Receipt(work.call_id, call, error="DENIED")
        key = read_key(tool, turn, call)
        # No suspension between the final revision check and adapter entry.
        if not self._check_turn(turn) or self._loop.time() >= deadline:
            return
        if key is not None:
            # Only suppress a result already visible to this inference. A pending,
            # rejected or failed call is never proof of a reusable result.
            if any(
                r.error is None and self._read_keys.get(r.call_id) == key
                for r in turn.receipts
            ):
                return Receipt(work.call_id, call, error="DUPLICATE")
            self._read_keys[work.call_id] = key
        self._log("tool.started", work.call_id, call.name)
        value = await tool.execute(deepcopy(call))
        return Receipt(work.call_id, call, json.loads(freeze(value)))

    def _launch(self, turn, work=None):
        if work:
            source, kind = work.call_id, "tool"
            deadline = self._loop.time() + self._limits.read_timeout_s
        else:
            source, kind = turn.inference_id, "inference"
            deadline = self._active.deadline

        async def worker():
            result = (
                await self._read(turn, work, deadline)
                if work
                else await self._generate(turn)
            )
            if self._loop.time() >= deadline:
                raise TimeoutError
            return result

        def expire():
            # Logical timeout and physical retirement are different events. A
            # slow or failing finally block must not swallow the timeout.
            if not task.done() and source in self._running:
                self._post("timeout", turn.revision, source)
                task.cancel()

        def ended(task):
            # A task cancelled before entering its coroutine also frees its slot.
            timer.cancel()
            try:
                value = task.result()
                outcome = "discarded" if work and value is None else "completed"
                if value and value.error:
                    outcome = value.error.lower()
            except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001
                outcome = "timeout" if isinstance(error, TimeoutError) else "failed"
                value = (
                    Receipt(source, work.call, error=outcome.upper()) if work else None
                )
            if source in self._running:
                self._post(f"{kind}.{outcome}", turn.revision, source, value)

        task = asyncio.create_task(worker(), name=source)
        self._running[source] = task
        timer = self._loop.call_at(deadline, expire)
        task.add_done_callback(ended)

    def _dispatch(self):
        capacity = self._slots + int(self._active is not None)
        while self._ready and len(self._running) < capacity:
            turn, work = self._ready.popleft()
            self._credits.release()
            if self._current(turn.revision):
                self._launch(turn, work)

    def _infer(self):
        self._cancel_prefill()
        turn = Turn(
            self._revision,
            f"m{self._requests + 1}",
            self._input_seq,
            tuple(self._messages),
            tuple(self._receipts),
            tuple(self._pending.values()),
            tuple(self._clarifications),
            tuple(self._amendments),
            self._write,
            previous_receipts=tuple(self._previous_receipts),
        )
        if not self._check_turn(turn):
            return
        self._requests += 1
        self._input_seq = None
        self._active = _Stream(turn, self._loop.time() + self._limits.model_timeout_s)
        self._log("inference.started", turn.inference_id, str(turn.input_seq))
        self._launch(turn)

    def _propose(self, frame):
        stream = self._active
        if stream.terminal is not None:
            return self._terminal("FRAME_AFTER_TERMINAL")
        if isinstance(frame, ToolCall):
            return self._propose_call(stream, frame)
        self._credits.release()
        if isinstance(frame, Text):
            if frame.question and stream.text:
                # A question is public. Do not attach buffered answer drafts.
                return self._terminal("INVALID_QUESTION")
            stream.text += frame.text
            if len(stream.text) > 65536:
                return self._terminal("TEXT_LIMIT")
            if not frame.question:
                return None
        else:
            self._log("finish.proposed", stream.turn.inference_id)
        stream.terminal = frame
        return None

    def _propose_call(self, stream, frame):
        key = (frame.name, freeze(frame.arguments))
        tool = self._tools.get(frame.name)
        if key in stream.calls and not (tool and tool.allow_repeated is True):
            return self._terminal("DUPLICATE_CALL")
        if self._calls >= self._limits.max_tools:
            return self._terminal("TOOL_LIMIT")
        self._calls += 1
        stream.calls.add(key)
        stream.call_count += 1
        source = f"{stream.turn.inference_id}.t{stream.call_count}"
        proposal = Pending(source, frame)
        if self._action and frame.name == self._action.name:
            self._credits.release()
            if self._revision != 1:
                return self._terminal("WRITE_REVOKED")
            if self._write:
                return self._terminal("WRITE_ALREADY_REQUESTED")
            if stream.call_count != 1 or frame.arguments or stream.text:
                return self._terminal("INVALID_WRITE")
            stream.terminal = proposal
            self._log("write.proposed", source)
            return None
        self._pending[source] = proposal
        self._ready.append((stream.turn, proposal))
        self._log("tool.proposed", source, frame.name)
        return None

    def _discard_pending(self, reason, revision):
        # Close each logical call exactly once. Physical workers still occupy
        # their slots until their callbacks arrive.
        for source in self._pending:
            self._log("tool.discarded", source, reason, revision=revision)
        self._pending.clear()
        while self._ready:
            self._ready.popleft()
            self._credits.release()

    def _terminal(self, reason, text=None):
        if self._cancelled:
            reason, text = "CANCELLED", None
        if not self._write or reason in ("CANCELLED", "DEADLINE"):
            self._withdraw()
        if self._write_error == "WRITE_WITHDRAWAL_FAILED" and reason != "CANCELLED":
            reason, text = self._write_error, None
        if text is None and self._write and self._binding.residual(self._write):
            self._write = replace(self._write, residual=True)
        status = "COMPLETED" if text is not None else "BLOCKED"
        if reason == "CANCELLED":
            status = "CANCELLED"
        self._discard_pending(reason, self._revision)
        self._closed = True
        self._log("run." + status.lower(), detail=reason)
        return Result(
            status,
            reason,
            self._revision,
            text,
            tuple(self._receipts),
            tuple(self._events),
            self._write,
        )

    def _withdraw(self):
        if self._binding and not self._binding.withdraw():
            self._write_error = "WRITE_WITHDRAWAL_FAILED"
            self._log("write.withdrawal_failed")

    @staticmethod
    def _decide(check, turn, candidate):
        try:
            return check(deepcopy(turn), deepcopy(candidate))
        except (Exception, asyncio.CancelledError):  # noqa: BLE001
            return False

    def _commit(self, stream, proposal: Pending):
        """A write is the sole frame in a clean stream. Never run it as a read."""
        turn = stream.turn
        approved = self._decide(self._action.authorize, turn, proposal.call)
        if not self._check_turn(turn):
            return None
        if approved is not True:
            return self._terminal("WRITE_DENIED")
        if self._loop.time() >= stream.deadline:
            return self._terminal("INFERENCE_TIMEOUT")
        # Only a short, synchronous transport handoff is allowed within the gate.
        # The coordinator commits POSSIBLE and checks its own epoch and deadline.
        self._handing_off = True
        try:
            self._write = self._binding.dispatch(proposal.call_id)
        finally:
            self._handing_off = False
        if self._write is None:
            return self._terminal("WRITE_DENIED")
        self._log("write.checking", proposal.call_id)
        self._settling = asyncio.create_task(self._binding.reconcile(self._write))
        self._settling.add_done_callback(
            lambda task: self._post("write.result", turn.revision, proposal.call_id)
        )
        return None

    def _take_write_result(self) -> str | None:
        outcome = (
            self._binding.uncertain(self._write)
            if self._settling.cancelled()
            else self._settling.result()
        )
        self._settling = None
        self._write = outcome
        self._input_seq = self._log(
            "write.resolved", outcome.call_id, outcome.state, revision=outcome.revision
        ).seq
        if self._cancelled:
            return "CANCELLED"
        if outcome.revision != self._revision:
            return "WRITE_SUPERSEDED"
        if outcome.state != "APPLIED" or outcome.residual:
            return "WRITE_UNCONFIRMED"

    async def _end_check(self):
        if self._settling:
            self._withdraw()
            self._settling.cancel()
            try:
                await asyncio.gather(self._settling, return_exceptions=True)
            finally:
                self._take_write_result()

    def _eos(self, stream):
        turn, terminal = stream.turn, stream.terminal
        if terminal is None:
            return None
        if self._input_seq is not None or self._pending:
            if isinstance(terminal, Pending):
                self._log("write.stale", terminal.call_id)
            else:
                self._log("finish.stale", turn.inference_id)
            return None
        if isinstance(terminal, Pending):
            return self._commit(stream, terminal)
        if not stream.text.strip():
            return self._terminal("EMPTY_TEXT")
        if not self._check_turn(turn):
            return None
        if isinstance(terminal, Text):
            self._question = self._log("question", turn.inference_id, stream.text)
            return None
        if self._binding and self._revision == 1 and not self._write:
            return self._terminal("WRITE_REQUIRED")
        verdict = self._decide(self._verify, turn, stream.text)
        if not self._check_turn(turn):
            return None
        if verdict is True:
            return self._terminal("VERIFIED", stream.text)
        if type(verdict) is Incomplete:
            # A rejected draft never becomes a user message or a successful read.
            missing = frozenset(verdict.missing)
            if missing not in self._reported:
                self._reported.add(missing)
                self._feedback = verdict
                self._input_seq = self._log("finish.incomplete", turn.inference_id).seq
                return None
        return self._terminal("FINISH_REJECTED")

    def _apply_user(self, kind, revision):
        if kind == "cancel":
            return None if self._settling else self._terminal("CANCELLED")
        if revision == self._revision and kind in ("user.revision", "user.amendment"):
            for task in self._running.values():
                task.cancel()
            # Release the inference slot now. Reads still count against
            # the concurrency limit until the adapter actually exits.
            if self._active:
                turn = self._active.turn
                self._active = None
                task = self._running.pop(turn.inference_id)
                self._retiring.add(task)
                task.add_done_callback(self._retiring.discard)
                self._log(
                    "inference.discarded", turn.inference_id, revision=turn.revision
                )
            if self._write and not self._settling:
                return self._terminal("WRITE_SUPERSEDED")

    def _apply(self, item: _Input):
        _, _, kind, rev, source, value = item
        if source == "user":
            return self._apply_user(kind, rev)
        if kind == "write.result":
            reason = self._take_write_result()
            return self._terminal(reason) if reason else None
        # Higher-priority edits have already detached the old inference and
        # removed its pending calls. Source IDs are unique across revisions.
        stream = self._active
        if kind == "proposal":
            if not stream or source != stream.turn.inference_id:
                self._credits.release()
                return None
            if self._loop.time() < stream.deadline:
                return self._propose(value)
            # A late suffix must invalidate even an already queued clean EOF.
            self._credits.release()
            kind = "timeout"
        if kind == "timeout":
            # Keep a timed-out worker's slot until its completion arrives.
            if stream and source == stream.turn.inference_id:
                kind = "inference.timeout"
            elif pending := self._pending.get(source):
                kind = "tool.timeout"
                value = Receipt(source, pending.call, error="TIMEOUT")
            else:
                return None
        elif self._running.pop(source, None) is None:
            return None
        if kind.startswith("inference."):
            self._active = None
            self._log(kind, source)
            if kind == "inference.completed":
                return self._eos(stream)
            return self._terminal(kind.upper().replace(".", "_"))
        if self._pending.pop(source, None) is None:
            self._log("tool.retired", source, revision=rev)
        elif value is None:
            self._log("tool.discarded", source, revision=rev)
        else:
            self._receipts.append(value)
            self._input_seq = self._log(kind, source).seq

    async def _partial_delay(self) -> float | None:
        # A pending snapshot can launch more reads, but can never commit a
        # finish, question or write. Reserve one request for a settled snapshot.
        if (
            self._partial_grace is None
            or self._requests + 1 >= self._limits.max_requests
            or self._calls >= self._limits.max_tools
        ):
            return None
        # Let reads dispatched at EOS enter their adapters. A synchronous
        # denial/result may still be waiting for its done callback.
        await asyncio.sleep(0)
        workers = [t for k, t in self._running.items() if k in self._pending]
        if not workers or any(t.done() for t in workers):
            return None
        return self._partial_grace

    async def _wait(self, wake_at):
        if not self._queue.empty():
            return self._queue.get_nowait()
        sources = list(self._running)
        if self._settling:
            sources.append(self._write.call_id)
        if self._question:
            sources.append(f"question:{self._question.seq}")
        if wake_at < self._deadline:
            sources.append("partial")
        phase = "park" if self._active else "idle"
        rev = self._revision
        self._log(phase + ".start", detail=",".join(sources))
        reason = "cancelled"
        try:
            async with asyncio.timeout_at(wake_at):
                item = await self._queue.get()
            reason = item.kind
            return item
        except TimeoutError:
            partial = wake_at < self._deadline and self._loop.time() < self._deadline
            reason = "partial" if partial else "deadline"
        finally:
            self._log(phase + ".end", detail=reason, revision=rev)

    async def _drive(self):
        partial_at = None
        warm_from = offered = 0
        while self._loop.time() < self._deadline:
            if self._write_error and not self._settling:
                return self._terminal(self._write_error)
            self._dispatch()
            wake_at = self._deadline
            busy = self._active or self._question or self._settling
            if not busy and self._queue.empty():
                ready = not self._pending
                if self._pending and self._input_seq:
                    delay = await self._partial_delay()
                    if not self._queue.empty():
                        continue
                    if delay is not None:
                        # Further receipts do not restart the first eligible timer.
                        now = self._loop.time()
                        if partial_at is None:
                            partial_at = now + delay
                        ready = now >= partial_at
                        wake_at = min(wake_at, partial_at)
                    if not ready and wake_at == self._deadline:
                        offered = self._offer_prefill(warm_from, offered)
                if ready:
                    if self._input_seq is None:
                        return self._terminal("NO_PROGRESS")
                    if self._requests >= self._limits.max_requests:
                        return self._terminal("INFERENCE_LIMIT")
                    partial_at = None
                    warm_from = offered = len(self._receipts)
                    self._infer()
                    continue
            item = await self._wait(wake_at)
            if self._loop.time() >= self._deadline or (
                item is None and wake_at == self._deadline
            ):
                break
            if item is not None and (result := self._apply(item)):
                return result
        await self._end_check()
        return self._terminal("DEADLINE")

    async def run(self, message: str, *, timeout: float = 60) -> Result:
        """Run once. Park only with a live source and a finite wall deadline."""
        self._begin(message, timeout)
        return await self._serve()

    def _begin(self, message: str, timeout: float) -> None:
        # Session.start must accept controls before the first event loop tick.
        if self._loop is not None:
            raise RuntimeError("create a new AgentRuntime for a new run")
        if not _finite(timeout) or timeout <= 0:
            raise ValueError("positive finite deadline required")
        self._message(message)
        self._loop = asyncio.get_running_loop()
        self._deadline = self._loop.time() + timeout
        if self._action:
            self._binding = Binding(self._action, int(timeout * 1e9))
        self._user("user.message", message)

    async def _serve(self) -> Result:
        try:
            return await self._drive()
        except asyncio.CancelledError:
            try:
                await self._end_check()
            finally:
                self._terminal("CANCELLED")
            raise
        finally:
            await self._end_check()
            self._closed = True
            self._changed.set()
            tasks = (*self._running.values(), *self._retiring)
            if self._warming is not None:
                tasks += (self._warming,)
            self._running.clear()
            if tasks:
                for task in tasks:
                    task.cancel()
                try:
                    await asyncio.wait(tasks, timeout=0)
                finally:
                    # A suspended finally block can outlive the original cancellation.
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
