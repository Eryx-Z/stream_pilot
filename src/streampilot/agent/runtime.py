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
    Evidence,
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
    question: bool = False
    finish: bool = False
    calls: set[tuple[str, str]] = field(default_factory=set)
    call_count: int = 0
    write: Pending | None = None


@dataclass(frozen=True)
class _Read:
    turn: Turn
    id: str
    call: ToolCall


class _Input(NamedTuple):
    # The unique arrival number keeps the priority queue from comparing payloads.
    priority: int
    arrival: int
    kind: str
    revision: int
    source: str
    value: object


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
        if (
            type(partial_grace_s) not in (int, float)
            or not math.isfinite(partial_grace_s)
            or partial_grace_s < 0
        ):
            raise ValueError("partial grace must be finite and nonnegative")
        self._model, self._verify, self._tools = model, verify, dict(tools)
        if not all(isinstance(tool, ReadTool) for tool in self._tools.values()):
            raise TypeError("only registered ReadTool adapters are supported")
        if write is not None and (
            type(write) is not WriteTool or write.name in self._tools
        ):
            raise ValueError("a dedicated write needs a distinct name")
        self._warmer = (
            model
            if isinstance(model, AppendAdapter) and model.enabled and write is None
            else None
        )
        self._warming: asyncio.Task | None = None
        self._warm_from = self._warm_until = 0
        self._progress = progress
        self._read_keys: dict[str, ReadKey] = {}
        self._action = write
        self._binding: Binding | None = None
        self._write: WriteOutcome | None = None
        self._settling: asyncio.Task | None = None
        self._handing_off = self._withdrawal_failed = False
        self._limits = limits if limits is not None else Limits()
        self._partial = wake_on_partial
        self._partial_grace = partial_grace_s
        self._slots = concurrency
        # Proposals retain a credit until dispatched or discarded. Controls and
        # one completion per worker never compete for these credits.
        self._credits = asyncio.Semaphore(capacity)
        self._queue = asyncio.PriorityQueue[_Input]()
        self._arrival = 0
        self._loop = None
        self._closed = self._cancelled = False
        self._revision = 1
        self._instructions: list[str] = []
        self._clarifications = []
        self._receipts: list[Receipt] = []
        self._retained: tuple[Evidence, ...] = ()
        self._candidates: tuple[Evidence, ...] = ()
        self._invalidated: str | None = None
        self._input_seq = self._consumed = 0
        self._feedback: Incomplete | None = None
        self._reported: set[frozenset[str]] = set()
        self._requests = self._calls = 0
        self._active: _Stream | None = None
        self._question = None
        self._ready: deque[_Read] = deque()
        self._pending: dict[str, Pending] = {}
        self._running: dict[str, asyncio.Task] = {}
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

    def _post(self, kind, rev, source, value=None, *, control=False):
        if not self._closed:
            self._arrival += 1
            self._queue.put_nowait(
                _Input(0 if control else 1, self._arrival, kind, rev, source, value)
            )

    def _control(self):
        if (
            self._closed
            or self._handing_off
            or self._cancelled
            or self._loop is not asyncio.get_running_loop()
            or self._loop.time() >= self._deadline
        ):
            raise RuntimeError("run is not active on this event loop")

    @property
    def prefill_stats(self) -> PrefillStats:
        return replace(self._warmer.stats) if self._warmer else PrefillStats()

    def _cancel_prefill(self):
        if (
            self._warming
            and not self._warming.done()
            and not self._warming.cancelling()
        ):
            self._warming.cancel()

    def _offer_prefill(self):
        # One background request at a time. Never compete with a ready turn.
        if (
            self._requests >= self._limits.max_requests
            or self._retained
            or self._cancelled
            or len(self._receipts) <= self._warm_until
            or (self._warming and not self._warming.done())
            or not any(
                k in self._pending and not t.done() for k, t in self._running.items()
            )
        ):
            return
        self._warm_until = len(self._receipts)
        self._warming = asyncio.create_task(self._prefill(self._revision))

    async def _prefill(self, revision):
        await asyncio.sleep(0)
        if not self._current(revision) or not self._queue.empty() or self._active:
            return
        receipts = tuple(self._receipts[self._warm_from :])
        if receipts and all(r.error is None for r in receipts):
            await self._warmer.warm(receipts)

    def _user(self, kind):
        self._cancel_prefill()
        seq = self._log(kind, "user").seq
        self._post(kind, self._revision, "user", seq, control=True)

    @staticmethod
    def _message(text):
        if not isinstance(text, str) or not text.strip():
            raise ValueError("expected a nonempty user message")
        freeze(text)
        return text

    def revise(self, message: str) -> int:
        """Replace the request. Revoke old handoffs before the event can queue."""
        return self._edit(message, replace=True)

    def amend(self, message: str) -> int:
        """Append an instruction. Never infer which parts of the old goal survive."""
        return self._edit(message, replace=False)

    def _edit(self, message: str, *, replace: bool) -> int:
        self._control()
        self._message(message)
        previous = self._revision
        self._revision += 1
        self._question = None
        # A coalesced revision which never checked its candidates grants
        # nothing to its successor. Replacement never crosses goal boundaries.
        self._candidates = ()
        if not replace and not self._invalidated:
            self._candidates = self._retained + tuple(
                Evidence(previous, r)
                for r in self._receipts
                if r.error is None and self._tools[r.call.name].reuse is not None
            )
        self._retained = ()
        self._invalidated = None
        # Even a deadline between acceptance and application must not return
        # previous evidence under the new revision.
        self._receipts.clear()
        self._feedback = None
        self._reported.clear()
        self._clarifications.clear()
        # Preserve same-tick amendments even when older queued revisions coalesce.
        if replace:
            self._instructions.clear()
        self._instructions.append(message)
        self._user("user.revision" if replace else "user.amendment")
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
        self._post("cancel", self._revision, "user", control=True)

    def reply(self, question_seq: int, message: str) -> None:
        self._control()
        if (
            type(question_seq) is not int
            or self._question is None
            or question_seq != self._question.seq
        ):
            raise ValueError("question is no longer open")
        self._message(message)
        self._clarifications.append(
            Clarification(question_seq, self._question.detail, message)
        )
        self._question = None
        self._user("user.reply")

    def _current(self, revision):
        return (
            not self._cancelled
            and not self._closed
            and self._revision == revision
            and self._loop.time() < self._deadline
        )

    def _valid(self, turn):
        return (
            not self._invalidated
            and self._current(turn.revision)
            and (
                not self._active
                or self._active.turn is not turn
                or self._loop.time() < self._active.deadline
            )
        )

    def _may_reuse(self, turn: Turn, evidence: Evidence) -> bool:
        # Re-evaluate from instructions and new clarifications alone. Candidates
        # cannot authorize themselves, each other or a dependent read.
        scope = replace(turn, receipts=(), pending=(), retained=())
        call = evidence.receipt.call
        tool = self._tools[call.name]
        try:
            return (
                tool.authorize(deepcopy(scope), deepcopy(call)) is True
                and self._current(turn.revision)
                and tool.reuse(deepcopy(scope), deepcopy(evidence)) is True
            )
        except (Exception, asyncio.CancelledError):  # noqa: BLE001
            return False

    def _recover(self, turn: Turn) -> Turn | None:
        candidates, self._candidates = self._candidates, ()
        accepted = []
        decisions = []
        for item in candidates:
            approved = self._may_reuse(turn, item)
            if not self._current(turn.revision):
                return None
            decisions.append((item.receipt.call_id, approved))
            if approved:
                accepted.append(item)
        for source, approved in decisions:
            kind = "evidence.reused" if approved else "evidence.rejected"
            self._input_seq = self._log(kind, source).seq
        self._retained = tuple(accepted)
        return replace(turn, retained=self._retained, input_seq=self._input_seq)

    def _check_evidence(self, turn: Turn) -> bool:
        if not self._valid(turn):
            return False
        if turn.write and not self._binding.current(turn.write):
            self._invalidated = "WRITE_UNCONFIRMED"
            return False
        for item in turn.retained:
            approved = self._may_reuse(turn, item)
            if not self._current(turn.revision):
                return False
            if not approved:
                # Subsequent reads may already depend on this observation.
                # Without dependency declarations we cannot safely prune them.
                self._invalidated = "EVIDENCE_INVALIDATED"
                self._retained = ()
                self._log("evidence.invalidated", item.receipt.call_id)
                return False
        return self._valid(turn)

    async def _generate(self, turn):
        if not self._check_evidence(turn):
            return
        # Model-only metadata must never feed back into authorization or verification.
        view = replace(deepcopy(turn), incomplete=self._feedback)
        self._feedback = None
        if self._progress is not None:
            scope = self._progress(deepcopy(turn))
            if scope is not None:
                view = replace(view, progress=scope.states(deepcopy(turn)))
            if not self._check_evidence(turn):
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

    async def _read(self, work, deadline):
        turn, call = work.turn, work.call
        tool = self._tools.get(call.name)
        if not self._check_evidence(turn) or self._loop.time() >= deadline:
            return
        if not tool or tool.authorize(deepcopy(turn), deepcopy(call)) is not True:
            return Receipt(work.id, call, error="DENIED")
        key = read_key(tool, turn, call)
        # No suspension between the final revision check and adapter entry.
        if not self._check_evidence(turn) or self._loop.time() >= deadline:
            return
        if key is not None:
            # Only suppress a result already visible to this inference. A pending,
            # rejected or failed call is never proof of a reusable result.
            for receipt in (*turn.receipts, *(e.receipt for e in turn.retained)):
                if (
                    receipt.error is None
                    and self._read_keys.get(receipt.call_id) == key
                ):
                    return Receipt(work.id, call, error="DUPLICATE")
            self._read_keys[work.id] = key
        self._log("tool.started", work.id, call.name)
        value = await tool.execute(deepcopy(call))
        return Receipt(work.id, call, json.loads(freeze(value)))

    def _launch(self, turn, work=None):
        source = work.id if work else turn.inference_id
        kind = "tool" if work else "inference"
        deadline = (
            self._loop.time() + self._limits.read_timeout_s
            if work
            else self._active.deadline
        )

        async def worker():
            result = (
                await self._read(work, deadline) if work else await self._generate(turn)
            )
            if self._loop.time() >= deadline:
                raise TimeoutError
            return result

        def expire():
            # Logical timeout and physical retirement are different events. A
            # slow or failing finally block must not swallow the timeout.
            if not task.done():
                self._post("timeout", turn.revision, source)
                task.cancel()

        def ended(task):
            # A task cancelled before entering its coroutine also frees its slot.
            timer.cancel()
            error = asyncio.CancelledError() if task.cancelled() else task.exception()
            if error is None:
                value = task.result()
                outcome = "completed"
                if work:
                    if value is None:
                        outcome = "discarded"
                    elif value.error:
                        outcome = value.error.lower()
            else:
                outcome = "timeout" if isinstance(error, TimeoutError) else "failed"
                value = (
                    Receipt(source, work.call, error=outcome.upper()) if work else None
                )
            self._post(f"{kind}.{outcome}", turn.revision, source, value)

        task = asyncio.create_task(worker(), name=source)
        self._running[source] = task
        timer = self._loop.call_at(deadline, expire)
        task.add_done_callback(ended)

    def _dispatch(self):
        while (
            self._ready
            and len(self._running) - int(self._active is not None) < self._slots
        ):
            work = self._ready.popleft()
            self._credits.release()
            if self._current(work.turn.revision):
                self._launch(work.turn, work)

    def _infer(self):
        self._cancel_prefill()
        self._warm_from = self._warm_until = len(self._receipts)
        turn = Turn(
            self._revision,
            f"m{self._requests + 1}",
            self._input_seq,
            (*self._instructions, *(q.reply for q in self._clarifications)),
            tuple(self._receipts),
            tuple(self._pending.values()),
            tuple(self._clarifications),
            tuple(self._instructions[1:]),
            self._retained,
            self._write,
        )
        if self._candidates:
            turn = self._recover(turn)
            if turn is None:
                return
        elif not self._check_evidence(turn):
            return
        self._requests += 1
        self._consumed = self._input_seq
        self._active = _Stream(turn, self._loop.time() + self._limits.model_timeout_s)
        self._log("inference.started", turn.inference_id, str(turn.input_seq))
        self._launch(turn)

    def _propose(self, frame):
        stream = self._active
        if stream.finish or stream.question or stream.write:
            return "FRAME_AFTER_TERMINAL"
        if isinstance(frame, ToolCall):
            key = (frame.name, freeze(frame.arguments))
            tool = self._tools.get(frame.name)
            if key in stream.calls and not (tool and tool.allow_repeated is True):
                return "DUPLICATE_CALL"
            if self._calls >= self._limits.max_tools:
                return "TOOL_LIMIT"
            self._calls += 1
            stream.calls.add(key)
            stream.call_count += 1
            source = f"{stream.turn.inference_id}.t{stream.call_count}"
            if self._action and frame.name == self._action.name:
                self._credits.release()
                if self._revision != 1:
                    return "WRITE_REVOKED"
                if self._write:
                    return "WRITE_ALREADY_REQUESTED"
                if stream.call_count != 1 or frame.arguments or stream.text:
                    return "INVALID_WRITE"
                stream.write = Pending(source, frame)
                self._log("write.proposed", source)
                return None
            self._pending[source] = Pending(source, frame)
            self._ready.append(_Read(stream.turn, source, frame))
            self._log("tool.proposed", source, frame.name)
            return None
        self._credits.release()
        if isinstance(frame, Text):
            if frame.question and stream.text:
                # A question is public. Do not attach buffered answer drafts.
                return "INVALID_QUESTION"
            stream.text += frame.text
            if len(stream.text) > 65536:
                return "TEXT_LIMIT"
            stream.question = frame.question
        elif isinstance(frame, Finish):
            stream.finish = True
            self._log("finish.proposed", stream.turn.inference_id)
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
        if self._binding and (not self._write or reason in ("CANCELLED", "DEADLINE")):
            self._withdraw()
        if self._withdrawal_failed and reason != "CANCELLED":
            reason, text = "WRITE_WITHDRAWAL_FAILED", None
        if text is None:
            self._retained = ()
            if (
                self._write
                and not self._write.residual
                and self._binding.residual(self._write)
            ):
                self._write = replace(self._write, residual=True)
        status = (
            "COMPLETED"
            if text is not None
            else "CANCELLED"
            if reason == "CANCELLED"
            else "BLOCKED"
        )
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
            self._retained,
            self._write,
        )

    def _withdraw(self):
        if not self._binding or self._binding.withdrawn:
            return
        if not self._binding.withdraw():
            self._withdrawal_failed = True
            self._log("write.withdrawal_failed")
        elif self._write and self._write.state == "APPLIED":
            self._write = replace(self._write, residual=True)

    def _commit(self, stream):
        """A write is the sole frame in a clean stream. Never run it as a read."""
        proposal, turn = stream.write, stream.turn
        if self._input_seq != turn.input_seq or self._pending:
            self._log("write.stale", proposal.call_id)
            return None
        try:
            approved = (
                self._action.authorize(deepcopy(turn), deepcopy(proposal.call)) is True
            )
        except (Exception, asyncio.CancelledError):  # noqa: BLE001
            approved = False
        if not self._check_evidence(turn):
            return None
        if not approved:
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

    def _take_write_result(self):
        self._write = (
            self._binding.uncertain(self._write)
            if self._settling.cancelled()
            else self._settling.result()
        )
        self._settling = None
        if self._binding.withdrawn and self._write.state == "APPLIED":
            self._write = replace(self._write, residual=True)
        outcome = self._write
        self._input_seq = self._log(
            "write.resolved", outcome.call_id, outcome.state, revision=outcome.revision
        ).seq

    async def _end_check(self):
        if self._settling:
            self._withdraw()
            self._settling.cancel()
            try:
                await asyncio.gather(self._settling, return_exceptions=True)
            finally:
                self._take_write_result()

    def _resolved(self):
        self._take_write_result()
        outcome = self._write
        if self._cancelled:
            return self._terminal("CANCELLED")
        if outcome.revision != self._revision:
            return self._terminal("WRITE_SUPERSEDED")
        if outcome.state != "APPLIED" or outcome.residual:
            return self._terminal("WRITE_UNCONFIRMED")
        return None

    def _eos(self, stream):
        if stream.write:
            return self._commit(stream)
        if not (stream.finish or stream.question):
            return None
        turn = stream.turn
        if self._input_seq != turn.input_seq or self._pending:
            self._log("finish.stale", turn.inference_id)
            return None
        if not stream.text.strip():
            return self._terminal("EMPTY_TEXT")
        if not self._check_evidence(turn):
            return None
        if stream.question:
            self._question = self._log("question", turn.inference_id, stream.text)
            return None
        if self._binding and self._revision == 1 and not self._write:
            return self._terminal("WRITE_REQUIRED")
        try:
            verdict = self._verify(deepcopy(turn), stream.text)
        except (Exception, asyncio.CancelledError):  # noqa: BLE001
            verdict = False
        if not self._check_evidence(turn):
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

    def _apply(self, item):
        _, _, kind, rev, source, value = item
        if kind == "cancel":
            return None if self._settling else self._terminal("CANCELLED")
        if kind == "write.result":
            return self._resolved()
        if kind.startswith("user."):
            if rev != self._revision:
                return None
            if kind in ("user.revision", "user.amendment"):
                for task in self._running.values():
                    task.cancel()
                if self._write and not self._settling:
                    return self._terminal("WRITE_SUPERSEDED")
            self._input_seq = value
            return None
        if kind == "proposal":
            if (
                not self._active
                or rev != self._revision
                or source != self._active.turn.inference_id
            ):
                self._credits.release()
                return None
            # Dropping a late suffix can turn an invalid stream into an
            # apparently clean FINISH when the worker has already exited.
            if self._loop.time() >= self._active.deadline:
                self._credits.release()
                self._log("inference.timeout", source)
                return self._terminal("INFERENCE_TIMEOUT")
            if reason := self._propose(value):
                return self._terminal(reason)
            return None
        if kind == "timeout":
            if rev != self._revision or source not in self._running:
                return None
            if self._active and source == self._active.turn.inference_id:
                self._log("inference.timeout", source)
                return self._terminal("INFERENCE_TIMEOUT")
            if pending := self._pending.pop(source, None):
                self._receipts.append(Receipt(source, pending.call, error="TIMEOUT"))
                self._input_seq = self._log("tool.timeout", source).seq
            return None
        if self._running.pop(source, None) is None:
            return None
        if kind.startswith("inference."):
            stream, self._active = self._active, None
            if rev != self._revision:
                self._log("inference.discarded", source, revision=rev)
                return None
            self._log(kind, source)
            if kind != "inference.completed":
                return self._terminal(kind.upper().replace(".", "_"))
            return self._eos(stream)
        pending = self._pending.pop(source, None)
        if pending is None:
            # A revision or timeout has already closed this logical call.
            self._log("tool.retired", source, revision=rev)
            return None
        if rev != self._revision or value is None:
            self._log("tool.discarded", source, revision=rev)
            return None
        self._receipts.append(value)
        self._input_seq = self._log(kind, source).seq
        return None

    async def _can_use_partial(self):
        # A pending snapshot can launch more reads, but can never commit a
        # finish, question or write. Reserve one request for a settled snapshot.
        if (
            not self._partial
            or self._requests + 1 >= self._limits.max_requests
            or self._calls >= self._limits.max_tools
        ):
            return False
        # Let reads dispatched at EOS enter their adapters. A synchronous
        # denial/result may still be waiting for its done callback.
        await asyncio.sleep(0)
        workers = [t for k, t in self._running.items() if k in self._pending]
        return bool(workers) and not any(t.done() for t in workers)

    async def _drive(self):
        partial_at = None
        while self._loop.time() < self._deadline:
            if self._withdrawal_failed and not self._settling:
                return self._terminal(
                    "CANCELLED" if self._cancelled else "WRITE_WITHDRAWAL_FAILED"
                )
            if self._invalidated:
                return self._terminal(self._invalidated)
            self._dispatch()
            if self._queue.empty():
                wake_at = self._deadline
                if self._active is None and not self._question and not self._settling:
                    fresh = self._input_seq > self._consumed
                    ready = fresh and not self._pending
                    if fresh and self._pending:
                        partial = await self._can_use_partial()
                        if not self._queue.empty():
                            continue
                        if partial:
                            # Bound the delay from the first eligible snapshot.
                            # More receipts do not restart the timer.
                            now = self._loop.time()
                            if partial_at is None:
                                partial_at = now + self._partial_grace
                            ready = now >= partial_at
                            if not ready:
                                wake_at = min(wake_at, partial_at)
                    if ready:
                        if self._requests >= self._limits.max_requests:
                            return self._terminal("INFERENCE_LIMIT")
                        partial_at = None
                        self._infer()
                        if not self._active:
                            continue
                    elif not self._pending:
                        return self._terminal("NO_PROGRESS")
                    elif self._warmer and fresh and wake_at == self._deadline:
                        self._offer_prefill()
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
                try:
                    async with asyncio.timeout_at(wake_at):
                        item = await self._queue.get()
                except TimeoutError:
                    if wake_at < self._deadline and self._loop.time() < self._deadline:
                        self._log("idle.end", detail="partial", revision=rev)
                        continue
                    self._log(phase + ".end", detail="deadline", revision=rev)
                    break
                except asyncio.CancelledError:
                    self._log(phase + ".end", detail="cancelled", revision=rev)
                    raise
                self._log(phase + ".end", detail=item.kind, revision=rev)
            else:
                item = self._queue.get_nowait()
            if self._loop.time() >= self._deadline:
                break
            if result := self._apply(item):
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
        if (
            type(timeout) not in (int, float)
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError("positive finite deadline required")
        self._message(message)
        self._loop = asyncio.get_running_loop()
        self._deadline = self._loop.time() + timeout
        if self._action:
            self._binding = Binding(self._action, int(timeout * 1e9))
        self._instructions.append(message)
        self._user("user.message")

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
            if self._settling:
                await self._end_check()
            self._closed = True
            self._changed.set()
            tasks = tuple(self._running.values())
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
