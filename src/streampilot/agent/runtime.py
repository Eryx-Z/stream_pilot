"""Single-loop, single-run agent. Only the owner consumes proposals and commits answers."""

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace
from time import monotonic_ns

from streampilot.execution.limits import Limits, valid_timeout

from ._callbacks import require_sync
from ._history import History, Snapshot, capture_call
from ._lifecycle import Lifecycle, terminal_kind
from .progress import ReadKey, TaskProgress, read_key
from .protocol import (
    TOOL_OUTCOMES,
    Event,
    Finish,
    Incomplete,
    ModelAdapter,
    ObservedAdapter,
    ReadTool,
    Receipt,
    Result,
    Text,
    ToolCall,
    Turn,
    WriteOutcome,
    checked,
    detach,
    freeze,
)
from .writes import Binding, WriteTool


@dataclass(slots=True)
class _Call:
    call_id: str
    call: ToolCall
    key: ReadKey | None = None


@dataclass
class _Stream:
    turn: Snapshot
    deadline: float
    text: str = ""
    terminal: Text | Finish | _Call | None = None
    calls: set[tuple[str, str]] = field(default_factory=set)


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
        limits: Limits | None = None,
    ):
        if any(type(i) is not int or i < 1 for i in (capacity, concurrency)):
            raise ValueError("positive capacity and concurrency required")
        require_sync(verify, "verify callback")
        if progress is not None:
            require_sync(progress, "progress callback")
        self._model, self._verify, self._tools = model, verify, dict(tools)
        if not all(isinstance(tool, ReadTool) for tool in self._tools.values()):
            raise TypeError("only registered ReadTool adapters are supported")
        if write is not None and (
            type(write) is not WriteTool or write.name in self._tools
        ):
            raise ValueError("a dedicated write needs a distinct name")
        self._progress = progress
        self._action = write
        self._binding: Binding | None = None
        self._write: WriteOutcome | None = None
        self._settling: asyncio.Task | None = None
        self._handing_off = False
        self._write_error: str | None = None
        self._limits = limits if limits is not None else Limits()
        self._slots = concurrency
        # Proposals retain a credit until dispatched or discarded. Controls and
        # one completion per worker never compete for these credits.
        self._credits = asyncio.Semaphore(capacity)
        self._queue = asyncio.Queue()
        self._loop = None
        self._closed = False
        self._state = Lifecycle()
        self._history = History()
        self._active: _Stream | None = None
        self._ready: deque[tuple[Snapshot, _Call]] = deque()
        self._pending: dict[str, _Call] = {}
        self._running: dict[str, asyncio.Task] = {}
        self._retiring: set[asyncio.Task] = set()
        self._observer_task: asyncio.Task | None = None
        self._events: list[Event] = []
        self._changed = asyncio.Event()

    def _log(self, kind, source="", detail="", *, revision=None):
        event = Event(
            len(self._events) + 1,
            monotonic_ns(),
            kind,
            revision or self._state.event_revision(kind),
            source,
            detail,
        )
        self._state.advance(event)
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
        self._queue.put_nowait((kind, rev, source, value))

    def _control(self):
        if (
            self._handing_off
            or self._loop is not asyncio.get_running_loop()
            or not self._current(self._state.revision)
        ):
            raise RuntimeError("run is not active on this event loop")

    def _user(self, kind):
        self._log(kind, "user")
        # User input has already taken effect. Only wake a waiting driver.
        if kind != "user.message" and self._queue.empty():
            self._post(kind, self._state.revision, "user")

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
        previous = self._state.revision
        self._history.edit(message, replace=replace)
        self._user("user.revision" if replace else "user.amendment")
        self._cancel_observer()
        self._withdraw()
        self._discard_pending("REVISION", previous)
        for task in self._running.values():
            task.cancel()
        # Release the inference slot now. Reads count until the adapter exits.
        if self._active:
            turn = self._active.turn
            self._active = None
            task = self._running.pop(turn.inference_id)
            self._track_cleanup(task)
            self._log("inference.discarded", turn.inference_id, revision=turn.revision)
        return self._state.revision

    def _track_cleanup(self, task):
        self._retiring.add(task)
        task.add_done_callback(self._retiring.discard)

    def _cancel_observer(self):
        if self._observer_task is not None:
            self._observer_task.cancel()
            self._observer_task = None

    def cancel(self) -> None:
        self._control()
        self._log("user.cancel", "user")
        self._cancel_observer()
        self._withdraw()
        if self._settling:
            self._settling.cancel()
        self._post("cancel", self._state.revision, "user")

    def reply(self, question_seq: int, message: str) -> None:
        self._control()
        question = self._state.question
        if (
            type(question_seq) is not int
            or not question
            or question_seq != question.seq
        ):
            raise ValueError("question is no longer open")
        self._message(message)
        self._history.reply(question, message)
        self._user("user.reply")

    def _current(self, revision):
        return (
            not self._state.cancelled
            and not self._closed
            and self._state.revision == revision
            and self._loop.time() < self._deadline
        )

    def _valid(self, turn):
        if self._write_error or not self._current(turn.revision):
            return False
        stream = self._active
        if not stream or stream.turn is not turn or self._loop.time() < stream.deadline:
            return True
        # A model that exited on time may still have its EOF queued behind
        # dispatched reads. Those reads keep their own deadlines.
        task = self._running.get(turn.inference_id)
        return (
            task is not None
            and task.done()
            and not task.cancelled()
            and task.exception() is None
        )

    def _check_turn(self, turn: Snapshot) -> bool:
        if turn.write and self._valid(turn) and not self._binding.current(turn.write):
            self._write_error = "WRITE_UNCONFIRMED"
        # Journal access can consume the rest of the deadline.
        return self._valid(turn)

    async def _generate(self, turn):
        if not self._check_turn(turn):
            return
        # Model-only metadata must never feed back into authorization or verification.
        view = turn.view(incomplete=self._history.take_feedback())
        if self._progress is not None:
            scope = self._progress(turn.view())
            if scope is not None:
                view = replace(view, progress=scope.states(turn.view()))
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

    async def _read(self, turn: Snapshot, work: _Call, deadline: float):
        call = work.call
        tool = self._tools.get(call.name)
        if not self._check_turn(turn) or self._loop.time() >= deadline:
            return "discarded", None
        if not tool:
            return "denied", None
        copy_call = capture_call(call)
        if tool.authorize(turn.view(), copy_call()) is not True:
            return "denied", None
        key = None
        if tool.deduplicate is not None and not tool.allow_repeated:
            key = read_key(call, tool.deduplicate(turn.view(), copy_call()))
        # Only successes visible at inference start may suppress a new read.
        duplicate = key is not None and key in turn.read_keys
        request = None if duplicate else copy_call()
        # No suspension between the final revision check and adapter entry.
        if not self._check_turn(turn) or self._loop.time() >= deadline:
            return "discarded", None
        if request is None:
            return "duplicate", None
        work.key = key
        self._log("tool.started", work.call_id, call.name)
        value = await tool.execute(request)
        return "completed", detach(value)

    def _launch(self, turn, work=None):
        if work:
            source, kind = work.call_id, "tool"
            deadline = self._loop.time() + self._limits.read_timeout_s
        else:
            source, kind = turn.inference_id, "inference"
            deadline = self._active.deadline

        async def worker():
            # Eager task factories can enter here before create_task returns.
            # Controls invoked by callbacks must see a registered worker.
            if source not in self._running:
                await asyncio.sleep(0)
            if work:
                result = await self._read(turn, work, deadline)
            else:
                await self._generate(turn)
                result = "completed", None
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
                outcome, value = task.result()
            except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001
                outcome = "timeout" if isinstance(error, TimeoutError) else "failed"
                value = None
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
            self._launch(turn, work)

    def _infer(self):
        if self._state.input_seq is None:
            return self._terminal("NO_PROGRESS")
        if self._state.requests >= self._limits.max_requests:
            return self._terminal("INFERENCE_LIMIT")
        turn = self._history.snapshot(
            self._state.revision,
            self._state.next_inference,
            self._state.input_seq,
            self._write,
        )
        if not self._check_turn(turn):
            return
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

    def _propose_call(self, stream, frame):
        key = (frame.name, freeze(frame.arguments))
        tool = self._tools.get(frame.name)
        if key in stream.calls and not (tool and tool.allow_repeated is True):
            return self._terminal("DUPLICATE_CALL")
        if self._state.calls >= self._limits.max_tools:
            return self._terminal("TOOL_LIMIT")
        stream.calls.add(key)
        source = self._state.next_call
        proposal = _Call(source, frame)
        if self._action and frame.name == self._action.name:
            self._credits.release()
            if self._state.revision != 1:
                return self._terminal("WRITE_REVOKED")
            if self._write:
                return self._terminal("WRITE_ALREADY_REQUESTED")
            if self._state.call_index or frame.arguments or stream.text:
                return self._terminal("INVALID_WRITE")
            stream.terminal = proposal
            self._log("write.proposed", source)
            return None
        self._pending[source] = proposal
        self._ready.append((stream.turn, proposal))
        self._log("tool.proposed", source, frame.name)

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
        if self._state.cancelled:
            reason, text = "CANCELLED", None
        if not self._write or reason in ("CANCELLED", "DEADLINE"):
            self._withdraw()
        if self._write_error == "WRITE_WITHDRAWAL_FAILED" and reason != "CANCELLED":
            reason, text = self._write_error, None
        if text is None and self._write and self._binding.residual(self._write):
            self._write = replace(self._write, residual=True)
        kind = terminal_kind(reason)
        self._discard_pending(reason, self._state.revision)
        self._log(kind, detail=reason)
        return Result(
            kind.removeprefix("run.").upper(),
            reason,
            self._state.revision,
            text,
            self._history.final_receipts(),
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
            return check(turn.view(), deepcopy(candidate))
        except (Exception, asyncio.CancelledError):  # noqa: BLE001
            return False

    def _commit(self, stream, proposal: _Call):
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

    def _take_write_result(self) -> None:
        outcome = (
            self._binding.uncertain(self._write)
            if self._settling.cancelled()
            else self._settling.result()
        )
        self._settling = None
        self._write = outcome
        self._log(
            "write.resolved", outcome.call_id, outcome.state, revision=outcome.revision
        )
        if outcome.state != "APPLIED" or outcome.residual:
            self._write_error = self._write_error or "WRITE_UNCONFIRMED"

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
        if self._state.input_seq is not None or self._pending:
            self._log("finish.stale", turn.inference_id)
            return
        if isinstance(terminal, _Call):
            return self._commit(stream, terminal)
        if not stream.text.strip():
            return self._terminal("EMPTY_TEXT")
        if not self._check_turn(turn):
            return None
        if isinstance(terminal, Text):
            self._log("question", turn.inference_id, stream.text)
            return None
        return self._finish(turn, stream.text)

    def _finish(self, turn, text):
        if self._binding and turn.revision == 1 and not self._write:
            return self._terminal("WRITE_REQUIRED")
        verdict = self._decide(self._verify, turn, text)
        if not self._check_turn(turn):
            return None
        if verdict is True:
            return self._terminal("VERIFIED", text)
        if type(verdict) is Incomplete and self._history.report(verdict):
            self._log("finish.incomplete", turn.inference_id)
            return None
        return self._terminal("FINISH_REJECTED")

    def _apply(self, kind, rev, source, value):
        if kind == "write.result":
            return self._take_write_result()
        if source == "user" or self._state.cancelled:
            return
        # Edits detach the old inference before any queued frame or EOF.
        if kind == "proposal":
            if source not in self._running:
                self._credits.release()
                return
            if self._loop.time() < self._active.deadline:
                return self._propose(value)
            # A late suffix invalidates even an already queued clean EOF.
            self._credits.release()
            kind = "timeout"
        # A logical timeout leaves the physical slot occupied until completion.
        if kind != "timeout" and self._running.pop(source, None) is None:
            return
        stream = self._active
        if stream and stream.turn.inference_id == source:
            self._active = None
            if kind == "timeout":
                kind = "inference.timeout"
            self._log(kind, source)
            if kind == "inference.completed":
                return self._eos(stream)
            return self._terminal(kind.upper().replace(".", "_"))
        self._apply_read(kind, source, rev, value)

    def _apply_read(self, kind, source, revision, value):
        work = self._pending.pop(source, None)
        if work is None:
            if kind != "timeout":
                self._log("tool.retired", source, revision=revision)
            return
        if kind == "timeout":
            kind = "tool.timeout"
        if kind in TOOL_OUTCOMES:
            outcome = kind.removeprefix("tool.")
            error = None if outcome == "completed" else outcome.upper()
            self._history.accept(Receipt(source, work.call, value, error), work.key)
        self._log(kind, source, revision=revision)

    async def _wait(self):
        if not self._queue.empty():
            return self._queue.get_nowait()
        sources = list(self._running)
        if self._settling:
            sources.append(self._write.call_id)
        if self._state.question:
            sources.append(f"question:{self._state.question.seq}")
        phase = "park" if self._active else "idle"
        start = self._log(phase + ".start", detail=",".join(sources))
        reason = "cancelled"
        try:
            async with asyncio.timeout_at(self._deadline):
                item = await self._queue.get()
            reason = item[0]
            return item
        except TimeoutError:
            reason = "deadline"
        finally:
            self._log(phase + ".end", detail=reason, revision=start.revision)

    async def _observe(self, model: ObservedAdapter, revision: int, start: int):
        # As with workers, register the task before an eager callback can run.
        if self._observer_task is None:
            await asyncio.sleep(0)
        receipts = self._history.batch(start)
        if self._current(revision):
            await model.on_read_wait(receipts)

    async def _drive(self):
        start = 0
        observer = self._model if isinstance(self._model, ObservedAdapter) else None
        while self._loop.time() < self._deadline:
            if not self._settling:
                if self._state.cancelled:
                    return self._terminal("CANCELLED")
                if self._write and self._write.revision != self._state.revision:
                    return self._terminal("WRITE_SUPERSEDED")
                if self._write_error:
                    return self._terminal(self._write_error)
            self._dispatch()
            idle = self._queue.empty() and not (
                self._active or self._state.question or self._settling
            )
            if idle and not self._pending:
                self._cancel_observer()
                start = self._history.count
                result = self._infer()
                if self._state.requests >= self._limits.max_requests:
                    observer = None
            else:
                if (
                    idle
                    and observer is not None
                    and self._observer_task is None
                    and self._state.input_seq
                ):
                    self._observer_task = asyncio.create_task(
                        self._observe(observer, self._state.revision, start)
                    )
                    self._track_cleanup(self._observer_task)
                item = await self._wait()
                if item is None or self._loop.time() >= self._deadline:
                    break
                result = self._apply(*item)
            if result:
                return result

    async def run(self, message: str, *, timeout: float = 60) -> Result:
        """Run once. Park only with a live source and a finite wall deadline."""
        self._begin(message, timeout)
        return await self._serve()

    def _begin(self, message: str, timeout: float) -> None:
        # Session.start must accept controls before the first event loop tick.
        if self._loop is not None:
            raise RuntimeError("create a new AgentRuntime for a new run")
        if not valid_timeout(timeout):
            raise ValueError("positive finite deadline required")
        self._message(message)
        self._loop = asyncio.get_running_loop()
        self._deadline = self._loop.time() + timeout
        if self._action:
            # Scale with integers so a finite timeout cannot overflow to infinity.
            numerator, denominator = timeout.as_integer_ratio()
            self._binding = Binding(
                self._action, numerator * 1_000_000_000 // denominator
            )
        self._history.edit(message, replace=True)
        self._user("user.message")

    async def _serve(self) -> Result:
        try:
            try:
                result = await self._drive()
            finally:
                await self._end_check()
            return result or self._terminal("DEADLINE")
        except asyncio.CancelledError:
            self._terminal("CANCELLED")
            raise
        finally:
            self._closed = True
            self._changed.set()
            tasks = (*self._running.values(), *self._retiring)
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
