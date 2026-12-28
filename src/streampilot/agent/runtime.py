"""Single-loop, single-run agent. Only the owner consumes proposals and commits answers."""

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable, Coroutine, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace
from functools import partial

from streampilot.execution.limits import Limits, valid_timeout

from ._callbacks import require_sync
from ._history import History, Snapshot, capture_call
from ._lifecycle import EventLog, Lifecycle, terminal_kind
from ._workers import ProposalReady, WorkerExit, WorkerNotice, Workers, WorkerTimeout
from .progress import ReadKey, TaskProgress, call_key, read_key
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
    checked,
    detach,
    freeze,
)
from .writes import Binding, WriteTool, validate_write


@dataclass(frozen=True, slots=True)
class _Wakeup:
    """User control or write readback. The state is already held by the owner."""

    kind: str


type _Notice = WorkerNotice | _Wakeup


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
        validate_write(write, self._tools)
        self._progress = progress
        self._action = write
        self._binding: Binding | None = None
        self._limits = limits if limits is not None else Limits()
        self._workers = Workers(concurrency)
        # Proposals retain a credit until dispatched or discarded. Controls and
        # one completion per worker never compete for these credits.
        self._credits = asyncio.Semaphore(capacity)
        self._queue: asyncio.Queue[_Notice] = asyncio.Queue()
        self._loop = None
        self._state = Lifecycle()
        self._history = History()
        self._active: _Stream | None = None
        self._ready: deque[tuple[Snapshot, _Call]] = deque()
        self._pending: dict[str, _Call] = {}
        self._events = EventLog(self._state)

    async def listen(self) -> AsyncIterator[Event]:
        """Replay the trace then follow it live. No provisional answer is exposed."""
        async for event in self._events.listen():
            yield event

    def _post(self, notice: _Notice) -> None:
        self._queue.put_nowait(notice)

    def _control(self):
        if (
            (self._binding and self._binding.handing_off)
            or self._loop is not asyncio.get_running_loop()
            or not self._current(self._state.revision)
        ):
            raise RuntimeError("run is not active on this event loop")

    def _user(self, kind):
        self._events.record(kind, "user")
        # User input has already taken effect. Only wake a waiting driver.
        if kind != "user.message" and self._queue.empty():
            self._post(_Wakeup(kind))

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
        self._workers.cancel_observer()
        if self._binding:
            self._binding.withdraw()
        self._discard_pending("REVISION", previous)
        self._workers.supersede()
        if self._active:
            turn = self._active.turn
            self._active = None
            self._events.record(
                "inference.discarded", turn.inference_id, revision=turn.revision
            )
        return self._state.revision

    def cancel(self) -> None:
        self._control()
        self._events.record("user.cancel", "user")
        self._workers.cancel_observer()
        if self._binding:
            self._binding.withdraw(cancel_check=True)
        self._post(_Wakeup("cancel"))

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
            and not self._events.closed
            and self._state.revision == revision
            and self._loop.time() < self._deadline
        )

    def _valid(self, turn):
        if (self._binding and self._binding.error) or not self._current(turn.revision):
            return False
        stream = self._active
        if not stream or stream.turn is not turn or self._loop.time() < stream.deadline:
            return True
        # A model that exited on time may still have its EOF queued behind
        # dispatched reads. Those reads keep their own deadlines.
        return self._workers.inference_completed

    def _check_turn(self, turn: Snapshot) -> bool:
        if turn.write and self._valid(turn):
            self._binding.check_current(turn.write)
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
                self._post(ProposalReady(turn.revision, turn.inference_id, frame))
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
        self._events.record("tool.started", work.call_id, call.name)
        value = await tool.execute(request)
        return "completed", detach(value, sort_keys=False)

    def _dispatch(self):
        while self._ready and self._workers.can_read:
            turn, work = self._ready.popleft()
            self._credits.release()
            deadline = self._loop.time() + self._limits.read_timeout_s
            self._workers.launch(
                "tool",
                work.call_id,
                turn.revision,
                deadline,
                partial(self._read, turn, work, deadline),
                self._post,
            )

    def _infer(self):
        if self._state.input_seq is None:
            return self._terminal("NO_PROGRESS")
        if self._state.requests >= self._limits.max_requests:
            return self._terminal("INFERENCE_LIMIT")
        turn = self._history.snapshot(
            self._state.revision,
            self._state.next_inference,
            self._state.input_seq,
            self._binding.outcome if self._binding else None,
        )
        if not self._check_turn(turn):
            return
        self._active = _Stream(turn, self._loop.time() + self._limits.model_timeout_s)
        self._events.record("inference.started", turn.inference_id, str(turn.input_seq))
        self._workers.launch(
            "inference",
            turn.inference_id,
            turn.revision,
            self._active.deadline,
            partial(self._generate, turn),
            self._post,
        )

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
            self._events.record("finish.proposed", stream.turn.inference_id)
        stream.terminal = frame

    def _propose_call(self, stream, frame):
        key = call_key(frame)
        tool = self._tools.get(frame.name)
        if key in stream.calls and not (tool and tool.allow_repeated is True):
            return self._terminal("DUPLICATE_CALL")
        if self._state.calls >= self._limits.max_tools:
            return self._terminal("TOOL_LIMIT")
        stream.calls.add(key)
        source = self._state.next_call
        proposal = _Call(source, frame)
        if self._binding and frame.name == self._binding.tool.name:
            self._credits.release()
            reason = self._binding.proposal_error(
                self._state.revision,
                frame,
                first=not (self._state.call_index or stream.text),
            )
            if reason:
                return self._terminal(reason)
            stream.terminal = proposal
            self._events.record("write.proposed", source)
            return None
        self._pending[source] = proposal
        self._ready.append((stream.turn, proposal))
        self._events.record("tool.proposed", source, frame.name)

    def _discard_pending(self, reason, revision):
        # Close each logical call exactly once. Physical workers still occupy
        # their slots until their callbacks arrive.
        for source in self._pending:
            self._events.record("tool.discarded", source, reason, revision=revision)
        self._pending.clear()
        while self._ready:
            self._ready.popleft()
            self._credits.release()

    def _terminal(self, reason, text=None):
        if self._state.cancelled:
            reason, text = "CANCELLED", None
        if self._binding:
            reason = self._binding.finish(reason)
            if reason != "VERIFIED":
                text = None
        kind = terminal_kind(reason)
        self._discard_pending(reason, self._state.revision)
        self._events.record(kind, detail=reason)
        return Result(
            kind.removeprefix("run.").upper(),
            reason,
            self._state.revision,
            text,
            self._history.final_receipts(),
            self._events.snapshot(),
            self._binding.outcome if self._binding else None,
        )

    @staticmethod
    def _decide(check, turn, candidate):
        try:
            return check(turn.view(), deepcopy(candidate))
        except (Exception, asyncio.CancelledError):  # noqa: BLE001
            return False

    def _commit(self, stream, proposal: _Call):
        """A write is the sole frame in a clean stream. Never run it as a read."""
        turn = stream.turn
        approved = self._decide(self._binding.tool.authorize, turn, proposal.call)
        if not self._check_turn(turn):
            return None
        if approved is not True:
            return self._terminal("WRITE_DENIED")
        if self._loop.time() >= stream.deadline:
            return self._terminal("INFERENCE_TIMEOUT")
        notify = partial(self._post, _Wakeup("write.result"))
        if not self._binding.dispatch(proposal.call_id, notify):
            return self._terminal("WRITE_DENIED")

    def _eos(self, stream):
        turn, terminal = stream.turn, stream.terminal
        if terminal is None:
            return None
        if self._state.input_seq is not None or self._pending:
            self._events.record("finish.stale", turn.inference_id)
            return
        if isinstance(terminal, _Call):
            return self._commit(stream, terminal)
        if not stream.text.strip():
            return self._terminal("EMPTY_TEXT")
        if not self._check_turn(turn):
            return None
        if isinstance(terminal, Text):
            self._events.record("question", turn.inference_id, stream.text)
            return None
        return self._finish(turn, stream.text)

    def _finish(self, turn, text):
        if self._binding and self._binding.required(turn.revision):
            return self._terminal("WRITE_REQUIRED")
        verdict = self._decide(self._verify, turn, text)
        if not self._check_turn(turn):
            return None
        if verdict is True:
            return self._terminal("VERIFIED", text)
        if type(verdict) is Incomplete and self._history.report(
            verdict, self._limits.max_retries_per_missing_set
        ):
            self._events.record("finish.incomplete", turn.inference_id)
            return None
        return self._terminal("FINISH_REJECTED")

    def _apply(self, notice: _Notice):
        if isinstance(notice, _Wakeup):
            if notice.kind == "write.result":
                self._binding.resolve()
            return
        if self._state.cancelled:
            return
        if not self._workers.accept(notice):
            if isinstance(notice, ProposalReady):
                self._credits.release()
            return
        if isinstance(notice, ProposalReady):
            if self._loop.time() < self._active.deadline:
                return self._propose(notice.frame)
            # A late suffix invalidates even an already queued clean EOF.
            self._credits.release()
            notice = WorkerTimeout(notice.revision, notice.source)
        stream = self._active
        if stream and stream.turn.inference_id == notice.source:
            self._active = None
            kind = (
                "inference.timeout"
                if isinstance(notice, WorkerTimeout)
                else notice.kind
            )
            self._events.record(kind, notice.source)
            if kind == "inference.completed":
                return self._eos(stream)
            return self._terminal(kind.upper().replace(".", "_"))
        self._apply_read(notice)

    def _apply_read(self, notice: WorkerTimeout | WorkerExit):
        source, revision = notice.source, notice.revision
        work = self._pending.pop(source, None)
        if work is None:
            if isinstance(notice, WorkerExit):
                self._events.record("tool.retired", source, revision=revision)
            return
        if isinstance(notice, WorkerTimeout):
            kind, value = "tool.timeout", None
        else:
            kind, value = notice.kind, notice.value
        if kind in TOOL_OUTCOMES:
            outcome = kind.removeprefix("tool.")
            error = None if outcome == "completed" else outcome.upper()
            self._history.accept(Receipt(source, work.call, value, error), work.key)
        self._events.record(kind, source, revision=revision)

    async def _wait(self) -> _Notice | None:
        if not self._queue.empty():
            return self._queue.get_nowait()
        sources = self._workers.sources()
        if self._binding and (checking_id := self._binding.checking_id):
            sources.append(checking_id)
        if self._state.question:
            sources.append(f"question:{self._state.question.seq}")
        phase = "park" if self._active else "idle"
        start = self._events.record(phase + ".start", detail=",".join(sources))
        reason = "cancelled"
        try:
            async with asyncio.timeout_at(self._deadline):
                item = await self._queue.get()
            reason = item.kind
            return item
        except TimeoutError:
            reason = "deadline"
        finally:
            self._events.record(phase + ".end", detail=reason, revision=start.revision)

    async def _observe(self, model: ObservedAdapter, revision: int, start: int):
        receipts = self._history.batch(start)
        if self._current(revision):
            await model.on_read_wait(receipts)

    async def _drive(self):
        start = 0
        observer = self._model if isinstance(self._model, ObservedAdapter) else None
        while self._loop.time() < self._deadline:
            checking_id = self._binding and self._binding.checking_id
            if not checking_id:
                if self._state.cancelled:
                    return self._terminal("CANCELLED")
                if self._binding and (
                    reason := self._binding.block_reason(self._state.revision)
                ):
                    return self._terminal(reason)
            self._dispatch()
            idle = self._queue.empty() and not (
                self._active or self._state.question or checking_id
            )
            if idle and not self._pending:
                self._workers.cancel_observer()
                start = self._history.count
                result = self._infer()
                if self._state.requests >= self._limits.max_requests:
                    observer = None
            else:
                if idle and observer is not None and self._state.input_seq:
                    self._workers.observe_once(
                        partial(self._observe, observer, self._state.revision, start)
                    )
                item = await self._wait()
                if item is None or self._loop.time() >= self._deadline:
                    break
                result = self._apply(item)
            if result:
                return result

    async def run(self, message: str, *, timeout: float = 60) -> Result:
        """Run once. Park only with a live source and a finite wall deadline."""
        return await self._prepare(message, timeout)

    def _prepare(self, message: str, timeout: float) -> Coroutine[None, None, Result]:
        # Arm controls and claim the permit before a Session can be returned.
        if self._loop is not None:
            raise RuntimeError("create a new AgentRuntime for a new run")
        if not valid_timeout(timeout):
            raise ValueError("positive finite deadline required")
        self._message(message)
        self._loop = asyncio.get_running_loop()
        self._deadline = self._loop.time() + timeout
        if self._action:
            self._binding = Binding(
                self._action, timeout, self._events, self._state.revision
            )
        self._history.edit(message, replace=True)
        self._user("user.message")
        return self._serve()

    async def _serve(self) -> Result:
        try:
            try:
                result = await self._drive()
            finally:
                if self._binding:
                    await self._binding.close_check()
            return result or self._terminal("DEADLINE")
        except asyncio.CancelledError:
            self._terminal("CANCELLED")
            raise
        finally:
            self._events.close()
            await self._workers.aclose()


def _start_session_task(
    runtime: AgentRuntime, message: str, timeout: float
) -> asyncio.Task[Result]:
    # Only Session owns the task. Cancelling it before its first tick would
    # bypass cleanup, so callers cancel through the session's controls.
    return asyncio.create_task(runtime._prepare(message, timeout))
