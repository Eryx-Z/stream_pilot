"""Independent round-based schedulers for the read-only A/B/C/D comparison."""

import asyncio
import json
from contextlib import aclosing, nullcontext
from copy import deepcopy
from time import monotonic_ns

from stream_benchmark import LIMITS, TIMEOUT

from streampilot.agent import (
    Agent,
    Event,
    Finish,
    Receipt,
    Result,
    Text,
    ToolCall,
    Turn,
)
from streampilot.agent.protocol import freeze

POLICIES = ("A", "B", "C", "D")
SLOTS = 4


def _stream(iterator):
    return aclosing(iterator) if hasattr(iterator, "aclose") else nullcontext(iterator)


async def buffered(model, request):
    """Hold provider chunks until clean EOF, preserving each protocol's framing."""
    async with _stream(model(request)) as chunks:
        frames = [deepcopy(chunk) async for chunk in chunks]
    for frame in frames:
        yield frame


class _Rounds:
    """No AgentRuntime, event queue, streaming dispatch or pending inference."""

    def __init__(self, goal, generate, tools, verify, limits, slots):
        self.goal, self.generate, self.tools = goal, generate, tools
        self.verify, self.limits = verify, limits
        self.slots = asyncio.Semaphore(slots)
        self.events, self.receipts = [], []
        self.revision = 1
        self.calls = 0
        self.outstanding = {}
        self.replacement = None
        self.latest = self.log("user.message", "user")

    def log(self, kind, source="", detail=""):
        seq = len(self.events) + 1
        self.events.append(
            Event(seq, monotonic_ns(), kind, self.revision, source, detail)
        )
        return seq

    def end(self, reason, answer=None):
        for source in self.outstanding:
            self.log("tool.discarded", source, reason)
        status = "COMPLETED" if answer is not None else "BLOCKED"
        if reason == "CANCELLED":
            status = "CANCELLED"
        self.log(f"run.{status.lower()}", detail=reason)
        return Result(
            status,
            reason,
            self.revision,
            answer,
            tuple(self.receipts),
            tuple(self.events),
        )

    def accept_edit(self):
        """A conventional loop checks user input at each batch boundary."""
        if self.replacement is None:
            return False
        for source in self.outstanding:
            self.log("tool.discarded", source, "REVISION")
        self.outstanding.clear()
        self.receipts.clear()
        self.revision += 1
        self.goal, self.replacement = self.replacement, None
        self.latest = self.log("user.revision", "user")
        return True

    async def read(self, turn, source, call):
        async with self.slots:
            tool = self.tools.get(call.name)
            value, error = None, None
            try:
                async with asyncio.timeout(self.limits.read_timeout_s):
                    if (
                        not tool
                        or tool.authorize(deepcopy(turn), deepcopy(call)) is not True
                    ):
                        error = "DENIED"
                    else:
                        self.log("tool.started", source, call.name)
                        value = json.loads(freeze(await tool.execute(deepcopy(call))))
            except TimeoutError:
                error = "TIMEOUT"
            except Exception:  # noqa: BLE001 - adapter failures become receipts
                error = "FAILED"
            del self.outstanding[source]
            self.receipts.append(Receipt(source, call, value, error))
            self.latest = self.log("tool." + (error or "COMPLETED").lower(), source)

    async def run(self):
        for number in range(1, self.limits.max_requests + 1):
            self.accept_edit()
            source = f"m{number}"
            turn = Turn(
                self.revision,
                source,
                self.latest,
                (self.goal,),
                tuple(self.receipts),
                (),
                (),
            )
            self.log("inference.started", source, str(self.latest))
            calls = {}
            seen = set()
            text, finish, question = "", False, False
            try:
                async with (
                    asyncio.timeout(self.limits.model_timeout_s),
                    _stream(self.generate(turn)) as stream,
                ):
                    async for frame in stream:
                        if finish or question:
                            return self.end("FRAME_AFTER_TERMINAL")
                        if isinstance(frame, ToolCall):
                            key = frame.name, freeze(frame.arguments)
                            tool = self.tools.get(frame.name)
                            if key in seen and not (
                                tool and tool.allow_repeated is True
                            ):
                                return self.end("DUPLICATE_CALL")
                            if self.calls >= self.limits.max_tools:
                                return self.end("TOOL_LIMIT")
                            self.calls += 1
                            seen.add(key)
                            name = f"{source}.t{len(calls) + 1}"
                            calls[name] = self.outstanding[name] = frame
                            self.log("tool.proposed", name, frame.name)
                        elif isinstance(frame, Text):
                            if frame.question and text:
                                return self.end("INVALID_QUESTION")
                            text += frame.text
                            if len(text) > 65536:
                                return self.end("TEXT_LIMIT")
                            question = frame.question
                        elif isinstance(frame, Finish):
                            self.log("finish.proposed", source)
                            finish = True
            except TimeoutError:
                self.log("inference.timeout", source)
                return self.end("INFERENCE_TIMEOUT")
            except Exception:  # noqa: BLE001 - fail closed like AgentRuntime
                self.log("inference.failed", source)
                return self.end("INFERENCE_FAILED")
            self.log("inference.completed", source)
            if self.accept_edit():
                continue
            if calls:
                if finish or question:
                    self.log("finish.stale", source)
                # Keep the same receipt arrival order as the streaming arms.
                # A holds a single permit, B holds up to four.
                async with asyncio.TaskGroup() as group:
                    for name, call in calls.items():
                        group.create_task(self.read(turn, name, call))
                continue
            if not (finish or question):
                return self.end("NO_PROGRESS")
            if not text.strip():
                return self.end("EMPTY_TEXT")
            if question:
                self.log("question", source, text)
                self.log("user.cancel", "user")
                return self.end("CANCELLED")
            try:
                approved = self.verify(deepcopy(turn), text) is True
            except Exception:  # noqa: BLE001 - verifier failures cannot publish
                approved = False
            return (
                self.end("VERIFIED", text) if approved else self.end("FINISH_REJECTED")
            )
        return self.end("INFERENCE_LIMIT")


async def run_policy(
    policy,
    goal,
    model,
    tools,
    *,
    verify,
    protocol=None,
    instructions="",
    limits=LIMITS,
    timeout=TIMEOUT,
    revision=None,
    partial_grace_s=0,
):
    """All policies use Agent's catalog and the same selected model protocol."""
    if policy not in POLICIES:
        raise ValueError("unknown policy")
    streaming = policy in ("C", "D")
    agent = Agent(
        model if streaming else lambda request: buffered(model, request),
        tools,
        verify=verify,
        protocol=protocol,
        instructions=instructions,
        concurrency=SLOTS,
        limits=limits,
        wake_on_partial=policy == "D",
        partial_grace_s=partial_grace_s,
    )
    if streaming:
        async with agent.start(goal, timeout=timeout) as session:
            if revision:
                edit = asyncio.get_running_loop().call_later(
                    revision[0], session.revise, revision[1]
                )
            try:
                async for event in session.events():
                    if event.kind == "question":
                        session.cancel()
                        break
                return await session.result()
            finally:
                if revision:
                    edit.cancel()
    # Share the protocol adapter only. A and B never call Agent.start().
    rounds = _Rounds(
        goal, agent.adapter(), tools, verify, limits, 1 if policy == "A" else SLOTS
    )
    if revision:
        edit = asyncio.get_running_loop().call_later(
            revision[0], setattr, rounds, "replacement", revision[1]
        )
    try:
        async with asyncio.timeout(timeout):
            return await rounds.run()
    except TimeoutError:
        return rounds.end("DEADLINE")
    finally:
        if revision:
            edit.cancel()
