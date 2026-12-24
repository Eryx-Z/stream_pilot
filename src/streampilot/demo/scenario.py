"""One interactive, synthetic comparison. All task policy lives in this example."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import suppress
from dataclasses import asdict
from pathlib import Path

from streampilot import (
    Agent,
    Event,
    Finish,
    Incomplete,
    Limits,
    ProposalProtocol,
    ReadTool,
    Result,
    Text,
    ToolCall,
    Turn,
)
from streampilot.agent import Proposal

# Synthetic inputs only. The UI sends a structured pair, never a natural-language plan.
REPORTS = json.loads(
    Path(__file__).with_name("reports.json").read_text(encoding="utf-8")
)
READ_DELAY_S = 1.0
SESSION_TIMEOUT_S = 600


def _companies(turn: Turn) -> tuple[str, str]:
    first, second = json.loads(turn.messages[-1])
    return first, second


def _authorize(turn: Turn, call: ToolCall) -> bool:
    return call.name in _companies(turn) and not call.arguments


def _answer(companies: tuple[str, ...], revenues: dict) -> str:
    a, b = companies
    mean = (revenues[a] + revenues[b]) / 2
    return f"2025 年平均营收为 {mean:g} U。\n{a} {revenues[a]} U，{b} {revenues[b]} U。"


async def _model(turn: Turn) -> AsyncIterator[Proposal]:
    """A local deterministic model stub. Only use the model-visible receipts."""
    companies = _companies(turn)
    values = {
        r.call.name: r.value["revenue"]
        for r in (*turn.previous_receipts, *turn.receipts)
        if not r.error and isinstance(r.value, dict)
    }
    refresh = turn.incomplete.missing if turn.incomplete else ()
    missing = [name for name in companies if name not in values or name in refresh]
    if missing:
        for name in missing:
            yield ToolCall(name)
        return
    yield Text(_answer(companies, values))
    yield Finish()


def _verify(turn: Turn, text: str) -> bool | Incomplete:
    companies = _companies(turn)
    observed = {
        r.call.name: r.value
        for r in (*turn.previous_receipts, *turn.receipts)
        if not r.error
    }
    stale = tuple(c for c in companies if observed.get(c) != REPORTS[c])
    if stale:
        return Incomplete(stale)
    return text == _answer(companies, {c: observed[c]["revenue"] for c in companies})


class Comparison:
    """Own one Agent session and keep the slow read open for a human decision."""

    def __init__(self, pair: tuple[str, str]):
        self.pair = pair
        self._release = asyncio.Event()
        self._choice_visible = asyncio.Event()
        self.events: list[Event] = []
        self.phase = "running"
        self.result: Result | None = None
        tool = ReadTool(self._read, _authorize)
        agent = Agent(
            _model,
            {company: tool for company in REPORTS},
            protocol=ProposalProtocol(),
            verify=_verify,
            limits=Limits(read_timeout_s=SESSION_TIMEOUT_S + 5),
        )
        self.session = agent.start(json.dumps(pair), timeout=SESSION_TIMEOUT_S)
        self._watcher = asyncio.create_task(self._watch())

    async def _read(self, call: ToolCall) -> dict:
        if call.name == self.pair[1]:
            await self._release.wait()
        else:
            await asyncio.sleep(READ_DELAY_S)
        return REPORTS[call.name].copy()

    async def _watch(self) -> None:
        calls = {}
        async with self.session:
            async for event in self.session.events():
                self.events.append(event)
                if event.kind == "tool.started":
                    calls[event.source] = event.detail
                    if event.revision > 1:
                        self.phase = "running"
                        self._choice_visible.set()
                elif (
                    event.kind == "tool.completed"
                    and event.revision == 1
                    and calls[event.source] == self.pair[0]
                    and self.pair[1] in calls.values()
                ):
                    self.phase = "waiting"
            self.result = await self.session.result()
        self.phase = self.result.status.lower()
        self._choice_visible.set()

    async def decide(self, replacement: str | None) -> None:
        if self.phase != "waiting" or self._release.is_set():
            raise RuntimeError("当前没有等待选择的读取")
        # Wake the delayed read and invalidate its pending call in the same loop tick. No
        # worker can deliver a receipt between these two synchronous operations.
        self._release.set()
        if replacement is not None:
            self.session.amend(json.dumps((self.pair[0], replacement)))
        # Respond only once the live trace contains the revised read or the
        # terminal result. Otherwise the UI could redisplay the original goal.
        await self._choice_visible.wait()

    def snapshot(self) -> dict:
        if self.result is not None:
            result = asdict(self.result)
            events = result.pop("events")
        else:
            result = None
            events = [asdict(event) for event in self.events]
        return {"phase": self.phase, "events": events, "result": result}

    async def close(self) -> None:
        with suppress(RuntimeError):
            self.session.cancel()
        await self._watcher
