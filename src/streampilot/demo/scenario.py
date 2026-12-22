"""One interactive, synthetic comparison. All task policy lives in this example."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import suppress
from dataclasses import asdict

from streampilot import (
    Agent,
    Event,
    Finish,
    Limits,
    ProposalProtocol,
    ReadTool,
    Result,
    Text,
    ToolCall,
    Turn,
)
from streampilot.agent import Evidence, Proposal

GOAL = "计算 NVDA 和 AMD 的 2025 年平均营收。"
EDIT = "把 AMD 换成 Intel，其他条件不变。"
# Same synthetic 2025 figures as report-switch-01, in arbitrary units.
REPORTS = {
    "NVDA": {"revenue": 120, "version": "1"},
    "AMD": {"revenue": 80, "version": "1"},
    "Intel": {"revenue": 90, "version": "1"},
}
READ_DELAY_S = 1.0
SESSION_TIMEOUT_S = 600


def _companies(turn: Turn) -> tuple[str, ...]:
    return {(GOAL,): ("NVDA", "AMD"), (GOAL, EDIT): ("NVDA", "Intel")}.get(
        turn.messages, ()
    )


def _authorize(turn: Turn, call: ToolCall) -> bool:
    return call.name in _companies(turn) and not call.arguments


def _reuse(turn: Turn, evidence: Evidence) -> bool:
    # The runtime re-runs authorize before asking the app about data freshness.
    receipt = evidence.receipt
    return isinstance(receipt.value, dict) and (
        receipt.value.get("version") == REPORTS[receipt.call.name]["version"]
    )


def _answer(companies: tuple[str, ...], revenues: dict) -> str:
    a, b = companies
    mean = (revenues[a] + revenues[b]) / 2
    return f"2025 年平均营收为 {mean:g} U。\n{a} {revenues[a]} U，{b} {revenues[b]} U。"


async def _model(turn: Turn) -> AsyncIterator[Proposal]:
    """A local deterministic model stub. Only use the model-visible receipts."""
    companies = _companies(turn)
    values = {
        r.call.name: r.value["revenue"]
        for r in (*turn.receipts, *(item.receipt for item in turn.retained))
        if not r.error and isinstance(r.value, dict)
    }
    missing = [name for name in companies if name not in values]
    if missing:
        for name in missing:
            yield ToolCall(name)
        return
    yield Text(_answer(companies, values))
    yield Finish()


def _verify(turn: Turn, text: str) -> bool:
    companies = _companies(turn)
    sources = (*turn.receipts, *(item.receipt for item in turn.retained))
    return (
        len(sources) == len(companies) == 2
        and {r.call.name for r in sources} == set(companies)
        and all(not r.error and r.value == REPORTS[r.call.name] for r in sources)
        and text == _answer(companies, {c: REPORTS[c]["revenue"] for c in companies})
    )


class Comparison:
    """Own one Agent session and keep the slow read open for a human decision."""

    def __init__(self):
        self._release = asyncio.Event()
        self._choice_visible = asyncio.Event()
        self.events: list[Event] = []
        self.phase = "running"
        self.result: Result | None = None
        tool = ReadTool(self._read, _authorize, reuse=_reuse)
        agent = Agent(
            _model,
            {company: tool for company in REPORTS},
            protocol=ProposalProtocol(),
            verify=_verify,
            limits=Limits(read_timeout_s=SESSION_TIMEOUT_S + 5),
        )
        self.session = agent.start(GOAL, timeout=SESSION_TIMEOUT_S)
        self._watcher = asyncio.create_task(self._watch())

    async def _read(self, call: ToolCall) -> dict:
        if call.name == "AMD":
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
                    and calls[event.source] == "NVDA"
                    and "AMD" in calls.values()
                ):
                    self.phase = "waiting"
            self.result = await self.session.result()
        self.phase = self.result.status.lower()
        self._choice_visible.set()

    async def decide(self, *, amend: bool) -> None:
        if self.phase != "waiting" or self._release.is_set():
            raise RuntimeError("当前没有等待选择的读取")
        # Wake AMD and invalidate its pending call in the same loop tick. No
        # worker can deliver a receipt between these two synchronous operations.
        self._release.set()
        if amend:
            self.session.amend(EDIT)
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
