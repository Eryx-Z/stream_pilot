"""Run offline with uv run --frozen python examples/partial_reads.py."""

import asyncio

from streampilot import (
    Agent,
    Finish,
    ProposalProtocol,
    ReadTool,
    Text,
    ToolCall,
    Turn,
    Wait,
)


async def model(turn: Turn):
    """A local model stand-in. Only the lookup knows which file to inspect."""
    facts = {r.call.name: r.value for r in turn.receipts if not r.error}
    if not turn.receipts:
        yield ToolCall("locate")  # A
        yield ToolCall("tests")  # B
    elif (
        "locate" in facts
        and "line" not in facts
        and not any(p.call.name == "line" for p in turn.pending)
    ):
        yield ToolCall("line", {"path": facts["locate"]})  # C depends on A
    elif turn.pending:
        yield Wait()
    else:
        yield Text(f"{facts['locate']}:{facts['line']} · {facts['tests']}")
        yield Finish()


def authorize(turn: Turn, call: ToolCall) -> bool:
    if call.name != "line":
        return not call.arguments
    return any(
        r.call.name == "locate" and not r.error and call.arguments == {"path": r.value}
        for r in turn.receipts
    )


def verify(turn: Turn, text: str) -> bool:
    facts = {r.call.name: r.value for r in turn.receipts if not r.error}
    return (
        facts == {"locate": "app.py", "line": 42, "tests": "passed"}
        and text == "app.py:42 · passed"
    )


async def main():
    # Keep B open until C finishes. No timing assumptions or model server needed.
    tests_started = asyncio.Event()
    release_tests = asyncio.Event()

    async def read(call: ToolCall):
        if call.name == "locate":
            await tests_started.wait()
            return "app.py"
        if call.name == "tests":
            tests_started.set()
            await release_tests.wait()
            return "passed"
        return {"app.py": 42}[call.arguments["path"]]

    tool = ReadTool(read, authorize=authorize)
    agent = Agent(
        model,
        {name: tool for name in ("locate", "tests", "line")},
        protocol=ProposalProtocol(),
        partial_reads=True,
        verify=verify,
    )
    async with agent.start(
        "Find the definition and check the tests.", timeout=3
    ) as session:
        line_id = None
        async for event in session.events():
            if event.kind in {
                "inference.started",
                "reads.pending",
                "tool.started",
                "tool.completed",
            }:
                print(event.kind, event.source, event.detail)
            if event.kind == "tool.started" and event.detail == "line":
                line_id = event.source
            if event.kind == "tool.completed" and event.source == line_id:
                release_tests.set()
        result = await session.result()
    if result.status != "COMPLETED":
        raise RuntimeError(result.reason)
    print(result.status, result.text)


if __name__ == "__main__":
    asyncio.run(main())
