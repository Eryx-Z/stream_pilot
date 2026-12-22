"""Look up a key offline with uv run --frozen python examples/quickstart.py."""

import asyncio

from streampilot import Agent, Finish, ProposalProtocol, Text, ToolCall, Turn, read_tool

DIRECTORY = {"J-7": "雪松"}


async def lookup(*, key: str) -> str:
    return DIRECTORY[key]


def authorize(turn: Turn, call: ToolCall) -> bool:
    key = turn.messages[0]
    return key in DIRECTORY and call.arguments == {"key": key}


async def model(turn: Turn):
    """Offline stand-in. The user supplies a key and the tool supplies its value."""
    if not turn.receipts:
        yield ToolCall("lookup", {"key": turn.messages[0]})
        return
    receipt = turn.receipts[0]
    if receipt.error is None and isinstance(receipt.value, str):
        yield Text(receipt.value)
        yield Finish()


def verify(turn: Turn, answer: str) -> bool:
    if len(turn.receipts) != 1:
        return False
    receipt = turn.receipts[0]
    return receipt.error is None and answer == receipt.value


async def main():
    agent = Agent(
        model,
        {"lookup": read_tool(lookup, authorize=authorize)},
        protocol=ProposalProtocol(),
        verify=verify,
    )
    async with agent.start("J-7") as session:
        async for event in session.events():
            if event.kind.startswith(("inference.", "tool.", "finish.", "run.")):
                print(event.kind, event.source or event.detail)
        result = await session.result()
    if result.status != "COMPLETED":
        raise RuntimeError(result.reason)
    print(result.status, result.text)


if __name__ == "__main__":
    asyncio.run(main())
