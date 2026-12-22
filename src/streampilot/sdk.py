"""Small adapters for application code that already runs in the event loop."""

from collections.abc import Awaitable, Callable
from inspect import iscoroutinefunction

from .agent import JSON, ModelAdapter, ReadTool, ToolCall, Turn


def read_tool(
    function: Callable[..., Awaitable[JSON]],
    *,
    authorize: Callable[[Turn, ToolCall], bool],
    description: str = "",
    parameters: dict[str, JSON] | None = None,
) -> ReadTool:
    """Call an async read with the authorized arguments as keyword arguments.

    The application checks access and arguments synchronously in authorize(turn, call).
    Parameters describe the tool to the model. No schema is inferred or enforced.
    Use ReadTool directly for access to the whole call or custom reuse policies.
    """
    if not callable(function):
        raise TypeError("expected a read function")
    if not callable(authorize) or iscoroutinefunction(authorize):
        raise TypeError("expected a synchronous authorizer")

    async def execute(call: ToolCall) -> JSON:
        return await function(**call.arguments)

    return ReadTool(
        execute, authorize=authorize, description=description, parameters=parameters
    )


class ProposalProtocol:
    """Run a trusted local Turn -> AsyncIterator[Proposal] callback in a Session.

    The callback already knows its tools and receives a private copy of the full
    Turn, including retained evidence and any write journal IDs. Do not forward
    it to a provider. JsonlProtocol and NativeProtocol build public snapshots.
    Configure instructions on the callback itself. This protocol builds no prompt.
    """

    supports_instructions = False

    def bind(
        self,
        model: ModelAdapter,
        tools: list[dict],
        *,
        instructions: str,
        reuse: bool,
        write: dict[str, str] | None,
    ) -> ModelAdapter:
        if instructions:
            raise ValueError("bind instructions in the local proposal callback")
        return model
