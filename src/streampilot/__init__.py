"""Public entry points for event-driven StreamPilot sessions."""

from pkgutil import extend_path
from typing import TYPE_CHECKING

# Editable installs keep the optional distributions in separate source trees.
__path__ = extend_path(__path__, __name__)

__all__ = [
    "Agent",
    "Event",
    "Finish",
    "Incomplete",
    "JsonlProtocol",
    "Limits",
    "NativeProtocol",
    "ProposalProtocol",
    "ReadTool",
    "Receipt",
    "Result",
    "Session",
    "Text",
    "ToolCall",
    "Turn",
    "VllmChat",
    "read_tool",
]


def __dir__() -> list[str]:
    return sorted(globals().keys() | set(__all__))


if TYPE_CHECKING:
    from .agent import (
        Agent,
        Event,
        Finish,
        Incomplete,
        JsonlProtocol,
        Limits,
        NativeProtocol,
        ReadTool,
        Receipt,
        Result,
        Session,
        Text,
        ToolCall,
        Turn,
        VllmChat,
    )
    from .sdk import ProposalProtocol, read_tool
else:
    # The isolated upstream adapter installation contains no agent package.
    def __getattr__(name: str):
        if name not in __all__:
            raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
        if name in ("ProposalProtocol", "read_tool"):
            from . import sdk as module
        else:
            from . import agent as module
        value = getattr(module, name)
        globals()[name] = value
        return value
