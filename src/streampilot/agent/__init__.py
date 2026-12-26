"""Event-driven sessions with streaming reads and optional journaled writes."""

from streampilot.execution.limits import Limits

from .jsonl import JsonlProtocol
from .native import NativeProtocol
from .progress import TaskProgress
from .protocol import (
    JSON,
    Clarification,
    Event,
    Finish,
    Incomplete,
    ModelAdapter,
    ModelProtocol,
    Proposal,
    ReadTool,
    Receipt,
    Result,
    SessionModel,
    Text,
    ToolCall,
    Turn,
    WriteOutcome,
    decode,
)
from .runtime import AgentRuntime
from .session import Agent, Session
from .trace import dump_trace, replay_trace
from .vllm import VllmChat
from .writes import WriteTool

__all__ = [
    "JSON",
    "Agent",
    "AgentRuntime",
    "Clarification",
    "Event",
    "Finish",
    "Incomplete",
    "JsonlProtocol",
    "Limits",
    "ModelAdapter",
    "ModelProtocol",
    "NativeProtocol",
    "Proposal",
    "ReadTool",
    "Receipt",
    "Result",
    "Session",
    "SessionModel",
    "TaskProgress",
    "Text",
    "ToolCall",
    "Turn",
    "VllmChat",
    "WriteOutcome",
    "WriteTool",
    "decode",
    "dump_trace",
    "replay_trace",
]
