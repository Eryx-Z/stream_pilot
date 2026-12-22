"""Model-visible state shared by streaming protocols."""

import json
from collections.abc import Mapping
from dataclasses import asdict

from .protocol import ReadTool, ToolCall, Turn, checked, freeze


def catalog(tools: Mapping[str, ReadTool]) -> list[dict]:
    """Validate and detach read declarations before binding any model."""
    declarations = []
    for name, tool in tools.items():
        checked(ToolCall(name))
        if not isinstance(tool, ReadTool):
            raise TypeError("expected a ReadTool")
        if (
            not isinstance(tool.description, str)
            or type(tool.allow_repeated) is not bool
        ):
            raise ValueError("invalid tool description or repetition policy")
        if tool.parameters is not None and not isinstance(tool.parameters, dict):
            raise ValueError("tool parameters must be a JSON object")
        declarations.append(
            {
                "name": name,
                "description": tool.description,
                "parameters": tool.parameters,
                "allow_repeated": tool.allow_repeated,
            }
        )
    return json.loads(freeze(declarations))


def snapshot(turn: Turn) -> dict:
    """Build a fresh view from accepted inputs, excluding private journal IDs."""
    context = {
        "goal": turn.messages[0],
        "amendments": list(turn.amendments),
        "clarifications": [
            {"question": q.question, "reply": q.reply} for q in turn.clarifications
        ],
        "pending": [asdict(p) for p in turn.pending],
        "receipts": [asdict(r) for r in turn.receipts],
    }
    if turn.incomplete is not None:
        context["finish_feedback"] = {
            "missing": list(turn.incomplete.missing),
            "action": "Complete the missing requirements before finishing again.",
        }
    if turn.progress is not None:
        context["progress"] = {"revision": turn.revision, "tasks": dict(turn.progress)}
    if turn.retained:
        context["retained"] = [asdict(e) for e in turn.retained]
    if turn.write:
        context["write"] = {
            "call_id": turn.write.call_id,
            "name": turn.write.name,
            "state": turn.write.state,
            "secondary_failures": list(turn.write.secondary_failures),
        }
    return context
