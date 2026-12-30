"""Translate one Responses event stream into runtime proposals."""

from collections.abc import AsyncIterator
from json import dumps

from streampilot._json import load_object

from .protocol import Finish, Proposal, Text, ToolCall, Wait, checked

_LIFECYCLE = (
    "response.created",
    "response.in_progress",
    "response.queued",
    "response.completed",
)


def _progress(event: dict) -> dict:
    """Keep the identifying fields. Fragments are never executable input."""
    match event.get("type"):
        case "response.output_item.added" if isinstance(event.get("item"), dict):
            item = event["item"].copy()
            if item.get("role", "assistant") != "assistant":
                raise ValueError("unsupported message")
            item.pop("arguments", None)
            return item
        case "response.function_call_arguments.delta":
            return {"type": "function_call"}
        case "response.function_call_arguments.done":
            item = {"type": "function_call", "arguments": event.get("arguments")}
            for key in ("name", "call_id"):
                if key in event:
                    item[key] = event[key]
            return item
        case "response.content_part.added" | "response.content_part.done":
            part = event.get("part")
            if isinstance(part, dict) and part.get("type") in (
                "output_text",
                "reasoning_text",
            ):
                return {
                    "type": "message" if part["type"] == "output_text" else "reasoning"
                }
        case (
            "response.output_text.delta"
            | "response.output_text.done"
            | "response.output_text.annotation.added"
        ):
            return {"type": "message"}
        case (
            "response.reasoning_text.delta"
            | "response.reasoning_text.done"
            | "response.reasoning_summary_part.added"
            | "response.reasoning_summary_part.done"
            | "response.reasoning_summary_text.delta"
            | "response.reasoning_summary_text.done"
        ):
            return {"type": "reasoning"}
    raise ValueError("unsupported response event")


def _identifier(value) -> str:
    if not isinstance(value, str) or not value.strip() or len(value.encode()) > 65536:
        raise ValueError("invalid provider identifier")
    return value


def _proposal(
    item: dict,
    question_tool: str | None,
    finish_tool: str | None,
    wait_tool: str | None,
) -> Proposal | None:
    kind = item.get("type")
    if kind == "reasoning":
        return None
    if kind == "function_call" and "call_id" in item:
        raw = item.get("arguments")
        if not isinstance(raw, str) or len(raw.encode()) > 65536:
            raise ValueError("invalid function arguments")
        call = checked(ToolCall(item.get("name"), load_object(raw)))
        if call.name == wait_tool:
            if call.arguments:
                raise ValueError("invalid wait arguments")
            return Wait()
        if call.name not in (question_tool, finish_tool):
            return call
        text = call.arguments.get("text")
        if len(call.arguments) != 1 or not isinstance(text, str) or not text.strip():
            raise ValueError("invalid control arguments")
        return checked(Text(text, question=call.name == question_tool))
    if kind == "message" and item.get("role") == "assistant":
        parts = item.get("content")
        if not isinstance(parts, list) or not all(
            isinstance(part, dict)
            and part.get("type") == "output_text"
            and isinstance(part.get("text"), str)
            for part in parts
        ):
            raise ValueError("unsupported message")
        text = "".join(part["text"] for part in parts)
        if text.strip():
            return checked(Text(text))
    raise ValueError("unsupported output item")


class _Output:
    """Correlate provider IDs within one turn. Only the runtime assigns work IDs."""

    def __init__(self, question_tool, finish_tool, wait_tool, read_tools):
        self.question_tool = question_tool
        self.finish_tool = finish_tool
        self.wait_tool = wait_tool
        self.read_tools = read_tools
        self.response_id = None
        self.ids = {}
        self.slots = {}
        self.terminal = None
        self.terminal_index = None
        self.calls = False

    def _observe(self, index, item):
        if type(index) is not int or index < 0:
            raise ValueError("invalid output index")
        # Only flat, directly invoked functions exist in the advertised catalog.
        if item.get("namespace") not in (None, "") or item.get("caller") not in (
            None,
            {"type": "direct"},
        ):
            raise ValueError("unsupported function identity")
        if item.get("error") is not None or item.get("status") not in (
            None,
            "in_progress",
            "completed",
        ):
            raise ValueError("unsuccessful output item")
        slot = self.slots.setdefault(index, {})
        phase = item.get("phase")
        if phase is not None and (
            item.get("type") != "message"
            or phase not in ("commentary", "final_answer")
            or slot.setdefault("phase", phase) != phase
        ):
            raise ValueError("invalid or changed message phase")
        for key in ("type", "id", "call_id", "name", "arguments"):
            if key not in item:
                continue
            value = item[key]
            if slot.setdefault(key, value) != value:
                raise ValueError("output item changed")
            if key in ("id", "call_id"):
                identity = key, _identifier(value)
                if self.ids.setdefault(identity, index) != index:
                    raise ValueError("duplicate provider identifier")
        return slot

    def progress(self, event):
        item = _progress(event)
        if (
            "item_id" in event
            and item.setdefault("id", event["item_id"]) != event["item_id"]
        ):
            raise ValueError("output item changed")
        slot = self._observe(event.get("output_index"), item)
        if "done" in slot:
            raise ValueError("progress after completed item")
        kind = event["type"]
        if item.get("type") == "message" and kind in (
            "response.output_text.done",
            "response.content_part.done",
        ):
            part = event["part"] if kind == "response.content_part.done" else event
            index, text = event.get("content_index"), part.get("text")
            if type(index) is not int or index < 0 or not isinstance(text, str):
                raise ValueError("invalid completed text part")
            if slot.setdefault("parts", {}).setdefault(index, text) != text:
                raise ValueError("completed text changed")

    def accept(self, index, item) -> Proposal | None:
        if not isinstance(item, dict) or item.get("status", "completed") != "completed":
            raise ValueError("unfinished output item")
        slot = self._observe(index, item)
        proposal = _proposal(item, self.question_tool, self.finish_tool, self.wait_tool)
        if item["type"] == "message":
            slot.setdefault("phase", None)
        if "parts" in slot:
            parts = item["content"]
            if any(
                i >= len(parts) or parts[i]["text"] != text
                for i, text in slot["parts"].items()
            ):
                raise ValueError("completed text changed")
        if "done" in slot:
            if isinstance(proposal, Text) and slot["done"] != proposal:
                raise ValueError("output item changed")
            return None
        slot["done"] = proposal if isinstance(proposal, Text) else None
        if proposal is None:
            return None
        # A provisional message can prefix reads or a single explicit finish.
        # Keep its slot for confirmation even when the finish supplies the answer.
        if self.terminal:
            previous = self.slots[self.terminal_index]
            read = isinstance(proposal, ToolCall) and proposal.name in self.read_tools
            finish = (
                slot["type"] == "function_call" and slot["name"] == self.finish_tool
            )
            if (
                previous["type"] != "message"
                or previous["phase"] == "final_answer"
                or index <= self.terminal_index
                or not (read or finish)
            ):
                raise ValueError("mixed terminal output")
        if isinstance(proposal, (Text, Wait)):
            if self.calls:
                raise ValueError("mixed terminal output")
            self.terminal = proposal
            self.terminal_index = index
            return None
        self.calls = True
        return proposal

    def lifecycle(self, event) -> list[Proposal] | None:
        response = event.get("response")
        if (
            not isinstance(response, dict)
            or response.get("error") is not None
            or response.get("incomplete_details") is not None
        ):
            raise ValueError("unsuccessful response")
        if "id" in response:
            current = _identifier(response["id"])
            if self.response_id and self.response_id != current:
                raise ValueError("response id changed")
            self.response_id = current
        status = response.get("status")
        if event["type"] != "response.completed":
            if status not in (None, "queued", "in_progress"):
                raise ValueError("unexpected response status")
            return None
        if status != "completed":
            raise ValueError("response did not complete")
        return self.finish(response.get("output"))

    def finish(self, items) -> list[Proposal]:
        # An explicit empty list with no earlier items makes no proposal.
        # The runtime decides whether work is pending or the goal has stalled.
        if items == [] and not self.slots:
            return []
        if not isinstance(items, list) or not items:
            raise ValueError("missing completed output")
        pending = []
        for index, item in enumerate(items):
            if proposal := self.accept(index, item):
                pending.append(proposal)
        if len(self.slots) != len(items):
            raise ValueError("missing streamed output")
        if self.calls:
            return pending
        if isinstance(self.terminal, Wait):
            return [self.terminal]
        if self.terminal:
            slot = self.slots[self.terminal_index]
            if slot["type"] == "message" and (
                self.finish_tool is not None or slot["phase"] == "commentary"
            ):
                raise ValueError("missing answer or calls")
            return (
                [self.terminal] if self.terminal.question else [self.terminal, Finish()]
            )
        raise ValueError("missing answer or calls")


async def decode_responses(
    events: AsyncIterator[dict],
    *,
    question_tool: str | None = None,
    finish_tool: str | None = None,
    wait_tool: str | None = None,
    read_tools: frozenset[str] = frozenset(),
) -> AsyncIterator[Proposal]:
    """Dispatch only complete function calls, never argument fragments."""
    output = _Output(question_tool, finish_tool, wait_tool, read_tools)
    remaining = 4 * 1024 * 1024
    pending = None
    try:
        async for event in events:
            if (
                pending is not None
                or not isinstance(event, dict)
                or event.get("error") is not None
            ):
                raise ValueError("unexpected response event")
            remaining -= len(dumps(event, ensure_ascii=False, allow_nan=False).encode())
            if remaining < 0:
                raise ValueError("oversized response stream")
            kind = event.get("type")
            if kind == "response.output_item.done":
                if proposal := output.accept(
                    event.get("output_index"), event.get("item")
                ):
                    yield proposal
            elif kind in _LIFECYCLE:
                pending = output.lifecycle(event)
            else:
                output.progress(event)
    finally:
        if hasattr(events, "aclose"):
            await events.aclose()
    if pending is None:
        raise ValueError("missing response.completed")
    for proposal in pending:
        yield proposal
