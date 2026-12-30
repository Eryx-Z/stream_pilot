"""Responses function calling with append-only input."""

from collections.abc import AsyncIterator, Callable
from copy import deepcopy
from dataclasses import dataclass

from ._write_policy import offered_write
from .context import INPUT_RULES, PENDING_RULES, AppendContext, wait_rule
from .protocol import ModelAdapter, Proposal, ToolCall, Turn, checked, freeze
from .responses import decode_responses

type Responses = Callable[[dict], AsyncIterator[dict]]

_INSTRUCTIONS = (
    INPUT_RULES
    + """
Call all independent functions together. Use receipts for dependent calls on later turns.
Never predict a result."""
)

_FINAL_MESSAGE = """
When the goal is satisfied, give only the final answer in the user's requested format.
Use either function calls or a final answer in a response."""


def _function(name: str, description: str, parameters: dict | None) -> dict:
    return {
        "type": "function",
        "name": name,
        "description": description,
        "parameters": parameters if parameters is not None else {"type": "object"},
        "strict": False,
    }


def _empty_function(name: str, description: str) -> dict:
    return _function(
        name,
        description,
        {"type": "object", "properties": {}, "additionalProperties": False},
    )


@dataclass(frozen=True, slots=True)
class NativeProtocol:
    """Adapt Responses events. Set finish_tool to require an explicit final call."""

    question_tool: str | None = "ask_user"
    finish_tool: str | None = None

    def bind(
        self,
        model: Responses,
        tools: list[dict],
        *,
        instructions: str,
        write: dict[str, str] | None,
    ) -> ModelAdapter:
        reads = [_function(t["name"], t["description"], t["parameters"]) for t in tools]
        functions = reads.copy()
        read_tools = frozenset(t["name"] for t in tools)
        question, finish = self.question_tool, self.finish_tool
        base = _INSTRUCTIONS
        if finish is None:
            base += _FINAL_MESSAGE
        else:
            base += (
                "\nWhen the goal is satisfied, call "
                + freeze(finish)
                + " alone with the final answer in the text argument. "
                "Do not send a standalone assistant message."
            )
        reserved = set(read_tools)
        if write:
            reserved.add(write["name"])
        for name, description in (
            (
                question,
                "If required input is missing, ask the user one question. Call alone.",
            ),
            (
                finish,
                "Submit the final answer only when all work is complete. Call alone.",
            ),
        ):
            if name is None:
                continue
            checked(ToolCall(name))
            if name in reserved:
                raise ValueError(f"conflicting control tool {name!r}")
            reserved.add(name)
            functions.append(
                _function(
                    name,
                    description,
                    {
                        "type": "object",
                        "properties": {"text": {"type": "string"}},
                        "required": ["text"],
                        "additionalProperties": False,
                    },
                )
            )
        wait = "wait_for_results"
        suffix = 2
        while wait in reserved:
            wait = f"wait_for_results_{suffix}"
            suffix += 1
        partial = (
            _INSTRUCTIONS
            + PENDING_RULES
            + "\n"
            + wait_rule(f'"{wait}"', f'Call "{wait}" alone with empty arguments')
        )
        partial_functions = reads + [
            _empty_function(
                wait, "Wait only if no remaining read can start now. Call alone."
            )
        ]
        extra = ""
        repeated = [t["name"] for t in tools if t["allow_repeated"]]
        if repeated:
            extra += "\nTools with allow_repeated=true\n" + freeze(repeated)
        if instructions:
            extra += "\nApplication instructions\n" + instructions

        context = AppendContext()

        def generate(turn: Turn) -> AsyncIterator[Proposal]:
            system = (partial if turn.pending else base) + extra
            available = deepcopy(partial_functions if turn.pending else functions)
            if (action := offered_write(turn, write)) is not None:
                system += (
                    "\nThis goal requires one pre-approved action. When ready, call "
                    + freeze(action["name"])
                    + " alone with empty arguments."
                )
                available.append(_empty_function(action["name"], action["description"]))
            if turn.write and not turn.pending:
                system += (
                    "\nThe write is confirmed. Secondary failures do not undo it. "
                    "Use the result to answer the user."
                )
            request = {
                "instructions": system,
                "input": [
                    {
                        "role": "user",
                        "content": context.append(turn),
                    }
                ],
                "tools": available,
                "parallel_tool_calls": True,
            }
            return decode_responses(
                model(request),
                question_tool=question,
                finish_tool=finish,
                wait_tool=wait if turn.pending else None,
                read_tools=read_tools,
            )

        return generate
