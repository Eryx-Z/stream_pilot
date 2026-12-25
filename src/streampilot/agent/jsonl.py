"""Stream newline-delimited proposals from a chat model."""

from collections.abc import AsyncIterator, Callable

from .context import INPUT_RULES, AppendContext
from .protocol import ModelAdapter, Proposal, Turn, decode, freeze

type Chat = Callable[[list[dict[str, str]]], AsyncIterator[str]]

_PROTOCOL = (
    """Output only newline-delimited JSON, one object per line. No Markdown.
"""
    + INPUT_RULES
    + """
Use the user's clarification reply to continue. Never ask again for information already provided.
Use only listed tools and their exact names.
Choose one response per turn:
- For reads, emit one or more lines like {"type":"TOOL_CALL","name":"NAME","arguments":{}}.
  Emit all independent calls now. End the stream after calls. Do not predict results.
  Use returned values for dependent calls on later turns. Do not repeat successful
  calls unless the user requests samples and allow_repeated is true.
- If user input is missing, emit {"type":"TEXT","text":"your question","question":true}.
- When the goal is satisfied, follow the user's exact answer format inside text.
  Do not add explanations when only a value was requested. Emit two lines:
{"type":"TEXT","text":"your answer"}
{"type":"FINISH"}"""
)


class JsonlProtocol:
    """Append public inputs to a session-local chat prompt."""

    def bind(
        self,
        model: Chat,
        tools: list[dict],
        *,
        instructions: str,
        write: dict[str, str] | None,
    ) -> ModelAdapter:
        base = _PROTOCOL + "\nTools\n" + freeze(tools)
        if instructions:
            base += "\nApplication instructions\n" + instructions

        context = AppendContext()

        def generate(turn: Turn) -> AsyncIterator[Proposal]:
            system = base
            if write is not None and turn.revision == 1 and turn.write is None:
                system += (
                    "\nThis goal requires one pre-approved action. When ready, propose "
                    "only this one TOOL_CALL with empty arguments, then end the stream. "
                    "Never repeat it. Use the confirmed write record to report "
                    "the result.\nAction\n" + freeze(write)
                )
            if turn.write:
                system += (
                    "\nThe write record is a confirmed primary action. It has "
                    "already been applied and is no longer callable. Secondary failures "
                    "do not undo it. Use the result to answer the user."
                )
            messages = [
                {"role": "system", "content": system},
                {
                    "role": "user",
                    "content": context.append(turn),
                },
            ]
            return decode(model(messages))

        return generate
