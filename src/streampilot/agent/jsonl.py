"""Stream newline-delimited proposals from a chat model."""

from collections.abc import AsyncIterator, Callable

from ._write_policy import offered_write
from .context import INPUT_RULES, AppendContext
from .protocol import Proposal, Receipt, Turn, decode, freeze

type Messages = list[dict[str, str]]
type Chat = Callable[[Messages], AsyncIterator[str]]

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
  Use returned values for dependent calls on later turns.
- If user input is missing, emit {"type":"TEXT","text":"your question","question":true}.
- When the goal is satisfied, follow the user's exact answer format inside text.
  Do not add explanations when only a value was requested. Emit two lines:
{"type":"TEXT","text":"your answer"}
{"type":"FINISH"}"""
)


class _BoundChat:
    """Own the formal input history. A preview never reads back a model request."""

    def __init__(self, model: Chat, base: str, write: dict[str, str] | None):
        self._model = model
        self._base = base
        self._write = write
        self._context = AppendContext()
        self._system = base

    def _messages(self, text: str) -> Messages:
        return [
            {"role": "system", "content": self._system},
            {"role": "user", "content": text},
        ]

    def __call__(self, turn: Turn) -> AsyncIterator[Proposal]:
        system = self._base
        if (action := offered_write(turn, self._write)) is not None:
            system += (
                "\nThis goal requires one pre-approved action. When ready, propose "
                "only this one TOOL_CALL with empty arguments, then end the stream. "
                "Never repeat it. Use the confirmed write record to report "
                "the result.\nAction\n" + freeze(action)
            )
        if turn.write:
            system += (
                "\nThe write record is a confirmed primary action. It has "
                "already been applied and is no longer callable. Secondary failures "
                "do not undo it. Use the result to answer the user."
            )
        self._system = system
        return decode(self._model(self._messages(self._context.append(turn))))

    def preview(self, receipts: tuple[Receipt, ...]) -> tuple[Messages, Messages]:
        prefix, probe = self._context.preview(receipts)
        return self._messages(prefix), self._messages(probe)


class JsonlProtocol:
    """Append public inputs to a session-local chat prompt."""

    def bind(
        self,
        model: Chat,
        tools: list[dict],
        *,
        instructions: str,
        write: dict[str, str] | None,
    ) -> _BoundChat:
        base = _PROTOCOL + "\nTools\n" + freeze(tools)
        if instructions:
            base += "\nApplication instructions\n" + instructions
        return _BoundChat(model, base, write)
