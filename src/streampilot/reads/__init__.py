"""Opt-in structural checks for Agent reads. No goal or tool text interpretation."""

import json
from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace

from streampilot.agent import (
    JSON,
    Agent,
    Incomplete,
    JsonlProtocol,
    ModelProtocol,
    ReadTool,
    Receipt,
    ToolCall,
    Turn,
)
from streampilot.agent._callbacks import require_sync
from streampilot.agent.protocol import ObservedAdapter, freeze

from ._references import References
from ._schema import Check, compile_check

__all__ = ["Step", "guarded_agent", "json_result"]


def _same(left: JSON, right: JSON) -> bool:
    return freeze(left, sort_keys=False) == freeze(right, sort_keys=False)


@dataclass(frozen=True, slots=True)
class Step:
    """One required read. Match exact top-level fields within this goal."""

    tool: str
    match: dict[str, JSON] = field(default_factory=dict)
    after: str | None = None
    into: tuple[str, ...] | None = None

    def matches(self, call: ToolCall) -> bool:
        return call.name == self.tool and all(
            k in call.arguments and _same(call.arguments[k], v)
            for k, v in self.match.items()
        )


def _validate_steps(tools, steps):
    seen = {}
    for name, step in steps.items():
        if not isinstance(name, str) or not name or step.tool not in tools:
            raise ValueError("invalid step name or tool")
        if not isinstance(step.match, dict):
            raise TypeError("expected step fields")
        freeze(step.match)
        if step.after is not None and step.after not in seen:
            raise ValueError("declare the prerequisite step first")
        if step.into is not None and (
            step.after is None
            or not isinstance(step.into, tuple)
            or not step.into
            or not all(isinstance(k, str) for k in step.into)
        ):
            raise ValueError("an exact handoff needs a prerequisite and field path")
        for prior in seen.values():
            common = step.match.keys() & prior.match.keys()
            if prior.tool == step.tool and all(
                _same(step.match[k], prior.match[k]) for k in common
            ):
                raise ValueError("overlapping step selectors")
        seen[name] = step


def _ready(step, steps, turn, call, refs):
    if step.after is None:
        return True
    source = steps[step.after]
    receipts = [r for r in turn.receipts if r.error is None and source.matches(r.call)]
    if step.into is None:
        return bool(receipts)
    # References.expand has already required an explicit ID for multiple sources.
    if refs is None and len(receipts) != 1:
        return False
    value = call.arguments
    for key in step.into:
        if not isinstance(value, dict) or key not in value:
            return False
        value = value[key]
    return any(_same(value, r.value) for r in receipts)


@dataclass(frozen=True, slots=True)
class _InvalidArguments(Receipt):
    """Extra field only in the model input record of a malformed read."""

    argument_error: dict = field(kw_only=True)


@dataclass(frozen=True, slots=True)
class _ReadProtocol:
    protocol: ModelProtocol
    checks: dict[str, Check]
    refs: References | None

    def bind(self, model, tools, *, instructions, write):
        if self.refs:
            self.refs.declare(tools)
        generate = self.protocol.bind(
            model, tools, instructions=instructions, write=write
        )

        def explain(r):
            # Never call an authorizer again to explain a denial.
            if (
                r.error == "DENIED"
                and r.call.name in self.checks
                and (issue := self.checks[r.call.name](r.call.arguments, ()))
            ):
                return _InvalidArguments(
                    r.call_id, r.call, error=r.error, argument_error=issue
                )
            return r

        def run(turn):
            # An amendment can move a denial into history before the model sees it.
            view = replace(
                turn,
                receipts=tuple(map(explain, turn.receipts)),
                previous_receipts=tuple(map(explain, turn.previous_receipts)),
            )
            return self.refs.stream(generate, view) if self.refs else generate(view)

        if isinstance(generate, ObservedAdapter):
            return ObservedAdapter(run, generate.on_read_wait)
        return run


def guarded_agent[Model](
    model: Model,
    tools: Mapping[str, ReadTool],
    *,
    verify: Callable[[Turn, str], bool | Incomplete],
    steps: Mapping[str, Step] | None = None,
    protocol: ModelProtocol[Model] | None = None,
    instructions: str = "",
    references: bool = False,
    retry_missing: bool = False,
    **options,
) -> Agent[Model]:
    """Add structural gates before authorization and final application verification."""
    require_sync(verify, "verify callback")
    steps = deepcopy(dict(steps or {}))
    _validate_steps(tools, steps)
    if type(retry_missing) is not bool:
        raise TypeError("retry_missing must be a boolean")
    if retry_missing and steps:
        Incomplete(tuple(steps))  # Validate all public labels before starting work.
    if type(references) is not bool:
        raise TypeError("references must be a boolean")
    adapter = JsonlProtocol() if protocol is None else protocol
    refs = (
        References(steps)
        if references and any(s.into for s in steps.values())
        else None
    )
    # Prompt-free callbacks still get structural checks and receipt feedback.
    # Forward explicit application instructions so unsupported input fails loudly.
    if getattr(adapter, "supports_instructions", True):
        instructions = (
            instructions
            + "\nFor a DENIED read with argument_error in the current revision, correct the indicated "
            "argument path using the tool schema and retry."
        ).strip()
        if refs:
            instructions += References.hint
    checks = {}

    def protect(name, tool):
        parameters = deepcopy(tool.parameters)
        check = checks[name] = compile_check({} if parameters is None else parameters)
        scoped = [s for s in steps.values() if s.tool == name]

        def grant(turn, call):
            if call.name != name or check(call.arguments, ()):
                return False
            if scoped and not any(
                s.matches(call) and _ready(s, steps, turn, call, refs) for s in scoped
            ):
                return False
            return tool.authorize(turn, call) is True

        return replace(tool, authorize=grant, parameters=parameters)

    def complete(turn, text):
        succeeded = [r.call for r in turn.receipts if r.error is None]
        missing = tuple(
            name
            for name, step in steps.items()
            if not any(step.matches(c) for c in succeeded)
        )
        if missing:
            return Incomplete(missing) if retry_missing else False
        return verify(turn, text)

    return Agent(
        model,
        {n: protect(n, t) for n, t in tools.items()},
        verify=complete,
        protocol=_ReadProtocol(adapter, checks, refs),
        instructions=instructions,
        **options,
    )


def json_result(tool: ReadTool, *, expected: str) -> ReadTool:
    """Decode exactly one JSON layer only for a declared text-encoded result."""
    check = compile_check({"type": expected})

    def unique(pairs):
        data = dict(pairs)
        if len(data) != len(pairs):
            raise ValueError("duplicate result field")
        return data

    async def execute(call):
        raw = await tool.execute(call)
        if not isinstance(raw, str):
            raise TypeError("expected encoded JSON text")
        freeze(raw)
        value = json.loads(raw, object_pairs_hook=unique)
        freeze(value)
        if check(value, ()):
            raise ValueError("unexpected result type")
        return value

    return replace(tool, execute=execute)
