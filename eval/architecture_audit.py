"""Rebuild model inputs at the recorded event boundaries, including partial turns."""

from agent_02 import fingerprint
from architecture import SLOTS
from architecture_trial import catalog, declared
from stream_audit import inspect_trial, sealed_calls
from stream_benchmark import INSTRUCTIONS

from streampilot.agent import (
    Agent,
    Event,
    Finish,
    Pending,
    Receipt,
    Text,
    ToolCall,
    Turn,
)


async def _response(tools, snapshot, record, completed):
    """Use Agent's own serialization. Failed streams may contain an invalid suffix."""

    async def replay(messages):
        if fingerprint(messages) != record["input"]:
            raise ValueError("changed model input")
        if completed:
            if not record["eos"]:
                raise ValueError("inference completed without clean EOS")
            yield record["output"]

    agent = Agent(replay, tools, verify=lambda *_: False, instructions=INSTRUCTIONS)
    generate = agent.adapter()
    return [frame async for frame in generate(snapshot)]


async def inspect(case, row, job, index, stamp, calculate, *, legacy=False):
    # Checks trace integrity, release clocks, usage, budgets, seeds and invocations.
    # Reconstruct invocations from typed, validated proposals, never stored strings.
    accepted = inspect_trial(row, job, index, stamp, legacy=legacy)
    events = [Event(**raw) for raw in row["trace"]["events"]]
    completed = {e.source for e in events if e.kind == "inference.completed"}
    started = [e.source for e in events if e.kind == "tool.started"]
    observed = dict(zip(started, row["calls"], strict=True))
    invocations = dict(zip(started, accepted, strict=True))
    proposals = {}
    for i, (response, wire) in enumerate(
        zip(row["turns"], row["wire"], strict=True), 1
    ):
        proposals.update(sealed_calls(f"m{i}", response, wire, job["arm"]))

    async def never_execute(call):
        raise AssertionError("audit never dispatches reads")

    tools = catalog(case, never_execute, legacy=legacy)
    pending, receipts, active, partial = {}, [], set(), set()
    snapshots, responses, proposed = {}, {}, {}
    turns = iter(row["turns"])
    inference = None
    limit = 1 if job["policy"] == "A" else SLOTS
    for e in events:
        kind, source = e.kind, e.source
        if e.revision != 1 or kind.startswith(("write.", "evidence.")):
            raise ValueError("unexpected control on static read-only trial")
        if kind == "inference.started":
            if pending:
                if job["policy"] != "D":
                    raise ValueError("inference while pending")
                partial.add(source)
            inference = source
            snapshots[source] = Turn(
                1,
                source,
                int(e.detail),
                (case.goal,),
                tuple(receipts),
                tuple(pending.values()),
                (),
            )
            proposed[source] = []
            responses[source] = await _response(
                tools, snapshots[source], next(turns), source in completed
            )
        elif kind == "inference.completed":
            inference = None
            if proposed[source] != [
                f for f in responses[source] if isinstance(f, ToolCall)
            ]:
                raise ValueError("proposal mismatch")
        elif kind == "tool.proposed":
            call = proposals[source][0]
            pending[source] = Pending(source, call)
            proposed[inference].append(call)
        elif kind == "tool.started":
            if inference and job["policy"] in ("A", "B"):
                raise ValueError("round loop executed before EOS")
            active.add(source)
            if len(active) > limit:
                raise ValueError("tool concurrency exceeded")
            task, invocation = invocations[source]
            call = pending[source].call
            if call.name not in tools or not tools[call.name].authorize(
                snapshots[source.split(".")[0]], call
            ):
                raise ValueError("unauthorized execution")
            entry = observed[source]
            if "value" in entry:
                actual = calculate(case.domains[task], invocation, entry["seed"])
                if actual != entry["value"]:
                    raise ValueError("tool result mismatch")
        elif kind in (
            "tool.completed",
            "tool.failed",
            "tool.timeout",
            "tool.denied",
            "tool.discarded",
        ):
            active.discard(source)
            call = pending.pop(source).call
            if kind == "tool.completed":
                receipts.append(Receipt(source, call, observed[source]["value"]))
            elif kind != "tool.discarded":
                receipts.append(Receipt(source, call, error=kind.split(".")[1].upper()))

    if events[-1].kind == "run.completed":
        last = events[-2].source
        frames = responses[last]
        text = "".join(f.text for f in frames if isinstance(f, Text))
        if (
            not frames
            or not isinstance(frames[-1], Finish)
            or not all(isinstance(f, Text) and not f.question for f in frames[:-1])
            or snapshots[last].pending
            or row["answer"] != text
            or not declared(case, snapshots[last].receipts, text)
        ):
            raise ValueError("unverified completion")
    elif row["answer"] is not None:
        raise ValueError("unexpected published answer")
    return accepted, {
        "pending_turns": len(partial),
        "pending_without_read": len(
            partial - {source.split(".")[0] for source in started}
        ),
        "repeated": len(accepted) - len(set(accepted)),
    }
