"""Feedback on an unfinished draft is neither permission nor evidence."""

import json

import pytest
from support.model_context import records
from support.model_responses import call, completed, message
from test_read_contracts import END, proposal, scripted

from streampilot.agent import (
    AgentRuntime,
    Finish,
    Incomplete,
    Limits,
    NativeProtocol,
    ReadTool,
    Text,
    dump_trace,
    replay_trace,
)
from streampilot.reads import Step, guarded_agent


@pytest.mark.parametrize("native", [False, True])
async def test_public_step_feedback_once_then_fresh_verification(native):
    views, verified = [], []

    async def model(request):
        item = request["input"][0] if native else request[1]
        views.append(records(item["content"]))
        if len(views) == 2:
            yield completed(call()) if native else proposal("lookup", key="Ω")
        else:
            text = "private draft" if len(views) == 1 else "ok"
            yield completed(message(text)) if native else END.replace("ok", text)

    async def execute(call):
        return 42

    def verify(turn, text):
        verified.append((turn.incomplete, text))
        return turn.receipts[0].value == 42

    agent = guarded_agent(
        model,
        {"lookup": ReadTool(execute, lambda t, c: t.incomplete is None)},
        protocol=NativeProtocol() if native else None,
        steps={"fetch-record": Step("lookup")},
        retry_missing=True,
        verify=verify,
    )
    result = await agent.start("goal").result()
    assert result.reason == "VERIFIED" and result.text == "ok"
    assert verified == [(None, "ok")]
    assert len(views) == 3
    assert views[0] == [{"goal": "goal"}]
    assert views[1][:-1] == views[0]
    assert views[1][-1]["finish_feedback"]["missing"] == ["fetch-record"]
    assert views[2][:-1] == views[1]
    assert views[2][-1]["receipt"]["value"] == 42
    trace = dump_trace(result)
    assert "private draft" not in trace + json.dumps(views)
    assert "fetch-record" not in trace
    assert sum(e.kind == "finish.incomplete" for e in replay_trace(trace)) == 1
    edited = json.loads(trace)
    next(e for e in edited["events"] if e["kind"] == "finish.incomplete")["source"] = (
        "m9"
    )
    with pytest.raises(ValueError):
        replay_trace(json.dumps(edited))


@pytest.mark.parametrize("failure", ["denied", "failed", "default"])
async def test_unsuccessful_step_cannot_authorize_finish(failure):
    async def execute(call):
        raise ValueError

    agent = guarded_agent(
        scripted(proposal("lookup"), END, END),
        {"lookup": ReadTool(execute, lambda t, c: failure != "denied")},
        steps={"fetch": Step("lookup")},
        retry_missing=failure != "default",
        verify=lambda *_: pytest.fail("missing required step"),
    )
    result = await agent.start("goal").result()
    assert result.reason == "FINISH_REJECTED"
    assert sum(
        e.kind == "finish.incomplete" for e in replay_trace(dump_trace(result))
    ) == (failure != "default")


@pytest.mark.parametrize("missing", [(), (" ",), ("x", "x"), ["x"], ("a" * 4096,)])
def test_invalid_missing_labels(missing):
    with pytest.raises(ValueError):
        Incomplete(missing)


@pytest.mark.parametrize(
    "verdicts, limit, reason, expected",
    [
        ([False], 4, "FINISH_REJECTED", 1),
        ([1], 4, "FINISH_REJECTED", 1),
        ([], 4, "FINISH_REJECTED", 1),  # verifier raises
        ([("a",)], 1, "INFERENCE_LIMIT", 1),
        ([("a", "b"), ("b", "a")], 4, "FINISH_REJECTED", 2),
        ([("a", "b"), ("a",), True], 4, "VERIFIED", 3),
    ],
)
async def test_only_explicit_new_deficits_can_retry(verdicts, limit, reason, expected):
    views = []

    async def model(turn):
        views.append(turn.incomplete)
        yield Text("draft")
        yield Finish()

    def verify(turn, text):
        assert turn.incomplete is None
        value = verdicts[len(views) - 1]
        return Incomplete(value) if isinstance(value, tuple) else value

    result = await AgentRuntime(
        model, {}, verify=verify, limits=Limits(max_requests=limit)
    ).run("goal")
    assert result.reason == reason
    assert views == [None] + [Incomplete(v) for v in verdicts[: expected - 1]]
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("limit", [-1, True, 1.5])
def test_invalid_retry_limit(limit):
    with pytest.raises(ValueError):
        Limits(max_retries_per_missing_set=limit)


@pytest.mark.parametrize(
    "retries, requests, pages, reason",
    [
        (0, 6, 1, "FINISH_REJECTED"),
        (1, 6, 2, "FINISH_REJECTED"),
        (2, 6, 3, "VERIFIED"),
        (2, 4, 2, "INFERENCE_LIMIT"),
    ],
)
async def test_pagination_can_retry_the_same_gap(retries, requests, pages, reason):
    async def fetch(call):
        return call.arguments["page"]

    agent = guarded_agent(
        scripted(
            proposal("fetch", page=1),
            END,
            proposal("fetch", page=2),
            END,
            proposal("fetch", page=3),
            END,
        ),
        {"fetch": ReadTool(fetch, lambda *_: True)},
        verify=lambda t, _: True if len(t.receipts) == 3 else Incomplete(("more",)),
        limits=Limits(max_retries_per_missing_set=retries, max_requests=requests),
    )
    result = await agent.start("fetch all pages").result()
    assert result.reason == reason
    assert [r.value for r in result.receipts] == list(range(1, pages + 1))
    replay_trace(dump_trace(result))


async def test_amendment_resets_feedback_and_retry_set():
    views = []

    async def model(turn):
        views.append((turn.revision, turn.incomplete))
        if len(views) == 2:
            runtime.amend("updated goal")
            return
        yield Text("candidate")
        yield Finish()

    missing = Incomplete(("fetch",))
    runtime = AgentRuntime(
        model, {}, verify=lambda *_: True if len(views) == 4 else missing
    )
    result = await runtime.run("goal")
    assert result.reason == "VERIFIED"
    assert views == [(1, None), (1, missing), (2, None), (2, missing)]
    replay_trace(dump_trace(result))


async def test_required_reads_deduplicate_only_within_revision():
    executed, views = [], []

    async def execute(call):
        executed.append(call.name)
        return len(executed)

    async def model(request):
        views.append(records(request[1]["content"]))
        match len(views):
            case 1 | 4 | 5:
                yield proposal("required") + proposal("optional")
            case 2:
                session.amend("keep both")
            case _:
                yield END

    tool = ReadTool(
        execute,
        lambda *_: True,
        deduplicate=lambda *_: ("job", "v1"),
    )
    agent = guarded_agent(
        model,
        {"required": tool, "optional": tool},
        steps={"refresh": Step("required")},
        retry_missing=True,
        verify=lambda turn, text: (
            [r.value for r in turn.receipts if r.error is None] == [3, 4]
        ),
    )
    async with agent.start("read both") as session:
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert [line["receipt"]["call_id"] for line in views[1][1:]] == ["m1.t1", "m1.t2"]
    assert views[2] == views[1] + [{"amendment": "keep both"}]
    assert views[3][-1]["finish_feedback"]["missing"] == ["refresh"]
    assert executed == ["required", "optional"] * 2
    assert (
        sum(e.kind == "tool.duplicate" for e in replay_trace(dump_trace(result))) == 2
    )


@pytest.mark.parametrize("label", [" ", "α" * 2048])
def test_public_step_labels_checked_at_registration(label):
    with pytest.raises(ValueError):
        guarded_agent(
            scripted(END),
            {"lookup": ReadTool(None, lambda *_: True)},
            steps={label: Step("lookup")},
            retry_missing=True,
            verify=lambda *_: True,
        )
