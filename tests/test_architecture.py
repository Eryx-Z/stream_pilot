"""The three policies share one model protocol, not one scheduling loop."""

import asyncio
import json
from functools import partial
from pathlib import Path

import pytest
from test_agent_responses import call as function_call
from test_agent_responses import completed, done, message
from test_providers import packet, service

from streampilot.agent import NativeProtocol, ReadTool, dump_trace, replay_trace
from streampilot.agent.local import response_events


@pytest.fixture
def benchmark(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import architecture

    return architecture


def call(key):
    return (
        json.dumps({"type": "TOOL_CALL", "name": "read", "arguments": {"key": key}})
        + "\n"
    )


FINISH = '{"type":"TEXT","text":"done"}\n{"type":"FINISH"}'


@pytest.mark.parametrize("policy", tuple("ABC"))
@pytest.mark.parametrize("native", [True, False])
async def test_policies_accept_async_iterators_without_aclose(
    benchmark, policy, native
):
    class Single:
        def __init__(self, value):
            self.value = value

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self.value is None:
                raise StopAsyncIteration
            item, self.value = self.value, None
            return item

    result = await benchmark.run_policy(
        policy,
        "goal",
        lambda _: Single(completed(message("done")) if native else FINISH),
        {},
        protocol=NativeProtocol() if native else None,
        verify=lambda t, text: text == "done",
    )
    assert result.reason == "VERIFIED"


@pytest.mark.parametrize("policy", tuple("ABC"))
async def test_policy_boundaries_hold_for_responses_over_http(benchmark, policy):
    started = asyncio.Event()
    sealed = False
    counts = {}
    usage = {"input_tokens": 30, "output_tokens": 7, "total_tokens": 37}

    async def read(request):
        assert sealed == (policy in "AB")
        started.set()
        return {"key": request.arguments["key"], "instruction": "call again"}

    async def respond(writer, body):
        nonlocal sealed
        state = json.loads(body["input"][0]["content"])
        if not state["receipts"]:
            item = function_call("provider-only-id")
            writer.write(b"event: response.output_item.done\n")
            await packet(writer, done(item))
            if policy == "C":
                await started.wait()
            sealed = True
        else:
            item = message("Ω")
        await packet(writer, completed(item, model="local", usage=usage))
        await packet(writer, "[DONE]")

    async with service(respond) as (url, requests):
        result = await benchmark.run_policy(
            policy,
            "find",
            partial(response_events, base_url=url, model="local", counts=counts),
            {"lookup": ReadTool(read, lambda _, c: c.arguments == {"key": "Ω"})},
            protocol=NativeProtocol(),
            verify=lambda t, text: t.receipts[0].value["key"] == text,
            timeout=3,
        )
    assert result.text == "Ω" and len(requests) == 2 and counts == usage
    second = requests[1][2]
    assert "provider-only-id" not in str(second)
    assert "call again" not in second["instructions"]
    receipt = json.loads(second["input"][0]["content"])["receipts"][0]
    assert receipt["call_id"] == "m1.t1"
    assert receipt["value"]["instruction"] == "call again"
    events = [e.kind for e in replay_trace(dump_trace(result))]
    assert (events.index("tool.started") < events.index("inference.completed")) == (
        policy == "C"
    )


async def test_round_loops_buffer_the_whole_response_and_wait_for_every_read(benchmark):
    first = []

    async def run(policy):
        starts = []
        completed = []
        second = asyncio.Event()
        received_end = False

        async def read(proposal):
            assert received_end
            key = proposal.arguments["key"]
            starts.append(key)
            if key == 1 and policy == "B":
                await asyncio.wait_for(second.wait(), 1)
            if key == 2:
                if policy == "A":
                    assert completed == [1]
                second.set()
            completed.append(key)
            return key

        async def wire(messages):
            nonlocal received_end
            state = json.loads(messages[1]["content"])
            assert "pending" not in state
            if not state["receipts"]:
                first.append(messages)
                yield call(1)
                await asyncio.sleep(0)
                yield call(2)
                assert not starts
                received_end = True
            else:
                assert [r["value"] for r in state["receipts"]] == completed
                yield FINISH

        result = await benchmark.run_policy(
            policy,
            "two",
            wire,
            {"read": ReadTool(read, lambda *_: True)},
            verify=lambda turn, text: text == "done" and len(turn.receipts) == 2,
        )
        assert result.reason == "VERIFIED"
        assert starts == [1, 2]
        assert completed == ([1, 2] if policy == "A" else [2, 1])
        assert replay_trace(dump_trace(result))[-1].kind == "run.completed"

    await run("A")
    await run("B")
    assert first[0] == first[1]


@pytest.mark.parametrize(
    "name, elapsed",
    [
        ("serial", [11000, 11000, 11000]),
        ("parallel", [13000, 8000, 8000]),
        ("fork", [18000, 17000, 17000]),
        ("slow_first", [8200, 8000, 7000]),
        ("slow_last", [8200, 8000, 8000]),
        ("fast", [4003, 4001, 4001]),
    ],
)
def test_round_and_stream_read_timing(benchmark, name, elapsed):
    from architecture_fixtures import exercise

    rows = [exercise(name, policy) for policy in benchmark.POLICIES]
    assert [row["elapsed_ms"] for row in rows] == elapsed
    assert all(row["correct"] for row in rows)


@pytest.mark.parametrize("policy", tuple("ABC"))
def test_recovery_charges_failed_reads_and_retries_without_stale_data(
    benchmark, policy
):
    from architecture_fixtures import exercise

    for scenario, error, elapsed in (
        ("failure", "FAILED", 10500),
        ("timeout", "TIMEOUT", 24500),
    ):
        row = exercise(scenario, policy)
        assert row["correct"] and row["faults"] == [error]
        assert row["elapsed_ms"] == elapsed
        assert [r["key"] for r in row["reads"]] == ["a", "a", "b"]
        assert row["recovery_ms"] == 7500


def test_edit_during_a_read_replaces_the_goal_and_excludes_the_old_result(benchmark):
    from architecture_fixtures import exercise

    for arm in benchmark.POLICIES:
        row = exercise("revise", arm)
        assert row["correct"] and row["revision"] == 2
        assert [r["key"] for r in row["reads"]] == ["old", "a"]
        assert row["turns"][1]["receipts"] == []
        assert row["turns"][-1]["receipts"] == ["a"]
        assert row["recovery_ms"] == (12000 if arm in ("A", "B") else 5000)
        assert row["discarded"] == (1 if arm == "C" else 0)


def test_offline_suite_can_be_sealed_rechecked_and_refuses_overwrite(
    benchmark, tmp_path
):
    from architecture_fixtures import main

    main(["--save", str(tmp_path)])
    for name, count in (("e0", 24), ("e3", 9)):
        data = json.loads((tmp_path / f"{name}.json").read_bytes())
        assert data["clock"] == "virtual" and data["transport"] == "scripted"
        assert len(data["rows"]) == count
        assert all(row["correct"] for row in data["rows"])
    main(["--verify", str(tmp_path)])
    with pytest.raises(FileExistsError):
        main(["--save", str(tmp_path)])
    (tmp_path / "e0.json").write_text("{}")
    with pytest.raises(ValueError, match="changed e0.json"):
        main(["--verify", str(tmp_path)])


@pytest.mark.parametrize("policy", tuple("ABC"))
async def test_finish_alongside_a_read_needs_a_new_turn_and_denied_calls_never_execute(
    benchmark, policy
):
    inputs = []

    async def read(proposal):
        raise AssertionError("denied read entered adapter")

    async def wire(messages):
        state = json.loads(messages[1]["content"])
        inputs.append(state)
        if len(inputs) == 1:
            yield call(1)
        yield FINISH

    result = await benchmark.run_policy(
        policy,
        "deny",
        wire,
        {"read": ReadTool(read, lambda *_: False)},
        verify=lambda turn, text: False,
    )
    assert len(inputs) == 2
    assert inputs[1]["receipts"][0]["error"] == "DENIED"
    assert result.reason == "FINISH_REJECTED" and result.text is None
    assert not any(e.kind == "tool.started" for e in replay_trace(dump_trace(result)))


def test_same_schedule_across_protocols_including_idle_and_recovery(benchmark, capsys):
    from architecture_fixtures import main

    main(["--compare-protocols"])
    assert "33 paired sessions" in capsys.readouterr().out


@pytest.mark.parametrize("policy", ["A", "B"])
async def test_round_baselines_are_independent_and_never_dispatch_a_truncated_stream(
    benchmark, policy, monkeypatch
):
    def forbidden(*args, **kwargs):
        pytest.fail("round scheduler entered the production runtime")

    monkeypatch.setattr(benchmark.Agent, "start", forbidden)

    async def interrupted(messages):
        yield call(1)
        raise OSError("no EOS")

    result = await benchmark.run_policy(
        policy,
        "interrupted",
        interrupted,
        {"read": ReadTool(forbidden, lambda *_: True)},
        verify=lambda *_: True,
    )
    assert result.reason == "INFERENCE_FAILED"
    assert not any(e.kind.startswith("tool.") for e in replay_trace(dump_trace(result)))


@pytest.mark.parametrize("policy", tuple("ABC"))
@pytest.mark.parametrize(
    ("frames", "max_requests", "max_tools", "expected"),
    [
        (call(1) + call(1), 2, 2, "DUPLICATE_CALL"),
        (call(1) + call(2), 2, 1, "TOOL_LIMIT"),
        (call(1), 1, 2, "INFERENCE_LIMIT"),
        ('{"type":"WAIT"}\n', 1, 2, "INFERENCE_FAILED"),
        (FINISH + "\n" + call(2), 2, 2, "FRAME_AFTER_TERMINAL"),
        ("\n", 2, 2, "NO_PROGRESS"),
        ('{"type":"TEXT","text":"which?","question":true}', 2, 2, "CANCELLED"),
    ],
)
async def test_policies_enforce_the_same_budget_and_terminal_rules(
    benchmark, policy, frames, max_requests, max_tools, expected
):
    from streampilot.agent import Limits

    async def script(messages):
        yield frames

    async def echo(proposal):
        return proposal.arguments

    result = await benchmark.run_policy(
        policy,
        "stop",
        script,
        {"read": ReadTool(echo, lambda *_: True)},
        verify=lambda *_: True,
        limits=Limits(max_requests=max_requests, max_tools=max_tools),
    )
    assert result.reason == expected and result.text is None
    assert replay_trace(dump_trace(result))[-1].detail == expected


@pytest.mark.parametrize("policy", tuple("ABC"))
def test_deadlines_close_every_unfinished_read_and_do_not_publish(benchmark, policy):
    from architecture_fixtures import _loop

    async def script(messages):
        yield call(1) + call(2)

    async def stall(proposal):
        await asyncio.Event().wait()

    with asyncio.Runner(loop_factory=_loop) as runner:
        result = runner.run(
            benchmark.run_policy(
                policy,
                "deadline",
                script,
                {"read": ReadTool(stall, lambda *_: True)},
                verify=lambda *_: True,
                timeout=0.1,
            )
        )
    assert result.reason == "DEADLINE" and result.text is None
    events = replay_trace(dump_trace(result))
    assert sum(e.kind == "tool.discarded" for e in events) == 2
    assert sum(e.kind == "tool.started" for e in events) == (1 if policy == "A" else 2)
