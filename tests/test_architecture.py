"""The four policies share one model protocol, not one scheduling loop."""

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


@pytest.mark.parametrize("policy", tuple("ABCD"))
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


@pytest.mark.parametrize("policy", tuple("ABCD"))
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
            if policy in "CD":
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
        policy in "CD"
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
            assert state["pending"] == []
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


@pytest.mark.parametrize("policy", ["C", "D"])
async def test_only_d_can_launch_dependent_work_before_unrelated_read_finishes(
    benchmark, policy
):
    reading = asyncio.Event()
    release = asyncio.Event()
    done = []
    inputs = []

    async def read(proposal):
        key = proposal.arguments["key"]
        if key == 1:
            reading.set()
            await release.wait()
        if key == 2 and policy == "C":
            release.set()
        if key == 3:
            release.set()
        done.append(key)
        return key

    async def wire(messages):
        state = json.loads(messages[1]["content"])
        inputs.append(state)
        if len(inputs) == 1:
            yield call(1)
            await reading.wait()
            yield call(2)
        elif len(inputs) == 2:
            yield call(3)
        elif state["pending"]:
            yield "\n"
        else:
            yield FINISH

    result = await benchmark.run_policy(
        policy,
        "three",
        wire,
        {"read": ReadTool(read, lambda *_: True)},
        verify=lambda turn, text: len(turn.receipts) == 3 and text == "done",
        timeout=1,
    )
    assert result.reason == "VERIFIED"
    assert done == ([2, 1, 3] if policy == "C" else [2, 3, 1])
    assert [p["call_id"] for p in inputs[1]["pending"]] == (
        [] if policy == "C" else ["m1.t1"]
    )
    assert replay_trace(dump_trace(result))[-1].kind == "run.completed"


def test_cross_round_critical_path_and_partial_wake_cost_are_measurable(benchmark):
    from architecture_fixtures import exercise

    results = {arm: exercise("fork", arm) for arm in benchmark.POLICIES}
    assert len({row["turns"][0]["input"] for row in results.values()}) == 1
    assert all(row["correct"] for row in results.values())
    assert {arm: r["elapsed_ms"] for arm, r in results.items()} == {
        "A": 18_000,
        "B": 17_000,
        "C": 17_000,
        "D": 12_000,
    }
    assert [len(row["turns"]) for row in results.values()] == [3, 3, 3, 4]
    assert [r["start_ms"] for r in results["D"]["reads"]] == [2000, 2000, 5000]
    assert results["D"]["turns"][1]["pending"] == ["a"]
    assert results["D"]["turns"][2]["proposals"] == []
    assert results["D"] == exercise("fork", "D")


def test_negative_controls_and_cost_of_an_unnecessary_partial_turn(benchmark):
    from architecture_fixtures import exercise

    def elapsed(name):
        return [exercise(name, p)["elapsed_ms"] for p in benchmark.POLICIES]

    assert elapsed("serial") == [11_000] * 4
    assert elapsed("parallel") == [13_000, 8000, 8000, 8000]
    assert elapsed("slow_first")[:3] == [8200, 8000, 7000]
    assert elapsed("slow_last")[:3] == [8200, 8000, 8000]
    assert elapsed("fast") == [4003, 4001, 4001, 4001]
    # D launches inference after 1 s when all it can do is wait for the
    # other result that arrives 0.1 s later. That request costs 2 s.
    assert elapsed("unnecessary") == [6100, 5100, 5100, 7000]
    assert all(exercise("two_chains", p)["correct"] for p in benchmark.POLICIES)


def test_bounded_partial_grace_coalesces_close_reads_and_keeps_long_overlap(benchmark):
    from architecture_fixtures import exercise

    for policy in benchmark.POLICIES:
        close = exercise("unnecessary", policy, partial_grace_s=0.2)
        assert len(close["turns"]) == 2 and close["correct"]
        assert close["elapsed_ms"] == (6100 if policy == "A" else 5100)
    fork = exercise("fork", "D", partial_grace_s=0.2)
    # Both partial snapshots pay the grace on this chain. B still takes 17 s.
    assert fork["correct"] and fork["elapsed_ms"] == 12400
    assert fork["turns"][1]["pending"] == ["a"]
    assert fork["turns"][1]["start_ms"] == 3200
    assert fork["reads"][2]["start_ms"] == 5200


def test_partial_grace_does_not_slide_past_its_first_wakeup(benchmark):
    from architecture_fixtures import exercise

    # Receipts at 4s, 5s and 6s. The second receipt must not reset the timer.
    row = exercise("parallel", "D", partial_grace_s=1.5)
    assert row["correct"]
    assert row["turns"][1]["start_ms"] == 5500
    assert row["turns"][1]["receipts"] == ["a", "b"]
    assert row["turns"][1]["pending"] == ["c"]


@pytest.mark.parametrize("policy", tuple("ABCD"))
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
        assert row["discarded"] == (1 if arm in ("C", "D") else 0)


def test_offline_suite_can_be_sealed_rechecked_and_refuses_overwrite(
    benchmark, tmp_path
):
    from architecture_fixtures import main

    main(["--save", str(tmp_path)])
    for name, count in (("e0", 32), ("e3", 12)):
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


@pytest.mark.parametrize("policy", tuple("ABCD"))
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


def test_e0_and_e3_match_the_checked_in_virtual_clock_archive(benchmark):
    from architecture_fixtures import main

    main(["--verify", str(Path(__file__).resolve().parents[1] / "reports/m6")])


def test_same_schedule_across_protocols_including_idle_and_recovery(benchmark, capsys):
    from architecture_fixtures import main

    main(["--compare-protocols"])
    assert "44 paired sessions" in capsys.readouterr().out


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


@pytest.mark.parametrize("policy", tuple("ABCD"))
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


@pytest.mark.parametrize("policy", tuple("ABCD"))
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


def test_scripted_decode_speed_sweep_holds_tool_delays_constant(benchmark, capsys):
    from architecture_fixtures import exercise, main

    for turn_ms in (100, 250, 500, 1000, 2000, 4000):
        serial = exercise("serial", "D", turn_ms=turn_ms)
        assert serial["elapsed_ms"] == 3000 + 4 * turn_ms
        batch = exercise("unnecessary", "B", turn_ms=turn_ms)
        partial = exercise("unnecessary", "D", turn_ms=turn_ms)
        assert batch["elapsed_ms"] == 1100 + 2 * turn_ms
        assert partial["elapsed_ms"] - batch["elapsed_ms"] == max(0, turn_ms - 100)
    main(["--sweep"])
    assert "2000 fork 17000 12000 5000" in capsys.readouterr().out
