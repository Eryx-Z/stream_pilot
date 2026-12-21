"""Scripted wire fixtures for collection and audit. No inference backend."""

import asyncio
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def trial(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import architecture_trial

    return architecture_trial


@pytest.fixture
def puzzle(trial):
    from stream_benchmark import Problem

    return Problem(
        "x#y",
        "Two tasks",
        {"x": "f", "y": "g"},
        [
            {
                "name": "a",
                "parameters": {"x": {"type": "integer"}},
                "description": "Identity",
            }
        ],
    )


def job(policy):
    return {
        "case": "x#y",
        "policy": policy,
        "arm": "buffered" if policy in "AB" else "stream",
        "profile": "native",
        "delay_ms": {"x": 0, "y": 0},
    }


def call(key, n=1):
    return (
        json.dumps(
            {
                "type": "TOOL_CALL",
                "name": "a",
                "arguments": {"task_id": key, "params": {"x": n}},
            }
        )
        + "\n"
    )


END = '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'


def usage(counts):
    counts.update(input_tokens=20, output_tokens=10, total_tokens=30)


async def transport(messages, *, counts, **kwargs):
    usage(counts)
    if not json.loads(messages[1]["content"])["receipts"]:
        yield call("x")
        yield call("y")
    else:
        yield END


async def compute(domain, text, seed):
    assert domain in ("f", "g") and text == "a(x=1)" and isinstance(seed, int)
    return "1"


def test_archived_catalog_preserves_old_schema_and_authorization(trial, puzzle):
    from streampilot.agent import ToolCall

    tool = trial.catalog(puzzle, compute, legacy=True)["a"]
    assert tool.parameters["properties"]["task_id"] == {"type": "string"}
    assert not tool.authorize(None, ToolCall("a", {"task_id": "x_sum", "params": {}}))


def test_no_arg_reads_must_supply_an_empty_object(trial, puzzle):
    from streampilot.agent import ToolCall

    puzzle.docs.append({"name": "draw", "parameters": {}, "description": "Draw"})
    tools = trial.catalog(puzzle, compute)
    draw = tools["draw"]
    assert "params" in draw.parameters["required"]
    params = draw.parameters["properties"]["params"]
    assert params["additionalProperties"] is False
    assert "{}" in params["description"]
    assert draw.authorize(None, ToolCall("draw", {"task_id": "x", "params": {}}))
    for extra in ({}, {"params": None}, {"params": "{}"}, {"params": {"x": 1}}):
        assert not draw.authorize(None, ToolCall("draw", {"task_id": "x", **extra}))
    assert tools["a"].parameters["properties"]["params"]["properties"] == {
        "x": {"type": "integer"}
    }
    archived = trial.catalog(puzzle, compute, legacy=True)["draw"]
    assert archived.parameters["properties"]["params"] == {
        "type": "object",
        "properties": {},
    }


@pytest.mark.parametrize("finish_tool", [None, "finish"])
async def test_native_advertises_exact_task_ids_from_first_request(
    trial, puzzle, finish_tool
):
    from streampilot.agent import NativeProtocol, ToolCall

    requests = []

    async def model(request):
        requests.append(request)
        yield {
            "type": "response.completed",
            "response": {"status": "completed", "output": []},
        }

    tools = trial.catalog(puzzle, compute)
    await trial.run_policy(
        "C",
        puzzle.goal,
        model,
        tools,
        verify=lambda *_: False,
        protocol=NativeProtocol(question_tool=None, finish_tool=finish_tool),
    )
    first = requests[0]["tools"]
    assert first[0]["parameters"]["properties"]["task_id"] == {
        "type": "string",
        "enum": ["x", "y"],
    }
    if finish_tool:
        assert "task_id" not in first[-1]["parameters"]["properties"]
    # Schema hints cannot authorize an invented step ID.
    first[0]["parameters"]["properties"]["task_id"]["enum"].append("x_sum")
    for key in ("x", "y", "x_sum"):
        proposal = ToolCall("a", {"task_id": key, "params": {"x": 1}})
        assert tools["a"].authorize(None, proposal) is (key != "x_sum")


@pytest.mark.parametrize("policy", ("paired", *"ABCD"))
async def test_fresh_reads_reproduce_the_upstream_receipt_even_after_a_retry(
    trial, puzzle, policy
):
    import string
    from random import Random

    from stream_benchmark import measure as paired

    async def draw(domain, text, seed):
        # Same alphabet and draw as the pinned generate_random_string_of_length.
        rng = Random(seed)
        alphabet = string.ascii_letters + string.digits
        return "".join(rng.choice(alphabet) for _ in range(10))

    async def script(messages, *, counts, **kwargs):
        usage(counts)
        state = json.loads(messages[1]["content"])
        if not state["receipts"]:
            yield call("x") + call("y")
        elif state["pending"]:
            yield "\n"
        elif len(state["receipts"]) == 2:
            yield call("x")
        else:
            yield END

    if policy == "paired":
        row = await paired(puzzle, job("B"), draw, script)
    else:
        row = await trial.measure(puzzle, job(policy), draw, script)
    assert [r["value"] for r in row["calls"]] == ["OhbVrpoiVg"] * 3
    assert [r["seed"] for r in row["calls"]] == [42] * 3


async def test_old_paired_replay_rebuilds_inputs_with_the_original_seeds(trial, puzzle):
    from functools import partial
    from unittest.mock import patch

    import stream_benchmark
    from stream_audit import inspect_trial, replay

    # Frozen first-read seeds of x and y under the original M5 protocol.
    seeds = {"f": 14034938416516065647, "g": 15680524374391994747}

    async def original(domain, text, seed):
        return str(seeds[domain])

    async def recompute(domain, text, seed):
        return str(seed)

    assignment = job("B")
    archived = partial(stream_benchmark.session, legacy=True)
    with patch.object(stream_benchmark, "session", archived):
        row = await stream_benchmark.measure(puzzle, assignment, original, transport)
    row.update(index=0, manifest="archive")
    for record in row["calls"]:
        record["seed"] = seeds[puzzle.domains[record["task"]]]
    accepted = inspect_trial(row, assignment, 0, "archive", legacy=True)
    await replay(puzzle, row, recompute, accepted, legacy=True)
    with pytest.raises(ValueError, match="model input mismatch"):
        await replay(puzzle, row, recompute, accepted)


@pytest.mark.parametrize("policy", tuple("ABCD"))
async def test_first_input_matches_original_and_only_d_receives_pending(
    trial, puzzle, policy
):
    from stream_benchmark import measure as old_measure

    reference = await old_measure(puzzle, job("B"), compute, transport)
    seen, requests = [], []
    release = asyncio.Event()
    started = asyncio.Event()

    async def tool(domain, text, seed):
        seen.append((domain, text, seed))
        started.set()
        if domain == "f" and policy == "D":
            await asyncio.wait_for(release.wait(), 2)
        return await compute(domain, text, seed)

    async def script(messages, *, counts, **kwargs):
        state = json.loads(messages[1]["content"])
        assert "WAIT" not in messages[0]["content"]
        tools, _ = json.JSONDecoder().raw_decode(
            messages[0]["content"].split("\nTools\n", 1)[1]
        )
        assert tools[0]["parameters"]["properties"]["task_id"]["enum"] == ["x", "y"]
        requests.append(state)
        usage(counts)
        if len(requests) == 1:
            yield call("x")
            if policy in "CD":
                await asyncio.wait_for(started.wait(), 2)
            else:
                await asyncio.sleep(0)
                assert not seen
            yield call("y")
        elif state["pending"]:
            release.set()
            yield "\n"
        else:
            yield END

    row = await trial.measure(puzzle, job(policy), tool, script)
    assert row["answer"] == "ALL COMPLETED"
    assert row["turns"][0]["input"] == reference["turns"][0]["input"]
    assert len(row["turns"]) == len(requests) == (3 if policy == "D" else 2)
    assert bool(requests[1]["pending"]) == (policy == "D")
    assert (row["calls"][0]["start"] < row["wire"][0]["end"]) == (policy in "CD")
    assert [r["seed"] for r in row["calls"]] == [r["seed"] for r in reference["calls"]]
    assert all(t["eos"] and t["usage"]["total_tokens"] == 30 for t in row["turns"])


def test_cli_cannot_contact_inference_implicitly_or_by_abbreviation(trial, tmp_path):
    args = ["--stage", "e1", "--out", str(tmp_path / "run"), "--server-tag", "test"]
    for extra in ([], ["--resume"], ["--liv"]):
        with pytest.raises(SystemExit) as e:
            trial.main([*args, *extra])
        assert e.value.code == 2
    assert not (tmp_path / "run").exists()


async def test_collect_commits_failed_transport_and_resume_never_reruns_it(
    trial, puzzle, tmp_path
):
    from stream_trial import seal

    plan = {"jobs": [job(p) for p in "ABCD"]}
    seal(tmp_path / "manifest.json", plan, create=True)

    async def unavailable(messages, **kwargs):
        raise OSError("scripted failure")
        yield ""

    with pytest.raises(RuntimeError, match="transport"):
        await trial.collect(tmp_path, plan, [puzzle], compute, unavailable)
    path = tmp_path / "trials.jsonl"
    first = path.read_bytes()
    assert json.loads(first)["trace"]["events"][-1]["kind"] == "run.blocked"
    with pytest.raises(FileExistsError):
        await trial.collect(tmp_path, plan, [puzzle], compute, transport)
    await trial.collect(tmp_path, plan, [puzzle], compute, transport, resume=True)
    assert path.read_bytes().startswith(first)
    rows = [json.loads(line) for line in path.read_bytes().splitlines()]
    assert [r["index"] for r in rows] == list(range(4))
    assert [r["names"]["policy"] for r in rows] == list("ABCD")
    assert [r["answer"] for r in rows] == [None] + ["ALL COMPLETED"] * 3
    with pytest.raises(ValueError, match="incomplete run"):
        await trial.collect(tmp_path, plan, [puzzle], compute, transport, resume=True)
    path.write_bytes(first.rstrip())
    with pytest.raises(ValueError, match="invalid committed"):
        await trial.collect(tmp_path, plan, [puzzle], compute, transport, resume=True)


@pytest.mark.parametrize("policy", tuple("ABCD"))
async def test_audit_rebuilds_snapshots_and_rejects_modified_inputs_values_or_answers(
    trial, puzzle, policy
):
    from copy import deepcopy

    from architecture_audit import inspect

    row = await trial.measure(puzzle, job(policy), compute, transport)
    row.update(index=0, manifest="stamp")

    def calculate(family, text, seed):
        assert family in ("f", "g") and text == "a(x=1)"
        return "1"

    async def audit(row):
        return await inspect(puzzle, row, job(policy), 0, "stamp", calculate)

    accepted, extra = await audit(row)
    assert accepted == [("x", "a(x=1)"), ("y", "a(x=1)")]
    assert extra["pending_turns"] == extra["repeated"] == 0
    for field, value in (
        ("answer", "DONE"),
        ("calls", "fabricated"),
        ("turns", "stale"),
    ):
        changed = deepcopy(row)
        if field == "calls":
            changed[field][0]["value"] = value
        elif field == "turns":
            changed[field][-1]["input"] = value
        else:
            changed[field] = value
        with pytest.raises(ValueError):
            await audit(changed)
    changed = deepcopy(row)
    changed["turns"][-1]["output"] = END.replace("ALL COMPLETED", "DONE")
    with pytest.raises(ValueError):
        await audit(changed)


async def test_audit_counts_pending_and_repeated_calls_and_rejects_wrong_wake_policy(
    trial, puzzle
):
    from copy import deepcopy

    from architecture_audit import inspect

    release = asyncio.Event()

    async def tool(domain, text, seed):
        if domain == "f":
            await asyncio.wait_for(release.wait(), 2)
        return "1"

    async def script(messages, *, counts, **kwargs):
        state = json.loads(messages[1]["content"])
        usage(counts)
        if not state["receipts"]:
            yield call("x") + call("y")
        elif state["pending"] and len(state["receipts"]) == 1:
            yield call("y")
        elif state["pending"]:
            release.set()
            yield "\n"
        else:
            yield END

    row = await trial.measure(puzzle, job("D"), tool, script)
    row.update(index=0, manifest="stamp")
    accepted, extra = await inspect(puzzle, row, job("D"), 0, "stamp", lambda *_: "1")
    assert len(accepted) == 3 and extra["repeated"] == 1
    assert extra["pending_turns"] == 2 and extra["pending_without_read"] == 1
    wrong = deepcopy(row)
    wrong["names"] = job("C")
    with pytest.raises(ValueError, match="pending"):
        await inspect(puzzle, wrong, job("C"), 0, "stamp", lambda *_: "1")


async def test_audit_keeps_invalid_requests_and_denied_calls_as_failures(trial, puzzle):
    from architecture_audit import inspect

    async def script(messages, *, counts, **kwargs):
        usage(counts)
        if not json.loads(messages[1]["content"])["receipts"]:
            yield call("absent")
        else:
            yield "invalid JSON"

    row = await trial.measure(puzzle, job("A"), compute, script)
    row.update(index=0, manifest="stamp")
    accepted, extra = await inspect(puzzle, row, job("A"), 0, "stamp", lambda *_: "1")
    assert not accepted and not extra["repeated"]
    assert row["trace"]["events"][-1]["detail"] == "INFERENCE_FAILED"


async def test_reference_check_only_uses_test_steps_and_never_repeats_pending_work(
    trial, puzzle
):
    from architecture_preflight import reference_stream

    def step(k, n):
        return {"id": k, "func_name": "a", "params": {"x": n}}

    script = reference_stream(
        {puzzle.goal: {"x": [step("x", 1)], "y": [step("y", 1), step("y", 2)]}}
    )

    async def query(completed, pending):
        def item(key):
            return {"call": {"arguments": {"task_id": key}}}

        state = {
            "goal": puzzle.goal,
            "receipts": [item(k) for k in completed],
            "pending": [item(k) for k in pending],
        }
        return "".join(
            [
                chunk
                async for chunk in script(
                    [{}, {"content": json.dumps(state)}], counts={}
                )
            ]
        )

    assert await query([], []) == call("x") + call("y")
    assert await query(["y"], ["x"]) == call("y", 2)
    assert await query(["y", "y"], ["x"]) == "\n"
    assert await query(["x", "y", "y"], []) == END


async def test_offline_script_forwards_the_observed_typed_receipt(trial):
    from architecture_preflight import reference_stream

    steps = [
        {"id": "k", "func_name": "draw", "params": {}},
        {"id": "k", "func_name": "use", "params": {"items": [1, 2], "n": 3}},
    ]
    script = reference_stream({"goal": {"k": steps}}, {("goal", "k", 1): "items"})
    state = {
        "goal": "goal",
        "receipts": [{"call": {"arguments": {"task_id": "k"}}, "value": "[7, 8]"}],
        "pending": [],
    }
    messages = [{}, {"content": json.dumps(state)}]
    (line,) = [chunk async for chunk in script(messages, counts={})]
    assert json.loads(line)["arguments"]["params"] == {"items": [7, 8], "n": 3}
    assert steps[1]["params"]["items"] == [1, 2]


def test_preflight_distinguishes_full_tool_coverage_from_a_missing_finish(
    trial, puzzle
):
    from architecture_audit import inspect
    from architecture_fixtures import _loop
    from architecture_preflight import reference_stream, verify_scripted
    from stream_report import metrics

    # Two independent chains. Each of eight receipts arrives separately.
    steps = {
        k: [{"id": k, "func_name": "a", "params": {"x": n}} for n in range(4)]
        for k in puzzle.domains
    }

    async def tool(domain, text, seed):
        await asyncio.sleep(0.01 if domain == "f" else 0.077)
        return "1"

    async def run(policy):
        script = reference_stream({puzzle.goal: steps})
        row = await trial.measure(puzzle, job(policy), tool, script)
        row.update(index=0, manifest="stamp")
        calls, extra = await inspect(
            puzzle, row, job(policy), 0, "stamp", lambda *_: "1"
        )
        assert len(calls) == 8
        grade = dict(extra, acc_final=1, subtasks_passed=2)
        return row, grade

    with asyncio.Runner(loop_factory=_loop) as runner:
        baseline, score = runner.run(run("B"))
        assert verify_scripted(baseline, score, steps)
        assert len(baseline["turns"]) == 5
        row, score = runner.run(run("D"))
    result = metrics(row, score)
    assert result["terminal"] == "INFERENCE_LIMIT" and result["requests"] == 8
    assert not result["strict"] and result["cost_ns"] == 60_000_000_000
    assert not verify_scripted(row, score, steps)
    with pytest.raises(ValueError, match="terminal"):
        verify_scripted(row, dict(score, pending_turns=0), steps)
    row["calls"][-1]["text"] = "a(x=0)"
    with pytest.raises(ValueError, match="reference calls"):
        verify_scripted(row, score, steps)
