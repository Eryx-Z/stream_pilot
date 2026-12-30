"""The two transports expose the same task, budget and ability to run parallel reads."""

import asyncio
import json
from pathlib import Path

import pytest
from support.model_context import receipts


@pytest.fixture
def bench(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import stream_benchmark

    return stream_benchmark


@pytest.fixture
def puzzle(bench):
    doc = {
        "name": "a",
        "parameters": {"x": {"type": "integer"}},
        "description": "Identity",
    }
    return bench.Problem("x#y", "Two tasks", {"x": "f", "y": "g"}, [doc])


def test_missing_random_number_redraws_without_changing_the_callers_rng(
    bench, monkeypatch
):
    import random
    import sys
    from types import SimpleNamespace

    from stream_trial import calculate, single_draw

    class Tools:
        def number(self) -> int:
            if random.randrange(2):
                return 1

        def optional(self) -> int | None:
            return self.number()

        def text(self) -> str:
            return str(self.number())

        def failure(self) -> int:
            random.random()
            raise RuntimeError("failed tool")

    class Handler:
        def __init__(self, calls, config):
            self.class_instance = Tools()

        def _execute_funcs(self, calls):
            return [str(getattr(self.class_instance, calls[0][:-2])())]

    family = bench.FAMILIES[0]
    config = {family: SimpleNamespace(executer_handler=Handler)}
    monkeypatch.setitem(
        sys.modules,
        "constants.executer_config",
        SimpleNamespace(EXECUTER_CONFIG_MAPPING=config),
    )
    before = random.getstate()
    assert single_draw(family, "number()", 42) == "None"
    assert calculate(family, "number()", 42) == "1"
    # This sequence has four missing draws followed by a valid fifth.
    assert calculate(family, "number()", 51) == "None"
    assert calculate(family, "optional()", 42) == "None"
    assert calculate(family, "text()", 42) == "None"
    with pytest.raises(RuntimeError, match="failed tool"):
        calculate(family, "failure()", 42)
    assert random.getstate() == before


async def test_only_stream_releases_earlier_lines_before_clean_eos(bench, puzzle):
    prompts = []

    async def run_mode(mode):
        first = asyncio.Event()
        both = asyncio.Event()
        received = []
        requests = []

        async def call(domain, text, seed):
            received.append((domain, text, seed))
            first.set()
            if len(received) == 2:
                both.set()
            # Even the buffered arm must be able to run two calls in parallel.
            await asyncio.wait_for(both.wait(), 2)
            return "1"

        async def transport(messages, **kwargs):
            requests.append(messages)
            kwargs["counts"].update(input_tokens=20, output_tokens=10, total_tokens=30)
            if len(requests) == 1:
                for key in ("x", "y"):
                    yield (
                        json.dumps(
                            {
                                "type": "TOOL_CALL",
                                "name": "a",
                                "arguments": {"task_id": key, "params": {"x": 1}},
                            }
                        )
                        + "\n"
                    )
                    if mode == "stream" and key == "x":
                        await asyncio.wait_for(first.wait(), 2)
                    if mode == "buffered":
                        await asyncio.sleep(0)
                        assert not received
            else:
                yield '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'

        row = await bench.measure(
            puzzle, {"arm": mode, "delay_ms": {"x": 0, "y": 0}}, call, transport
        )
        assert row["answer"] == "ALL COMPLETED"
        assert len(received) == 2 and len(requests) == 2
        assert len(row["calls"]) == 2 and len(row["wire"]) == 2
        assert (row["calls"][0]["start"] < row["wire"][0]["end"]) == (mode == "stream")
        prompts.append((requests[0], received))

    await run_mode("buffered")
    await run_mode("stream")
    assert prompts[0] == prompts[1]


def test_schedule_is_complete_balanced_and_keeps_each_pair_together(bench, puzzle):
    from dataclasses import replace

    tasks = [replace(puzzle, name=str(i)) for i in range(10)]
    plan = bench.schedule(tasks)
    assert plan == bench.schedule(tasks)
    assert len(plan) == 40
    assert {r["case"] for r in plan} == {c.name for c in tasks}
    for i in range(0, len(plan), 4):
        block = plan[i : i + 4]
        assert len({r["case"] for r in block}) == 1
        assert {(r["profile"], r["arm"]) for r in block} == {
            (p, a) for p in ("native", "skew") for a in ("buffered", "stream")
        }
        for a, b in (block[:2], block[2:]):
            assert a["profile"] == b["profile"] and a["delay_ms"] == b["delay_ms"]
            assert sorted(a["delay_ms"].values()) == (
                [0, 0] if a["profile"] == "native" else [100, 1200]
            )
    for p in ("native", "skew"):
        assert sum(r["profile"] == p and r["arm"] == "stream" for r in plan[::2]) == 5


def test_public_inputs_strip_private_fields_and_discard_reference_order(bench):
    def filtered(steps, family):
        return [
            {"name": s.split("(")[0], "parameters": {}, "description": "ok"}
            for s in steps
        ]

    case = {
        "id": "x#y",
        "question": "do both",
        "raw_data": [
            {
                "id": "x",
                "involved_classes": [bench.FAMILIES[0]],
                "initial_config": {},
                "final_config": "private",
                "ground_truth": ["b(secret=1)", "a()"],
            },
            {
                "id": "y",
                "involved_classes": [bench.FAMILIES[1]],
                "initial_config": {},
                "result": "private",
                "ground_truth": ["a()"],
            },
        ],
    }
    public = bench.problem(case, filtered)
    assert "private" not in str(public) and "secret" not in str(public)
    assert [d["name"] for d in public.docs] == ["a", "b"]
    case["raw_data"][0]["involved_classes"] = ["other"]
    with pytest.raises(ValueError):
        bench.problem(case, filtered)


def test_mixed_task_permissions_follow_full_public_catalogs(bench, monkeypatch):
    import sys
    from types import SimpleNamespace

    from streampilot.agent import ToolCall

    first, second = bench.FAMILIES[:2]
    shared = {"name": "shared", "description": "", "parameters": {}}
    left = {"name": "left", "description": "", "parameters": {}}

    def public(steps, family, func_filter=True):
        assert steps == [] and not func_filter
        return [shared, left] if family == first else [shared]

    monkeypatch.setitem(sys.modules, "runner", SimpleNamespace(get_func_content=public))
    case = bench.Problem(
        "x#y#z", "Goal", {"x": first, "y": second, "z": first}, [left, shared]
    )
    tools = bench.catalog(case, None)
    schema = tools["left"].parameters["properties"]["task_id"]
    assert schema["enum"] == ["x", "z"]
    assert tools["shared"].parameters["properties"]["task_id"]["enum"] == [
        "x",
        "y",
        "z",
    ]
    schema["enum"].append("y")
    for key in case.domains:
        call = ToolCall("left", {"task_id": key, "params": {}})
        assert tools["left"].authorize(None, call) is (key != "y")
        assert tools["shared"].authorize(None, ToolCall("shared", call.arguments))


def test_incomplete_outcomes_never_win_by_stopping_early(bench):
    from stream_score import adjudicate

    for reason, covered, kinds, expected in (
        ("VERIFIED", 1, ["tool.completed"], True),
        ("VERIFIED", 0, ["tool.completed"], False),
        ("VERIFIED", 1, ["tool.completed", "tool.denied"], False),
        ("INFERENCE_LIMIT", 1, ["tool.completed"], False),
    ):
        events = [{"kind": k} for k in kinds]
        events.append(
            {
                "kind": "run.completed" if reason == "VERIFIED" else "run.blocked",
                "at_ns": 500_000_000,
                "detail": reason,
            }
        )
        ok, cost = adjudicate(events, covered)
        assert ok is expected
        assert cost == (500_000_000 if expected else 60_000_000_000)


def test_frozen_assignment_rejects_schedule_or_latency_changes(bench, puzzle, tmp_path):
    import stream_trial

    plans = bench.schedule([puzzle])
    store = tmp_path / "manifest.json"
    expected = {"jobs": plans}
    stream_trial.seal(store, expected, create=True)
    stream_trial.seal(store, expected)
    with pytest.raises(FileExistsError):
        stream_trial.seal(store, expected, create=True)
    expected["jobs"][1]["delay_ms"]["x"] += 1
    with pytest.raises(ValueError, match="manifest"):
        stream_trial.seal(store, expected)


def test_resume_preserves_prefix_and_rejects_truncated_or_reordered_trials(
    bench, puzzle, tmp_path
):
    from stream_trial import prefix

    jobs = bench.schedule([puzzle])
    path = tmp_path / "partial.jsonl"
    row = {
        "index": 0,
        "case": puzzle.name,
        "names": jobs[0],
        "manifest": "digest",
        "trace": {"events": [{"kind": "run.blocked"}]},
    }
    line = json.dumps(row)
    path.write_text(line + "\n")
    assert prefix(path, jobs, "digest") == 1
    for bad in (
        line,
        line + "\n" + line + "\n",
        json.dumps(dict(row, names=jobs[1])) + "\n",
    ):
        path.write_text(bad)
        with pytest.raises(ValueError):
            prefix(path, jobs, "digest")
        assert path.read_text() == bad


async def test_wire_audit_ties_each_tool_to_a_sealed_line_and_matching_arguments(
    bench, puzzle
):
    from copy import deepcopy

    from stream_audit import inspect_trial, replay

    async def compute(family, invocation, seed):
        return "1"

    async def transport(messages, **kwargs):
        kwargs["counts"].update(input_tokens=20, output_tokens=10, total_tokens=30)
        if receipts(messages[1]["content"]):
            yield '{"type":"TEXT","text":"ALL COMPLETED"}\n{"type":"FINISH"}'
            return
        for key in ("x", "y"):
            yield (
                json.dumps(
                    {
                        "type": "TOOL_CALL",
                        "name": "a",
                        "arguments": {"task_id": key, "params": {"x": 1}},
                    }
                )
                + "\n"
            )
            await asyncio.sleep(0.01)

    job = {
        "case": puzzle.name,
        "arm": "stream",
        "delay_ms": {"x": 0, "y": 0},
        "profile": "native",
    }
    row = await bench.measure(puzzle, job, compute, transport)
    row.update(index=0, manifest="manifest")
    accepted = inspect_trial(row, job, 0, "manifest")
    assert accepted == [("x", "a(x=1)"), ("y", "a(x=1)")]
    await replay(puzzle, row, compute, accepted)
    edited = deepcopy(row)
    edited["names"]["arm"] = "buffered"
    with pytest.raises(ValueError, match="release"):
        inspect_trial(edited, edited["names"], 0, "manifest")
    edited = deepcopy(row)
    edited["wire"][0]["lines"][0] = edited["wire"][0]["last"]
    with pytest.raises(ValueError, match="release"):
        inspect_trial(edited, job, 0, "manifest")
    for key, value in (
        ("text", "a(x=99)"),
        ("seed", 0),
        ("seed", 42.0),
        ("start", -1),
        ("stop", 10**20),
    ):
        edited = deepcopy(row)
        edited["calls"][0][key] = value
        with pytest.raises(ValueError):
            inspect_trial(edited, job, 0, "manifest")
    edited = deepcopy(row)
    edited["turns"][1]["input"] = "unverified"
    with pytest.raises(ValueError, match="input"):
        await replay(puzzle, edited, compute, accepted)
    edited = deepcopy(row)
    edited["calls"][0]["value"] = "wrong"
    with pytest.raises(ValueError, match="result"):
        await replay(puzzle, edited, compute, accepted)
    for expected in [(1, "manifest"), (0, "other")]:
        with pytest.raises(ValueError, match="assignment"):
            inspect_trial(row, job, *expected)


def test_paired_audit_does_not_infer_a_protocol_from_individual_calls(
    bench, puzzle, monkeypatch
):
    from stream_audit import validate_protocol
    from stream_trial import manifest

    # The archived manifest uses repository-relative paths for source digests.
    monkeypatch.chdir(Path(__file__).resolve().parents[3])
    current = manifest([puzzle])
    validate_protocol(current)
    for invalid in (
        dict(current, version=1),
        dict(current, tool_rng={"seed": 13, "max_draws": 4}),
        dict(current, version=3),
    ):
        with pytest.raises(ValueError, match="protocol"):
            validate_protocol(invalid)


def test_timing_log_is_bound_to_wire_duration_and_counts(bench, tmp_path):
    import gzip

    from stream_audit import server_evidence

    log = tmp_path / "timing.log.gz"
    raw = (
        "1 I slot print_timing: id 0 | task 23 | prompt eval time = 0.12 ms / 10 tokens\n"
        "2 I slot print_timing: id 0 | task 23 |        eval time = 2.01 ms / 20 tokens\n"
        "3 I slot print_timing: id 0 | task 23 |       total time = 2.13 ms / 30 tokens\n"
    )
    data = [
        {
            "turns": [
                {
                    "eos": True,
                    "usage": {
                        "input_tokens": 10,
                        "output_tokens": 20,
                        "total_tokens": 30,
                    },
                }
            ],
            "wire": [{"start": 1, "end": 3_000_001}],
        }
    ]
    log.write_bytes(gzip.compress(raw.encode()))
    server_evidence(log, data)
    for altered in (
        raw * 2,
        raw.replace("10 tokens", "20 tokens"),
        raw.replace("2.13 ms", "20.00 ms"),
    ):
        log.write_bytes(gzip.compress(altered.encode()))
        with pytest.raises(ValueError):
            server_evidence(log, data)


def test_incomplete_stream_never_seals_its_tail_or_releases_a_buffer(bench):
    from stream_audit import sealed_calls

    turn = {
        "output": '{"type":"TOOL_CALL","name":"a","arguments":{}}\n{"type":"TOOL_CALL","name":"a","arguments":{}}',
        "eos": False,
    }
    wire = {"lines": [7], "first": 3, "last": 10, "end": 11}
    assert list(sealed_calls("m1", turn, wire, "buffered")) == []
    assert [t for _, (_, t) in sealed_calls("m1", turn, wire, "stream")] == [7]
    turn["eos"] = True
    assert [t for _, (_, t) in sealed_calls("m1", turn, wire, "stream")] == [7, 11]
    assert [t for _, (_, t) in sealed_calls("m1", turn, wire, "buffered")] == [11, 11]


def test_position_control_changes_delay_not_questions_or_budget(bench):
    from collections import Counter

    from stream_position import assignments

    public, expected, jobs = assignments()
    assert len(public) == len(expected) == 16
    assert len(jobs) == 64
    assert Counter((job["profile"], job["arm"]) for job in jobs[::2]) == {
        ("first", "stream"): 8,
        ("last", "stream"): 8,
        ("first", "buffered"): 8,
        ("last", "buffered"): 8,
    }
    for a, b in zip(jobs[::2], jobs[1::2], strict=True):
        assert {a["arm"], b["arm"]} == set(bench.ARMS)
        assert a["profile"] == b["profile"] and a["case"] == b["case"]
        assert a["delay_ms"] == b["delay_ms"]
        delays = [a["delay_ms"][key] for key, _, _ in expected[a["case"]]]
        assert delays == (
            [1200, 100, 100] if a["profile"] == "first" else [100, 100, 1200]
        )
    assert len({p.goal for p in public}) == 16
    assert assignments()[2] == jobs


def test_no_arg_reads_must_supply_an_empty_object(bench, puzzle):
    from streampilot.agent import ToolCall

    puzzle.docs.append({"name": "draw", "parameters": {}, "description": "Draw"})
    tools = bench.catalog(puzzle, None)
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


@pytest.mark.parametrize("finish_tool", [None, "finish"])
async def test_native_advertises_exact_task_ids_from_first_request(
    bench, puzzle, finish_tool
):
    from architecture import run_policy
    from streampilot.agent import NativeProtocol, ToolCall

    requests = []

    async def model(request):
        requests.append(request)
        yield {
            "type": "response.completed",
            "response": {"status": "completed", "output": []},
        }

    tools = bench.catalog(puzzle, None)

    await run_policy(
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


async def test_fresh_reads_reproduce_the_upstream_receipt_even_after_a_retry(
    bench, puzzle
):
    import string
    from random import Random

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

    async def draw(domain, text, seed):
        # Same alphabet and draw as the pinned generate_random_string_of_length.
        rng = Random(seed)
        alphabet = string.ascii_letters + string.digits
        return "".join(rng.choice(alphabet) for _ in range(10))

    async def script(messages, *, counts, **kwargs):
        usage(counts)
        reads = receipts(messages[1]["content"])
        if not reads:
            yield call("x") + call("y")
        elif len(reads) == 2:
            yield call("x")
        else:
            yield END

    job = {"case": puzzle.name, "arm": "stream", "delay_ms": {"x": 0, "y": 0}}
    row = await bench.measure(puzzle, job, draw, script)
    assert [r["value"] for r in row["calls"]] == ["OhbVrpoiVg"] * 3
    assert [r["seed"] for r in row["calls"]] == [42] * 3
