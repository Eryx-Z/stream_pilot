"""Protocol and evidence checks for the release retest. No live endpoint."""

import asyncio
import json
from collections import Counter
from copy import deepcopy
from pathlib import Path

import pytest


@pytest.fixture
def sdk(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import sdk_native
    import sdk_native_audit

    return sdk_native, sdk_native_audit


def test_sdk_rotation_and_delays(sdk):
    trial, _ = sdk
    cases = trial.questions()
    jobs = list(trial.jobs(cases))
    assert len(jobs) == 240 and len(cases) == 60
    assert len({c.goal for c in cases.values()}) == len(cases)
    assert len({key for c in cases.values() for key in c.records}) == 240
    for domain in trial.DOMAINS:
        subset = [j for j in jobs if cases[j["case"]].domain == domain]
        for cell in trial.CELLS:
            selected = [j for j in subset if (j["profile"], j["policy"]) == cell]
            assert sorted(j["wave"] for j in selected) == list(range(20))
            assert Counter(j["slow_index"] for j in selected) == dict.fromkeys(
                range(4), 5
            )
            for j in selected:
                assert sorted(j["delay_ms"].values()) == (
                    [0, 0, 0, 0] if cell[0] == "native" else [100, 100, 100, 1200]
                )
    for name in cases:
        rows = [j for j in jobs if j["case"] == name]
        assert len({(r["lane"], r["slow_index"]) for r in rows}) == 1
        assert sorted((j["profile"], j["policy"]) for j in rows) == list(trial.CELLS)


def scripted(case, model, fault=""):
    name, tool = next(iter(case.tools(None).items()))
    (param,) = tool.parameters["required"]

    async def send(request, *, counts):
        context = json.loads(request["input"][0]["content"])
        items = []
        if fault == "repeat":
            yield {
                "type": "response.created",
                "response": {
                    "id": "resp-" + str(len(context["receipts"])),
                    "model": model,
                    "status": "in_progress",
                },
            }
        if (not context["receipts"] and fault != "guess") or fault == "repeat":
            for i, key in enumerate(case.records):
                item = {
                    "type": "function_call",
                    "id": "fc" + str(i),
                    "call_id": str(i),
                    "name": name,
                    "arguments": json.dumps(
                        {param: "unknown" if fault == "denied" and not i else key}
                    ),
                }
                items.append(item)
                yield {
                    "type": "response.output_item.done",
                    "output_index": i,
                    "item": item,
                }
                # Make the first item observable before the last item in policy C.
                await asyncio.sleep(0.003)
        else:
            answer = list(case.records.values())
            if fault == "wrong":
                answer.reverse()
            items.append(
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": json.dumps(answer)}],
                }
            )
        counts.update(input_tokens=33, output_tokens=11, total_tokens=44)
        yield {
            "type": "response.completed",
            "response": {
                "status": "completed",
                "output": items,
                "model": model,
                "usage": dict(counts),
                "id": "resp-" + str(len(context["receipts"])),
            },
        }

    return send


@pytest.mark.parametrize("policy", ["B", "C"])
@pytest.mark.parametrize("fault", ["", "denied", "guess", "wrong"])
async def test_sdk_replays_native_calls_and_checks_receipts(sdk, policy, fault):
    trial, audit = sdk
    cases = trial.questions()
    job = next(
        j
        for j in trial.jobs(cases)
        if j["policy"] == policy and j["profile"] == "native"
    )
    case = cases[job["case"]]
    record = await trial.measure(case, job, scripted(case, trial.QWEN4, fault))
    row = await audit.inspect(case, job, record)
    assert row["strict"] == int(not fault)
    assert row["correct"] == int(fault != "wrong")
    assert row["score"] == (60 if fault else row["elapsed"])
    assert row["turns"] == (1 if fault == "guess" else 2)
    assert row["calls"] == {"denied": 3, "guess": 0}.get(fault, 4)
    if not fault:
        assert bool(row["early_reads"]) == (policy == "C")
        for field in ("input", "result", "clock", "usage"):
            changed = deepcopy(record)
            if field == "input":
                changed["turns"][-1]["request"] = "invalid"
            elif field == "result":
                changed["calls"][0]["value"] = {}
            elif field == "clock":
                changed["calls"][0]["start"] = 0
            else:
                changed["turns"][0]["usage"]["input_tokens"] += 1
            with pytest.raises(ValueError):
                await audit.inspect(case, job, changed)


async def test_sdk_tool_limit_keeps_failure_and_identifies_unreported_usage(sdk):
    trial, audit = sdk
    cases = trial.questions()
    job = next(j for j in trial.jobs(cases) if j["profile"] == "native")
    case = cases[job["case"]]
    rows = []
    for policy in ("B", "C"):
        assignment = {**job, "policy": policy}
        record = await trial.measure(
            case, assignment, scripted(case, trial.QWEN4, "repeat")
        )
        row = await audit.inspect(case, assignment, record)
        rows.append(row)
        assert row["reason"] == "TOOL_LIMIT" and not row["strict"]
        assert row["calls"] == row["proposed"] == 8
        assert row["score"] == 60 and row["turns"] == 3
        assert row["incomplete"] == int(policy == "C")
        assert row["tokens"] == (3 - row["incomplete"]) * 44
        assert audit.response_id(record["turns"][-1]) == "resp-8"
        if policy == "C":
            changed = deepcopy(record)
            changed["turns"][-1]["frames"].pop()
            with pytest.raises(ValueError):
                await audit.inspect(case, assignment, changed)
            changed = deepcopy(record)
            changed["turns"][0]["usage"] = {}
            with pytest.raises(ValueError, match="unexpected incomplete stream"):
                await audit.inspect(case, assignment, changed)
    estimates = audit.report.paired([rows[0]], [rows[1]])
    assert "tokens" not in estimates and estimates["score"]["mean"] == 0


def test_isolated_assignments_cannot_reuse_a_worker(sdk):
    import asynctool_isolated_audit as audit

    plan = {"assignments": [[0, "baseline", 1]], "task_ids": ["A"], "clients": 2}
    rows = [
        {"arm": arm, "index": 0, "delay": 1, "id": "A", "started": i * 2, "elapsed": 1}
        for i, arm in enumerate(("baseline", "streampilot"))
    ]
    assert audit.assignment(plan, rows, [10, 11]) == 1
    with pytest.raises(ValueError, match="reused process"):
        audit.assignment(plan, rows, [10, 10])
    rows[0]["started"] = 4
    with pytest.raises(ValueError, match="order"):
        audit.assignment(plan, rows, [10, 11])


async def test_reliability_matrices_cover_all_faults_and_interleavings(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    from itertools import permutations

    import reliability_matrix as study
    from write_faults import BACKENDS, CASES

    writes = await study.run_writes()
    assert [(r["contract"], r["case"]) for r in writes] == [
        (name, case) for name in BACKENDS for case in CASES
    ]
    states = await study.run_states()
    assert Counter(r["case"] for r in states) == {
        "revise": 1,
        "cancel": 1,
        "late": 1,
        "order": 6,
        "isolation": 1,
    }
    assert {tuple(r["order"]) for r in states if r["case"] == "order"} == set(
        permutations(range(3))
    )


def test_isolated_report_requires_all_delayed_rows(sdk, tmp_path):
    import asynctool_native_report as report

    path = tmp_path / "only-delayed.csv"
    header, *rows = (report.REPORT / "outcomes.csv").read_text().splitlines()
    path.write_text("\n".join([header, *rows[1424:]]) + "\n")
    assert len(report.parse(path, delays=(1,))) == 1424
    with pytest.raises(ValueError, match="incomplete"):
        report.parse(path)
    with pytest.raises(ValueError, match="invalid task assignment"):
        report.parse(report.REPORT / "outcomes.csv", delays=(1,))
