"""Offline transcript, crossover and accounting checks for native Pi workflows."""

import gzip
import json
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "eval/pi_workflow/report.py"


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(SCRIPT.parents[1]))
    from pi_workflow import report

    return report


def task(i):
    return {
        "id": i,
        "targets": ["check", "a.py:f", "b.py:g", "c.py:h"],
        "values": [10 + i, 20, 30, 40],
    }


def trial(report, wave, i, start):
    r = wave["round"]
    b = wave["arm"] == "B"
    sample = task(i)
    targets = sample["targets"][r:] + sample["targets"][:r]
    expected = sample["values"][r:] + sample["values"][:r]
    calls, tools, receipts = [], [], []
    for j, (name, value) in enumerate(zip(targets, expected, strict=True)):
        key = {"id": f"c{j}", "name": "inspect"}
        args = {"turn": 0, "target": name, "argsHash": report.digest({"target": name})}
        output = {
            "value": value,
            "resultHash": report.digest([{"type": "text", "text": str(value)}]),
        }
        at = start + (j + 1) * 100
        calls.append({**key, **args, "at": at})
        tools.append(
            {
                **key,
                **args,
                **output,
                "start": start + 510 if b else at + 10,
                "end": start + 560,
                "ok": True,
            }
        )
        receipts.append({**key, **output, "at": start + 600 + j, "error": False})
    usage = {"input": 100, "output": 10, "cached": 0}
    return {
        **{k: wave[k] for k in ("round", "slow", "arm", "load")},
        "id": i,
        "start": start,
        "end": start + 800 + 100 * b + i,
        "requests": [
            {"at": start + t, "hash": report.digest([i, r, t])} for t in (10, 700)
        ],
        "turns": [
            {**usage, "at": start + 500, "stop": "toolUse"},
            {**usage, "at": start + 750, "stop": "stop"},
        ],
        "calls": calls,
        "tools": list(reversed(tools)),
        "receipts": receipts,
        "targets": targets,
        "expected": expected,
        "answer": json.dumps(expected),
        "status": "stop",
        "answerOK": True,
        "ok": True,
        "earlyMs": 0 if b else (90 if r else 390),
        "firstEarlyMs": 0 if b else 390,
    }


def study(folder, report, smoke=False):
    n = 4 if smoke else 16
    plan = []
    for r, slow in enumerate(["first", "last"]):
        for load in (1, 4):
            if smoke and load != (1, 4)[r]:
                continue
            for j in range(1 if smoke else n // load):
                ids = list(range(j * load, (j + 1) * load))
                for arm in ("BC", "CB")[(j + r) % 2]:
                    plan.append(
                        {"round": r, "slow": slow, "arm": arm, "ids": ids, "load": load}
                    )
    model = {
        "id": "Qwen/Qwen4-35B-A3B",
        "api": "openai-responses",
        "maxTokens": 512,
        "contextWindow": 65536,
    }
    manifest = {
        "smoke": smoke,
        "pi": "1.10.0",
        "clients": [1, 4],
        "clock": "ms",
        "model": model,
        "seed": 20261228,
        "requestMs": 55000,
        "taskCount": n,
        "tasks": [task(i) for i in range(n)],
        "plan": plan,
    }
    (folder / "manifest.json").write_text(json.dumps(manifest))
    batches = [
        [
            trial(report, w, i, index * 1000 + lane * 10)
            for lane, i in enumerate(w["ids"])
        ]
        for index, w in enumerate(plan)
    ]
    header = {
        "model": {
            "data": [{"id": model["id"], "root": "test", "max_model_len": 65536}]
        },
        "version": "test",
    }
    point = {
        "t": 0,
        "requests": 0,
        "prompt_tokens_total": 0,
        "generation_tokens_total": 0,
        "num_preemptions_total": 0,
        "prefix_cache_hits_total": 0,
        "num_requests_running": 0,
        "num_requests_waiting": 0,
        "kv_cache_usage_perc": 0,
    }
    count = 20 if smoke else 256
    end = {
        **point,
        "t": 100,
        "requests": count,
        "prompt_tokens_total": count * 100,
        "generation_tokens_total": count * 10,
    }
    with gzip.open(folder / "server.jsonl.gz", "wt") as f:
        for record in (header, point, end):
            print(json.dumps(record), file=f)
    return batches


def write(folder, batches):
    (folder / "trials.jsonl").write_text("".join(json.dumps(b) + "\n" for b in batches))


def test_full_crossover_and_concurrent_throughput(tmp_path, report):
    batches = study(tmp_path, report)
    write(tmp_path, batches)
    data = report.report(tmp_path)
    assert data["service"]["requests"] == 256
    assert data["all"]["both"] == data["all"]["C_faster"] == 64
    assert data["all"]["bootstrap_blocks"] == 4
    assert data["all"]["saved_ci95_s"] == pytest.approx([0.1, 0.1])
    assert len(data["waves"]) == 80
    seq = data["conditions"]["first_1"]
    assert seq["bootstrap_blocks"] == 16
    assert seq["C"]["mean_check_lead_s"] == pytest.approx(0.39)
    concurrent = data["conditions"]["last_4"]
    assert concurrent["bootstrap_blocks"] == 4
    assert concurrent["C"]["mean_check_lead_s"] == pytest.approx(0.09)
    assert concurrent["B"]["p95_s"] == pytest.approx(0.915)
    assert concurrent["B"]["p95_wave_s"] == pytest.approx(0.945)
    assert concurrent["B"]["sessions_per_s"] == pytest.approx(
        16 / (0.933 + 0.937 + 0.941 + 0.945)
    )
    assert concurrent["C"]["requests"] == 32
    assert concurrent["C"]["input"] == 3200


def test_smoke_wave_files_and_archive_match(tmp_path, report):
    batches = study(tmp_path, report, smoke=True)
    for i, b in enumerate(batches):
        (tmp_path / f"wave-{i}.json").write_text(json.dumps(b) + "\n")
    raw = json.loads(
        subprocess.check_output([sys.executable, "-IBS", SCRIPT, tmp_path])
    )
    assert raw["all"]["pairs"] == 5
    for p in tmp_path.glob("wave-*.json"):
        p.unlink()
    write(tmp_path, batches)
    assert raw == report.report(tmp_path)


def test_wrong_answer_retained_but_mislabelled_score_rejected(tmp_path, report):
    batches = study(tmp_path, report, smoke=True)
    batches[1][0].update(answer="[]", answerOK=False)
    write(tmp_path, batches)
    with pytest.raises(ValueError, match="score"):
        report.report(tmp_path)
    batches[1][0]["ok"] = False
    write(tmp_path, batches)
    pair = report.report(tmp_path)["conditions"]["first_1"]
    assert pair["B_only"] == pair["pairs"] == 1
    assert pair["C"]["passed_per_s"] == 0
    assert pair["both_mean_saved_s"] is None


@pytest.mark.parametrize(
    ("field", "edit", "reason"),
    [
        ("tools", {"start": 490}, "early baseline"),
        ("tools", {"start": 399}, "tool clock"),
        ("tools", {"end": 710}, "tool clock"),
        ("tools", {"resultHash": "a" * 64}, "tool result"),
        ("calls", {"argsHash": "a" * 64}, "arguments"),
        ("receipts", {"id": "c2"}, "receipt order"),
        ("receipts", {"value": 2}, "receipt content"),
        ("turns", {"input": -1}, "usage"),
    ],
)
def test_bad_event_rejected(report, field, edit, reason):
    row = trial(report, {"round": 0, "arm": "B", "load": 1, "slow": "first"}, 0, 0)
    row[field][0].update(edit)
    with pytest.raises(ValueError, match=reason):
        report.measure(row, task(0))


def test_mismatched_hash_or_server_counts_rejected(tmp_path, report):
    batches = study(tmp_path, report, smoke=True)
    request = batches[1][0]["requests"][0]
    old = request["hash"]
    request["hash"] = "a" * 64
    write(tmp_path, batches)
    with pytest.raises(ValueError, match="first request"):
        report.report(tmp_path)
    request["hash"] = old
    batches[1][0]["turns"][0]["input"] += 1
    write(tmp_path, batches)
    with pytest.raises(ValueError, match="service counters"):
        report.report(tmp_path)
