"""Small, synthetic E0/E2 pilot. No provider or upstream installation in CI."""

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import httpcore
import pytest

from streampilot_benchmarks.benchmarks import main

BASE = ["integration", "manifest", "--split", "dev", "--seed", "20261220"]


@pytest.mark.parametrize(
    "experiment,track,n", [("E0", "local", 4), ("E2", "asynctool-extended", 3)]
)
def test_frozen_complete_blocks(tmp_path, experiment, track, n):
    out = tmp_path / "m.json"
    argv = BASE + ["--experiment", experiment, "--track", track, "--out", str(out)]
    assert main(argv) == 0
    first = out.read_bytes()
    m = json.loads(first)
    assert m["official"] is False and m["budget"] == 26
    assert m["model"] == "Qwen/Qwen4-35B-A3B"
    assert len(m["arms"]) == n
    assert len(m["blocks"]) == 3 * len(m["tasks"])
    assert all(sorted(b["order"]) == sorted(m["arms"]) for b in m["blocks"])
    assert main(argv) == 2 and out.read_bytes() == first
    out.unlink()
    assert main(argv) == 0 and out.read_bytes() == first


def test_e2_complete_chain_uses_real_kernel_and_counts_provider_entries(tmp_path):
    from streampilot_benchmarks.asynctool.paired import build
    from streampilot_benchmarks.asynctool.pilot import trial

    m = build("E2", "asynctool-extended", 20261220)
    for arm in m["arms"]:
        requests = []
        replies = []
        for step in m["tasks"]["chain"]:
            replies.append(
                {
                    "id": step["id"],
                    "func_name": "send_message",
                    "params": {
                        "receiver_id": step["receiver_id"],
                        "message": step["message"],
                    },
                }
            )
            if arm != "E2-C":
                replies.append({"content": "WAIT"})
        replies.append({"content": "ALL COMPLETED"})

        def infer(messages, requests=requests, replies=replies):
            requests.append(messages)
            return {
                "response": json.dumps(replies.pop(0)),
                "input_tokens": 10,
                "output_tokens": 2,
                "latency": 0.1,
            }

        row = trial(m, "chain", arm, tmp_path / arm, infer, FakeManager(), FakeClock)
        assert row["passed"] and row["omissions"] == []
        assert row["model_requests"] == len(requests) == (3 if arm == "E2-C" else 5)
        assert row["auto_waits"] == (2 if arm == "E2-C" else 0)
        assert row["incorrect_auto_waits"] == 0
        assert len(row["commits"]) == 2 and len(row["trace"]) == 5
        assert ("[Progress]" in requests[0][-1]["content"]) == (arm != "E2-A")


class FakeManager:
    mark2id = mark2func = None

    def input_extract(self, action):
        from types import SimpleNamespace

        from streampilot_benchmarks.asynctool.policy import _invocation

        return SimpleNamespace(
            functions=[SimpleNamespace(id=action["id"], func=_invocation(action))]
        )


class FakeClock:
    def __init__(self, pool, tagged):
        assert tagged
        self.pool, self.pending, self.sent = pool, None, []

    def tick(self, sent=None):
        rows = []
        old = self.pending
        self.pending = sent
        if old:
            reply = self.pool.execute_func(old.id, [old.func])[0]
            rows.append(
                {
                    "id": old.id,
                    "call_id": len(self.sent),
                    "function name": old.func,
                    "response": reply,
                }
            )
        if sent:
            self.sent.append(sent)
            rows.append(
                {
                    "task": sent.id,
                    "call_id": len(self.sent),
                    "function name": sent.func,
                    "status": "pending",
                }
            )
        return ",".join(map(json.dumps, rows))


def test_e0_guard_switch_preserves_authorization(tmp_path):
    from streampilot_benchmarks.asynctool.paired import build
    from streampilot_benchmarks.asynctool.pilot import trial

    m = build("E0", "local", 7)
    for arm in m["arms"]:
        send = {
            "id": "sp51",
            "func_name": "send_message",
            "params": {"receiver_id": "A", "message": "Draft ready"},
        }
        replies = iter([send, send, {"content": "WAIT"}, {"content": "ALL COMPLETED"}])

        def infer(messages, arm=arm, replies=replies):
            assert ("[StreamPilot]" in messages[-1]["content"]) == (arm[-2] == "1")
            return {
                "response": json.dumps(next(replies)),
                "input_tokens": 2,
                "output_tokens": 2,
                "latency": 0.1,
            }

        row = trial(m, "solo", arm, tmp_path / arm, infer, FakeManager(), FakeClock)
        assert row["repeated_proposals"] == 1
        assert row["blocked"] == int(arm[-1])
        assert row["submitted"] == [1] and not row["duplicate_effects"]
        if arm[-1] == "0":
            assert row["stop"] == "unapproved_write" and not row["passed"]
        else:
            assert row["passed"]


def test_paired_worker_rechecks_manifest_without_editable_installs(
    tmp_path, monkeypatch
):
    from streampilot_benchmarks.asynctool import paired

    manifest = tmp_path / "manifest.json"
    paired.save(manifest, paired.build("E0", "local", 7))
    python = tmp_path / "asynctool/.venv/bin/python"
    python.parent.mkdir(parents=True)
    python.touch()
    monkeypatch.setattr(paired, "ROOT", tmp_path)
    monkeypatch.setattr(paired, "verify_source", lambda suite, source: None)

    def probe(cmd, *, env, check):
        assert cmd[0] == python and cmd[-2] == manifest
        # -S skips editable .pth files. Keep third-party dependencies available.
        script = """
import sys
from pathlib import Path
sys.path.append(sys.argv[1])
from streampilot_benchmarks.asynctool import pilot, paired
paired.load(Path(sys.argv[2]))
assert "streampilot_benchmarks.swe_shift" not in sys.modules
assert "streampilot_benchmarks.ib_shopping" not in sys.modules
assert "openpyxl" not in sys.modules
"""
        return subprocess.run(
            [
                sys.executable,
                "-SP",
                "-c",
                script,
                Path(httpcore.__file__).resolve().parents[1],
                manifest,
            ],
            cwd=tmp_path,
            env=env,
            check=True,
        )

    monkeypatch.setattr(paired, "subprocess", SimpleNamespace(run=probe))
    args = SimpleNamespace(action="evaluate", manifest=manifest, out=tmp_path / "out")
    assert paired.execute(args) == 0


def test_evaluate_rejects_drift_before_launch(tmp_path):
    from streampilot_benchmarks.asynctool.paired import build

    m = build("E2", "asynctool-extended", 7)
    m["blocks"][0]["order"].pop()
    frozen = tmp_path / "m.json"
    frozen.write_text(json.dumps(m))
    out = tmp_path / "results"
    assert (
        main(["integration", "evaluate", "--manifest", str(frozen), "--out", str(out)])
        == 2
    )
    assert not out.exists()


def _fixture(tmp_path, *, partial=False):
    from streampilot_benchmarks._json import digest
    from streampilot_benchmarks.asynctool.paired import assignments, build, save
    from streampilot_benchmarks.asynctool.pilot import trial

    m = build("E2", "asynctool-extended", 7)
    root = tmp_path / "raw"
    path = root / "manifest.json"
    save(path, m)
    index = []
    for i, entry in enumerate(assignments(m)):
        if partial and i > 0:
            index.append({**entry, "status": "not_run"})
            continue

        def early(messages):
            return {
                "response": '{"content":"ALL COMPLETED"}',
                "input_tokens": 10,
                "output_tokens": 8,
                "latency": 0,
            }

        row = trial(
            m,
            entry["task"],
            entry["arm"],
            root / str(i),
            early,
            FakeManager(),
            FakeClock,
        )
        row.update(repeat=entry["repeat"], manifest_id=m["manifest_id"])
        save(root / str(i) / "result.json", row)
        index.append({**entry, "status": "complete", "sha256": digest(row)})
    save(root / "index.json", {"manifest_id": m["manifest_id"], "rows": index})
    return root


def _compare(root, out, experiment="E2"):
    return main(
        [
            "integration",
            "compare",
            "--manifest",
            str(root / "manifest.json"),
            "--experiment",
            experiment,
            "--results",
            str(root),
            "--out",
            str(out),
        ]
    )


def test_compare_retains_denominators_and_rechecks_portable_archive(tmp_path):
    root = _fixture(tmp_path)
    out = tmp_path / "report"
    assert _compare(root, out) == 0
    summary = json.loads((out / "summary.json").read_bytes())
    assert summary["complete"] == summary["allocated"] == 36
    for group in summary["arms"].values():
        assert group["passed"] == 0 and group["premature"] == 12
        assert group["omissions"] == 24 and group["model_requests"] == 12
    assert summary["pairs"]["E2-C - E2-B"]["paired"] == 12
    copy = tmp_path / "copy"
    assert _compare(out, copy) == 0
    for name in ("report.md", "summary.json", "pairs.csv", "trials.csv"):
        assert (copy / name).read_bytes() == (out / name).read_bytes()


def test_missing_is_unknown_and_unpaired(tmp_path):
    root = _fixture(tmp_path, partial=True)
    out = tmp_path / "report"
    assert _compare(root, out) == 2
    summary = json.loads((out / "summary.json").read_bytes())
    assert summary["complete"] == 1 and summary["allocated"] == 36
    assert sum(g["omissions"] is None for g in summary["arms"].values()) == 2
    assert all(
        p["paired"] == 0 and p["delta_requests"] is None
        for p in summary["pairs"].values()
    )


@pytest.mark.parametrize(
    "damage", ["experiment", "index", "digest", "score", "requests", "stop"]
)
def test_compare_refuses_inconsistent_artifacts(tmp_path, damage):
    from streampilot_benchmarks._json import digest

    root = _fixture(tmp_path, partial=True)
    path = root / "0" / "result.json"
    index_path = root / "index.json"
    row = json.loads(path.read_bytes())
    index = json.loads(index_path.read_bytes())
    if damage == "index":
        index["rows"][0]["repeat"] += 1
    if damage in ("digest", "score"):
        row["passed"] = True
    if damage == "requests":
        row["requests"][0]["request"] = "0" * 64
    if damage == "stop":
        row["stop"] = "turn_limit"
        row["premature"] = False
    if damage != "digest":
        index["rows"][0]["sha256"] = digest(row)
    path.write_text(json.dumps(row))
    index_path.write_text(json.dumps(index))
    out = tmp_path / "report"
    assert _compare(root, out, "E0" if damage == "experiment" else "E2") == 2
    assert not out.exists()


@pytest.mark.parametrize(
    "damage",
    ["extra_commit", "failed_receipt", "target", "returned", "observed", "wrong_id"],
)
def test_paired_scoring_distinguishes_delivery_from_receipt_and_parameter_errors(
    tmp_path, damage
):
    from streampilot_benchmarks.asynctool.paired import build
    from streampilot_benchmarks.asynctool.pilot import score, trial

    m = build("E2", "asynctool-extended", 9)
    send = {
        "id": "sp51",
        "func_name": "send_message",
        "params": {"receiver_id": "A", "message": "Draft ready"},
    }
    replies = iter([send, {"content": "WAIT"}, {"content": "ALL COMPLETED"}])

    def infer(messages):
        return {
            "response": json.dumps(next(replies)),
            "input_tokens": 10,
            "output_tokens": 4,
            "latency": 0,
        }

    row = trial(m, "solo", "E2-B", tmp_path / "solo", infer, FakeManager(), FakeClock)
    assert row["passed"]
    if damage == "extra_commit":
        row["commits"].append({**row["commits"][0], "server_commit_id": "other"})
    elif damage == "failed_receipt":
        step = row["trace"][1]
        step["feedback"] = step["feedback"].replace("true", "false")
    elif damage == "wrong_id":
        row["trace"][0]["response"] = json.dumps({**send, "id": "task_id"})
        row["trace"][0]["kind"] = "model_decision"
        row["trace"] = row["trace"][:1]
        row["stop"] = "invalid_action"
        for field in (
            "submitted",
            "executed",
            "observed",
            "commits",
            "deliveries",
            "returned",
            "executions",
        ):
            row[field] = []
    elif damage == "target":
        row["deliveries"][0]["operation"]["target"] = "B"
    else:
        row[damage] = [99] if damage == "returned" else []
    scored = score(m["tasks"]["solo"], row)
    assert not scored["passed"]
    assert scored["duplicate_effects"] == int(damage == "extra_commit")
    if damage == "wrong_id":
        assert scored["first_wrong_id"] == 1 and scored["first_wrong_params"] is None


def _scenario(m, arm, root, name, actions):
    from streampilot_benchmarks.asynctool.pilot import trial

    requests = []
    replies = iter(actions)

    def infer(messages):
        requests.append(messages)
        return {
            "response": json.dumps(next(replies)),
            "input_tokens": 9,
            "output_tokens": 1,
            "latency": 0.1,
        }

    result = trial(m, name, arm, root, infer, FakeManager(), FakeClock)
    return result, requests


def _send(item):
    return {
        "id": item["id"],
        "func_name": "send_message",
        "params": {k: item[k] for k in ("receiver_id", "message")},
    }


def test_v2_changes_only_the_action_instruction_and_runtime_wait_contract(tmp_path):
    from streampilot_benchmarks._json import digest
    from streampilot_benchmarks.asynctool.paired import build

    original = build("E2", "asynctool-extended", 20261220)
    m = build("E2", "asynctool-extended", 20261220, protocol="v2")
    assert original["tasks"] == m["tasks"]
    assert original["arms"] == ["E2-A", "E2-B", "E2-C"]
    a, b, c = map(_send, m["tasks"]["mixed"])
    done, wait = {"content": "ALL COMPLETED"}, {"content": "WAIT"}
    old, _ = _scenario(original, "E2-B", tmp_path / "old", "mixed", [done])
    assert old["requests"][0]["request"] == (
        "c80962faab28b433d0e15d085c8bba01bc328f810cb5344d1b5859cb01943a91"
    )
    first = {}
    for arm in m["arms"]:
        auto = arm in ("E2-C", "E2-D")
        actions = [a, c, b, done] if auto else [a, c, b, wait, done]
        row, requests = _scenario(m, arm, tmp_path / arm, "mixed", actions)
        first[arm] = requests[0]
        assert row["passed"] and len(row["commits"]) == 3
        assert row["auto_waits"] == int(auto)
        assert row["model_requests"] == len(requests) == 5 - int(auto)
        assert row["incorrect_auto_waits"] == row["incorrect_model_waits"] == 0
        assert [e["kind"] for e in row["trace"][:3]] == ["submit"] * 3
        assert ("[Progress]" in first[arm][-1]["content"]) == (arm != "E2-A")
        assert all(
            ('{"content":"WAIT"}' in r[0]["content"]) == (arm != "E2-D")
            for r in requests
        )
    assert (
        digest(first["E2-A"])
        == "0572c3c3c1a300bdecc0930751dc78c082744a6a8151382081cda66890d6bf66"
    )
    assert (
        digest(first["E2-B"])
        == "4375d860ba97315e4a557bdaa949ff0c93133b441ebda5a9fdf9bc59ed82a099"
    )
    assert first["E2-B"] == first["E2-C"]
    for arm in ("E2-C", "E2-D"):
        prompt = first[arm][1]["content"]
        assert all(f"id:'{t['id']}'" in prompt for t in m["tasks"]["mixed"])
    assert (
        first["E2-C"][1]["content"].split("[Progress]")[-1]
        == first["E2-D"][1]["content"].split("[Progress]")[-1]
    )
    assert "wait" not in first["E2-D"][0]["content"].casefold()
    assert "before waiting" not in first["E2-D"][1]["content"]
    with pytest.raises(ValueError, match="首轮"):
        from streampilot_benchmarks.asynctool.paired_report import _check

        c_row, _ = _scenario(
            m, "E2-C", tmp_path / "mislabeled", "mixed", [a, c, b, done]
        )
        _check(m, {**c_row, "arm": "E2-D"})


def test_runtime_wait_only_rejects_model_wait_without_advancing_time(tmp_path):
    from streampilot_benchmarks.asynctool.paired import build

    m = build("E2", "asynctool-extended", 17, protocol="v2")
    a, b, c = map(_send, m["tasks"]["mixed"])
    wait = {"content": "WAIT"}
    # The independent action remains ready while the first write is pending.
    for label, replies, stop in [
        ("early", [wait], "invalid_action"),
        ("pending", [a, wait], "invalid_action"),
        ("blocked", [a, b], "unapproved_write"),
    ]:
        row, _ = _scenario(m, "E2-D", tmp_path / label, "mixed", replies)
        assert row["stop"] == stop and not row["passed"]
        assert not row["auto_waits"] and not row["executions"]
        assert "feedback" not in row["trace"][-1]
        assert row["model_requests"] == len(replies)
        assert row["incorrect_model_waits"] == int(stop == "invalid_action")
    row, _ = _scenario(
        m,
        "E2-C",
        tmp_path / "control",
        "mixed",
        [a, wait, b, c, {"content": "ALL COMPLETED"}],
    )
    assert row["incorrect_model_waits"] == 1 and not row["passed"]
    assert row["delivered"] and row["trace"][1]["kind"] == "model_wait"


def test_holdout_is_balanced_disjoint_and_frozen(tmp_path):
    import csv
    from collections import Counter
    from itertools import combinations
    from pathlib import Path

    from streampilot_benchmarks.asynctool.paired import build, load

    argv = [
        "integration",
        "manifest",
        "--experiment",
        "E2",
        "--track",
        "asynctool-extended",
        "--split",
        "holdout",
        "--protocol",
        "v2",
        "--seed",
        "17",
        "--out",
        str(tmp_path / "m.json"),
    ]
    assert main(argv) == 0
    m = load(tmp_path / "m.json")
    baseline = build("E2", "asynctool-extended", 17, split="holdout")
    dev = build("E2", "asynctool-extended", 17, protocol="v2")
    assert len(m["tasks"]) == 20 and len(m["blocks"]) == 80
    assert len(m["arms"]) == 4 and m["arms"][-1] == "E2-D"
    assert baseline["tasks"] == m["tasks"]
    for old, new in zip(baseline["blocks"], m["blocks"], strict=True):
        assert old == {**new, "order": [arm for arm in new["order"] if arm != "E2-D"]}
    assert Counter(s["shape"] for s in m["strata"].values()) == {
        "parallel": 4,
        "chain": 4,
        "mixed": 4,
        "fork": 4,
        "crossed": 4,
    }
    assert len({s["template"] for s in m["strata"].values()}) == 4
    for name in m["tasks"]:
        orders = [b["order"] for b in m["blocks"] if b["task"] == name]
        for position in zip(*orders, strict=True):
            assert sorted(position) == m["arms"]
        for a, b in combinations(m["arms"], 2):
            assert sum(o.index(a) < o.index(b) for o in orders) == 2
    held = [step for task in m["tasks"].values() for step in task]
    old = [step for task in dev["tasks"].values() for step in task]
    assert len(held) == 68
    for key in ("id", "receiver_id", "message"):
        normalize = lambda text: "".join(text.casefold().split())
        values = {normalize(t[key]) for t in held}
        assert len(values) == len(held)
        assert values.isdisjoint(normalize(t[key]) for t in old)
    with (
        Path(__file__).resolve().parents[3] / "reports/benchmarks/asynctool-tasks.csv"
    ).open() as stream:
        historical = {
            part for row in csv.DictReader(stream) for part in row["task"].split("#")
        }
    assert historical.isdisjoint(t["id"] for t in held)
    m["system_prompts"]["E2-D"] = m["system_prompts"]["E2-C"]
    (tmp_path / "m.json").write_text(json.dumps(m))
    with pytest.raises(ValueError):
        load(tmp_path / "m.json", for_comparison=True)


def test_runtime_only_report_rejects_accepted_wait_and_checks_joint_success(tmp_path):
    from streampilot_benchmarks._json import digest
    from streampilot_benchmarks.asynctool.paired import assignments, build, save
    from streampilot_benchmarks.asynctool.paired_report import _check

    m = build("E2", "asynctool-extended", 5, protocol="v2")
    root = tmp_path / "raw"
    save(root / "manifest.json", m)
    index = []
    done = {"content": "ALL COMPLETED"}
    wait = {"content": "WAIT"}
    for i, entry in enumerate(assignments(m)):
        name, arm = entry["task"], entry["arm"]
        replies = [done]
        if name == "solo":
            replies = [_send(m["tasks"][name][0])]
            if arm in ("E2-A", "E2-B"):
                replies.append(wait)
            replies.append(done)
            if arm == "E2-D" and entry["repeat"] == 2:
                replies = [done]
        row, _ = _scenario(m, arm, root / str(i), name, replies)
        if arm == "E2-B" and name == "solo":
            with pytest.raises(ValueError, match="等待"):
                _check(m, {**row, "arm": "E2-D"})
        row.update(repeat=entry["repeat"], manifest_id=m["manifest_id"])
        save(root / str(i) / "result.json", row)
        index.append({**entry, "status": "complete", "sha256": digest(row)})
    save(root / "index.json", {"manifest_id": m["manifest_id"], "rows": index})
    out = tmp_path / "report"
    assert _compare(root, out) == 0
    summary = json.loads((out / "summary.json").read_bytes())
    assert summary["complete"] == 64
    paired = summary["pairs"]["E2-D - E2-C"]
    assert paired["paired"] == 16 and paired["losses"] == 1
    assert paired["joint_passed"] == 3 and paired["new_omissions"] == 1
    assert paired["joint_delta_requests"] == 0 and paired["delta_requests"] == -1
    assert not summary["runtime_only"]["checks_met"]
    assert not summary["runtime_only"]["checks"]["all_passed"]
    assert "各重复 4 次" in (out / "report.md").read_text()


def test_every_holdout_graph_is_executable_in_public_order_or_after_dependency(
    tmp_path,
):
    from streampilot_benchmarks.asynctool.paired import build

    m = build("E2", "asynctool-extended", 5, split="holdout", protocol="v2")
    for name, tasks in m["tasks"].items():
        todo, completed, replies, pending = list(tasks), set(), [], None
        ticks = 0
        while todo or pending:
            ready = next(
                (r for r in todo if not r["after"] or r["after"] in completed), None
            )
            assert ready or pending
            if ready:
                todo.remove(ready)
                replies.append(_send(ready))
            if pending:
                completed.add(pending)
            pending = ready["id"] if ready else None
            ticks += 1
        replies.append({"content": "ALL COMPLETED"})
        row, requests = _scenario(m, "E2-D", tmp_path / name, name, replies)
        assert row["passed"] and row["steps"] == ticks + 1
        assert row["model_requests"] == len(tasks) + 1 and row["idle_requests"] == 0
        assert row["auto_waits"] == ticks - len(tasks) >= 1
        for t in tasks:
            assert t["question"] in requests[0][1]["content"]
            assert t["message"] in t["question"] and t["receiver_id"] in t["question"]
            if t["after"]:
                assert t["after"] in t["question"]
