"""Behavior of the repository workload at its model and tool boundaries."""

import json
from collections import Counter
from itertools import permutations
from pathlib import Path

import pytest


def test_three_studies_require_one_backend_and_distinct_windows(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    from verify_m6_full import check_windows

    def save(name, start, end, model="fixed"):
        path = tmp_path / name
        path.parent.mkdir(exist_ok=True)
        stats = {"start": start, "end": end, "server": {"model": model}}
        path.write_text(json.dumps({"service": stats}))

    save("analysis.json", 1, 10)
    save("repo/summary.json", 11, 20)
    save("single/comparison.json", 22, 30)
    check_windows(tmp_path)
    save("repo/summary.json", 9, 20)
    with pytest.raises(ValueError, match="window"):
        check_windows(tmp_path)
    save("repo/summary.json", 11, 20, "changed")
    with pytest.raises(ValueError, match="server"):
        check_windows(tmp_path)


@pytest.fixture
def repo(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import architecture_repo

    return architecture_repo


def test_each_symbol_receives_every_check_and_policy_in_balanced_orders(repo):
    jobs = repo.assignments()
    assert jobs == repo.assignments()
    assert len(jobs) == 288
    assert len({job["symbol"] for job in jobs}) == 48
    cases = [jobs[i : i + 6] for i in range(0, len(jobs), 6)]
    assert all(len({j["symbol"] for j in case}) == 1 for case in cases)
    assert sum(case[0]["check"] == "tests" for case in cases) == 24
    assert sum(case[0]["check_first"] for case in cases) == 24
    for check in ("lint", "tests"):
        orders = Counter(
            tuple(j["policy"] for j in case if j["check"] == check) for case in cases
        )
        assert orders == {p: 8 for p in permutations("BCD")}


def test_tools_need_the_exact_input_and_visible_filename(repo):
    from streampilot.agent import Receipt, ToolCall, Turn

    job = {
        "symbol": "AgentRuntime.listen",
        "check": "lint",
        "policy": "C",
        "check_first": True,
    }
    tools = repo.tools(job, None)
    first = Turn(1, "m1", 1, ("goal",), (), (), ())
    find = ToolCall("locate", {"symbol": "AgentRuntime.listen"})
    read = ToolCall(
        "definition", {"file": "runtime.py", "symbol": "AgentRuntime.listen"}
    )
    assert tools["locate"].authorize(first, find)
    assert tools["run_check"].authorize(first, ToolCall("run_check", {"check": "lint"}))
    assert not tools["run_check"].authorize(
        first, ToolCall("run_check", {"check": "tests"})
    )
    assert not tools["definition"].authorize(first, read)
    second = Turn(
        1, "m2", 5, ("goal",), (Receipt("m1.t1", find, "runtime.py"),), (), ()
    )
    assert tools["definition"].authorize(second, read)
    for change in (
        {"file": "../runtime.py"},
        {"symbol": "AgentRuntime.cancel"},
        {"extra": 1},
    ):
        forged = ToolCall("definition", read.arguments | change)
        assert not tools["definition"].authorize(second, forged)


def proposals(*calls):
    return "".join(
        json.dumps({"type": "TOOL_CALL", "name": key, "arguments": args}) + "\n"
        for key, args in calls
    )


@pytest.mark.parametrize("policy", "BCD")
async def test_run_requires_exact_terminal_answer_and_three_real_receipts(repo, policy):
    job = {
        "symbol": "AgentRuntime.listen",
        "check": "lint",
        "policy": policy,
        "check_first": True,
    }
    path = Path("src/streampilot/agent/runtime.py")
    declaration = next(
        i
        for i, s in enumerate(path.read_text().splitlines(), 1)
        if s.startswith("    async def listen(")
    )

    async def model(messages, *, counts, **kwargs):
        received = json.loads(messages[1]["content"])["receipts"]
        counts.update(input_tokens=20, output_tokens=10, total_tokens=30)
        if not received:
            yield proposals(
                ("run_check", {"check": "lint"}), ("locate", {"symbol": job["symbol"]})
            )
        elif len(received) == 2:
            yield proposals(
                ("definition", {"file": "runtime.py", "symbol": job["symbol"]})
            )
        else:
            yield (
                json.dumps({"type": "TEXT", "text": f"PASS,{declaration}"})
                + '\n{"type":"FINISH"}'
            )

    row = await repo.measure(job, model)
    assert row["trace"]["events"][-1]["detail"] == "VERIFIED"
    assert row["answer"] == f"PASS,{declaration}"
    assert {r["name"] for r in row["calls"]} == {"run_check", "locate", "definition"}
    assert len(row["turns"]) == len(row["wire"]) == 3
    from architecture_repo_report import audit

    expected = ("runtime.py", declaration)
    result = await audit(job, row, expected)
    assert result["strict"] == 1
    assert result["requests"] == 3
    assert 0 < result["request_ns"] <= result["elapsed_ns"]
    assert result["definition_during_check"] == 0
    for kind in ("tool.proposed", "tool.started"):
        event = next(e for e in row["trace"]["events"] if e["kind"] == kind)
        original = event["detail"]
        event["detail"] = "forged"
        with pytest.raises(ValueError, match="unredacted"):
            await audit(job, row, expected)
        event["detail"] = original
    row["calls"][-1]["name"] = "locate"
    with pytest.raises(ValueError, match="changed tool"):
        await audit(job, row, expected)
    row["calls"][-1]["name"] = "definition"
    row["calls"][-1]["value"] += 1
    with pytest.raises(ValueError, match="receipt"):
        await audit(job, row, expected)


async def test_model_cannot_finish_from_a_guess_without_receipts(repo):
    job = repo.assignments()[0]
    _, line = repo.symbols()[job["symbol"]]

    async def guess(messages, *, counts, **kwargs):
        counts.update(input_tokens=10, output_tokens=10, total_tokens=20)
        yield (
            json.dumps({"type": "TEXT", "text": f"PASS,{line}"}) + '\n{"type":"FINISH"}'
        )

    row = await repo.measure(job, guess)
    assert row["answer"] is None
    assert row["trace"]["events"][-1]["detail"] == "FINISH_REJECTED"
    from architecture_repo_report import audit

    result = await audit(job, row, repo.symbols()[job["symbol"]])
    assert result["strict"] == 0
    assert result["cost_ns"] == 60 * 10**9
    row["turns"][0]["input"] = "unmatched"
    with pytest.raises(ValueError, match="input"):
        await audit(job, row, repo.symbols()[job["symbol"]])


def test_repository_primary_matches_symbols_and_counts_both_checks_once(repo):
    from architecture_repo_report import summarize

    rows = []
    for symbol in ("x", "y"):
        for check in ("tests", "lint"):
            for policy in "BCD":
                sec = 12 if policy == "B" else 8 if check == "tests" else 13
                rows.append(
                    {
                        "symbol": symbol,
                        "check": check,
                        "policy": policy,
                        "strict": 1,
                        "cost_ns": sec * 10**9,
                        "elapsed_ns": sec * 10**9,
                        "requests": 3,
                        "tools": 3,
                        "partial": 0,
                        "overlap_turns": 0,
                        "stale_finishes": 0,
                        "input_tokens": 100,
                        "output_tokens": 5,
                        "incomplete": 0,
                        "terminal": "VERIFIED",
                        "check_ns": 10**9,
                        "request_ns": 6 * 10**9,
                        "definition_during_check": 0,
                        "check_first_actual": True,
                        "check_first": symbol == "x",
                    }
                )
    data = summarize(rows, draws=40)
    assert data["primary"]["symbols"] == 2
    assert data["primary"]["mean_saved_s"] == 1.5
    assert data["primary"]["ci95_s"] == [1.5, 1.5]
    assert data["primary"]["positive"]
    assert data["combined"]["D_vs_C"]["mean_saved_s"] == 0
    tests = data["profiles"]["tests"]
    assert tests["both"]["D_vs_B"]["outside_saved_s"] == 4
    assert tests["both"]["D_vs_B"]["request_saved_s"] == 0
    assert tests["by_mention"]["locate_first"]["D_vs_B"]["pairs"] == 1
    # A gain on the other check cannot compensate for a lost strict success.
    one_loss = [
        {**r, "strict": 0, "cost_ns": 60 * 10**9}
        if i == 2
        else {**r, "cost_ns": 59 * 10**9}
        if r["policy"] == "B"
        else r
        for i, r in enumerate(rows)
    ]
    adverse = summarize(one_loss, draws=40)["primary"]
    assert adverse["ci95_s"][0] > 0
    assert not adverse["positive"]
    with pytest.raises(ValueError, match="incomplete"):
        summarize(rows[:-1])
    with pytest.raises(ValueError, match="duplicate"):
        summarize(rows + rows[:1])


def test_repo_journal_keeps_failed_entries_and_rejects_broken_suffix(repo, tmp_path):
    path = tmp_path / "trials.jsonl"
    jobs = repo.assignments()
    blocked = {
        "index": 0,
        "manifest": "stamp",
        "names": jobs[0],
        "case": jobs[0]["symbol"],
        "trace": {
            "events": [{"kind": "run.blocked", "detail": "DEADLINE", "at_ns": 20}]
        },
        "load_ns": [100, 120],
    }
    path.write_text(json.dumps(blocked) + "\n")
    assert list(repo.committed(path, jobs, "stamp")) == [blocked]
    for changes in (
        {"index": 2},
        {"manifest": "bad"},
        {"load_ns": [108, 125]},
        {"case": "changed"},
    ):
        row = {
            **blocked,
            "index": 1,
            "names": jobs[1],
            "load_ns": [121, 145],
            **changes,
        }
        path.write_text(json.dumps(blocked) + "\n" + json.dumps(row) + "\n")
        with pytest.raises(ValueError):
            list(repo.committed(path, jobs, "stamp"))


async def test_definition_overlaps_unfinished_check_only_after_locate(
    repo, monkeypatch
):
    """Use a controlled checker so the test is independent of the host's test duration."""
    import asyncio

    from architecture_repo_report import audit

    job = {
        "symbol": "AgentRuntime.listen",
        "check": "tests",
        "policy": "D",
        "check_first": True,
    }
    done = asyncio.Event()
    monkeypatch.setattr(repo, "GRACE_MS", 0)

    async def check(name):
        await asyncio.wait_for(done.wait(), timeout=5)
        return {"status": "PASS", "tests": 414}

    monkeypatch.setattr(repo, "check_repo", check)

    async def model(messages, *, counts, **kwargs):
        values = {
            r["call"]["name"]: r["value"]
            for r in json.loads(messages[1]["content"])["receipts"]
        }
        counts.update(input_tokens=20, output_tokens=10, total_tokens=30)
        if not values:
            yield proposals(
                ("locate", {"symbol": job["symbol"]}), ("run_check", {"check": "tests"})
            )
        elif "definition" not in values:
            yield proposals(
                ("definition", {"symbol": job["symbol"], "file": values["locate"]})
            )
        elif "run_check" not in values:
            done.set()
            yield "\n"
        else:
            yield (
                json.dumps({"type": "TEXT", "text": f"PASS,{values['definition']}"})
                + '\n{"type":"FINISH"}'
            )

    row = await repo.measure(job, model)
    metrics = await audit(job, row, repo.symbols()[job["symbol"]])
    assert metrics["strict"] == 1
    assert metrics["overlap_turns"] == 1
    assert metrics["definition_during_check"] == 1
    assert metrics["partial"] == 2
    assert metrics["requests"] == 4
