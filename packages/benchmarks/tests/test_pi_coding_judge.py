"""Offline checks for Pi repair grading. No Git history, models or namespaces needed."""

from pathlib import Path

import pytest


@pytest.fixture
def judge(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    from pi_coding import judge

    return judge


@pytest.fixture
def task(judge):
    case = judge.load_cases()["boltons-bits"]
    files = dict.fromkeys(case["files"], "initial")
    job = {key: case[key] for key in ("id", "caseHash", "writable", "prompt")}
    job.update(files=files, baseHash=judge.digest(files))
    trial = {key: job[key] for key in ("id", "caseHash", "baseHash")}
    trial.update(round=1, arm="C", changes={})
    return {case["id"]: case}, [job], trial


def test_pi_coding_prepare_keeps_tests_and_fixed_blobs_private(judge, monkeypatch):
    case = judge.load_cases()["boltons-bits"]
    target = case["writable"][0]
    calls = []

    def snapshot(repo, rev, files):
        return dict.fromkeys(files, rev)

    def check(files, tests):
        calls.append((files, tests))
        return ("passed" if files[target] == case["after"] else "tests_failed"), ""

    monkeypatch.setattr(judge, "snapshot", snapshot)
    monkeypatch.setattr(judge, "sandbox", check)
    (job,) = judge.prepare({case["id"]: case}, "boltons")
    assert set(job) == {"id", "caseHash", "files", "baseHash", "writable", "prompt"}
    assert calls == [
        (job["files"], case["tests"]),
        (job["files"] | {target: case["after"]}, case["tests"]),
    ]
    assert set(job["files"].values()) == {case["before"]}
    monkeypatch.setattr(judge, "sandbox", lambda *_: ("passed", ""))
    with pytest.raises(ValueError, match="expected tests_failed"):
        judge.prepare({case["id"]: case}, "boltons")


def test_pi_coding_rejects_mismatches_and_outside_writes(judge, task):
    cases, jobs, trial = task
    (job,) = jobs
    for changes in ({"test_task.py": ""}, {"upstream_test_mathutils.py": ""}):
        with pytest.raises(ValueError, match="invalid changes"):
            list(judge.score(cases, jobs, [trial | {"changes": changes}]))
    for key in ("caseHash", "baseHash"):
        with pytest.raises(ValueError, match="invalid trial"):
            list(judge.score(cases, jobs, [trial | {key: "mismatch"}]))
    with pytest.raises(ValueError, match="invalid trial"):
        list(judge.score(cases, jobs, [trial, trial]))
    job["files"]["mathutils.py"] = "altered"
    with pytest.raises(ValueError, match="invalid job"):
        list(judge.score(cases, jobs, [trial]))


@pytest.mark.parametrize(
    ("text", "status"),
    [("initial", "unchanged"), ("broken", "tests_failed"), ("patch", "passed")],
)
def test_pi_coding_requires_change_and_pass(judge, task, monkeypatch, text, status):
    cases, jobs, trial = task
    path = jobs[0]["writable"][0]

    def check(files, tests):
        assert text != "initial"
        assert files[path] == text
        return status, ""

    monkeypatch.setattr(judge, "sandbox", check)
    row = trial | {"changes": {path: text}}
    (report,) = judge.score(cases, jobs, [row])
    assert "changes" not in report
    assert report["grade"]["status"] == status
    assert report["grade"]["passed"] == (status == "passed")
    assert report["grade"]["changed"] == ([] if text == "initial" else [path])


def test_pi_coding_sandbox_fails_closed(judge, monkeypatch):
    for path in ("../escape.py", "/root.py", "test_task.py", "a/../b.py"):
        with pytest.raises(ValueError, match="invalid case path"):
            judge.sandbox({path: ""}, "")

    def missing_bwrap(command, **kwargs):
        assert "/usr/bin/bwrap" in command
        assert "--unshare-all" in command
        assert kwargs["env"] == {}
        raise FileNotFoundError("missing bwrap")

    monkeypatch.setattr(judge.subprocess, "run", missing_bwrap)
    with pytest.raises(FileNotFoundError, match="missing bwrap"):
        judge.sandbox({"source.py": ""}, "")
