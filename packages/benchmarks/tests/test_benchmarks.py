"""Exercise the optional benchmark entry points without any downloads."""

import json
import os
import subprocess
import sys
from hashlib import sha256

import pytest

from streampilot_benchmarks import benchmarks
from streampilot_benchmarks.swe_shift import permissions


def test_offline_prepare_requires_a_local_source(tmp_path, capsys):
    assert benchmarks.main(["prepare", "--offline", "--root", str(tmp_path)]) == 2
    assert "无法验证" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


def test_checkout_requires_clean_sources_and_matching_artifact(tmp_path, monkeypatch):
    def git(*args):
        return subprocess.check_output(
            [
                "git",
                "-c",
                "user.name=test",
                "-c",
                "user.email=local@example.com",
                "-c",
                "commit.gpgsign=false",
                *args,
            ],
            cwd=tmp_path,
            text=True,
        ).strip()

    git("init", "-q")
    file = tmp_path / "data"
    file.write_bytes(b"pinned")
    git("add", "data")
    git("commit", "-qm", "pin data")
    revision = git("rev-parse", "HEAD")
    source = ("unused", revision, "data", sha256(file.read_bytes()).hexdigest())
    monkeypatch.setitem(benchmarks.SOURCES, "test", source)
    assert benchmarks.verify_source("test", tmp_path) == revision
    (tmp_path / "extra.py").touch()
    with pytest.raises(ValueError, match="固定版本"):
        benchmarks.verify_source("test", tmp_path)
    (tmp_path / "extra.py").unlink()
    monkeypatch.setitem(benchmarks.SOURCES, "test", (*source[:3], "0" * 64))
    with pytest.raises(ValueError, match="校验失败"):
        benchmarks.verify_source("test", tmp_path)


def test_pilot_is_stable_and_never_overwrites(tmp_path, monkeypatch):
    source = tmp_path / "full.json"
    dest = tmp_path / "files.json"
    tasks = [{"id": key} for key in benchmarks.FILE_CASES]
    assert len({part for key in benchmarks.FILE_CASES for part in key.split("#")}) == 25
    source.write_text(json.dumps(tasks[::-1]))
    expected = (json.dumps(tasks, indent=2) + "\n").encode()
    monkeypatch.setattr(benchmarks, "PILOT_SHA256", sha256(expected).hexdigest())
    for _ in range(2):
        benchmarks._pilot(source, dest)
        assert dest.read_bytes() == expected
    dest.write_text("previous")
    with pytest.raises(FileExistsError):
        benchmarks._pilot(source, dest)
    assert dest.read_text() == "previous"
    source.write_text("[]")
    with pytest.raises(ValueError, match="缺少"):
        benchmarks._pilot(source, dest)


@pytest.mark.parametrize("name", ["asynctool", "swe-shift", "integration"])
def test_optional_cli_help_requires_no_external_dependencies(name, tmp_path):
    help_text = subprocess.check_output(
        [sys.executable, "-m", "streampilot_benchmarks", name, "--help"],
        cwd=tmp_path,
        text=True,
    )
    assert f"streampilot-benchmarks {name}" in help_text


@pytest.mark.parametrize(
    "suite,action", [("asynctool", "merge"), ("swe-shift", "collect")]
)
def test_full_result_commands_have_offline_help(suite, action):
    assert benchmarks.main([suite, action, "--help"]) == 0


def test_scratch_access_is_scoped_and_physical(tmp_path, monkeypatch):
    monkeypatch.setattr(os, "geteuid", lambda: 1000)
    commands = []

    def record(argv, *, check):
        assert check
        commands.append(argv)

    monkeypatch.setattr(subprocess, "run", record)
    scratch = tmp_path / "scratch"
    root = scratch / "swe-shift-pair-example" / "initial-root"
    root.mkdir(parents=True)
    outside = tmp_path / "other"
    outside.mkdir()
    permissions.share_export(root, scratch)
    assert commands == [
        ["setfacl", "-R", "-P", "-m", "u:0:rwX,d:u:1000:rwx,d:u:0:rwx", str(root)]
    ]
    root.rmdir()
    root.symlink_to(outside, target_is_directory=True)
    for path in (root, outside, scratch):
        with pytest.raises(ValueError, match="临时工作区"):
            permissions.share_export(path, scratch)
    assert len(commands) == 1


def test_rootless_docker_needs_no_setfacl_or_upstream_hook(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(os, "geteuid", lambda: 1000)
    docker = SimpleNamespace(
        run=lambda *args, **kwargs: SimpleNamespace(stdout='["name=rootless"]')
    )
    monkeypatch.setattr(permissions.shutil, "which", lambda path: None)
    permissions.install_workspace_access(docker)


def test_compare_pairs_real_runs_and_rejects_mismatches(tmp_path):
    from streampilot_benchmarks.asynctool.agent import MODELS, OPTIONS
    from streampilot_benchmarks.asynctool.compare import compare

    folders = [tmp_path / "immediate", tmp_path / "delayed"]

    def save(delay, **overrides):
        folder = folders[delay]
        folder.mkdir(exist_ok=True)
        common = {
            "source": benchmarks.SOURCES["asynctool"][1],
            "model": MODELS[0],
            "mode": "model",
            "offline": False,
            "base_url": "http://127.0.0.1:18085/v1",
            "max_turns": 26,
            "generation": OPTIONS,
            "input_sha256": "a" * 64,
            "delay": delay,
            **overrides,
        }
        config = {**common, "runner": {"filter_func": True}, "task_ids": ["a", "b"]}
        scores = {
            **common,
            "task_count": 2,
            "passed": 1,
            "subtask_count": 4,
            "subtasks_passed": 3,
            "tasks": [
                {
                    "id": key,
                    "calls": 3,
                    "returned": 3 - delay,
                    "stop": "all_completed",
                    "subtask_count": 2,
                    "subtasks_passed": 1 + int(index == delay),
                    "acc_final": int(index == delay),
                }
                for index, key in enumerate(config["task_ids"])
            ],
        }
        (folder / "summary.json").write_text(json.dumps(scores))
        (folder / "config.json").write_text(json.dumps(config))
        items, processes = [], []
        for row in scores["tasks"]:
            subs = [{"id": "s1"}, {"id": "s2"}]
            valid = {
                "raw_data": subs,
                "valid_data": {
                    "current_model_response_extract": [
                        {"s1": ["pwd()", "pwd()"], "s2": ["pwd()"]}
                    ]
                },
            }
            items.append({"id": row["id"], "valid": valid})
            results = [
                {
                    **s,
                    "check_execute_result": {"valid": True},
                    "check_class_instance": {"valid": i < row["subtasks_passed"]},
                }
                for i, s in enumerate(subs)
            ]
            processes.append({"id": row["id"], "sub_task": results})
        (folder / "model").mkdir(exist_ok=True)
        (folder / "model/result_valid.json").write_text(json.dumps({"items": items}))
        (folder / "process_list.json").write_text(json.dumps([processes[::-1]]))

    save(0)
    save(1)
    out = tmp_path / "result.json"
    assert (
        benchmarks.main(
            [
                "asynctool",
                "compare",
                "--immediate",
                str(folders[0]),
                "--delayed",
                str(folders[1]),
                "--out",
                str(out),
            ]
        )
        == 0
    )
    result = json.loads(out.read_bytes())
    assert result["paired_task_ids"] == {
        "both": [],
        "neither": [],
        "immediate_only": ["a"],
        "delayed_only": ["b"],
    }
    assert result["delayed"]["returned"] == 4
    assert result["delayed"]["repeated_calls"] == 2
    (folders[1] / "process_list.json").write_text("[]")
    with pytest.raises(ValueError, match="任务不一致"):
        compare(*folders)
    for change in ({"max_turns": 25}, {"offline": True}, {"input_sha256": "b" * 64}):
        save(1, **change)
        with pytest.raises(ValueError):
            compare(*folders)
