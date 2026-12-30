"""Offline checks for path confinement, exact edits and test-container isolation."""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from streampilot_benchmarks.swe_verified import workspace

IMAGE = "swebench/sweb.eval.x86_64.scikit-learn_1776_scikit-learn-14141:latest"


@pytest.fixture
def tree(tmp_path, monkeypatch):
    # Reuse the production helper code on a test-owned git fixture, never a
    # caller-supplied repository or test command. No Docker or network required.
    def local_exec(*args, data=b""):
        assert args[0] == "exec"
        if args[1] == "-i":
            assert args[3].endswith("/python")
            assert json.loads(data)["path"]
            cmd = [sys.executable, *args[4:]]
        else:
            assert args[2] == "git" or args[4].startswith("git ")
            cmd = args[2:]
        result = subprocess.run(
            cmd, input=data, capture_output=True, cwd=tmp_path, check=False
        )
        if result.returncode == 3:
            raise ValueError(result.stdout.decode())
        result.check_returncode()
        return result.stdout.decode()

    def git(*args):
        subprocess.run(["git", *args], cwd=tmp_path, check=True)

    (tmp_path / "demo.py").write_text("a = 1\nb = 1\n")
    (tmp_path / "linked").symlink_to(tmp_path.parent)
    git("init", "-q")
    git("add", "demo.py")
    git(
        "-c",
        "user.name=Test",
        "-c",
        "user.email=t@example.org",
        "commit",
        "-qm",
        "base",
    )
    monkeypatch.setattr(workspace, "_docker", local_exec)
    return workspace.Workspace(IMAGE)


def test_literal_read_and_search(tree):
    assert tree.diff() == ""
    assert tree.read("demo.py", 2, 2) == "2: b = 1"
    assert tree.search("a = 1") == "demo.py:1:a = 1\n"
    assert tree.search("a.*") == ""
    assert tree.files(".py") == "demo.py\n"
    assert tree.files("*.py") == ""
    with pytest.raises(ValueError):
        tree.read("demo.py", 0)


def test_environment_probe_uses_tracked_names_without_loading_code(tree, tmp_path):
    marker = tmp_path / "ran"
    for path in [
        "pytest.py",
        "sitecustomize.py",
        "tests/runtests.py",
        "bin/test",
        "tests/test_import.py",
        "pyproject.toml",
        "test;echo",
        "tox.ini",
    ]:
        target = tmp_path / path
        target.parent.mkdir(exist_ok=True)
        target.write_text("open('ran', 'w').close()\n")
    subprocess.run(["git", "add", "."], cwd=tmp_path, check=True)
    (tmp_path / "run_tests.py").touch()
    result = json.loads(
        subprocess.check_output(
            [sys.executable, "-IS", "-c", workspace._PROBE], cwd=tmp_path
        )
    )
    assert not marker.exists()
    assert result["python"] == f"{sys.version_info.major}.{sys.version_info.minor}"
    assert result["runners"] == ["bin/test", "tests/runtests.py"]
    assert result["configs"] == ["pyproject.toml", "tox.ini"]


def test_exact_edits_include_new_files_and_rollback(tree, monkeypatch):
    for old in ("", "1", "unknown"):
        with pytest.raises(ValueError):
            tree.replace("demo.py", old, "2")
    assert tree.diff() == ""
    tree.replace("demo.py", "a = 1", "a = 2")
    tree.replace("new/data", "", "a\n")
    tree.replace("new/data", "a", "sample")
    patch = tree.diff()
    assert "+a = 2" in patch and "+sample" in patch
    monkeypatch.setattr(workspace, "_MAX_PATCH", len(patch.encode()))
    for path, old in [("demo.py", "a = 2"), ("another.txt", "")]:
        with pytest.raises(ValueError, match="size limit"):
            tree.replace(path, old, "x" * 100)
    assert tree.diff() == patch
    assert tree.files("another") == ""


@pytest.mark.parametrize(
    "name", ["../demo.py", ".git/config", "/etc/passwd", "linked/a"]
)
def test_confinement(tree, name):
    with pytest.raises(ValueError):
        tree.read(name)
    with pytest.raises(ValueError):
        tree.replace(name, "", "test")


def test_disposable_test_workspace_cleanup(monkeypatch):
    calls = []

    def docker(*args, data=b"", timeout=None):
        calls.append((args, data))
        if args[0] == "image":
            return "sha256:example\n"
        if args[0] == "run":
            assert "--network=none" in args and "--pull=never" in args
            assert "--cap-drop=ALL" in args and "sha256:example" in args
        if args[-2:] == ("diff", "HEAD"):
            return "the current patch"
        if args[-1] == "sleep 200":
            assert timeout == 35
            raise TimeoutError()

    monkeypatch.setattr(workspace, "_docker", docker)
    with pytest.raises(ValueError):
        workspace.Workspace("untrusted/image:latest")
    with workspace.Workspace(IMAGE) as w:
        assert w.test("sleep 200") == "timeout after 35s"
    (_, _, scratch, *rest), data = calls[4]
    assert scratch != w.name and rest == ["git", "apply", "-"]
    assert data == b"the current patch"
    assert calls[5][0][1] == scratch
    assert calls[-2][0] == ("rm", "-f", scratch)
    assert calls[-1][0] == ("rm", "-f", w.name)


@pytest.mark.skipif(
    os.getenv("SWE_WORKSPACE_SMOKE") != "1", reason="needs cached Docker image"
)
def test_live_disposable_tree():
    with workspace.Workspace(IMAGE) as w:
        assert w.test_environment()["python"]
        assert w.test("exit 7 | tail").strip() == "exit 7"
        assert w.diff() == ""
        w.replace("sample.txt", "", "hello\n")
        with ThreadPoolExecutor(2) as pool:
            result = pool.submit(w.test, "cat sample.txt; rm sample.txt; exit 4")
            assert w.read("sample.txt") == "1: hello"
            assert result.result().strip() == "hello\n\nexit 4"
        assert w.read("sample.txt") == "1: hello"
