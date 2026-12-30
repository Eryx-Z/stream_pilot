"""Grading contract. The official harness lives only in a separate worker venv."""

import json
from hashlib import sha256
from unittest.mock import Mock, call

import pytest

from streampilot_benchmarks.swe_verified import grader

KEY = "owner__repo-14"


def _write(path, *predictions):
    path.write_text(
        "".join(json.dumps({"instance_id": KEY, **p}) + "\n" for p in predictions)
    )


@pytest.fixture
def paths(tmp_path, monkeypatch):
    monkeypatch.setattr(grader, "load", lambda _: [{"instance_id": KEY}])
    return tmp_path / "data", tmp_path / "predictions", tmp_path / "grades"


@pytest.mark.parametrize("patch", [None, "", "\n  "])
def test_empty_patch_fails_without_launching_a_container(paths, patch):
    _write(paths[1], {"model_name_or_path": "A", "model_patch": patch})
    (row,) = grader.grade(*paths)
    assert row["resolved"] is False
    assert row["status"] == "empty_patch"


def test_reject_altered_data_before_loading_the_grader(tmp_path):
    source = tmp_path / "data"
    source.write_text(json.dumps({"instance_id": KEY, "eval_script": "edited"}))
    with pytest.raises(ValueError):
        grader.grade(source, tmp_path / "predictions", tmp_path / "grades")


@pytest.mark.parametrize(
    "bad",
    [
        {"mode": "A"},  # duplicate
        {"mode": "X"},
        {"mode": "../B"},
        {"mode": "B", "instance_id": "unregistered__repo-14"},
    ],
)
def test_validate_entire_input_before_grading(paths, bad):
    _write(paths[1], {"mode": "A", "model_patch": "diff"}, {**bad, "model_patch": ""})
    with pytest.raises(ValueError, match="unknown or duplicate"):
        grader.grade(*paths)
    assert not paths[2].exists()


def test_resumption_retries_faults_but_not_failed_tests(paths, monkeypatch):
    run = Mock(
        side_effect=[
            {"resolved": False, "status": "unresolved"},
            {"resolved": None, "status": "docker_error"},
            {"resolved": True, "status": "resolved"},
        ]
    )
    monkeypatch.setattr(grader, "_run", run)
    a = {"mode": "A", "model_patch": "diff a"}
    b = {"mode": "B", "model_patch": "diff b"}
    c = {"mode": "C", "model_patch": ""}
    _write(paths[1], a, b)
    assert [r["resolved"] for r in grader.grade(*paths)] == [False, None]
    _write(paths[1], a, b, c)
    rows = grader.grade(*paths)
    assert [r["resolved"] for r in rows] == [False, True, False]
    assert [r["mode"] for r in rows] == ["A", "B", "C"]
    assert rows[0]["patch_sha256"] == sha256(b"diff a").hexdigest()
    assert rows == list(
        map(json.loads, (paths[2] / "grades.jsonl").read_text().splitlines())
    )
    assert run.call_args_list == [
        call(
            {"instance_id": KEY},
            {"instance_id": KEY, **p},
            paths[2] / p["mode"] / KEY,
            300,
        )
        for p in (a, b, b)
    ]


def test_cache_refuses_changed_and_removed_predictions(paths):
    _write(paths[1], {"mode": "C", "model_patch": ""})
    grader.grade(*paths)
    _write(paths[1], {"mode": "C", "model_patch": "changed"})
    with pytest.raises(ValueError, match="inputs changed"):
        grader.grade(*paths)
    _write(paths[1])
    with pytest.raises(ValueError, match="removed"):
        grader.grade(*paths)


def test_private_host_copy_readable_in_worker(tmp_path):
    import tarfile
    from io import BytesIO

    patch = tmp_path / "patch.diff"
    patch.write_bytes(b"diff data")
    patch.chmod(0o600)
    container = Mock()
    grader._copy(container, patch, patch)
    with tarfile.open(fileobj=BytesIO(container.put_archive.call_args.args[1])) as tar:
        info = tar.getmember(patch.name)
        assert info.uid == 0 and info.mode & 0o400
        assert tar.extractfile(info).read() == b"diff data"
    assert patch.stat().st_mode & 0o777 == 0o600
