"""Offline process-level recovery tests; no model access."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "eval"))
import pi_asynctool_resume as resume

PLAN = {
    "assignments": [[0, "baseline", 1], [1, "streampilot", 1]],
    "task_ids": ["A", "B"],
    "clients": 2,
}


def fake(path, i, arm, d):
    marker = path.with_suffix(".attempt")
    if i == 0 and arm == "baseline" and not marker.exists():
        marker.touch()
        raise SystemExit(resume.RETRY)
    row = {
        "index": i,
        "arm": arm,
        "delay": d,
        "id": PLAN["task_ids"][i],
        "turns": 1,
        "input_tokens": 2,
        "output_tokens": 1,
        "stop": "all_completed",
        "elapsed": 0.1,
    }
    resume.live.run.store(path, {"row": row, "turns": [{"input": 2, "output": 1}]})


def permanent(*args):
    raise SystemExit(1)


def always_retry(*args):
    raise SystemExit(resume.RETRY)


def test_retry_completes_pair_and_reuses_saved_checkpoints(tmp_path):
    (tmp_path / "sessions").mkdir()
    # Use a real file for fsync.
    with (tmp_path / "attempts").open("w+") as f:
        rows = resume.schedule(tmp_path, PLAN, f, worker=fake, backoff=0)
        f.seek(0)
        events = [json.loads(line) for line in f]
    assert len(rows) == 4
    assert [
        r["event"] for r in events if r["index"] == 0 and r["arm"] == "baseline"
    ] == ["start", "retry", "start", "saved"]
    assert next(
        j
        for j, r in enumerate(events)
        if r["index"] == 0 and r["arm"] == "baseline" and r["event"] == "saved"
    ) < next(
        j
        for j, r in enumerate(events)
        if r["index"] == 0 and r["arm"] == "streampilot" and r["event"] == "start"
    )
    with (tmp_path / "again").open("w+") as f:
        assert resume.schedule(tmp_path, PLAN, f, worker=permanent, backoff=0) == rows
        assert f.tell() == 0


@pytest.mark.parametrize("worker,expected", [(permanent, 1), (always_retry, 2)])
def test_failure_bounded_and_not_saved(tmp_path, worker, expected):
    (tmp_path / "sessions").mkdir()
    with (tmp_path / "attempts").open("w+") as f:
        with pytest.raises(RuntimeError):
            resume.schedule(
                tmp_path, PLAN, f, worker=worker, clients=1, max_attempts=2, backoff=0
            )
        f.seek(0)
        rows = [json.loads(line) for line in f]
    assert sum(r["event"] == "start" for r in rows) == expected
    assert rows[-1]["event"] == "failed"
    assert not list((tmp_path / "sessions").glob("*.json.gz"))


def test_prepare_copies_only_complete_pairs(tmp_path):
    source = tmp_path / "original"
    source.mkdir()
    (source / "sessions").mkdir()
    resume.live.run.write(source / "plan.json", PLAN)
    for i, arm in [(0, "baseline"), (0, "streampilot"), (1, "streampilot")]:
        p = source / "sessions" / resume.live.run.filename(i, arm, 1)
        # Bypass fake's first intentional failure, only for this fixture.
        p.with_suffix(".attempt").touch()
        fake(p, i, arm, 1)
    dest = tmp_path / "recovery"
    resume.prepare(source, dest, PLAN)
    assert len(list((dest / "sessions").glob("*.json.gz"))) == 2
    assert len(list((source / "sessions").glob("*.json.gz"))) == 3
    assert len(resume.live.run.read(dest / "recovery.json")["original_orphans"]) == 1
    assert resume.transient(
        RuntimeError("Error: Connection error.: other side closed (UND_ERR_SOCKET)")
    )
    assert not resume.transient(ValueError("plan changed"))
