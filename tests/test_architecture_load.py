"""Parallel collection keeps the sealed order within each case and reports by index."""

import asyncio
import gzip
import json
import tarfile
from pathlib import Path

import pytest


@pytest.fixture
def load(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import architecture_load

    return architecture_load


async def test_distinct_cases_only_and_original_order(load, tmp_path):
    jobs = [{"case": case, "slot": slot} for case in "abc" for slot in range(8)]
    busy = set()
    peak = 0
    seen = []
    together = asyncio.Event()

    async def run(job):
        nonlocal peak
        case = job["case"]
        assert case not in busy
        busy.add(case)
        peak = max(peak, len(busy))
        if len(busy) == 2:
            together.set()
        if case == "a":
            await asyncio.wait_for(together.wait(), 1)
        seen.append(job)
        busy.remove(case)
        return {
            "names": job,
            "trace": {"events": [{"detail": "VERIFIED"}]},
            "turns": [],
        }

    await load.collect(tmp_path, jobs, "stamp", run, clients=2)
    rows = [json.loads(s) for s in (tmp_path / "trials.jsonl").read_text().splitlines()]
    assert peak == 2
    assert [r["index"] for r in rows] == list(range(24))
    assert [r["names"] for r in rows] == jobs
    assert [j for j in seen if j["case"] == "a"] == jobs[:8]
    assert seen != jobs
    with pytest.raises(FileExistsError):
        await load.collect(tmp_path, jobs, "stamp", run, clients=2)


def test_verifier_rejects_overlap_and_excess_clients(load):
    rows = [
        {
            "case": c,
            "load_ns": [i * 100, i * 100 + 90],
            "trace": {"events": [{"at_ns": 70}]},
        }
        for c in "ab"
        for i in range(8)
    ]
    assert load.validate_load(rows) == 2
    with pytest.raises(ValueError, match="budget"):
        load.validate_load(rows, clients=1)
    rows[1]["load_ns"][0] = 80
    with pytest.raises(ValueError, match="overlap"):
        load.validate_load(rows)


def test_partial_load_still_checks_clocks_and_cannot_be_scored_as_complete(load):
    rows = [
        {
            "case": name,
            "load_ns": [start, start + 2],
            "trace": {"events": [{"at_ns": 1}]},
        }
        for name, start in (("a", 2), ("a", 4), ("b", 1))
    ]
    assert load.validate_load(rows, prefix=True) == 2
    with pytest.raises(ValueError, match="block"):
        load.validate_load(rows)
    rows[1]["load_ns"][0] = 3
    with pytest.raises(ValueError, match="overlap"):
        load.validate_load(rows, prefix=True)


def test_only_last_unfinished_turn_can_be_a_session_deadline(load):
    end = {"kind": "run.blocked", "detail": "DEADLINE"}
    interrupted = {"output": "", "eos": False}
    row = {"trace": {"events": [end]}, "turns": [interrupted]}
    assert not load.transport_failed(row)
    row["turns"].append({"output": "ok", "eos": True})
    assert load.transport_failed(row)
    row["turns"].pop()
    end["kind"] = "run.cancelled"
    assert load.transport_failed(row)
    end.update(kind="run.blocked", detail="INFERENCE_FAILED")
    assert load.transport_failed(row)


def test_paused_journal_deadlines_do_not_trip_the_new_collector(load):
    root = Path(__file__).resolve().parents[1] / "reports/eryx-32/e2-paused"
    with gzip.open(root / "journal.jsonl.gz") as journal:
        rows = list(map(json.loads, journal))
    old_stops = [
        row["index"]
        for row in rows
        if any(not t["output"] and not t["eos"] for t in row["turns"])
    ]
    assert old_stops == [291, 285, 481, 482]
    assert not any(load.transport_failed(row) for row in rows)
    assert sum(r["trace"]["events"][-1]["detail"] == "DEADLINE" for r in rows) == 30


def test_partial_grace_is_bound_to_the_run_identity(load):
    backend = {"description": "build", "partial_grace_ms": 0}
    assert load.tag(backend) != load.tag(dict(backend, partial_grace_ms=200))
    assert load.tag(backend) != load.tag("build", runner=load.ARCHIVED_RUNNER)


@pytest.mark.parametrize(
    "folder", ["eryx-32/e1", "eryx-32/e2-paused", "eryx-mini/g0", "eryx-mini/g200"]
)
def test_archived_collectors_are_bound_to_their_protocol_and_exact_sources(
    load, folder, monkeypatch
):
    import architecture_trial

    root = Path(__file__).resolve().parents[1] / "reports" / folder
    backend = json.loads((root / "backend.json").read_bytes())
    plan = json.loads((root / "manifest.json").read_bytes())
    path = load.V1 if isinstance(backend, str) else load.V2
    archive = load.archived_sources(path, backend, plan["server_tag"])
    assert archive == plan["sources"]
    cases = json.loads((root.parents[1] / "m6/e2.json").read_bytes())["cases"]
    monkeypatch.setattr(architecture_trial, "cohort", lambda _: cases)
    load.verify_manifest(root / "manifest.json", plan, None, archive)
    missing = archive.copy()
    missing.pop("src/streampilot/agent/runtime.py")
    for altered in (missing, archive | {"src/streampilot/agent/native.py": "new"}):
        with pytest.raises(ValueError, match="inventory"):
            load.verify_manifest(root / "manifest.json", plan, None, altered)
    changed = archive | {"src/streampilot/agent/runtime.py": "0" * 64}
    with pytest.raises(ValueError, match="changed manifest"):
        load.verify_manifest(root / "manifest.json", plan, None, changed)
    with pytest.raises(ValueError, match="protocol"):
        load.archived_sources(path, backend, load.tag(backend))


def test_missing_archived_runner_or_protocol_cannot_use_current_code(load, tmp_path):
    path = tmp_path / "empty.tar.gz"
    with tarfile.open(path, "w:gz"):
        pass
    for backend in ("old", {"description": "old"}):
        with pytest.raises(ValueError, match="archive"):
            load.archived_sources(path, backend, load.tag(backend))


async def test_restart_preserves_failures_and_rejects_nonprefix(load, tmp_path):
    jobs = [{"case": "a", "slot": i} for i in range(8)]
    seen = []

    async def run(job):
        i = job["slot"]
        seen.append(i)
        return {
            "case": "a",
            "names": job,
            "trace": {
                "events": [{"kind": "run.blocked", "detail": "FAILED", "at_ns": 0}]
            },
            "turns": [{"output": "", "eos": False}] if i == 2 else [],
        }

    with pytest.raises(RuntimeError, match="empty transport"):
        await load.collect(tmp_path, jobs, "stamp", run)
    path = tmp_path / "journal.jsonl"
    before = path.read_bytes()
    path.write_bytes(before.splitlines(keepends=True)[-1])
    with pytest.raises(ValueError):
        await load.collect(tmp_path, jobs, "stamp", run, resume=True)
    path.write_bytes(before)
    with pytest.raises(ValueError):
        await load.collect(tmp_path, jobs, "changed", run, resume=True)
    await load.collect(tmp_path, jobs, "stamp", run, resume=True)
    assert seen == list(range(8))
    assert (tmp_path / "trials.jsonl").read_bytes().startswith(before)


async def test_deadline_before_first_token_is_one_failure_not_a_transport_outage(
    load, tmp_path
):
    jobs = [{"case": c, "slot": i} for c in "ab" for i in range(8)]

    async def run(job):
        timeout = job["slot"] == 1
        return {
            "case": job["case"],
            "names": job,
            "trace": {
                "events": [
                    {
                        "kind": "run.blocked" if timeout else "run.completed",
                        "detail": "DEADLINE" if timeout else "VERIFIED",
                    }
                ]
            },
            "turns": [{"output": "" if timeout else "ok", "eos": not timeout}],
        }

    await load.collect(tmp_path, jobs, "stamp", run, clients=2)
    rows = [
        json.loads(line)
        for line in (tmp_path / "trials.jsonl").read_bytes().splitlines()
    ]
    assert len(rows) == 16
    assert [r["index"] for r in rows if not r["turns"][0]["eos"]] == [1, 9]
    assert rows[1]["trace"]["events"][-1]["detail"] == "DEADLINE"


async def test_outage_stops_new_admissions_and_keeps_running_sibling(load, tmp_path):
    jobs = [{"case": c, "slot": i} for c in "abc" for i in range(8)]
    both_started = asyncio.Event()
    failed = asyncio.Event()
    seen = []

    async def run(job):
        key = (job["case"], job["slot"])
        seen.append(key)
        outage = key == ("a", 0)
        if outage:
            await asyncio.wait_for(both_started.wait(), 1)
            failed.set()
        elif key == ("b", 0):
            both_started.set()
            await asyncio.wait_for(failed.wait(), 1)
            await asyncio.sleep(0)
        return {
            "case": job["case"],
            "names": job,
            "trace": {
                "events": [
                    {
                        "kind": "run.blocked" if outage else "run.completed",
                        "detail": "INFERENCE_FAILED" if outage else "VERIFIED",
                    }
                ]
            },
            "turns": [{"output": "" if outage else "ok", "eos": not outage}],
        }

    with pytest.raises(RuntimeError, match="empty transport"):
        await load.collect(tmp_path, jobs, "stamp", run, clients=2)
    assert seen == [("a", 0), ("b", 0)]
    assert not (tmp_path / "trials.jsonl").exists()
    assert len((tmp_path / "journal.jsonl").read_bytes().splitlines()) == 2
    await load.collect(tmp_path, jobs, "stamp", run, clients=2, resume=True)
    assert sorted(seen) == [(j["case"], j["slot"]) for j in jobs]
