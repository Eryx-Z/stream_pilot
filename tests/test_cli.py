"""A run is an auditable experiment, including interrupted and unsuccessful cases."""

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from openpyxl import load_workbook

import streampilot
from streampilot.evaluation import (
    archive,
    cases,
    experiments,
    manifest,
    playback,
    trial,
)
from streampilot.execution.semantic import ProviderError
from streampilot.providers.replay import ReplayPlanner

WORKED = "report-switch-01.B"
PATCH = "patch_async"


def cli(folder, *args, success=True):
    result = subprocess.run(
        [sys.executable, "-I", "-m", "streampilot", *map(str, args)],
        check=False,
        cwd=folder,
        env={**os.environ, "OPENAI_API_KEY": "sk-no-ambient-credential"},
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert (result.returncode == 0) == success, (result.stdout, result.stderr)
    assert "Traceback" not in result.stderr
    return result.stdout if success else result.stderr


def one(key=WORKED, **options):
    return manifest.build(
        policies=[PATCH], split=cases.describe(key)["split"], case_ids=[key], **options
    )


def test_spec_cli_installed_away_from_repo(tmp_path):
    root = tmp_path / "全新 实验"
    root.mkdir()
    for flip in (False, True):
        flags = ["--reverse"] if flip else []
        text = cli(
            root, "demo", "--case", WORKED, "--provider", "fixture-replay", *flags
        )
        assert all(s in text for s in ("U1", "U2", "U3", "AMD-25", "NVDA-25", "105"))
        assert all(s in text for s in ("STATE_CHANGED", "MATCH", "Intel", "版本"))
        path = next(Path(t) for t in text.splitlines() if t.endswith("report.xlsx"))
        book = load_workbook(path)
        assert book.sheetnames == ["detail", "summary"]
        assert book["summary"]["C2"].value == 105
        assert {cell.value for cell in book["detail"]["G"][1:]} == {
            "NVDA-25",
            "INTC-24",
            "INTC-25",
        }
        book.close()
    cmd = [
        "manifest",
        "--suite",
        "local",
        "--split",
        "dev",
        "--policies",
        "full_async",
        PATCH,
        "--seed",
        "20261218",
        "--out",
        "dev.json",
    ]
    cli(root, *cmd)
    assert "已存在" in cli(root, *cmd, success=False)
    m = manifest.load(root / "dev.json")
    assert len(m["runs"]) == 36 and len(m["cases"]) == 18
    out = root / "runs" / "dev"
    args = [
        "evaluate",
        "--manifest",
        "dev.json",
        "--provider",
        "fixture-replay",
        "--out",
        "runs/dev",
    ]
    assert "36" in cli(root, *args)
    entry = {"case_id": WORKED, "repeat": 1, "policy": PATCH}
    archive_path = archive.run_path(out, entry)
    for file in (
        "manifest.json",
        "events.jsonl",
        "observations.jsonl",
        "run.json",
        "scores.json",
        "service.jsonl",
        "requests.jsonl",
        "state.sqlite3",
    ):
        assert (archive_path / file).is_file()
    record = archive.read_run(out, m, entry)
    assert record["score"]["strict_success"]
    assert record["events"][0]["t_accept_upper"] >= record["events"][0]["t_accept"]
    assert len(record["requests"]) == len(record["public_inputs"]) == 3
    assert record["limits"] == m["limits"]
    before = {f: f.stat().st_mtime_ns for f in out.rglob("*") if f.is_file()}
    assert "跳过 36" in cli(root, *args)
    result = cli(
        root,
        "replay",
        "--run-dir",
        "runs/dev",
        "--case",
        WORKED,
        "--policy",
        PATCH,
        "--repeat",
        "1",
    )
    assert "一致" in result and "工作簿" in result
    report_args = ["report", "--run-dir", "runs/dev", "--out", "reports/dev"]
    assert "36" in cli(root, *report_args)
    report = json.loads((root / "reports/dev/report.json").read_text())
    assert report["manifest"] == m
    for policy in (PATCH, "full_async"):
        summary = report["summary"][policy]
        assert summary["strict_success"] == summary["planned"] == 18
        assert summary["earlier"]["superseded"] == 4
        assert summary["recovery"]["exact"] == 15
        assert summary["withdrawal"]["exact"] == 3
        assert summary["reads"]["completed"] == summary["reads"]["reused"] == 28
        assert summary["reads"]["inflight"] == summary["reads"]["inflight_adopted"] == 7
    assert "新报告目录" in cli(root, *report_args, success=False)
    assert before == {f: f.stat().st_mtime_ns for f in out.rglob("*") if f.is_file()}
    assert all(b"sk-no-ambient-credential" not in f.read_bytes() for f in before)
    assert "清单" in cli(
        root,
        "replay",
        "--run-dir",
        "runs/dev",
        "--case",
        WORKED,
        "--policy",
        "full_batch",
        "--repeat",
        "1",
        success=False,
    )


def test_preregistered_pairs_and_content_versions():
    assert len({item["case_id"] for item in cases.cases()}) == 90
    m = manifest.build(policies=cases.POLICIES, repeats=2, seed=42)
    assert m == manifest.build(policies=cases.POLICIES, repeats=2, seed=42)
    assert (
        m["runs"] != manifest.build(policies=cases.POLICIES, repeats=2, seed=43)["runs"]
    )
    assert len(m["runs"]) == 2 * (18 * 4 + 6)
    for row in m["cases"]:
        for rep in (1, 2):
            positions = [
                i
                for i, e in enumerate(m["runs"])
                if e["case_id"] == row["case_id"] and e["repeat"] == rep
            ]
            assert positions == list(range(min(positions), max(positions) + 1))
            assert {m["runs"][i]["policy"] for i in positions} == set(
                cases.POLICIES if row["filter_only"] else cases.POLICIES[:-1]
            )
    assert m["data"] == cases.hashes()
    assert m["profile"]["provider"] == "fixture-replay"
    assert m["code"]["sha256"] and m["scorer"]["sha256"]
    assert m["environment"]["python"] and m["environment"]["machine"]


@pytest.mark.parametrize(
    "change",
    [
        {"policies": [PATCH, PATCH]},
        {"policies": ["not_an_arm"]},
        {"case_ids": ["drop-03.B"]},
        {"repeats": 0},
        {"seed": False},
        {"model_timeout_s": float("nan")},
        {"timeout_s": 0},
        {"mode": "online"},
    ],
)
def test_reject_unregistered_configuration(change):
    with pytest.raises(ValueError):
        manifest.build(**change)


async def test_same_state_one_preparation_and_nondefault_limits(tmp_path, monkeypatch):
    m = manifest.build(
        mode="same_state",
        case_ids=[WORKED],
        timeout_s=173,
        max_requests=5,
        max_tools=6,
        model_timeout_s=1.25,
        read_timeout_s=2.5,
    )
    prepare = trial.prepare
    starts = []

    async def counted(*args, **kwargs):
        starts.append(args)
        return await prepare(*args, **kwargs)

    monkeypatch.setattr(trial, "prepare", counted)
    await experiments.evaluate(tmp_path, m)
    await experiments.evaluate(tmp_path, m)
    assert len(starts) == 1
    a, b = [archive.read_run(tmp_path, m, e) for e in m["runs"]]
    assert a["prefix"] == b["prefix"]
    assert a["prefix_requests"] == b["prefix_requests"] == 2
    assert a["limits"] == b["limits"] == m["limits"]
    assert a["timeout_s"] == b["timeout_s"] == 173
    assert a["state"]["run_id"] != b["state"]["run_id"]
    assert a["artifacts"] != b["artifacts"]
    for entry in m["runs"]:
        await experiments.replay(tmp_path, entry)


@pytest.mark.parametrize(
    "damage",
    [
        "events.jsonl",
        "observations.jsonl",
        "requests.jsonl",
        "run.json",
        "scores.json",
        "manifest.json",
        "state.sqlite3",
        "report.xlsx",
        "version",
        "entire",
    ],
)
async def test_resume_and_replay_reject_missing_or_corrupt_evidence(tmp_path, damage):
    m = one()
    (entry,) = m["runs"]
    await experiments.evaluate(tmp_path, m)
    d = archive.run_path(tmp_path, entry)
    if damage == "entire":
        d.rename(tmp_path / "旧记录")
    elif damage == "report.xlsx":
        next(d.rglob(damage)).unlink()
    elif damage == "version":
        f = d / "service.jsonl"
        rows = [json.loads(s) for s in f.read_text().splitlines()]
        del rows[0]["version"]
        f.write_text("".join(json.dumps(row) + "\n" for row in rows))
    elif damage == "observations.jsonl":
        (d / damage).unlink()
    else:
        (d / damage).write_bytes((d / damage).read_bytes()[:-25])
    with pytest.raises(ValueError):
        archive.read_run(tmp_path, m, entry)
    with pytest.raises(ValueError):
        await experiments.evaluate(tmp_path, m)
    with pytest.raises(ValueError):
        await experiments.replay(tmp_path, entry)


@pytest.mark.parametrize(
    "key",
    [
        "seed",
        "runs",
        "policies",
        "data",
        "profile",
        "environment",
        "code",
        "scorer",
        "limits",
    ],
)
async def test_mutated_manifest_never_starts(tmp_path, key):
    m = one()
    m[key] = {}
    with pytest.raises(ValueError):
        await experiments.evaluate(tmp_path, m)
    assert not list(tmp_path.iterdir())


async def test_distinct_manifest_cannot_resume_and_older_build_analysis_is_explicit(
    tmp_path, monkeypatch
):
    m = one()
    await experiments.evaluate(tmp_path, m)
    with pytest.raises(ValueError):
        await experiments.evaluate(tmp_path, one(seed=1234))
    monkeypatch.setattr(
        manifest, "code_identity", lambda: {**m["code"], "sha256": "7" * 64}
    )
    with pytest.raises(ValueError):
        manifest.load(tmp_path / "manifest.json")
    assert manifest.load(tmp_path / "manifest.json", analysis=True) == m
    with pytest.raises(ValueError):
        await experiments.evaluate(tmp_path, m)


async def test_interrupted_staging_is_never_overwritten(tmp_path, monkeypatch):
    m = one()
    run = trial.run

    async def abort(folder, *args, **kw):
        (folder / "原始残留").write_text("保留")
        raise asyncio.CancelledError()

    monkeypatch.setattr(trial, "run", abort)
    with pytest.raises(asyncio.CancelledError):
        await experiments.evaluate(tmp_path, m)
    monkeypatch.setattr(trial, "run", run)
    await experiments.evaluate(tmp_path, m)
    assert next(tmp_path.rglob("原始残留")).read_text() == "保留"
    record = archive.read_run(tmp_path, m, m["runs"][0])
    assert record["attempt"] == 2
    assert record["score"]["strict_success"]


async def test_interrupted_after_sealing_recovers_without_redispatch(
    tmp_path, monkeypatch
):
    m = one()
    with monkeypatch.context() as mp:
        rename = Path.rename

        def interrupt(path, target):
            if Path(target) == archive.run_path(tmp_path, m["runs"][0]):
                raise KeyboardInterrupt()
            return rename(path, target)

        mp.setattr(Path, "rename", interrupt)
        with pytest.raises(KeyboardInterrupt):
            await experiments.evaluate(tmp_path, m)

    async def unexpected(*args, **kw):
        pytest.fail("a sealed run must never dispatch again")

    monkeypatch.setattr(trial, "run", unexpected)
    await experiments.evaluate(tmp_path, m)
    assert archive.read_run(tmp_path, m, m["runs"][0])["attempt"] == 1


async def test_retry_is_bounded(tmp_path, monkeypatch):
    m = one()

    async def interrupt(*args, **kw):
        raise asyncio.CancelledError()

    monkeypatch.setattr(trial, "run", interrupt)
    for _ in range(archive.MAX_ATTEMPTS):
        with pytest.raises(asyncio.CancelledError):
            await experiments.evaluate(tmp_path, m)
    with pytest.raises(ValueError, match="重试"):
        await experiments.evaluate(tmp_path, m)


async def test_never_reuse_raw_manifest_before_validating_existing_runs(tmp_path):
    provider = experiments.Provider(
        {
            "provider": "local",
            "model": "sim-1",
            "revision": "v2",
            "prompt_hash": "a" * 64,
        },
        lambda: pytest.fail("bad configuration must not dispatch"),
    )
    for m in [one(), one(profile={**provider.profile, "revision": "v3"})]:
        with pytest.raises(ValueError):
            await experiments.evaluate(tmp_path, m, provider=provider)


@pytest.mark.parametrize("key", ["report-switch-01.C", "drop-03.C", "race-03.C"])
async def test_replay_normalizes_independent_stale_draft_only(tmp_path, key):
    m = one(key)
    (entry,) = m["runs"]
    await experiments.evaluate(tmp_path, m)
    for _ in range(4):
        await experiments.replay(tmp_path, entry)
    r = archive.read_run(tmp_path, m, entry)
    old = playback.digests(r)
    denial = next(e for e in r["events"] if e["type"] == "publication.denied")
    denial["reason"] = "UNVERIFIED"
    assert old != playback.digests(r)


async def test_replay_detects_event_change_with_identical_workbook_and_score(
    tmp_path, monkeypatch
):
    m = one()
    await experiments.evaluate(tmp_path, m)
    run = trial.run

    async def different(*args, **kwargs):
        record = await run(*args, **kwargs)
        event = next(e for e in record["events"] if e["type"] == "result.adopted")
        event["adopted_into"] += 1
        return record

    monkeypatch.setattr(trial, "run", different)
    with pytest.raises(ValueError, match="重放"):
        await experiments.replay(tmp_path, m["runs"][0])


class Fake(ReplayPlanner):
    provider = "sim"
    model = "sim-1"

    def __init__(self, key, rev, mode, slow):
        super().__init__(cases.scenario(key)["steps"])
        self.rev, self.mode, self.slow = rev, mode, slow

    async def propose_with_telemetry(self, snapshot, revisions, budget, *, telemetry):
        if self.slow:
            for _ in range(12):
                await asyncio.sleep(0)
        telemetry.first_token()
        telemetry.usage(
            token_usage={"total_tokens": 12, "private": "secret"}, revision="v2"
        )
        rev = snapshot["accepted_rev"]
        if self.mode == "repair" and rev == 1 and not budget["retry_index"]:
            return {"reasoning": "secret reasoning"}
        if rev == self.rev:
            if self.mode == "invalid":
                return '{"reasoning":"secret reasoning",'
            if self.mode == "clarify":
                return {
                    "schema_version": 1,
                    "through_rev": rev,
                    "base_plan_version": snapshot["plan_version"],
                    "strategy": "clarify",
                    "question": "请确认范围？",
                }
            if self.mode == "unavailable":
                raise OSError("secret failure details")
            raise ProviderError("MODEL_TIMEOUT")
        return await super().propose(snapshot, revisions, budget)


@pytest.mark.parametrize(
    "key,rev,fault,category",
    [
        (WORKED, 3, "timeout", "budget"),
        (WORKED, 3, "repair", "budget"),
        (WORKED, 3, "unavailable", "infrastructure"),
        (WORKED, 1, "clarify", "intent"),
        (WORKED, 3, "invalid", "plan"),
        ("drop-03.B", 3, "timeout", "budget"),
        ("drop-03.C", 2, "timeout", "budget"),
        ("race-01.A", 3, "clarify", "intent"),
        ("drop-03.B", 0, "none", None),
    ],
)
@pytest.mark.parametrize("slow", [False, True])
async def test_provider_capture_release_fault_and_offline_replay(
    tmp_path, key, rev, fault, category, slow
):
    created = []

    def create():
        created.append(key)
        return Fake(key, rev, fault, slow)

    provider = experiments.Provider(
        {
            "provider": "sim",
            "model": "sim-1",
            "revision": "v2",
            "prompt_hash": "a" * 64,
        },
        create,
    )
    m = one(key, profile=provider.profile)
    (entry,) = m["runs"]
    await experiments.evaluate(tmp_path, m, provider=provider)
    await experiments.evaluate(tmp_path, m, provider=provider)
    r = archive.read_run(tmp_path, m, entry)
    assert r["score"]["strict_success"] == (category is None)
    if category:
        assert r["score"]["first_failure"]
        issue = r["score"]["first_issue"]
        assert issue["category"] == category
        assert issue["event_seq"] <= r["events"][-1]["seq"]
        assert issue["expected"] and issue["actual"]
        assert "replay --run-dir" in r["score"]["replay_command"]
        if fault == "repair":
            assert issue["code"] == "MODEL_TIMEOUT"
    if key == WORKED and rev == 3:
        assert r["score"]["triggered"]
    if key.startswith("drop") and rev == 3:
        assert r["requests"][1]["error_code"] == "DELIVERY_CANCELLED"
        assert "proposal" not in r["requests"][1]
    if key.startswith("drop") and rev == 2:
        assert len(r["requests"]) == 2 and r["score"]["triggered"]
    assert all(
        b"secret" not in p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()
    )
    result = await experiments.replay(tmp_path, entry)
    assert result["digests"] == r["digests"]
    assert created == [key]


async def test_every_planned_pair_survives_exhausted_quota(tmp_path):
    m = manifest.build(case_ids=[WORKED, "add-01.A"], max_requests=1)
    summary = await experiments.evaluate(tmp_path, m)
    assert summary["planned"] == summary["completed"] == 4
    assert summary["strict_success"] == 0
    for entry in m["runs"]:
        result = archive.read_run(tmp_path, m, entry)
        assert result["score"]["first_issue"]["category"] == "budget"
        await experiments.replay(tmp_path, entry)


@pytest.mark.parametrize("key", ["drop-03.A", "drop-03.B", "race-02.C"])
@pytest.mark.parametrize("fault", ["invalid", "clarify"])
async def test_superseded_invalid_proposal_does_not_block_archive(tmp_path, key, fault):
    profile = {
        "provider": "sim",
        "model": "sim-1",
        "revision": "v2",
        "prompt_hash": "8" * 64,
    }
    m = manifest.build(
        split="holdout",
        case_ids=[key],
        policies=["full_async", "patch_batch"],
        profile=profile,
    )
    await experiments.evaluate(
        tmp_path,
        m,
        provider=experiments.Provider(profile, lambda: Fake(key, 2, fault, True)),
    )
    for entry in m["runs"]:
        r = archive.read_run(tmp_path, m, entry)
        assert r["score"]["strict_success"]
        stale = next(e for e in r["events"] if e["type"] == "plan.rejected")
        assert stale["reason"] == "STALE_PLAN"
        assert len(r["requests"]) == 3
        await experiments.replay(tmp_path, entry)


async def test_archive_relocates_with_executable_portable_replay_command(tmp_path):
    import shlex

    m = one()
    origin = tmp_path / "最初 路径"
    await experiments.evaluate(origin, m)
    assert all(
        str(origin).encode() not in f.read_bytes()
        for f in origin.rglob("*")
        if f.is_file()
    )
    destination = origin.rename(tmp_path / "其他 路径")
    r = archive.read_run(destination, m, m["runs"][0])
    argv = shlex.split(r["score"]["replay_command"])
    assert argv[:3] == ["python", "-m", "streampilot"]
    assert "一致" in cli(destination, *argv[3:])


async def test_prefix_preparation_failure_keeps_both_arms(tmp_path):
    m = manifest.build(case_ids=[WORKED], mode="same_state", max_requests=1)
    summary = await experiments.evaluate(tmp_path, m)
    assert summary["planned"] == summary["completed"] == 2
    assert summary["strict_success"] == summary["triggered"] == 0
    for entry in m["runs"]:
        r = archive.read_run(tmp_path, m, entry)
        assert r["preparation_error"]["category"] == "budget"
        assert not r["events"] and not r["requests"]
        assert not (await experiments.replay(tmp_path, entry))["strict_success"]


@pytest.mark.parametrize("fault", ["timeout", "invalid", "clarify"])
async def test_denied_old_draft_does_not_remap_final_state_count(tmp_path, fault):
    key = "report-switch-01.C"
    result = await trial.run(tmp_path, key, planner=Fake(key, 3, fault, True))
    assert result["state"]["status"] == "WAITING_USER"
    before = playback.digests(result)
    # An old worker can finish the check either side of final failure.
    rows = result["events"]
    deny = next(e for e in rows if e["type"] == "publication.denied")
    rows.remove(deny)
    rows.append(deny)
    for index, row in enumerate(rows, 1):
        row["seq"] = index
    assert before["state"] == playback.digests(result)["state"]
    result["state"]["seq"] -= 1
    assert before["state"] != playback.digests(result)["state"]


def test_incomplete_snapshot_cannot_claim_a_stale_revision_or_raise_conflict(tmp_path):
    from streampilot.core import Coordinator

    with Coordinator(tmp_path) as core:
        receipt = core.create(
            {
                "client_event_id": "1",
                "goal_text": "公司",
                "policy": PATCH,
                "fixture_id": "test",
            }
        )
        run = receipt["run_id"]
        request = core.planning_snapshot(run)
        for key in ("request_id", "epoch", "plan_version", "accepted_rev"):
            invalid = {k: v for k, v in request.items() if k != key}
            event = core.wait_for_user(invalid, "CLARIFY")
            assert event["reason"] == "STALE_PLAN" and event.get("through_rev") is None
            assert not core.snapshot(run)["conflicts"]
        core.submit(run, {"kind": "revise", "client_event_id": "2", "text": "新范围"})
        event = core.wait_for_user(request, "CLARIFY")
        assert (
            event["base_version"],
            event["request_epoch"],
            event["through_rev"],
        ) == (0, 1, 1)
        assert event["epoch"] == 2
        assert not core.snapshot(run)["conflicts"]


@pytest.mark.parametrize(
    "kind", ["planner.invalid", "planner.clarify", "graph.compiled"]
)
def test_rejected_old_response_may_finish_during_local_compute_only(kind):
    stale = [
        {
            "type": kind,
            "request_id": "old",
            "request_epoch": 2,
            "through_rev": 2,
            "epoch": 3,
        },
        {
            "type": "plan.rejected",
            "request_id": "old",
            "request_epoch": 2,
            "through_rev": 2,
            "epoch": 3,
            "reason": "STALE_PLAN",
        },
    ]
    compute = [{"type": "node.started", "effect_class": "compute"}]
    received = [{"type": "planner.received", "request_id": "old", "through_rev": 2}]
    a = received + compute + stale
    b = received + stale + compute
    assert playback._ordered(a) == playback._ordered(b)
    callback = [{"type": "result.received", "effect_class": "read"}]
    assert playback._ordered(received + callback + stale) != playback._ordered(
        received + stale + callback
    )
    assert playback._ordered(stale + received + compute) != playback._ordered(a)


async def test_common_timeout_identifies_missing_barrier_after_activation(tmp_path):
    key = "drop-03.A"

    class Blocking(ReplayPlanner):
        model = "stalled"
        provider = "controlled"

        async def propose(self, snapshot, revisions, budget):
            if snapshot["accepted_rev"] == 3:
                raise ProviderError("RUN_TIMEOUT")
            return await super().propose(snapshot, revisions, budget)

    profile = {
        "provider": "controlled",
        "model": "stalled",
        "revision": "v1",
        "prompt_hash": "9" * 64,
    }
    m = one(key, mode="same_state", profile=profile)
    client = experiments.Provider(
        profile, lambda: Blocking(cases.scenario(key)["steps"])
    )
    await experiments.evaluate(tmp_path, m, provider=client)
    r = archive.read_run(tmp_path, m, m["runs"][0])
    assert r["score"]["triggered"] and not r["score"]["strict_success"]
    assert r["missing"] == [
        {"reason": "TIMEOUT", "event": "plan.installed", "match": {"through_rev": 3}}
    ]
    assert r["state"]["freeze_reason"] == "RUN_TIMEOUT"
    assert r["score"]["first_issue"]["category"] == "budget"
    for _ in range(2):
        await experiments.replay(tmp_path, m["runs"][0])


async def test_inert_old_callback_only_commutes_with_unrelated_local_work(tmp_path):
    key = "drop-03.B"
    prefix = await trial.prepare(tmp_path / "neutral", key)
    r = await trial.run(
        tmp_path / "run", key, mode="same_state", prefix=prefix, policy="full_async"
    )
    for rows in (r["events"], r["observations"]):
        i = next(i for i, e in enumerate(rows) if e.get("reason") == "STALE_INPUT")
        if rows is r["observations"]:
            pair = rows[i - 2 : i + 1]
            assert pair[0]["type"] == "callback.delivered"
        else:
            pair = rows[i - 1 : i + 1]
        assert pair[-2]["type"] == "result.received"
        earlier = [
            e for e in rows[:i] if e not in pair and e["type"] == "result.adopted"
        ]
        work = [
            e
            for e in rows
            if e["type"] == "action.ready" and e["node_id"] in {"render", "publish"}
        ]
        assert playback._ordered(earlier + work + pair) == playback._ordered(
            earlier + pair + work
        )
        if len(pair) == 3:
            for broken in (
                [{**pair[0], "attempt_id": "other"}, *pair[1:]],
                [{**pair[0], "event_seq": -1}, *pair[1:]],
                [pair[1], pair[0], pair[2]],
                pair[1:],
            ):
                assert playback._ordered(earlier + work + broken) != playback._ordered(
                    earlier + broken + work
                )
        for boundary in (
            "publication",
            "control.accepted",
            "result.adopted",
            "tool.sent",
            "plan.installed",
        ):
            mark = [next(e for e in rows if e["type"] == boundary)]
            assert playback._ordered(earlier + mark + pair) != playback._ordered(
                earlier + pair + mark
            )
        pair[-1]["reason"] = "OTHER"
        assert playback._ordered(earlier + work + pair) != playback._ordered(
            earlier + pair + work
        )


def test_common_deadline_denied_stale_failure_keeps_actual_cancellation():
    denied = {
        "type": "failure.denied",
        "epoch": 3,
        "plan_version": 1,
        "reason": "STALE_CONTEXT",
        "failure": "RUN_TIMEOUT",
    }
    active = {
        "epoch": 3,
        "request_id": "latest",
        "plan_version": 1,
        "call_id": "latest-1",
    }
    sequence = [
        {**active, "type": "model.cancelled", "error_code": "MODEL_CANCELLED"},
        {**active, "type": "model.completed"},
        {
            "type": "run.failed",
            "epoch": 4,
            "request_id": "latest",
            "reason": "RUN_TIMEOUT",
        },
    ]
    early = [denied] + sequence
    late = sequence + [{**denied, "epoch": 4}]
    assert playback._ordered(early) == playback._ordered(late)
    for field, value in (
        ("reason", "OTHER"),
        ("failure", "READ_TIMEOUT"),
        ("epoch", 99),
    ):
        changed = sequence + [{**late[-1], field: value}]
        assert playback._ordered(early) != playback._ordered(changed)


async def test_replay_allows_portable_identical_code_only(tmp_path, monkeypatch):
    m = one()
    await experiments.evaluate(tmp_path, m)
    current = {**m["code"], "commit": None, "dirty": None}
    if m["code"]["origin"] == "source":
        current["origin"] = "installed"
        current.pop("config_sha256", None)
    else:
        current.update(origin="source", config_sha256="8" * 64)
    monkeypatch.setattr(manifest, "code_identity", lambda: current)
    monkeypatch.setattr(
        manifest, "environment", lambda: {**m["environment"], "cpu": "elsewhere"}
    )
    with pytest.raises(ValueError):
        await experiments.evaluate(tmp_path, m)
    result = await experiments.replay(tmp_path, m["runs"][0])
    assert result["identity_changes"] == ["code", "environment"]
    current["sha256"] = "b" * 64
    with pytest.raises(ValueError, match="代码"):
        await experiments.replay(tmp_path, m["runs"][0])
    assert manifest.load(tmp_path / "manifest.json", analysis=True) == m
    monkeypatch.setattr(
        manifest, "scorer_identity", lambda: {**m["scorer"], "sha256": "7" * 64}
    )
    with pytest.raises(ValueError):
        manifest.load(tmp_path / "manifest.json", analysis=True)


@pytest.mark.parametrize("key", ["report-switch-01.C", "drop-03.C", "race-03.C"])
async def test_old_draft_denial_precedes_new_execution_but_not_plan_installation(
    tmp_path, monkeypatch, key
):
    import threading

    from streampilot.core import Coordinator
    from streampilot.evaluation.driver import Barriers

    old = cases.describe(key)["trigger"]["through_rev"]
    latest = len(cases.deliveries(key)["steps"])
    release = threading.Event()
    publish = Coordinator.publish

    def gated(self, permit, *args, **kwargs):
        if permit["through_rev"] == old:
            assert release.wait(180)
        return publish(self, permit, *args, **kwargs)

    monkeypatch.setattr(Coordinator, "publish", gated)
    b = Barriers()
    plan = b.watch("plan.installed", through_rev=latest)
    task = asyncio.create_task(trial.run(tmp_path, key, barriers=b))
    try:
        await asyncio.wait_for(plan.wait(), timeout=150)
        captured = any(
            p.hold and p.name == "plan.installed" and p.arrived_ns and not p.released_ns
            for p in b.points
        )
    finally:
        release.set()
        result = await task
    assert captured and result["score"]["strict_success"]
    events = result["events"]
    installed = next(
        e
        for e in events
        if e["type"] == "plan.installed" and e["through_rev"] == latest
    )
    denied = next(e for e in events if e["type"] == "publication.denied")
    issued = next(
        e
        for e in events
        if e["type"] == "action.ready" and e["epoch"] == installed["epoch"]
    )
    assert installed["seq"] < denied["seq"] < issued["seq"]
    gate = next(
        p for p in result["barriers"] if p["event"] == "plan.installed" and p["hold"]
    )
    assert (
        gate["arrived_ns"]
        <= denied["mono_ns"]
        <= gate["released_ns"]
        <= issued["mono_ns"]
    )


@pytest.mark.parametrize(
    "boundary", ["tool.sent", "callback.delivered", "publication", "write.sent"]
)
def test_denial_cannot_cross_observed_boundaries(boundary):
    staged = {
        "type": "publication.staged",
        "artifact_id": "draft",
        "action_id": "p",
        "permit_epoch": 1,
    }
    control = {"type": "control.accepted", "epoch": 2, "plan_version": 1}
    denial = {
        "type": "publication.denied",
        "artifact_id": "draft",
        "action_id": "p",
        "permit_epoch": 1,
        "epoch": 2,
        "plan_version": 1,
        "reason": "STALE_EPOCH",
    }
    before = [staged, control, denial, {"type": boundary}]
    after = [staged, control, {"type": boundary}, denial]
    assert playback._ordered(before) != playback._ordered(after)


async def test_real_process_kill_leaves_new_retry_in_separate_stage(tmp_path):
    import signal

    child = """
import asyncio, os, signal
from pathlib import Path
from streampilot.evaluation import manifest, experiments
class Crash:
    provider="sim"
    model="sim-1"
    async def propose(self, snapshot, revisions, budget):
        os.kill(os.getpid(),signal.SIGKILL)
profile={"provider":"sim","model":"sim-1","revision":"v2","prompt_hash":"9"*64}
m=manifest.build(case_ids=["report-switch-01.B"],policies=["patch_async"],profile=profile)
asyncio.run(experiments.evaluate(Path("试验"),m,provider=experiments.Provider(profile,Crash)))
"""
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-c", child, cwd=tmp_path
    )
    assert await asyncio.wait_for(proc.wait(), 10) == -signal.SIGKILL
    root = tmp_path / "试验"
    m = manifest.load(root / "manifest.json")
    (entry,) = m["runs"]
    assert not archive.run_path(root, entry).exists()
    old = next(root.rglob("state.sqlite3"))
    files = {f: f.read_bytes() for f in old.parent.rglob("*") if f.is_file()}
    provider = experiments.Provider(
        m["profile"], lambda: Fake(WORKED, 0, "none", False)
    )
    await experiments.evaluate(root, m, provider=provider)
    assert all(f.read_bytes() == v for f, v in files.items())
    assert archive.read_run(root, m, entry)["attempt"] == 2
    await experiments.replay(root, entry)


def test_hashes_follow_actual_package_and_configs_not_invocation_directory(
    tmp_path, monkeypatch
):
    import shutil

    project = tmp_path / "source"
    package = project / "src" / "streampilot"
    for root in streampilot.__path__:
        shutil.copytree(
            root,
            package,
            dirs_exist_ok=True,
            ignore=shutil.ignore_patterns("__pycache__"),
        )
    # Simulate an SDK checkout with a separate editable evaluation package.
    addon = project / "packages" / "evaluation"
    extension = addon / "src" / "streampilot"
    extension.mkdir(parents=True)
    (package / "evaluation").rename(extension / "evaluation")
    for root in (project, addon):
        (root / "pyproject.toml").write_text('[project]\nversion="1.0.0"\n')
    (project / "configs").mkdir()
    config = project / "configs" / "experiment.json"
    config.write_text("{}")
    monkeypatch.setattr(streampilot, "__path__", [str(package), str(extension)])
    monkeypatch.setattr(manifest, "_EVALUATION", extension / "evaluation")
    monkeypatch.chdir(tmp_path)
    m = one()
    assert m["code"]["commit"] is None and m["code"]["origin"] == "source"
    for file in [
        config,
        addon / "pyproject.toml",
        package / "providers" / "replay.py",
        extension / "evaluation" / "oracle.py",
        package / "execution" / "semantic.py",
        extension / "evaluation" / "data" / "public.json",
    ]:
        before = file.read_bytes()
        file.write_bytes(before + b"\n")
        with pytest.raises(ValueError, match="清单"):
            manifest.validate(m)
        if file.name == "oracle.py":
            with pytest.raises(ValueError):
                manifest.validate(m, analysis=True)
        file.write_bytes(before)
        manifest.validate(m)
    subprocess.run(["git", "init", "-q", project], check=True)
    subprocess.run(["git", "-C", project, "add", "."], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            project,
            "-c",
            "user.name=example",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-q",
            "-m",
            "example",
        ],
        check=True,
    )
    real = manifest.code_identity()
    assert not real["dirty"] and len(real["commit"]) == 40
    (extension / "evaluation" / "new.py").touch()
    assert manifest.code_identity()["dirty"]


def test_code_identity_tracks_installed_extensions_by_logical_path(
    tmp_path, monkeypatch
):
    sdk = tmp_path / "site-packages" / "streampilot"
    sdk.mkdir(parents=True)
    (sdk / "__init__.py").touch()
    addon = tmp_path / "extra" / "streampilot"
    addon.mkdir(parents=True)
    (addon / "benchmarks.py").touch()
    monkeypatch.setattr(streampilot, "__path__", [str(sdk)])
    base = manifest.code_identity()
    assert base["origin"] == "installed"
    monkeypatch.setattr(streampilot, "__path__", [str(sdk), str(addon)])
    split = manifest.code_identity()
    assert split["sha256"] != base["sha256"]
    (sdk / "benchmarks.py").touch()
    with pytest.raises(ValueError, match="benchmarks.py"):
        manifest.code_identity()
    monkeypatch.setattr(streampilot, "__path__", [str(sdk)])
    assert manifest.code_identity() == split


@pytest.mark.parametrize(
    "extra",
    [
        {"api_key": "private value"},
        {"transport": {"authorization": "sensitive"}},
        {"model": "sk-artificial-key"},
        {"model": "org/sk-artificial-key"},
        {"raw_response": "hidden"},
        {"reasoning": "private"},
    ],
)
def test_profile_cannot_archive_private_transport_configuration(extra):
    public = {
        "provider": "demo",
        "model": "sim-1",
        "revision": "v2",
        "prompt_hash": "9" * 64,
    }
    with pytest.raises(ValueError):
        one(profile={**public, **extra})


def test_no_unbound_or_invalid_batch_cli(tmp_path):
    assert "清单" in cli(tmp_path, "evaluate", "--out", "out", success=False)
    assert not (tmp_path / "out").exists()
    assert "暂停并等待用户" in cli(tmp_path, "demo", "--clarify")


def test_canonical_workbook_ignores_zip_metadata_but_checks_business_cells(tmp_path):
    from datetime import datetime

    from openpyxl import Workbook

    book = Workbook()
    sheet = book.active
    sheet["A1"] = 123
    paths = [tmp_path / f"{n}.xlsx" for n in range(3)]
    book.save(paths[0])
    book.properties.created = datetime(2001, 1, 2)
    book.save(paths[1])
    sheet["A1"] = "123"
    book.save(paths[2])
    assert paths[0].read_bytes() != paths[1].read_bytes()
    assert playback.workbook(paths[0]) == playback.workbook(paths[1])
    assert playback.workbook(paths[0]) != playback.workbook(paths[2])


async def test_reference_success_but_measured_neutral_restore_times_out(
    tmp_path, monkeypatch
):
    m = one(mode="same_state")

    async def timeout(self, snapshot, revisions, budget):
        raise ProviderError("RUN_TIMEOUT")

    original = trial.prepare

    async def prepare(*args, **kwargs):
        reference = await original(*args, **kwargs)
        monkeypatch.setattr(ReplayPlanner, "propose", timeout)
        return reference

    monkeypatch.setattr(trial, "prepare", prepare)
    total = await experiments.evaluate(tmp_path, m)
    assert total["completed"] == 1 and total["strict_success"] == 0
    r = archive.read_run(tmp_path, m, m["runs"][0])
    assert r["prefix"] is None and r["prefix_requests"] == len(r["requests"]) == 1
    assert r["score"]["first_issue"]["category"] == "budget"
    await experiments.replay(tmp_path, m["runs"][0])


async def test_edited_receipt_still_fails_with_regenerated_inventory(tmp_path):
    from hashlib import sha256

    m = one()
    (entry,) = m["runs"]
    await experiments.evaluate(tmp_path, m)
    folder = archive.run_path(tmp_path, entry)
    file = folder / "events.jsonl"
    events = [json.loads(line) for line in file.read_text().splitlines()]
    events[0]["t_accept_upper"] += 10
    file.write_text("".join(json.dumps(row) + "\n" for row in events))
    marker = next(tmp_path.rglob("seal.json"))
    seal = json.loads(marker.read_text())
    seal["files"][file.name] = sha256(file.read_bytes()).hexdigest()
    marker.write_text(json.dumps(seal))
    with pytest.raises(ValueError, match="数据库"):
        archive.read_run(tmp_path, m, entry)


async def test_timeout_during_final_drain_has_no_missing_intervention(
    tmp_path, monkeypatch
):
    from streampilot.runtime import Runtime

    key = "report-switch-01.C"

    class TimedOut(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            if snapshot["accepted_rev"] == 3:
                raise ProviderError("RUN_TIMEOUT")
            return await super().propose(snapshot, revisions, budget)

    drain = Runtime.drain

    async def outer_timeout(self, run):
        await drain(self, run)
        raise TimeoutError

    prefix = await trial.prepare(tmp_path / "neutral", key)
    results = []
    for i in range(2):
        if i:
            monkeypatch.setattr(Runtime, "drain", outer_timeout)
        r = await trial.run(
            tmp_path / str(i),
            key,
            mode="same_state",
            prefix=prefix,
            planner=TimedOut(cases.scenario(key)["steps"]),
        )
        assert r["state"]["freeze_reason"] == "RUN_TIMEOUT"
        assert r["state"]["accepted_rev"] == 3
        assert r["missing"] == []
        results.append(playback.digests(r))
    assert results[0] == results[1]


@pytest.mark.parametrize("kind", ["planner.clarify", "planner.invalid"])
def test_ignored_stale_reply_cannot_explain_later_failure(kind):
    from streampilot.evaluation import diagnosis

    run = {
        "events": [
            {"seq": 1, "type": "model.started", "request_id": "old", "call_id": "1"},
            {
                "seq": 2,
                "type": kind,
                "through_rev": 2,
                "request_id": "old",
                "call_id": "1",
                "error_code": "INVALID",
            },
            {"seq": 3, "type": "plan.rejected", "reason": "STALE_PLAN"},
            {
                "seq": 4,
                "type": "model.failed",
                "error_code": "MODEL_TIMEOUT",
                "validation_errors": [{"code": "INVALID"}],
            },
            {
                "seq": 5,
                "type": "conflict.opened",
                "reason": "INVALID",
                "resource": "goal",
                "resource_version": "3",
            },
        ],
        "observations": [],
    }
    issue = diagnosis._issue({"first_failure": {"seq": None}}, run)
    assert issue["event_seq"] == 4
    assert issue["actual"] == "MODEL_TIMEOUT"


@pytest.mark.parametrize(
    "fault", ["reads", "writes", "state", "events", "flush", "scores"]
)
async def test_preseal_corruption_stops_before_next_planner(
    tmp_path, monkeypatch, fault
):
    m = manifest.build(case_ids=[WORKED])
    started = []
    execute = experiments._execute
    sync = archive._files.sync

    async def damaged(folder, *args, **kwargs):
        started.append(folder)
        r = await execute(folder, *args, **kwargs)
        if fault in ("reads", "writes"):
            (folder / "services" / r["state"]["run_id"] / f"{fault}.sqlite3").unlink()
        if fault == "state":
            (folder / "state.sqlite3").unlink()
        if fault == "events":
            r["events"][2]["epoch"] += 1
        return r

    def damaged_after_writing(folder):
        sync(folder)
        if (folder / "events.jsonl").is_file():
            if fault == "flush":
                (folder / "events.jsonl").write_text('{"partial":')
            if fault == "scores":
                (folder / "scores.json").write_text("{}")

    monkeypatch.setattr(experiments, "_execute", damaged)
    monkeypatch.setattr(archive._files, "sync", damaged_after_writing)
    with pytest.raises(ValueError):
        await experiments.evaluate(tmp_path, m)
    assert len(started) == 1 and started[0].exists()
    assert not list(tmp_path.rglob("seal.json"))
    assert not archive.run_path(tmp_path, m["runs"][0]).exists()


@pytest.mark.parametrize(
    "fault",
    [
        "upper",
        "obs_upper",
        "clock",
        "end_clock",
        "gate_early",
        "gate_late",
        "model_time",
        "delivery",
        "validated",
        "model_started",
        "db",
    ],
)
async def test_replay_rechecks_temp_receipts_and_timing(tmp_path, monkeypatch, fault):
    m = one("report-switch-01.C")
    await experiments.evaluate(tmp_path, m)
    run = trial.run

    async def changed(folder, *args, **kwargs):
        r = await run(folder, *args, **kwargs)
        events = r["events"]
        row = r["requests"][-1]
        gate = next(
            b for b in r["barriers"] if b["event"] == "plan.installed" and b["hold"]
        )
        match fault:
            case "upper":
                del events[0]["t_accept_upper"]
            case "obs_upper":
                obs = r["observations"][0]
                obs["t_accept_upper"] = obs["t_in"] - 1
            case "clock":
                r["observations"][2]["clock_id"] = "wrong"
            case "end_clock":
                r["observations"][-1]["clock_id"] = "wrong"
            case "gate_early":
                denial = next(e for e in events if e["type"] == "publication.denied")
                gate["released_ns"] = denial["mono_ns"] - 1
            case "gate_late":
                gate["released_ns"] = events[-1]["mono_ns"] + 1
            case "model_time":
                row["completed_ns"] = row["started_ns"] - 1
            case "delivery":
                row["delivered_ns"] = row["completed_ns"] - 1
            case "validated":
                row["validated_ns"] = row["delivered_ns"] - 1
            case "model_started":
                row["started_ns"] += 1
            case "db":
                (folder / "state.sqlite3").unlink()
        return r

    monkeypatch.setattr(trial, "run", changed)
    with pytest.raises(ValueError, match="重放"):
        await experiments.replay(tmp_path, m["runs"][0])


@pytest.mark.parametrize("mode", ["same_state", "end_to_end"])
@pytest.mark.parametrize(
    "failure", [OSError("private-startup-canary"), ProviderError("MODEL_UNAVAILABLE")]
)
async def test_provider_startup_unavailable_stays_in_denominator(
    tmp_path, mode, failure
):
    profile = {
        "provider": "sim",
        "model": "sim-1",
        "revision": "v2",
        "prompt_hash": "2" * 64,
    }
    m = manifest.build(case_ids=[WORKED], profile=profile, mode=mode)
    starts = []

    def factory():
        starts.append(True)
        if len(starts) == 1:
            raise failure
        return Fake(WORKED, 0, "none", False)

    p = experiments.Provider(profile, factory)
    summary = await experiments.evaluate(tmp_path, m, provider=p)
    assert summary["completed"] == summary["planned"] == 2
    assert summary["strict_success"] == summary["triggered"] == 1
    r = archive.read_run(tmp_path, m, m["runs"][0])
    assert r["state"]["status"] == "NOT_STARTED"
    assert r["state"]["freeze_reason"] == "PROVIDER_STARTUP_FAILED"
    assert r["score"]["first_issue"]["category"] == "infrastructure"
    assert r["score"]["first_issue"]["event_seq"] is None
    assert r["missing"] == [
        {"event": "provider.started", "reason": "PROVIDER_STARTUP_FAILED"}
    ]
    assert not r["requests"] and not r["events"] and not r["prefix_requests"]
    assert not r.get("preparation_error") and r["prefix"] is None
    if mode == "same_state":
        assert not r["prefix_restored"] and r["preparation_ns"] > 0
    assert (await experiments.evaluate(tmp_path, m, provider=p))["skipped"] == 2
    for i, entry in enumerate(m["runs"]):
        again = await experiments.replay(tmp_path, entry)
        assert again["strict_success"] == bool(i)
    assert len(starts) == 2
    assert not any(
        b"private-startup-canary" in f.read_bytes()
        for f in tmp_path.rglob("*")
        if f.is_file()
    )


async def test_startup_invalid_identity_still_blocks_batch(tmp_path):
    profile = {
        "provider": "sim",
        "model": "unknown",
        "revision": "v2",
        "prompt_hash": "c" * 64,
    }
    m = manifest.build(case_ids=[WORKED], profile=profile)
    p = experiments.Provider(profile, lambda: Fake(WORKED, 0, "none", False))
    with pytest.raises(ValueError, match="模型标识"):
        await experiments.evaluate(tmp_path, m, provider=p)
    assert not list(tmp_path.rglob("seal.json"))


async def test_prefix_record_cannot_claim_success_without_preparation(
    tmp_path, monkeypatch
):
    m = one(mode="same_state")
    prepare = experiments._prepare

    async def broken(*args):
        p = await prepare(*args)
        p["prefix"] = None
        return p

    monkeypatch.setattr(experiments, "_prepare", broken)
    monkeypatch.setattr(experiments, "_execute", lambda *a: pytest.fail("前缀未制备"))
    with pytest.raises(ValueError):
        await experiments.evaluate(tmp_path, m)


@pytest.mark.parametrize("phase", ["before_retry", "after_seal"])
@pytest.mark.parametrize("fault", ["removed", "policy", "retry_of", "attempt"])
async def test_previous_start_is_required_for_retries_and_reads(
    tmp_path, monkeypatch, phase, fault
):
    m = one()
    (entry,) = m["runs"]
    with monkeypatch.context() as mp:

        def abort(*args):
            raise RuntimeError("中断")

        mp.setattr(archive, "finish", abort)
        with pytest.raises(RuntimeError):
            await experiments.evaluate(tmp_path, m)
    start = next(tmp_path.rglob("start.json"))
    assert (start.parent / "stage" / "state.sqlite3").exists()
    if phase == "after_seal":
        await experiments.evaluate(tmp_path, m)
        assert archive.read_run(tmp_path, m, entry)["attempt"] == 2
    if fault == "removed":
        start.unlink()
    else:
        start.write_text(
            json.dumps({**json.loads(start.read_text()), fault: "different"})
        )
    monkeypatch.setattr(experiments, "_execute", lambda *a: pytest.fail("不可再次派发"))
    with pytest.raises(ValueError):
        await experiments.evaluate(tmp_path, m)
    if phase == "after_seal":
        with pytest.raises(ValueError):
            archive.read_run(tmp_path, m, entry)
        with pytest.raises(ValueError):
            await experiments.replay(tmp_path, entry)


async def test_empty_prestart_does_not_consume_an_attempt(tmp_path):
    m = one()
    (entry,) = m["runs"]
    with archive.writer(tmp_path, m):
        (archive._attempts(tmp_path, entry) / "1").mkdir(parents=True)
    await experiments.evaluate(tmp_path, m)
    assert archive.read_run(tmp_path, m, entry)["attempt"] == 1


@pytest.mark.parametrize(
    "key",
    [
        "transport",
        "x-api-key",
        "reasoning_content",
        "metadata",
        "sampling",
        "endpoint",
        "revision",
        "unsupported",
    ],
)
def test_profile_public_fields_are_typed_and_closed(key):
    for profile in [
        manifest.fixture_profile(),
        {
            "provider": "sim",
            "model": "sim-1",
            "revision": "v2",
            "prompt_hash": "d" * 64,
        },
    ]:
        value = {"x-api-key": "private-canary"}
        if key in ("revision", "endpoint"):
            value = "https://model.invalid?access_token=private-canary"
        if key == "unsupported":
            value = ["private-canary"]
        with pytest.raises(ValueError) as exc:
            one(profile={**profile, key: value})
        assert "private-canary" not in str(exc.value)


@pytest.mark.parametrize("name", ["manifest.json", "start.json"])
@pytest.mark.parametrize(
    "tamper", [None, "wrong_identity", "unknown", "symlink", "arbitrary_name"]
)
async def test_killed_after_sync_before_link_only_accepts_own_record(
    tmp_path, name, tamper
):
    child = """
import asyncio, os, sys
from pathlib import Path
from streampilot.evaluation import experiments, manifest
real = os.link
def kill_before_install(source, target):
    if Path(target).name == sys.argv[1]:
        os._exit(47)
    real(source, target)
os.link = kill_before_install
m = manifest.build(case_ids=["report-switch-01.B"], policies=["patch_async"])
asyncio.run(experiments.evaluate(Path("run"), m))
"""
    child_run = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-I", "-c", child, name],
        cwd=tmp_path,
        timeout=300,
        check=False,
    )
    assert child_run.returncode == 47
    root = tmp_path / "run"
    m = one()
    (entry,) = m["runs"]
    parent = root if name == "manifest.json" else archive._attempts(root, entry) / "1"
    (pending,) = [p for p in parent.iterdir() if p.name != ".writer"]
    raw = pending.read_bytes()
    if tamper == "wrong_identity":
        record = json.loads(raw)
        record["manifest_id"] = "0" * 64
        pending.write_text(json.dumps(record))
    elif tamper == "unknown":
        (parent / "other").write_text("keep this")
    elif tamper == "symlink":
        saved = pending.rename(tmp_path / "existing")
        pending.symlink_to(saved)
    elif tamper == "arbitrary_name":
        pending = pending.rename(parent / "unrelated.json")
    if tamper:
        with pytest.raises(ValueError):
            await experiments.evaluate(root, m)
        assert pending.exists()
        assert not (parent / name).exists()
    else:
        await experiments.evaluate(root, m)
        assert archive.read_run(root, m, entry)["attempt"] == 1
        assert pending.read_bytes() == raw


@pytest.mark.parametrize("field", ["provider", "model", "revision", "prompt_hash"])
def test_public_identifier_cannot_embed_transport_headers(field):
    profile = {
        "provider": "internal-test",
        "model": "org/model-3.5",
        "revision": "v1.0.Q4_K_M-388521",
        "prompt_hash": "e" * 64,
    }
    assert one(profile=profile)["profile"] == profile
    for value in (
        "X-API-Key:inert-canary",
        "Authorization:inert-canary",
        "Cookie:inert-canary",
    ):
        with pytest.raises(ValueError) as exc:
            one(profile={**profile, field: value})
        assert "inert-canary" not in str(exc.value)


def test_transport_delimiters_and_non_model_paths_are_not_labels():
    profile = {
        "provider": "test",
        "model": "org/model",
        "revision": "version-2",
        "prompt_hash": "a" * 64,
    }
    for name, text in (
        ("provider", "foo/bar"),
        ("model", "/absolute/path"),
        ("model", "org//bad"),
        ("model", "../model"),
        ("revision", "release/secret"),
        ("revision", "version:2"),
    ):
        with pytest.raises(ValueError):
            one(profile={**profile, name: text})


@pytest.mark.parametrize(
    "key,event,rev",
    [
        ("report-switch-01.A", "read.ready", 2),
        (WORKED, "tool.verified", 1),
        (WORKED, "callback.ready", 1),
        (WORKED, "callback.ready", 2),
        ("race-01.B", "planner.completed", 2),
        ("race-03.C", "publication.staged", 2),
    ],
)
async def test_hold_schedule_must_match_real_causal_window(tmp_path, key, event, rev):
    from copy import deepcopy

    from streampilot.evaluation import _timing

    run = await trial.run(tmp_path, key)
    _timing.check(run)
    for mutation in (
        "negative",
        "late_arrival",
        "late_release",
        "delayed_schedule",
        "pre_control",
        "duplicate_release",
        "identity",
    ):
        r = deepcopy(run)
        (gate,) = (
            g
            for g in r["barriers"]
            if g["event"] == event and g["hold"] and g["match"]["through_rev"] == rev
        )
        (release,) = (
            s
            for s in r["schedule"]
            if s["type"] == "release"
            and s["event"] == event
            and s["match"] == gate["match"]
        )
        accepted = [
            s
            for s in r["schedule"][: r["schedule"].index(release)]
            if s["type"] == "accepted"
        ][-1]
        control = r["events"][accepted["accepted_seq"] - 1]
        end = r["events"][-1]["mono_ns"]
        match mutation:
            case "negative":
                gate["arrived_ns"] = -1
            case "late_arrival":
                gate["arrived_ns"] = end + 1
            case "late_release":
                gate["released_ns"] = end + 1
            case "delayed_schedule":
                release["mono_ns"] = gate["released_ns"] + 1
            case "pre_control":
                release["mono_ns"] = gate["released_ns"] = control["t_in"] - 1
            case "duplicate_release":
                r["schedule"].append(release.copy())
            case "identity":
                gate["match"]["through_rev"] = 42
        with pytest.raises(ValueError):
            _timing.check(r)


@pytest.mark.parametrize(
    "key,event",
    [
        ("report-switch-01.A", "read.ready"),
        (WORKED, "callback.ready"),
        ("race-01.B", "planner.completed"),
    ],
)
async def test_replay_detects_fabricated_gate_phase(tmp_path, monkeypatch, key, event):
    m = one(key)
    await experiments.evaluate(tmp_path, m)
    real = trial.run

    async def changed(*args, **kwargs):
        r = await real(*args, **kwargs)
        held = next(g for g in r["barriers"] if g["hold"] and g["event"] == event)
        held["released_ns"] = r["events"][-1]["mono_ns"] + 1
        return r

    monkeypatch.setattr(trial, "run", changed)
    with pytest.raises(ValueError, match="重放"):
        await experiments.replay(tmp_path, m["runs"][0])


async def test_checkpoint_passage_records_prerelease_unattained_and_cancelled():
    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    ready = b.hold("callback.ready", resource="x")
    ready.release()
    await b(
        "callback.ready", {"resource": "x", "action_id": "a", "attempt_id": "original"}
    )
    e = ready.evidence()
    assert e["released_ns"] <= e["arrived_ns"] <= e["passed_ns"]
    assert e["source"]["attempt_id"] == "original"
    unused = b.watch("tool.sent", resource="other").evidence()
    assert unused["arrived_ns"] is unused["passed_ns"] is unused["source"] is None
    delivery = b.hold("planner.completed", through_rev=2)
    task = asyncio.create_task(
        b("planner.completed", {"through_rev": 2, "call_id": "early"})
    )
    await delivery.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    delivery.release(cleanup=True)
    e = delivery.evidence()
    assert e["passed_ns"] is None and e["cleanup"]
    assert e["arrived_ns"] <= e["cancelled_ns"] <= e["released_ns"]


async def test_cancelled_delivery_cannot_outlast_its_own_wait(tmp_path):
    from streampilot.evaluation import _timing

    key = "drop-03.B"
    r = await trial.run(tmp_path, key, planner=Fake(key, 3, "timeout", False))
    _timing.check(r)
    (gate,) = (b for b in r["barriers"] if b["event"] == "planner.completed")
    req = r["requests"][1]
    assert gate["source"]["call_id"] == req["call_id"]
    assert gate["cleanup"] and req["error_code"] == "DELIVERY_CANCELLED"
    end = req["completed_ns"] + req["delivery_wait_ns"]
    assert gate["arrived_ns"] <= gate["cancelled_ns"] <= end
    gate["cancelled_ns"] = end + 1
    with pytest.raises(ValueError):
        _timing.check(r)


@pytest.mark.parametrize("damage", ["milestone", "erased"])
async def test_callback_evidence_follows_actual_delivery(tmp_path, damage):
    from streampilot.evaluation import _timing

    r = await trial.run(tmp_path, WORKED)
    _timing.check(r)
    (gate,) = (
        b
        for b in r["barriers"]
        if b["event"] == "callback.ready" and b["match"]["through_rev"] == 2
    )
    if damage == "milestone":
        marker = next(
            s
            for s in r["schedule"]
            if s.get("event") == "callback.received" and s["match"] == gate["match"]
        )
        marker["detail"]["mono_ns"] += 1
    else:
        gate.update(arrived_ns=None, passed_ns=None, source=None)
    with pytest.raises(ValueError):
        _timing.check(r)


async def test_last_release_withdrawn_cannot_pass_as_cleanup(tmp_path):
    from streampilot.evaluation import _timing

    r = await trial.run(tmp_path, "add-01.A")
    _timing.check(r)
    assert not r["missing"]
    assert r["schedule"].pop()["type"] == "release"
    (gate,) = (b for b in r["barriers"] if b["hold"])
    gate["cleanup"] = True
    with pytest.raises(ValueError):
        _timing.check(r)


@pytest.mark.parametrize("key", [WORKED, "add-01.A"])
@pytest.mark.parametrize("phase", ["preseal", "read", "replay"])
async def test_consumed_watch_and_last_hold_have_upper_bounds(
    tmp_path, monkeypatch, key, phase
):
    import time

    def shift(data):
        if key == WORKED:
            watch = next(
                b
                for b in data["barriers"]
                if b["event"] == "callback.received" and b["match"]["through_rev"] == 2
            )
            step = next(
                s
                for s in data["schedule"]
                if s.get("event") == watch["event"] and s["match"] == watch["match"]
            )
            assert not watch["hold"] and step["type"] == "milestone"
            watch["passed_ns"] = step["mono_ns"] + 1
        else:
            (gate,) = (b for b in data["barriers"] if b["hold"])
            assert data["schedule"][-1]["type"] == "release"
            gate["released_ns"] = gate["passed_ns"] = time.monotonic_ns() + 1

    m = one(key)
    (entry,) = m["runs"]
    original = trial.run

    async def shifted(*args, **kwargs):
        result = await original(*args, **kwargs)
        shift(result)
        return result

    if phase == "preseal":
        monkeypatch.setattr(trial, "run", shifted)
        with pytest.raises(ValueError):
            await experiments.evaluate(tmp_path, m)
        assert not list(tmp_path.rglob("seal.json"))
        return
    await experiments.evaluate(tmp_path, m)
    if phase == "replay":
        monkeypatch.setattr(trial, "run", shifted)
        with pytest.raises(ValueError, match="重放"):
            await experiments.replay(tmp_path, entry)
        return
    file = archive.run_path(tmp_path, entry) / "run.json"
    data = json.loads(file.read_text())
    shift(data)
    file.write_text(json.dumps(data))
    marker = next(tmp_path.rglob("seal.json"))
    seal = json.loads(marker.read_text())
    seal["files"][file.name] = archive._files.checksum(file)
    marker.write_text(json.dumps(seal))
    with pytest.raises(ValueError):
        archive.read_run(tmp_path, m, entry)


async def test_denied_worker_can_pass_after_terminal_event_before_observation_end(
    tmp_path,
):
    from streampilot.evaluation import _timing

    r = await trial.run(tmp_path, "add-01.A")
    end = r["observations"][-1]
    terminal = r["events"][-1]
    assert end["type"] == "observation.end"
    assert end["clock_id"] == terminal["clock_id"]
    assert end["mono_ns"] >= terminal["mono_ns"]
    (gate,) = (b for b in r["barriers"] if b["hold"])
    assert any(
        e["type"] == "dispatch.denied" and e["action_id"] == gate["source"]["action_id"]
        for e in r["events"]
    )
    gate["passed_ns"] = end["mono_ns"]
    _timing.check(r)
    gate["passed_ns"] += 1
    with pytest.raises(ValueError):
        _timing.check(r)


async def test_cleanup_of_unreached_point_must_finish_before_observer(tmp_path):
    from streampilot.evaluation import _timing

    r = await trial.run(tmp_path, WORKED, max_requests=1)
    _timing.check(r)
    missing = next(g for g in r["barriers"] if g["hold"] and not g["arrived_ns"])
    assert missing["cleanup"]
    missing["released_ns"] = r["observations"][-1]["mono_ns"] + 1
    with pytest.raises(ValueError):
        _timing.check(r)


async def test_direct_denial_watch_passes_before_it_releases_execution(tmp_path):
    from streampilot.evaluation import _timing

    r = await trial.run(tmp_path, "report-switch-01.C")
    _timing.check(r)
    (watch,) = (b for b in r["barriers"] if b["event"] == "publication.denied")
    release = next(
        s
        for s in r["schedule"]
        if s["type"] == "release" and s["event"] == "plan.installed"
    )
    watch["passed_ns"] = release["mono_ns"] + 1
    with pytest.raises(ValueError):
        _timing.check(r)
