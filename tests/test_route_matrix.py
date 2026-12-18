"""H3 uses one FIFO and the standard archives, including failures."""

import asyncio
import json
import random
from collections import Counter
from copy import deepcopy

import pytest
from test_providers import DEV, chat, dev_answer, packet, service

from streampilot.core.journal import digest
from streampilot.evaluation import archive, cases, experiments, manifest, report
from streampilot.evaluation import route_matrix as matrix
from streampilot.providers import profiles
from streampilot.providers.live import local_provider
from streampilot.providers.spec import Provider


def unavailable():
    raise OSError("offline test")


def providers(monkeypatch, workers=6, *, url=None):
    # The routing adapter is developed independently. This fixture registers
    # exactly one test declaration and never opens a default model endpoint.
    if url:
        monkeypatch.setattr(profiles, "default_endpoint", lambda model: url)
    small = local_provider(small=True, parallel=workers, base_url=url)
    main = local_provider(qwen4=True, parallel=workers, base_url=url)
    if not url:
        small, main = [Provider(p.profile, unavailable) for p in (small, main)]
    stub = {
        "provider": "llama.cpp-route",
        "model": "H3",
        "revision": "test",
        "prompt_hash": digest("test"),
        "declared_lab": {"slots": workers},
        "small": deepcopy(small.profile),
        "main": deepcopy(main.profile),
    }
    validate = profiles.validate
    allowed = digest(stub)

    def validate_stub(profile):
        if digest(profile) != allowed:
            validate(profile)

    monkeypatch.setattr(profiles, "validate", validate_stub)
    return {"small": small, "main": main, "routed": Provider(stub, unavailable)}


@pytest.mark.parametrize("mode", ["same_state", "end_to_end"])
def test_register_freezes_all_pairs_in_one_seeded_order(tmp_path, monkeypatch, mode):
    root = tmp_path / "new"
    adapters = providers(monkeypatch)
    schedule = matrix.register(root, **adapters, mode=mode)
    assert schedule == json.loads((root / "schedule.json").read_text())
    assert len(schedule["runs"]) == 216
    assert schedule["workers"] == 6 and schedule["seed"] == 20261218
    generator = random.Random(20261218)
    population = cases.cases("holdout")
    generator.shuffle(population)
    expected = []
    for case in population:
        arms = ["small", "main", "routed"]
        generator.shuffle(arms)
        expected.extend((case["case_id"], 1, arm) for arm in arms)
    assert [(r["case_id"], r["repeat"], r["arm"]) for r in schedule["runs"]] == expected
    assert len({r["task_id"] for r in schedule["runs"]}) == 24
    for arm, adapter in adapters.items():
        study = manifest.load(root / arm / "manifest.json")
        assert study["profile"] == adapter.profile
        assert study["manifest_id"] == schedule["manifest_ids"][arm]
        assert study["mode"] == mode and study["policies"] == ["patch_async"]
        assert study["limits"] == {
            "max_requests": 12,
            "max_tools": 40,
            "model_timeout_s": 30,
            "read_timeout_s": 15,
        }
        assert study["timeout_s"] == 180
        assert [r["case_id"] for r in study["runs"]] == [
            x["case_id"] for x in population
        ]
    assert not list(root.rglob("start.json"))
    with pytest.raises(ValueError):
        matrix.register(root, **adapters)
    with pytest.raises(ValueError):
        matrix.register(
            tmp_path / "partial", **adapters, case_ids=[population[0]["case_id"]]
        )


async def test_preflight_rejects_assignment_or_provider_drift_before_factories(
    tmp_path, monkeypatch
):
    root = tmp_path / "new"
    adapters = providers(monkeypatch)
    called = []

    def forbidden():
        called.append(True)
        raise AssertionError

    adapters = {a: Provider(p.profile, forbidden) for a, p in adapters.items()}
    with pytest.raises(ValueError):
        matrix.register(root, **adapters, split="dev", workers=1)
    with pytest.raises(ValueError):
        matrix.register(root, **{**adapters, "main": adapters["small"]})
    schedule = matrix.register(root, **adapters, split="dev")
    other = local_provider(qwen4=True, parallel=1)
    wrong = Provider(adapters["main"].profile, other.factory)
    with pytest.raises(ValueError):
        await matrix.evaluate(root, **{**adapters, "main": wrong})
    path = root / "schedule.json"
    schedule["runs"][-1] = schedule["runs"][0]
    schedule.pop("schedule_id")
    schedule["schedule_id"] = digest(schedule)
    path.write_text(json.dumps(schedule))
    with pytest.raises(ValueError):
        await matrix.evaluate(root, **adapters)
    assert not called and not list(root.rglob("start.json"))


async def test_fifo_refills_one_of_six_across_arms_and_preserves_failures(
    tmp_path, monkeypatch
):
    root = tmp_path / "new"
    adapters = providers(monkeypatch)
    sample = [r["case_id"] for r in cases.cases("dev")[:3]]
    schedule = matrix.register(
        root, **adapters, split="dev", mode="end_to_end", case_ids=sample
    )
    entered = asyncio.Queue()
    pending = set()
    observed = []
    execute = experiments._execute

    async def blocked(folder, study, entry, provider, preparation):
        assert preparation is None
        gate = asyncio.Event()
        pending.add(gate)
        observed.append((entry["case_id"], provider.profile_id))
        assert len(pending) <= 6
        if len(observed) <= 6:
            entered.put_nowait(gate)
            await gate.wait()
        pending.remove(gate)
        return await execute(folder, study, entry, provider, preparation)

    monkeypatch.setattr(experiments, "_execute", blocked)
    progress = []
    job = asyncio.create_task(
        matrix.evaluate(
            root, **adapters, progress=lambda row, score: progress.append(row)
        )
    )
    try:
        async with asyncio.timeout(8):
            gates = [await entered.get() for _ in range(6)]
            assert len(list(root.rglob("start.json"))) == 6
            assert len(list((root / "admissions").glob("*.json"))) == 6
            with pytest.raises(ValueError):
                await matrix.evaluate(root, **adapters)
            with pytest.raises(ValueError):
                matrix.analyze(root)
            gates[-1].set()
            while len(observed) < 7:
                await asyncio.sleep(0.01)
            assert len(progress) >= 1 and progress[0]["ordinal"] == 6
            assert len(pending) >= 5
            for gate in gates:
                gate.set()
            result = await job
    finally:
        job.cancel()
        await asyncio.gather(job, return_exceptions=True)

    assert observed == [
        (r["case_id"], adapters[r["arm"]].profile_id) for r in schedule["runs"]
    ]
    assert result["completed"] == result["planned"] == 9
    assert result["strict_success"] == 0
    assert len(progress) == 9
    assert sorted(progress, key=lambda r: r["ordinal"]) == schedule["runs"]
    admissions = [
        json.loads(p.read_text()) for p in sorted((root / "admissions").glob("*.json"))
    ]
    assert [row["ordinal"] for row in admissions] == list(range(1, 10))
    assert len({row["worker"] for row in admissions[:6]}) == 6
    assert admissions[5]["worker"] == admissions[6]["worker"]
    assert [row["admitted_ns"] for row in admissions] == sorted(
        row["admitted_ns"] for row in admissions
    )
    summary = matrix.analyze(root)
    assert all(group["not_started"] == 3 for group in summary["summary"].values())
    assert len(list(root.rglob("seal.json"))) == 9
    with pytest.raises(ValueError):
        await matrix.evaluate(root, **adapters)
    assert len(observed) == len(list(root.rglob("start.json"))) == 9
    last = max((root / "admissions").glob("*.json"))
    last.write_text(json.dumps(admissions[0]))
    with pytest.raises(ValueError):
        matrix.analyze(root)


async def test_one_neutral_prefix_real_archives_usage_and_offline_comparison(
    tmp_path, monkeypatch
):
    root = tmp_path / "new"
    prepared = []
    prepare = experiments._prepare

    async def count(*args):
        prepared.append(True)
        return await prepare(*args)

    async def respond(writer, body):
        for frame in chat(body, dev_answer(body)):
            await packet(writer, frame)

    monkeypatch.setattr(experiments, "_prepare", count)
    async with service(respond) as (url, seen):
        adapters = providers(monkeypatch, 1, url=url)
        schedule = matrix.register(
            root, **adapters, split="dev", case_ids=[DEV], workers=1
        )
        result = await matrix.evaluate(root, **adapters)
        assert result["strict_success"] == 2 and result["completed"] == 3
        assert len(prepared) == 1 and len(seen) == 2

    histories = []
    for arm in adapters:
        study = manifest.load(root / arm / "manifest.json")
        entry = study["runs"][0]
        data = archive.read_prefix(root / arm, study, entry)
        assert data.pop("manifest_id") == schedule["manifest_ids"][arm]
        histories.append(data)
        summary = report.analyze(root / arm)
        row = summary["runs"][0]
        assert row["evidence"] == "verified" and row["starts"] == 1
        if arm != "routed":
            assert row["prefix_restored"]
            assert row["usage"]["total_tokens"] == 168
            assert row["usage"]["wire_sends"] == 1
        assert (await experiments.replay(root / arm, entry))["strict_success"] == (
            arm != "routed"
        )
    assert histories[0] == histories[1] == histories[2]
    paired = matrix.analyze(root)
    assert not paired["live"]
    assert (
        paired["bootstrap"]["unit"] == "task_id"
        and paired["bootstrap"]["resamples"] == 10_000
    )
    all_pairs = [c for c in paired["comparisons"] if c["subset"] == "all"]
    assert [c["reference"] for c in all_pairs] == ["main", "small"]
    for c in all_pairs:
        assert c["candidate"] == "routed" and c["decision"] == "exploratory"
        assert c["strict_positions"] == c["strict_tasks"] == 1
        assert c["eligible_pairs"] == 0
        assert c["strict_including_infrastructure_pp"]["estimate"] == -100
        assert not c["coverage_ok"] and c["recovery_gain"]["estimate"] is None


async def test_cancel_keeps_admitted_attempts_and_never_retries(tmp_path, monkeypatch):
    root = tmp_path / "new"
    adapters = providers(monkeypatch, 1)
    matrix.register(
        root, **adapters, split="dev", workers=1, mode="end_to_end", case_ids=[DEV]
    )
    entered = asyncio.Event()

    async def hang(*args):
        entered.set()
        await asyncio.Future()

    monkeypatch.setattr(experiments, "_execute", hang)
    job = asyncio.create_task(matrix.evaluate(root, **adapters))
    await asyncio.wait_for(entered.wait(), 5)
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    with pytest.raises(ValueError):
        await matrix.evaluate(root, **adapters)
    assert len(list(root.rglob("start.json"))) == 1
    data = matrix.analyze(root)
    assert Counter(r for g in data["summary"].values() for r in g["evidence"]) == {
        "interrupted": 1,
        "missing": 2,
    }
    assert data["comparisons"][0]["strict_positions"] == 1
    assert data["comparisons"][0]["eligible_pairs"] == 0


def test_paired_final_events_cluster_positions_and_keep_missing_denominators():
    from streampilot.evaluation._route_matrix_report import _comparisons

    def row(task, position, duration, success):
        return {
            "task_id": task,
            "case_id": f"{task}.{position}",
            "position": position,
            "repeat": 1,
            "family": "edit",
            "infrastructure": False,
            "strict_success": success,
            "usage": {"total_usd": "0"},
            "interventions": [
                {"revision": 2, "status": "superseded"},
                {
                    "revision": 3,
                    "final": True,
                    "measured": True,
                    "shared": True,
                    "kind": "change",
                    "status": "exact" if duration else "missing",
                    "recovery_ns": duration,
                },
            ],
        }

    arms = {arm: {"runs": []} for arm in ("routed", "main", "small")}
    for position in "ABC":
        for task in ("x", "y"):
            arms["routed"]["runs"].append(
                row(task, position, 5 if task == "x" else 10, task == "x")
            )
            arms["main"]["runs"].append(row(task, position, 10, task == "y"))
            arms["small"]["runs"].append(
                row(task, position, 5 if task == "x" else None, False)
            )
    arms["main"]["runs"].reverse()
    main, small = [c for c in _comparisons(arms, 180) if c["subset"] == "local"]
    assert main["strict_tasks"] == 2 and main["strict_positions"] == 6
    assert main["strict_pp"] == {"estimate": 0, "low": -100, "high": 100}
    assert main["recovery_gain"] == {"estimate": 0.25, "low": 0, "high": 0.5}
    assert main["coverage_ok"] and main["cost_gain"]["estimate"] is None
    assert small["strict_pp"]["estimate"] == 50
    assert (
        not small["coverage_ok"] and small["coverage"] == small["task_coverage"] == 0.5
    )
    assert small["paired_positions"] == 3 and small["capped_pairs"] == 6
    assert small["recovery_gain"]["estimate"] == 0
    arms["main"]["runs"][0]["interventions"][-1]["revision"] += 1
    with pytest.raises(ValueError, match="配对"):
        _comparisons(arms, 180)


async def test_failed_neutral_read_proof_is_bound_to_each_manifest(
    tmp_path, monkeypatch, advance_loop
):
    from test_read_deadlines import _driver_clock

    from streampilot.execution.service import SourceService

    root = tmp_path / "new"
    adapters = providers(monkeypatch, 1)
    key = next(r["case_id"] for r in cases.cases("dev") if r["position"] == "C")
    matrix.register(root, **adapters, split="dev", workers=1, case_ids=[key])
    accept = SourceService.accept
    sent = []

    def delay(self, envelope):
        accept(self, envelope)
        sent.append(envelope["attempt_id"])
        if len(sent) == 1:
            advance_loop(16)

    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(SourceService, "accept", delay)
        result = await matrix.evaluate(root, **adapters)
    assert result["completed"] == 3 and not result["strict_success"]
    for arm in adapters:
        study = manifest.load(root / arm / "manifest.json")
        entry = study["runs"][0]
        proof = archive.read_prefix(root / arm, study, entry)["read_failure"]
        assert proof["manifest_id"] == study["manifest_id"]
        assert proof["service"][0]["attempt_id"] == sent[0]
        run = archive.read_run(root / arm, study, entry)
        assert run["state"]["freeze_reason"] == "READ_TIMEOUT" and run["requests"] == []
    assert matrix.analyze(root)["comparisons"][0]["eligible_pairs"] == 1


async def test_cancellation_drains_submitted_seal_under_all_writer_locks(
    tmp_path, monkeypatch
):
    import threading

    root = tmp_path / "new"
    adapters = providers(monkeypatch, 1)
    matrix.register(
        root, **adapters, split="dev", workers=1, mode="end_to_end", case_ids=[DEV]
    )
    pending = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    finish = archive.finish

    def blocked(*args):
        loop.call_soon_threadsafe(pending.set)
        assert release.wait(timeout=5)
        return finish(*args)

    monkeypatch.setattr(archive, "finish", blocked)
    job = asyncio.create_task(matrix.evaluate(root, **adapters))
    try:
        await asyncio.wait_for(pending.wait(), 5)
        for _ in range(2):
            job.cancel()
            await asyncio.sleep(0)
        for arm in adapters:
            with pytest.raises(ValueError, match="写入"):
                report.analyze(root / arm)
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await job
    assert len(list(root.rglob("seal.json"))) == 1
    assert matrix.analyze(root)["admitted"] == 1


async def test_cancel_second_queued_admission_keeps_auditable_fifo_prefix(
    tmp_path, monkeypatch
):
    import threading

    root = tmp_path / "new"
    adapters = providers(monkeypatch)
    sample = [r["case_id"] for r in cases.cases("dev")[:3]]
    matrix.register(root, **adapters, split="dev", mode="end_to_end", case_ids=sample)
    queued = asyncio.Event()
    release = threading.Event()
    workers = []

    def blocked(*args):
        assert release.wait(timeout=5)
        return matrix._admit(*args)

    class PausedWriter(matrix.ThreadPoolExecutor):
        def submit(self, operation, *args):
            if operation is matrix._admit:
                workers.append(asyncio.current_task())
                if len(workers) == 6:
                    queued.set()
                operation = blocked
            return super().submit(operation, *args)

    monkeypatch.setattr(matrix, "ThreadPoolExecutor", PausedWriter)
    job = asyncio.create_task(matrix.evaluate(root, **adapters))
    try:
        await asyncio.wait_for(queued.wait(), 5)
        for _ in range(2):
            workers[1].cancel()
            await asyncio.sleep(0)
            assert not workers[1].done()
        with pytest.raises(ValueError, match="写入"):
            matrix.analyze(root)
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(job, 5)
    data = matrix.analyze(root)
    assert data["admitted"] == 6 and data["planned"] == 9
    assert all(
        g["evidence"] == {"interrupted": 2, "missing": 1}
        for g in data["summary"].values()
    )
    assert len(workers) == 6 and all(task.done() for task in workers)
    with pytest.raises(ValueError, match="重复启动"):
        await matrix.evaluate(root, **adapters)
    assert len(list(root.rglob("start.json"))) == 6


async def test_cancel_one_session_stops_blocked_siblings_without_refill(
    tmp_path, monkeypatch
):
    root = tmp_path / "new"
    adapters = providers(monkeypatch)
    sample = [r["case_id"] for r in cases.cases("dev")[:3]]
    matrix.register(root, **adapters, split="dev", mode="end_to_end", case_ids=sample)
    running = asyncio.Event()
    workers = []

    async def blocked(*args):
        workers.append(asyncio.current_task())
        if len(workers) == 6:
            running.set()
        await asyncio.Future()

    monkeypatch.setattr(experiments, "_execute", blocked)
    job = asyncio.create_task(matrix.evaluate(root, **adapters))
    try:
        await asyncio.wait_for(running.wait(), 5)
        workers[1].cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(job, 5)
    finally:
        job.cancel()
        await asyncio.gather(job, return_exceptions=True)
    assert len(workers) == 6 and all(task.cancelled() for task in workers)
    assert matrix.analyze(root)["admitted"] == 6


@pytest.mark.parametrize(
    "drift",
    [
        {"seed": 20261219},
        {"timeout_s": 179},
        {"repeats": 2},
        {"reverse": True},
        {"execution": {"workers": 1}},
        {"diagnostic": True},
        {"limits": {"max_tools": 41}},
    ],
)
def test_both_h3_entry_points_enforce_registered_conditions(monkeypatch, drift):
    from streampilot.evaluation import route_diagnostic

    adapters = providers(monkeypatch)
    study = manifest.build(
        split="holdout",
        mode="same_state",
        policies=["patch_async"],
        profile=adapters["small"].profile,
    )
    if "limits" in drift:
        drift = {"limits": {**study["limits"], **drift["limits"]}}
    study.update(drift)
    with pytest.raises(ValueError, match="H3 须使用固定预算"):
        route_diagnostic._check(study, adapters["main"].profile)
    with pytest.raises(ValueError, match="H3 须使用固定预算"):
        matrix._schedule({"main": study})


def test_h3_diagnostic_rejects_mixed_prompt_revisions(monkeypatch):
    from streampilot.evaluation import route_diagnostic
    from streampilot.providers import prompts

    adapters = providers(monkeypatch)
    study = manifest.build(
        split="dev",
        mode="same_state",
        policies=["patch_async"],
        profile=adapters["small"].profile,
    )
    main = adapters["main"].profile
    route_diagnostic._check(study, main)
    legacy = {**main, **prompts.identity("financial-report-v2")}
    profiles.validate(legacy)
    with pytest.raises(ValueError, match="提示版本"):
        route_diagnostic._check(study, legacy)
