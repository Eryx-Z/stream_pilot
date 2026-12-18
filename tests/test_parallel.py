"""Isolated local inference, observed through real archives and loopback streams."""

import asyncio
import json
from copy import deepcopy
from time import monotonic_ns

import pytest
from test_providers import DEV, chat, dev_answer, packet, service

from streampilot import cli
from streampilot.core.journal import digest
from streampilot.evaluation import archive, experiments, manifest, report
from streampilot.providers import profiles
from streampilot.providers.live import local_provider


@pytest.mark.parametrize("width", [1, 4, 5, 6, 8])
def test_local_width_is_frozen_without_changing_assignment_or_prompt(
    width, tmp_path, monkeypatch
):
    monkeypatch.setattr(profiles.platform, "machine", lambda: "aarch64")
    monkeypatch.setattr(profiles.platform, "system", lambda: "Linux")
    path = tmp_path / "experiment.json"
    assert (
        cli.main(
            [
                "manifest",
                "--provider",
                "qwen-9b",
                "--parallel",
                str(width),
                "--out",
                str(path),
            ]
        )
        == 0
    )
    m = manifest.load(path)
    profile = m["profile"]
    assert profile == local_provider(legacy_9b=True, parallel=width).profile
    assert report.is_live_profile(profile)
    assert m["execution"]["workers"] == width
    default = local_provider(legacy_9b=True).profile
    assert m["runs"] == manifest.build(profile=default)["runs"]
    assert profile["prompt_version"] == "financial-report-v5"
    assert {k: v for k, v in profile.items() if k != "declared_lab"} == {
        k: v for k, v in default.items() if k != "declared_lab"
    }
    lab = profile["declared_lab"]
    assert lab["gpu"] == "GB10" and lab["context"] == 8192 and lab["slots"] == width
    if width == 1:
        assert profile == default and "scheduling" not in lab
    else:
        assert lab == {
            **default["declared_lab"],
            "slots": width,
            "total_context": width * 8192,
            "scheduling": "fifo-refill-v1",
            "continuous_batching": True,
            "threads": 6,
            "batch_size": 1024,
            "ubatch_size": 512,
            "speculation": False,
        }
    monkeypatch.setattr(profiles.platform, "machine", lambda: "x86_64")
    assert manifest.load(path, analysis=True) == m
    with pytest.raises(ValueError, match="environment"):
        manifest.load(path)
    assert not report.is_live_profile(
        local_provider(
            legacy_9b=True, parallel=width, base_url="http://127.0.0.1:18082/v1"
        ).profile
    )


@pytest.mark.parametrize("width", [None, True, False, 6.0, "6", -1, 0, 2, 3, 7, 9])
def test_only_allowlisted_integers_can_select_local_concurrency(width):
    with pytest.raises(ValueError, match="并发"):
        local_provider(parallel=width)


@pytest.mark.parametrize("name", ["fixture-replay", "responses"])
def test_cli_refuses_nonlocal_concurrency_before_enrollment(name, tmp_path):
    path = tmp_path / "invalid.json"
    assert (
        cli.main(
            ["manifest", "--provider", name, "--parallel", "6", "--out", str(path)]
        )
        == 2
    )
    assert not path.exists()


async def test_drift_is_rejected_before_touching_archive_or_factory(tmp_path):
    p = local_provider(small=True, parallel=6)
    m = manifest.build(profile=p.profile, case_ids=[DEV])
    root = tmp_path / "absent"

    def forbidden():
        pytest.fail("preflight must not construct a planner")

    for key, value in {
        "slots": 6.0,
        "context": 49152,
        "total_context": 8192,
        "threads": 4,
        "scheduling": "waves",
        "batch_size": 512,
        "ubatch_size": 256,
        "continuous_batching": False,
        "speculation": True,
    }.items():
        profile = deepcopy(p.profile)
        profile["declared_lab"][key] = value
        assert not report.is_live_profile(profile)
        with pytest.raises(ValueError):
            manifest.build(profile=profile)
    drift = deepcopy(m)
    drift["execution"]["workers"] = 4
    del drift["manifest_id"]
    drift["manifest_id"] = digest(drift)
    wrong = local_provider(small=True, parallel=4)
    for assignment, config in [(drift, p), (m, wrong)]:
        with pytest.raises(ValueError):
            await experiments.evaluate(
                root,
                assignment,
                provider=experiments.Provider(config.profile, forbidden),
            )
    assert not root.exists()
    # A caller cannot relabel the public copy and borrow a different factory.
    wrong.profile.update(deepcopy(p.profile))
    with pytest.raises(ValueError):
        await experiments.evaluate(root, m, provider=wrong)
    assert not root.exists()


async def test_rewrapped_local_factory_cannot_consume_another_widths_attempt(tmp_path):
    four, six = (local_provider(parallel=n) for n in (4, 6))
    m = manifest.build(profile=six.profile, case_ids=[DEV])
    root = tmp_path / "untouched"
    mismatch = experiments.Provider(six.profile, four.factory)
    with pytest.raises(ValueError):
        await experiments.evaluate(
            root, m, provider=mismatch, preserve_interrupted=True
        )
    assert not root.exists()


@pytest.mark.parametrize(("width", "mode"), [(4, "end_to_end"), (6, "same_state")])
async def test_streams_refill_one_slot_while_stragglers_are_blocked(
    width, mode, tmp_path
):
    arrivals = asyncio.Queue()
    active = high_water = 0
    progress = []
    release_all = asyncio.Event()

    async def respond(writer, body):
        nonlocal active, high_water
        active += 1
        high_water = max(active, high_water)
        try:
            data = json.loads(body["messages"][1]["content"])
            if data["accepted_rev"] == (3 if mode == "same_state" else 1):
                gate = asyncio.Event()
                arrivals.put_nowait(gate)
                if not release_all.is_set():
                    await gate.wait()
            for frame in chat(body, dev_answer(body)):
                await packet(writer, frame)
        finally:
            active -= 1

    root = tmp_path / "study"
    async with service(respond) as (url, seen):
        p = local_provider(base_url=url, parallel=width)
        m = manifest.build(
            case_ids=[DEV], profile=p.profile, mode=mode, repeats=width // 2 + 1
        )
        job = asyncio.create_task(
            experiments.evaluate(
                root,
                m,
                provider=p,
                progress=lambda entry, score: progress.append(entry),
            )
        )
        try:
            async with asyncio.timeout(5):
                gates = [await arrivals.get() for _ in range(width)]
                assert active == width and len(seen) == width
                assert len(list(root.rglob("start.json"))) == width
                if mode == "same_state":
                    assert (
                        len(list((root / "prefixes").rglob("*.json"))) == m["repeats"]
                    )
                with pytest.raises(ValueError, match="已有写入者"):
                    await experiments.evaluate(root, m, provider=p)
                released = monotonic_ns()
                gates[-1].set()
                gates.append(await arrivals.get())
                assert active == width
                assert len(list(root.rglob("start.json"))) == width + 1
                assert len(list(root.rglob("seal.json"))) == 1
                release_all.set()
                for gate in gates:
                    gate.set()
            total = await asyncio.wait_for(job, 10)
        finally:
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
    assert high_water == width and not active
    assert total["strict_success"] == total["completed"] == len(m["runs"])
    assert progress == m["runs"]
    starts = [json.loads(path.read_text()) for path in root.rglob("start.json")]
    assert [
        {k: start[k] for k in ("case_id", "policy", "repeat")}
        for start in sorted(starts, key=lambda s: s["started_utc"])
    ] == m["runs"]
    rows = [archive.read_run(root, m, entry) for entry in m["runs"]]
    assert len({row["state"]["run_id"] for row in rows}) == len(rows)
    assert (
        rows[width]["requests"][0]["deadline_ns"] - m["timeout_s"] * 10**9 >= released
    )
    bodies = {digest(body) for _, _, body in seen}
    for entry, row in zip(m["runs"], rows, strict=True):
        calls = row["requests"][row["prefix_requests"] :]
        assert len(calls) == (1 if mode == "same_state" else 3)
        for call in calls:
            assert call["wire_hash"] in bodies and call["wire_sends"] == 1
            assert call["token_usage"]["total_tokens"] == 168
            assert (
                call["cost_usd"] == "0"
                and call["first_token_ns"] <= call["returned_ns"]
            )
        assert (await experiments.replay(root, entry))["strict_success"]
    assert (await experiments.evaluate(root, m, provider=p))["skipped"] == len(rows)


@pytest.mark.parametrize("origin", ["explicit", "declared", "missing"])
async def test_parallel_report_labels_load_and_requires_evidence_per_policy(
    origin, tmp_path, monkeypatch
):
    import csv

    async def respond(writer, body):
        frames = chat(body, dev_answer(body))
        if origin == "missing" and "strategy=patch" in body["messages"][0]["content"]:
            frames.pop()
        for frame in frames:
            await packet(writer, frame)

    root, out = tmp_path / "source", tmp_path / "report"
    async with service(respond) as (url, _):
        # Simulate the registered lab on the same local stub. Never use a real port.
        monkeypatch.setattr(profiles, "default_endpoint", lambda model: url)
        monkeypatch.setattr(profiles.platform, "system", lambda: "Linux")
        monkeypatch.setattr(profiles.platform, "machine", lambda: "aarch64")
        p = local_provider(base_url=url if origin == "explicit" else None, parallel=6)
        m = manifest.build(case_ids=[DEV], profile=p.profile)
        await experiments.evaluate(root, m, provider=p)
    monkeypatch.setattr(profiles.platform, "machine", lambda: "x86_64")
    data = report.generate(root, out)
    assert data["live"] is (origin == "declared")
    assert (
        data["measured_policies"]
        == {
            "declared": ["full_async", "patch_async"],
            "explicit": [],
            "missing": ["full_async"],
        }[origin]
    )
    assert all(item["decision"] == "insufficient" for item in data["comparisons"])
    text = (out / "report.md").read_text()
    assert all(s in text for s in ("6 槽", "8192", "49152", "空槽补位", "该负载"))
    for table in ("summary.csv", "comparisons.csv"):
        with (out / table).open(encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        assert rows and all(
            row["workers"] == "6" and row["scheduling"] == "fifo-refill-v1"
            for row in rows
        )


@pytest.mark.parametrize("fault", ["exhausted", "pair"])
async def test_parallel_preflights_even_the_last_assignment(tmp_path, fault):
    from streampilot.evaluation import trial

    factories = []

    def offline():
        factories.append(True)
        raise OSError("local test unavailable")

    p = experiments.Provider(local_provider(parallel=4).profile, offline)
    m = manifest.build(
        profile=p.profile,
        case_ids=[DEV],
        repeats=3,
        mode="same_state" if fault == "pair" else "end_to_end",
    )
    root, last = tmp_path / "archive", m["runs"][-1]
    with archive.writer(root, m):
        if fault == "exhausted":
            for _ in range(archive.MAX_ATTEMPTS):
                archive.begin(root, m, last)
        else:
            # Keep the state and digest intact but transplant another pair.
            prefix = await trial.prepare(tmp_path / "neutral", DEV, repeat=99)
            file = archive.prefix_path(root, last)
            file.parent.mkdir(parents=True)
            file.write_text(
                json.dumps(
                    {
                        "manifest_id": m["manifest_id"],
                        "case_id": DEV,
                        "repeat": last["repeat"],
                        "preparation_ns": 100,
                        "error": None,
                        "prefix": prefix,
                    }
                )
            )
    before = list(root.rglob("start.json"))
    with pytest.raises(ValueError, match="前缀|重试"):
        await experiments.evaluate(root, m, provider=p)
    assert not factories
    assert list(root.rglob("start.json")) == before


@pytest.mark.parametrize(
    ("signals", "shutdown"),
    [(1, None), (2, None), (4, None), (1, "workers-first"), (1, "owner-first")],
)
async def test_cancel_drains_seal_without_blocking_other_sessions_or_releasing_writer(
    tmp_path,
    monkeypatch,
    signals,
    shutdown,
):
    import threading

    pending = asyncio.Event()
    admitted = asyncio.Event()
    workers = set()
    loop = asyncio.get_running_loop()
    release = threading.Event()
    timed_out = threading.Event()
    finish = archive.finish

    def slow_disk(*args):
        loop.call_soon_threadsafe(pending.set)
        if not release.wait(timeout=3):
            timed_out.set()
        return finish(*args)

    def offline():
        workers.add(asyncio.current_task())
        if len(workers) == 4:
            admitted.set()
        raise OSError("startup unavailable")

    p = experiments.Provider(local_provider(parallel=4).profile, offline)
    m = manifest.build(profile=p.profile, case_ids=[DEV], repeats=3)
    with monkeypatch.context() as mp:
        mp.setattr(archive, "finish", slow_disk)
        job = asyncio.create_task(experiments.evaluate(tmp_path, m, provider=p))
        try:
            await asyncio.wait_for(asyncio.gather(pending.wait(), admitted.wait()), 5)
            # Loop shutdown can cancel the owner and all workers in either
            # order, without yielding between cancellation requests.
            targets = [job]
            if shutdown == "workers-first":
                targets = [*workers, job]
            elif shutdown == "owner-first":
                targets = [job, *workers]
            for _ in range(signals):
                for task in targets:
                    task.cancel()
                # Give cancellation time to reach the outstanding disk writes.
                for _ in range(16):
                    await asyncio.sleep(0)
            with pytest.raises(ValueError, match="写入"):
                report.analyze(tmp_path)
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await job
    assert not timed_out.is_set()
    original = report.analyze(tmp_path)["runs"]
    assert [row["evidence"] for row in original] == ["verified"] * 4 + ["missing"] * 2
    starts = sum(r["starts"] for r in original)
    assert starts <= 4
    total = await experiments.evaluate(
        tmp_path, m, provider=p, preserve_interrupted=True
    )
    assert total["interrupted"] == sum(r["evidence"] == "interrupted" for r in original)
    assert total["skipped"] == sum(r["evidence"] == "verified" for r in original)
    assert total["completed"] + total["interrupted"] == total["planned"]


def test_launcher_refuses_invalid_width_and_never_downloads_on_serve(tmp_path):
    import subprocess
    from pathlib import Path

    script = Path(__file__).resolve().parents[1] / "scripts" / "llama-lab.sh"
    for width in ("2", "+6", "6.0", "6 --host 0.0.0.0", "6"):
        args = ["bash", script, "serve-9b", "--parallel", width]
        result = subprocess.run(
            args,
            env={"STREAMPILOT_LAB": str(tmp_path)},
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        assert result.returncode == 2
        assert ("缺失" if width == "6" else "并发") in result.stderr
        assert not list(tmp_path.iterdir())


def test_arm_launcher_missing_cache_describes_local_build(tmp_path):
    import subprocess
    from pathlib import Path

    script = Path(__file__).resolve().parents[1] / "scripts" / "llama-lab.sh"
    simulate = """
    uname() { if [[ "$1" == -m ]]; then echo aarch64; else echo Linux; fi; }
    source "$0" serve --parallel 6
    """
    result = subprocess.run(
        ["bash", "-c", simulate, script],
        env={"STREAMPILOT_LAB": str(tmp_path / "missing")},
        capture_output=True,
        text=True,
        timeout=3,
        check=False,
    )
    assert result.returncode == 2
    assert "本机构建" in result.stderr and "prepare" not in result.stderr


@pytest.mark.parametrize("failure", ["cancel", "disk"])
async def test_abort_preserves_only_admitted_attempts_and_resumes_in_order(
    tmp_path, monkeypatch, failure
):
    ready = asyncio.Event()
    resume = False

    async def respond(writer, body):
        if not resume:
            index = len(seen)
            if index == 4:
                ready.set()
            await ready.wait()
            if index != 2 or failure == "cancel":
                await asyncio.Future()
        for frame in chat(body, dev_answer(body)):
            await packet(writer, frame)

    def failed_seal(*args):
        raise OSError("storage error")

    async with service(respond) as (url, seen):
        p = local_provider(base_url=url, parallel=4)
        m = manifest.build(
            profile=p.profile, case_ids=[DEV], repeats=3, mode="same_state"
        )
        with monkeypatch.context() as mp:
            if failure == "disk":
                mp.setattr(archive, "finish", failed_seal)
            job = asyncio.create_task(experiments.evaluate(tmp_path, m, provider=p))
            await asyncio.wait_for(ready.wait(), 6)
            if failure == "cancel":
                job.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await job
            else:
                with pytest.raises(OSError, match="storage"):
                    await asyncio.wait_for(job, 6)
        assert len(seen) == 4
        starts = {file: file.read_bytes() for file in tmp_path.rglob("start.json")}
        assert len(starts) == 4
        progress = []
        resume = True
        total = await experiments.evaluate(
            tmp_path,
            m,
            provider=p,
            preserve_interrupted=True,
            progress=lambda entry, score: progress.append(entry),
        )
        assert len(seen) == 6 and progress == m["runs"][4:]
        assert (
            total["interrupted"] == 4
            and total["completed"] == total["strict_success"] == 2
        )
        assert all(file.read_bytes() == raw for file, raw in starts.items())
    assert (
        await experiments.evaluate(tmp_path, m, provider=p, preserve_interrupted=True)
    )["skipped"] == 2
    assert [r["evidence"] for r in report.analyze(tmp_path)["runs"]] == [
        "interrupted"
    ] * 4 + ["verified"] * 2


async def test_timeout_transport_failure_and_repair_stay_in_their_own_arm(tmp_path):
    async def respond(writer, body):
        n = len(seen)
        if n == 1:
            await asyncio.Future()
        frames = chat(body, "{" if n == 3 else dev_answer(body))
        if n == 2:
            frames.pop()
        for frame in frames:
            await packet(writer, frame)

    async with service(respond) as (url, seen):
        p = local_provider(parallel=4, base_url=url)
        m = manifest.build(
            case_ids=[DEV],
            profile=p.profile,
            mode="same_state",
            repeats=3,
            model_timeout_s=2,
        )
        total = await experiments.evaluate(tmp_path, m, provider=p)
    assert total["completed"] == 6 and total["strict_success"] == 4
    rows = report.analyze(tmp_path)["runs"]
    assert all(r["evidence"] == "verified" for r in rows)
    damaged = [r for r in rows if not r["strict_success"]]
    assert {r["first_issue"]["code"] for r in damaged} == {
        "MODEL_TIMEOUT",
        "PROVIDER_ERROR",
    }
    assert sum(row["usage"]["repairs"] for row in rows) == 1
    for entry, row in zip(m["runs"], rows, strict=True):
        if row in damaged or row["usage"]["repairs"]:
            assert (await experiments.replay(tmp_path, entry))["strict_success"] == row[
                "strict_success"
            ]


async def test_cli_needs_matching_slots_and_can_restore_offline(tmp_path):
    async def respond(writer, body):
        for frame in chat(body, dev_answer(body)):
            await packet(writer, frame)

    path, root = tmp_path / "m.json", tmp_path / "archive"
    async with service(respond) as (url, seen):
        opts = ["--provider", "qwen-9b", "--base-url", url]
        run = ["evaluate", "--manifest", str(path), "--out", str(root), *opts]
        slots = ["--parallel", "6"]
        assert (
            await asyncio.to_thread(
                cli.main,
                ["manifest", "--cases", DEV, "--out", str(path), *opts, *slots],
            )
            == 0
        )
        assert await asyncio.to_thread(cli.main, run) == 2
        assert not root.exists() and not seen
        assert await asyncio.to_thread(cli.main, [*run, *slots]) == 0
        assert len(seen) == 6
    m = manifest.load(path)
    entry = m["runs"][-1]
    source = archive.run_path(root, entry)
    stage = next(
        s.parent / "stage"
        for s in root.rglob("start.json")
        if json.loads(s.read_text())["policy"] == entry["policy"]
    )
    source.rename(stage)
    assert (
        await asyncio.to_thread(cli.main, [*run, *slots, "--preserve-interrupted"]) == 0
    )
    assert archive.read_run(root, m, entry)["attempt"] == 1
