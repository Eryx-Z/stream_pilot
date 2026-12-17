"""Exercise absolute cutoffs without sleeping or relying on SQLite latency."""

import asyncio
import json
from types import SimpleNamespace

import pytest

from streampilot.core import Coordinator
from streampilot.evaluation import archive, cases, driver, experiments, manifest
from streampilot.execution.semantic import ProviderError
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

KEY = "report-switch-01.B"
FIXTURE = cases.fixture(KEY)
STEPS = cases.scenario(KEY)["steps"]
START = {
    "client_event_id": "start",
    "goal_text": STEPS[0]["text"],
    "policy": "patch_async",
    "fixture_id": FIXTURE["fixture"],
}
SECOND = 10**9


@pytest.mark.parametrize("index", [0, 1, 2])
@pytest.mark.parametrize("total", [False, True])
@pytest.mark.parametrize("stage", ["entry", "valid", "invalid", "error", "token"])
async def test_deadline_at_handoff_or_return(tmp_path, index, total, stage):
    now = 0
    deadline = (30 if total else 180) * SECOND
    calls = []
    watched = driver.Barriers()
    started = watched.watch("planner.started", retry_index=index)

    class Plain(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            nonlocal now
            calls.append(budget)
            if budget["retry_index"] < index:
                return "{"
            now = 30 * SECOND
            if stage == "invalid":
                return "hidden"
            if stage == "error":
                raise ProviderError("MODEL_UNAVAILABLE")
            return await super().propose(snapshot, revisions, budget)

    class Streaming(Plain):
        async def propose_with_telemetry(self, *args, telemetry):
            telemetry.first_token()
            telemetry.first_token()
            telemetry.usage(token_usage={"total_tokens": 14}, cost_usd="0.002")
            return await self.propose(*args)

    client = (Streaming if stage in ("entry", "token") else Plain)(STEPS)
    async with Runtime(
        tmp_path,
        FIXTURE,
        planner=client,
        checkpoint=watched,
        clock=lambda: now,
        deadline_ns=deadline,
    ) as rt:
        record = rt.core.record

        def delay(run, name, **fields):
            nonlocal now
            result = record(run, name, **fields)
            if (
                name == "model.started"
                and stage == "entry"
                and fields["retry_index"] == index
            ):
                now = 30 * SECOND
            return result

        rt.core.record = delay
        run = (await rt.create(START))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 60)
        events = await rt.events(run)
        requests = rt.requests(run)
        assert rt.sessions[run].budget.remaining()["remaining_requests"] == 11 - index
    sent = stage != "entry"
    code = "RUN_TIMEOUT" if total else "MODEL_TIMEOUT"
    assert len(calls) == index + int(sent)
    assert all(
        b["timeout_s"] == 30 and b["remaining_requests"] == 12 - i
        for i, b in enumerate(calls)
    )
    assert (started.detail is not None) == sent
    assert state["status"] == ("FAILED" if total else "WAITING_USER")
    assert state["freeze_reason"] == code and state["dispatch_frozen"]
    assert not any(
        e["type"] in {"plan.installed", "tool.sent", "publication"} for e in events
    )
    assert len(requests) == index + 1
    call = requests[-1]
    assert call["error_code"] == code and call["elapsed_ms"] == 30_000
    assert "proposal" not in call and "structured_ns" not in call
    assert "hidden" not in json.dumps([events, requests])
    assert call["invoked_ns"] == (0 if sent else None)
    assert call["returned_ns"] == (30 * SECOND if sent else None)
    phases = [e for e in events if e.get("call_id") == call["call_id"]]
    assert [e["type"] for e in phases] == [
        "model.started",
        *(["model.first_token"] if stage == "token" else []),
        "model.completed",
        "model.failed",
    ]
    assert phases[-1]["error_code"] == code
    assert call.get("cost_usd") == ("0.002" if stage == "token" else None)
    assert call.get("token_usage") == (
        {"total_tokens": 14} if stage == "token" else None
    )


@pytest.mark.parametrize(
    "delay", ["model.completed", "planner.completed", "graph.compiled"]
)
async def test_completed_reply_is_not_timed_out_during_processing(tmp_path, delay):
    now = 0

    class JustInTime(ReplayPlanner):
        async def propose(self, *args):
            nonlocal now
            now = 30 * SECOND - 1
            return await super().propose(*args)

    async def checkpoint(name, fields):
        nonlocal now
        if name == delay:
            now = 60 * SECOND

    async with Runtime(
        tmp_path,
        FIXTURE,
        planner=JustInTime(STEPS),
        checkpoint=checkpoint,
        clock=lambda: now,
        deadline_ns=180 * SECOND,
    ) as rt:
        record = rt.core.record

        def hold(run, name, **fields):
            nonlocal now
            event = record(run, name, **fields)
            if name == delay:
                now = 60 * SECOND
            return event

        rt.core.record = hold
        run = (await rt.create(START))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 60)
        assert state["status"] == "SUCCEEDED" and now == 60 * SECOND
        (call,) = rt.requests(run)
        assert call["returned_ns"] == 30 * SECOND - 1


@pytest.mark.parametrize(
    "key,mode,revision,index",
    [
        (KEY, "same_state", 3, 0),
        (KEY, "same_state", 3, 2),
        ("report-switch-01.C", "end_to_end", 3, 1),
        ("race-01.C", "same_state", 3, 0),
        ("race-01.A", "same_state", 2, 0),
    ],
)
@pytest.mark.parametrize(
    "when", ["before", "return", "resumed", "pending", "deferred", "after_milestone"]
)
@pytest.mark.parametrize("total", [False, True])
async def test_timeout_archive_reexecutes_at_the_observed_boundary(
    tmp_path, advance_loop, monkeypatch, key, mode, revision, index, when, total
):
    loop = asyncio.get_running_loop()
    entered = []
    before = when == "before"
    target = revision, index
    pending = when in {"pending", "deferred"}
    milestone = asyncio.Event()

    def clock():
        return int(loop.time() * SECOND)

    class TimedRuntime(Runtime):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **{**kwargs, "clock": clock})

    class Client(ReplayPlanner):
        model = "bounds"
        provider = "sim"

        async def propose_with_telemetry(
            self, snapshot, revisions, budget, *, telemetry
        ):
            point = snapshot["accepted_rev"], budget["retry_index"]
            entered.append(point)
            telemetry.first_token()
            telemetry.usage(token_usage={"total_tokens": 7}, cost_usd="0.005")
            if point == target:
                if when == "resumed":
                    await asyncio.sleep(0)
                if when == "after_milestone":
                    await milestone.wait()
                if when == "deferred":
                    loop.call_soon(advance_loop, 31)
                elif not before:
                    advance_loop(31)
                if pending:
                    await asyncio.Future()
            elif point[0] == revision:
                return "{"
            return await super().propose(snapshot, revisions, budget)

    original = Coordinator.record

    def record(self, run, name, **kw):
        result = original(self, run, name, **kw)
        if (
            before
            and name == "model.started"
            and (kw["through_rev"], kw["retry_index"]) == target
        ):
            advance_loop(31)
        return result

    inject = driver._Experiment.inject
    require = driver._Experiment.require

    async def observe_injection(self, *args, **kwargs):
        await inject(self, *args, **kwargs)
        if not kwargs.get("freeze"):
            milestone.set()

    async def observe_milestone(self, point):
        details = await require(self, point)
        if point.name == "planner.started" and revision == 2:
            milestone.set()
        if point.name == "planner.completed" and revision == 3:
            milestone.set()
        return details

    profile = {
        "provider": Client.provider,
        "model": Client.model,
        "revision": "v1",
        "prompt_hash": "a" * 64,
    }
    provider = experiments.Provider(
        profile, lambda: Client(cases.scenario(key)["steps"])
    )
    m = manifest.build(
        policies=["patch_async"],
        case_ids=[key],
        mode=mode,
        profile=profile,
        timeout_s=30 if total else 180,
        model_timeout_s=60 if total else 30,
    )
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        patch.setattr(driver, "Runtime", TimedRuntime)
        patch.setattr(driver, "time", SimpleNamespace(monotonic_ns=clock))
        patch.setattr(Coordinator, "record", record)
        patch.setattr(driver._Experiment, "inject", observe_injection)
        patch.setattr(driver._Experiment, "require", observe_milestone)
        async with asyncio.timeout(90):
            await experiments.evaluate(tmp_path, m, provider=provider)
    r = archive.read_run(tmp_path, m, entry)
    async with asyncio.timeout(15):
        assert (await experiments.replay(tmp_path, entry))["digests"] == r["digests"]
    assert entered.count(target) == int(not before)
    assert not r["score"]["strict_success"]
    assert r["score"]["first_issue"]["category"] == "budget"
    assert r["state"]["freeze_reason"] == ("RUN_TIMEOUT" if total else "MODEL_TIMEOUT")
    if key == "race-01.C":
        assert r["requests"][-2]["error_code"] == "DELIVERY_CANCELLED"
        assert r["missing"][0]["event"] == "plan.installed"
    last = r["requests"][-1]
    if total and pending:
        assert last["error_code"] == "MODEL_CANCELLED"
    else:
        assert last["error_code"] == r["state"]["freeze_reason"]
    assert (last["returned_ns"] is not None) == (not before and not pending)
    assert ("cost_usd" in last) == (not before)
    assert last["retry_index"] == index and "proposal" not in last
    if before:
        from streampilot.evaluation import _timing

        # Even matching copies of a claimed cost cannot establish an unsent call.
        last["cost_usd"] = "0.005"
        for stream in ("events", "observations"):
            for row in r[stream]:
                if (
                    row["type"] == "model.completed"
                    and row["call_id"] == last["call_id"]
                ):
                    row["cost_usd"] = "0.005"
        with pytest.raises(ValueError, match="未进入"):
            _timing.check(r)


@pytest.mark.parametrize(
    "damage", ["before_start", "after_end", "reversed", "no_entry", "pending"]
)
@pytest.mark.parametrize("joint", [False, True])
async def test_check_transport_receipts_against_durable_phases(tmp_path, damage, joint):
    from streampilot.evaluation import _timing, trial

    r = await trial.run(tmp_path, KEY)
    _timing.check(r)
    call = r["requests"][0]
    changes = {
        "before_start": {"invoked_ns": call["started_ns"] - 1},
        "after_end": {"returned_ns": call["completed_ns"] + 1},
        "reversed": {"returned_ns": call["invoked_ns"] - 1},
        "no_entry": {"invoked_ns": None, "returned_ns": None},
        "pending": {"returned_ns": None},
    }[damage]
    call.update(changes)
    if joint:
        for events in (r["events"], r["observations"]):
            for row in events:
                if (
                    row["type"] == "model.completed"
                    and row["call_id"] == call["call_id"]
                ):
                    row.update(changes)
    with pytest.raises(ValueError):
        _timing.check(r)


@pytest.mark.parametrize("tamper", ["one", "all_calls", "all_permits", "overrun"])
async def test_session_deadline_is_shared_by_actual_permits_and_calls(tmp_path, tamper):
    from streampilot.evaluation import _timing, trial

    result = await trial.run(tmp_path, KEY)
    first = result["requests"][0]
    cutoff = (
        result["events"][0]["t_in"] + int(result["timeout_s"] * SECOND) + 1
        if tamper == "overrun"
        else first["deadline_ns"] + 1
    )
    for stream in ("events", "observations", "requests"):
        for row in result[stream]:
            if row.get("type") == "action.ready" and tamper in (
                "all_permits",
                "overrun",
            ):
                row["permit"]["deadline_ns"] = cutoff
            if (
                row.get("type", "model.completed") == "model.completed"
                and tamper != "all_permits"
                and (tamper != "one" or row["call_id"] == first["call_id"])
            ):
                row["deadline_ns"] = cutoff
    with pytest.raises(ValueError):
        _timing.check(result)


async def test_scheduled_telemetry_cannot_rewrite_a_returned_reply(tmp_path):
    late = asyncio.Event()

    class Client(ReplayPlanner):
        async def propose_with_telemetry(self, *args, telemetry):
            def after_return():
                telemetry.first_token()
                telemetry.usage(token_usage={"total_tokens": 1}, cost_usd="0.01")
                late.set()

            await asyncio.sleep(0)
            asyncio.get_running_loop().call_soon(after_return)
            return await super().propose(*args)

    async with Runtime(tmp_path, FIXTURE, planner=Client(STEPS)) as rt:
        run = (await rt.create(START))["run_id"]
        assert (await asyncio.wait_for(rt.wait(run), 60))["status"] == "SUCCEEDED"
        (call,) = rt.requests(run)
        assert late.is_set()
        assert not {"first_token_ns", "cost_usd", "token_usage"} & call.keys()
        assert not any(e["type"] == "model.first_token" for e in await rt.events(run))


async def test_only_offline_records_may_supply_a_timeout_and_inputs_must_match(
    tmp_path,
):
    from streampilot.providers.replay import RecordedPlanner

    now = 0

    class Client(ReplayPlanner):
        def recorded_deadline(self, *args):
            raise AssertionError("不得在调用授权前进入实时适配器")

        async def propose(self, *args):
            nonlocal now
            now += 30 * SECOND
            return await super().propose(*args)

    async with Runtime(
        tmp_path / "measured", FIXTURE, planner=Client(STEPS), clock=lambda: now
    ) as rt:
        run = (await rt.create(START))["run_id"]
        assert (await rt.wait(run))["freeze_reason"] == "MODEL_TIMEOUT"
        (call,) = rt.requests(run)
    call["budget"]["remaining_requests"] += 1
    replay = RecordedPlanner([call])
    async with Runtime(tmp_path / "offline", FIXTURE, planner=replay) as rt:
        run = (await rt.create(START))["run_id"]
        assert (await rt.wait(run))["freeze_reason"] == "REPLAY_MISMATCH"
        assert replay.remaining == 1
