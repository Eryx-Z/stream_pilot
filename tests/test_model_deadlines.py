"""Exercise absolute cutoffs without sleeping or relying on SQLite latency."""

import asyncio
import json
import threading
from types import SimpleNamespace

import pytest

from streampilot.core import Coordinator
from streampilot.evaluation import archive, cases, driver, experiments, manifest
from streampilot.execution import semantic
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


def _driver_clock(patch):
    loop = asyncio.get_running_loop()

    def clock():
        return int(loop.time() * SECOND)

    class TimedRuntime(Runtime):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **{**kwargs, "clock": clock})

    patch.setattr(driver, "Runtime", TimedRuntime)
    patch.setattr(driver, "time", SimpleNamespace(monotonic_ns=clock))


def _experiment(client, key, mode, **limits):
    profile = {
        "provider": client.provider,
        "model": client.model,
        "revision": "v1",
        "prompt_hash": "a" * 64,
    }
    provider = experiments.Provider(
        profile, lambda: client(cases.scenario(key)["steps"])
    )
    m = manifest.build(
        policies=["patch_async"],
        case_ids=[key],
        mode=mode,
        profile=profile,
        **limits,
    )
    return m, provider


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

    m, provider = _experiment(
        Client,
        key,
        mode,
        timeout_s=30 if total else 180,
        model_timeout_s=60 if total else 30,
    )
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        _driver_clock(patch)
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
    "damage", ["before_start", "after_end", "reversed", "no_entry", "pending", "timer"]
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
        "timer": {"returned_ns": None, "deadline_error": "MODEL_TIMEOUT"},
    }[damage]
    call.update(changes)
    if damage == "timer":
        call["error_code"] = "MODEL_TIMEOUT"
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


@pytest.mark.parametrize(
    "key,revision,index,mode,stage,reply",
    [
        (KEY, 1, 0, "end_to_end", "shield", "valid"),
        (KEY, 1, 0, "end_to_end", "parse", "valid"),
        (KEY, 1, 0, "end_to_end", "parse", "garbled"),
        (KEY, 1, 0, "end_to_end", "planner.completed", "valid"),
        (KEY, 3, 2, "end_to_end", "validation", "valid"),
        ("race-01.C", 3, 0, "end_to_end", "validation", "clarify"),
        ("edit-01.C", 2, 2, "end_to_end", "graph.compiled", "not_observed"),
        ("edit-01.C", 2, 2, "end_to_end", "graph.compiled", "observed"),
        (KEY, 1, 0, "end_to_end", "double", "valid"),
        (KEY, 1, 0, "end_to_end", "model.completed", "broken"),
        (KEY, 1, 0, "end_to_end", "planner.received", "garbled"),
        (KEY, 1, 0, "end_to_end", "planner.received", "valid"),
        (KEY, 1, 0, "end_to_end", "graph.compiled", "valid"),
        (KEY, 1, 0, "end_to_end", "model.failed", "broken"),
        (KEY, 1, 0, "end_to_end", "planner.clarify", "clarify"),
        ("edit-01.C", 2, 2, "end_to_end", "planner.invalid", "garbled"),
        ("edit-01.C", 2, 2, "end_to_end", "model.completed", "valid"),
        ("add-01.A", 2, 1, "same_state", "double", "broken"),
        ("race-01.B", 2, 0, "same_state", "shield", "garbled"),
        ("race-01.B", 2, 0, "same_state", "planner.received", "valid"),
        ("race-01.B", 2, 0, "same_state", "graph.compiled", "valid"),
        ("race-01.C", 3, 0, "end_to_end", "model.completed", "valid"),
        ("race-01.C", 3, 0, "same_state", "graph.compiled", "valid"),
        (KEY, 3, 0, "same_state", "shield", "broken"),
        (KEY, 3, 1, "same_state", "planner.invalid", "garbled"),
        (KEY, 3, 2, "end_to_end", "graph.compiled", "valid"),
    ],
)
async def test_run_deadline_after_real_return(
    tmp_path, advance_loop, monkeypatch, key, revision, index, mode, stage, reply
):
    from streampilot.evaluation import _timing

    loop = asyncio.get_running_loop()
    target = revision, index
    entered = []
    phase = "model.completed" if stage in {"shield", "double"} else stage

    class Client(ReplayPlanner):
        model = "tail"
        provider = "sim"

        async def propose(self, snapshot, revisions, budget):
            point = snapshot["accepted_rev"], budget["retry_index"]
            entered.append(point)
            if point == target:
                if stage == "shield":
                    # Forward the reply to shield on the same turn as a blocked
                    # callback. The parent still awaits the already finished task.
                    loop.call_later(0, advance_loop, 61)
                    await asyncio.sleep(0)
                if stage == "double":
                    advance_loop(31)
                if reply == "broken":
                    raise ProviderError("MODEL_UNAVAILABLE")
                if reply == "garbled":
                    return "{"
                if reply == "clarify":
                    return await ReplayPlanner().propose(snapshot, revisions, budget)
            elif point[0] == revision:
                return "{"
            return await super().propose(snapshot, revisions, budget)

    original = Coordinator.record
    parse = semantic.parse_proposal
    compile_plan = semantic.compile_plan
    observe = driver.Barriers.__call__
    release = threading.Event()

    def record(self, run, name, **kw):
        result = original(self, run, name, **kw)
        if name == "planner.timeout":
            release.set()
        if (
            stage != "shield"
            and name == phase
            and (kw["through_rev"], kw["retry_index"]) == target
        ):
            advance_loop(61)
        return result

    def delayed_parse(raw):
        try:
            return parse(raw)
        finally:
            if entered and entered[-1] == target:
                advance_loop(61)

    def delayed_validation(*args, **kwargs):
        if entered and entered[-1] == target:
            if stage == "validation":
                loop.call_soon_threadsafe(advance_loop, 61)
            assert release.wait(15)
        return compile_plan(*args, **kwargs)

    async def checkpoint(self, event, fields):
        if event == "publication.denied" and reply == "not_observed":
            await asyncio.Future()
        await observe(self, event, fields)
        if event == "publication.denied" and reply == "observed":
            release.set()
        if event == stage == "planner.completed":
            advance_loop(61)

    async def hold_denial(self, point):
        if point.name == "publication.denied":
            await asyncio.Future()

    m, provider = _experiment(Client, key, mode, timeout_s=60, model_timeout_s=30)
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(Coordinator, "record", record)
        if stage == "parse":
            patch.setattr(semantic, "parse_proposal", delayed_parse)
        if stage == "validation" or reply == "observed":
            patch.setattr(semantic, "compile_plan", delayed_validation)
        if stage == "planner.completed" or reply in {"observed", "not_observed"}:
            patch.setattr(driver.Barriers, "__call__", checkpoint)
        if reply == "observed":
            patch.setattr(driver.Barriers, "before_consume", hold_denial)
        try:
            async with asyncio.timeout(180):
                await experiments.evaluate(tmp_path, m, provider=provider)
        finally:
            release.set()
    r = archive.read_run(tmp_path, m, entry)
    assert r["state"]["status"] == "FAILED"
    assert r["state"]["freeze_reason"] == "RUN_TIMEOUT" and not r["state"]["head_id"]
    assert bool(r["prefix_requests"]) == (mode == "same_state")
    assert entered.count(target) == 1
    q = next(q for q in r["requests"] if (q["through_rev"], q["retry_index"]) == target)
    assert q["returned_ns"] < q["deadline_ns"]
    if stage == "shield":
        assert q["completed_ns"] >= q["deadline_ns"]
    assert not {"first_token_ns", "cost_usd", "token_usage"} & q.keys()
    assert q.get("deadline_error") == ("MODEL_TIMEOUT" if stage == "double" else None)
    assert q["run_timeout_phase"] == phase
    if phase not in {"model.failed", "planner.invalid", "planner.clarify"}:
        assert q["error_code"] == "RUN_TIMEOUT"
    assert ("validated_ns" in q) == (stage == "graph.compiled")
    assert ("proposal" in q) == (stage in {"graph.compiled", "planner.clarify"})
    events = [e for e in r["events"] if e.get("call_id") == q["call_id"]]
    assert not any(e["type"] == "model.cancelled" for e in events)
    assert events[-1]["type"] == "planner.timeout"
    assert events[-1]["run_timeout_phase"] == phase
    assert events[-1]["mono_ns"] >= q["deadline_ns"]
    assert not [
        e
        for e in r["events"]
        if e["mono_ns"] >= q["deadline_ns"]
        and e["type"]
        in {
            "plan.installed",
            "action.ready",
            "model.started",
            "tool.sent",
            "publication",
        }
    ]
    if reply in {"observed", "not_observed"}:
        denial = next(b for b in r["barriers"] if b["event"] == "publication.denied")
        assert bool(denial["arrived_ns"]) == (reply == "observed")
        assert not any(
            s.get("event") == "plan.installed" and s["type"] == "release"
            for s in r["schedule"]
        )
    if key == "race-01.B" and stage in {"graph.compiled", "planner.received"}:
        assert any(
            e["type"] == "plan.installed"
            and e["through_rev"] == 3
            and e["mono_ns"] <= q["delivered_ns"]
            for e in r["events"]
        )
        assert any(e["type"] == "failure.denied" for e in r["events"])
    async with asyncio.timeout(15):
        assert (await experiments.replay(tmp_path, entry))["digests"] == r["digests"]
    assert entered.count(target) == 1
    if stage == "double":
        for row in [q, *r["events"], *r["observations"]]:
            if row.get("call_id") == q["call_id"] and "returned_ns" in row:
                row["returned_ns"] = q["invoked_ns"]
        with pytest.raises(ValueError):
            _timing.check(r)


@pytest.mark.parametrize("total", [True, False])
async def test_timeout_must_match_original_clock_even_on_replay(
    tmp_path, advance_loop, monkeypatch, total
):
    from copy import deepcopy

    from streampilot.evaluation import _timing, trial

    class Late(ReplayPlanner):
        async def propose(self, *args):
            advance_loop(61 if total else 31)
            return await super().propose(*args)

    with monkeypatch.context() as patch:
        _driver_clock(patch)
        original = await trial.run(
            tmp_path, KEY, planner=Late(STEPS), model_timeout_s=30, timeout_s=60
        )
    _timing.check(original)
    (q,) = original["requests"]
    assert q["deadline_error"] == ("RUN_TIMEOUT" if total else "MODEL_TIMEOUT")
    assert "first_token_ns" not in q and "run_timeout_phase" not in q
    early = deepcopy(original)
    for stream in ("requests", "events", "observations"):
        for row in early[stream]:
            if "returned_ns" in row:
                row["returned_ns"] = row["invoked_ns"]
    with pytest.raises(ValueError, match="返回时间"):
        _timing.check(early)
    with pytest.raises(ValueError, match="返回时间"):
        _timing.check(early, replay_of=early)
    # A fresh local overrun cannot be evidence of a fast, simulated cutoff.
    with pytest.raises(ValueError, match="本地预算"):
        _timing.check(original, replay_of=original)


@pytest.mark.parametrize("total", [True, False])
async def test_pending_timer_has_no_provider_return_timestamp(
    tmp_path, advance_loop, total
):
    class Pending(ReplayPlanner):
        model = "pending"
        provider = "sim"

        async def propose(self, *args):
            # Advance asyncio's cancellation timer only. The host clock still
            # measures real receipts, and the adapter never returns a reply.
            asyncio.get_running_loop().call_soon(advance_loop, 61)
            await asyncio.Future()

    m, provider = _experiment(
        Pending,
        KEY,
        "end_to_end",
        timeout_s=60 if total else 180,
        model_timeout_s=90 if total else 30,
    )
    (entry,) = m["runs"]
    async with asyncio.timeout(180):
        await experiments.evaluate(tmp_path, m, provider=provider)
    run = archive.read_run(tmp_path, m, entry)
    (call,) = run["requests"]
    assert call["invoked_ns"] is not None and call["returned_ns"] is None
    assert call["deadline_error"] == ("RUN_TIMEOUT" if total else "MODEL_TIMEOUT")
    assert call["error_code"] == ("MODEL_CANCELLED" if total else "MODEL_TIMEOUT")
    assert "run_timeout_phase" not in call
    async with asyncio.timeout(15):
        assert (await experiments.replay(tmp_path, entry))["digests"] == run["digests"]


@pytest.mark.parametrize(
    "key,revision,index,mode",
    [
        (KEY, 1, 0, "end_to_end"),
        ("add-01.A", 2, 1, "same_state"),
        (KEY, 3, 2, "end_to_end"),
    ],
)
@pytest.mark.parametrize(
    "stall", [None, "return", "model.completed", "planner.invalid", "gap", "garbled"]
)
async def test_rejected_adapter_output_follows_actual_delivery_stages(
    tmp_path, monkeypatch, advance_loop, key, revision, index, mode, stall
):
    from streampilot.planning import ProposalError

    target = revision, index
    attempts = []
    message = "private adapter exception text"

    class Rejecting(ReplayPlanner):
        model = "structured"
        provider = "sim"

        async def propose(self, snapshot, revisions, budget):
            point = snapshot["accepted_rev"], budget["retry_index"]
            if point[0] == revision:
                attempts.append(point[1])
                if point[1] < index or stall == "garbled":
                    return "{"
                if point == target:
                    if stall == "return":
                        advance_loop(61)
                    raise ProposalError("INVALID_JSON", "$", message)
            return await super().propose(snapshot, revisions, budget)

    original = Coordinator.record
    check = semantic.Planning._check_stage
    crossed = False

    def record(self, run, name, **kw):
        result = original(self, run, name, **kw)
        if name == stall and (kw["through_rev"], kw["retry_index"]) == target:
            advance_loop(61)
        return result

    def after_check(self, attempt, phase):
        nonlocal crossed
        check(self, attempt, phase)
        if (
            not crossed
            and phase == "planner.received"
            and (attempt.info["through_rev"], attempt.info["retry_index"]) == target
        ):
            crossed = True
            advance_loop(61)

    m, provider = _experiment(Rejecting, key, mode, timeout_s=60, model_timeout_s=30)
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(Coordinator, "record", record)
        if stall in {"gap", "garbled"}:
            patch.setattr(semantic.Planning, "_check_stage", after_check)
        async with asyncio.timeout(180):
            summary = await experiments.evaluate(tmp_path, m, provider=provider)
    run = archive.read_run(tmp_path, m, entry)
    call = next(
        q for q in run["requests"] if (q["through_rev"], q["retry_index"]) == target
    )
    assert message not in json.dumps(run, default=str)
    assert call["returned_ns"] is not None
    assert not {"structured_ns", "validated_ns", "proposal"} & call.keys()
    assert ("delivered_ns" in call) == (stall not in {"return", "model.completed"})
    assert call.get("deadline_error") == ("RUN_TIMEOUT" if stall == "return" else None)
    assert call.get("run_timeout_phase") == {
        "gap": "planner.received",
        "garbled": "planner.received",
        "model.completed": "model.completed",
        "planner.invalid": "planner.invalid",
    }.get(stall)
    if stall in {None, "planner.invalid"}:
        assert call["error_code"] == "INVALID_JSON"
        assert call["errors"] == [{"code": "INVALID_JSON", "path": "$"}]
    else:
        assert call["error_code"] == "RUN_TIMEOUT" and "errors" not in call
    if stall:
        assert run["state"]["freeze_reason"] == "RUN_TIMEOUT"
        assert run["state"]["status"] == "FAILED"
        assert not any(
            e["type"] in {"action.ready", "plan.installed", "tool.sent", "publication"}
            and e["mono_ns"] >= call["deadline_ns"]
            for e in run["events"]
        )
    elif index < 2:
        assert summary["strict_success"] == 1
    else:
        assert run["state"]["freeze_reason"] == "INVALID_JSON"
    async with asyncio.timeout(15):
        assert (await experiments.replay(tmp_path, entry))["digests"] == run["digests"]
    assert attempts == list(range(index + 1 + int(stall is None and index < 2)))


@pytest.mark.parametrize("progress", ["committed", "observed", "consumed"])
@pytest.mark.parametrize(
    "when", ["current", "before_retry", "entry", "pending", "broken"]
)
async def test_late_transport_replays_actual_draft_denial_progress(
    tmp_path, monkeypatch, advance_loop, progress, when
):
    key = "report-switch-01.C"
    ready = asyncio.Event()
    observe = driver.Barriers.__call__
    release = driver._Experiment.release
    record = Coordinator.record

    def slow_registration(self, run, event, **fields):
        result = record(self, run, event, **fields)
        if event == "model.started" and (
            fields["through_rev"],
            fields["retry_index"],
        ) == (3, 1):
            advance_loop(61)
        return result

    async def checkpoint(self, name, fields):
        if name == "publication.denied" and progress == "committed":
            ready.set()
            await asyncio.Future()
        await observe(self, name, fields)
        if name == "publication.denied" and progress == "observed":
            ready.set()

    async def consume(self, point):
        if point.name == "publication.denied" and progress == "observed":
            await asyncio.Future()

    def unhold(self, point):
        release(self, point)
        if point.name == "plan.installed":
            ready.set()

    class Late(ReplayPlanner):
        model = "stream"
        provider = "sim"

        async def propose_with_telemetry(
            self, snapshot, revisions, budget, *, telemetry
        ):
            if snapshot["accepted_rev"] == 3:
                if budget["retry_index"] == 0:
                    if when != "current":
                        await ready.wait()
                    return "{"
                telemetry.first_token()
                await ready.wait()
                if when == "pending":
                    asyncio.get_running_loop().call_soon(advance_loop, 61)
                    await asyncio.Future()
                advance_loop(61)
                if when == "broken":
                    raise ProviderError("MODEL_UNAVAILABLE")
            return await self.propose(snapshot, revisions, budget)

    m, provider = _experiment(Late, key, "end_to_end", timeout_s=60, model_timeout_s=90)
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(driver.Barriers, "__call__", checkpoint)
        patch.setattr(driver.Barriers, "before_consume", consume)
        patch.setattr(driver._Experiment, "release", unhold)
        if when == "entry":
            patch.setattr(Coordinator, "record", slow_registration)
        async with asyncio.timeout(180):
            await experiments.evaluate(tmp_path, m, provider=provider)
    run = archive.read_run(tmp_path, m, entry)
    request = run["requests"][-1]
    assert request["deadline_error"] == run["state"]["freeze_reason"] == "RUN_TIMEOUT"
    assert (request["invoked_ns"] is None) == (when == "entry")
    assert ("first_token_ns" in request) == (when != "entry")
    if when in {"entry", "pending"}:
        assert request["returned_ns"] is None
    else:
        assert (
            request["first_token_ns"] < request["deadline_ns"] <= request["returned_ns"]
        )
    assert "run_timeout_phase" not in request and not run["state"]["head_id"]
    assert sum(e["type"] == "publication.denied" for e in run["events"]) == 1
    denial = next(b for b in run["barriers"] if b["event"] == "publication.denied")
    assert (denial["arrived_ns"] is not None) == (progress != "committed")
    opened = [
        s
        for s in run["schedule"]
        if s["type"] == "release" and s["event"] == "plan.installed"
    ]
    assert bool(opened) == (progress == "consumed")
    if when != "current" and opened:
        assert opened[0]["mono_ns"] < request["started_ns"]
    async with asyncio.timeout(15):
        assert (await experiments.replay(tmp_path, entry))["digests"] == run["digests"]


async def test_draft_released_during_failed_validation_before_expired_retry(
    tmp_path, monkeypatch, advance_loop
):
    received = asyncio.Event()
    released = threading.Event()
    checkpoint = driver.Barriers.__call__
    release = driver._Experiment.release
    record = Coordinator.record
    compile_plan = semantic.compile_plan

    class InvalidStructure(ReplayPlanner):
        model = "structured"
        provider = "sim"

        async def propose(self, snapshot, revisions, budget):
            if snapshot["accepted_rev"] == 3:
                assert budget["retry_index"] == 0
                return {}
            return await super().propose(snapshot, revisions, budget)

    def delay_retry(self, run, name, **fields):
        result = record(self, run, name, **fields)
        if name == "model.started" and fields["retry_index"] == 1:
            advance_loop(61)
        return result

    def validate(request, *args, **kwargs):
        if request["accepted_rev"] == 3:
            assert released.wait(15)
        return compile_plan(request, *args, **kwargs)

    async def after_reply(self, event, fields):
        if event == "planner.completed" and fields["through_rev"] == 3:
            received.set()
        if event == "publication.denied":
            await received.wait()
            await asyncio.sleep(0)
        await checkpoint(self, event, fields)

    def unhold(self, point):
        release(self, point)
        if point.name == "plan.installed":
            released.set()

    m, provider = _experiment(
        InvalidStructure,
        "report-switch-01.C",
        "end_to_end",
        timeout_s=60,
        model_timeout_s=90,
    )
    (entry,) = m["runs"]
    monkeypatch.setattr(driver.Barriers, "__call__", after_reply)
    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(Coordinator, "record", delay_retry)
        patch.setattr(driver._Experiment, "release", unhold)
        patch.setattr(semantic, "compile_plan", validate)
        async with asyncio.timeout(180):
            await experiments.evaluate(tmp_path, m, provider=provider)
    run = archive.read_run(tmp_path, m, entry)
    first, retry = run["requests"][-2:]
    assert first["error_code"] == "MISSING_FIELD"
    assert retry["deadline_error"] == "RUN_TIMEOUT" and retry["invoked_ns"] is None
    (opened,) = [
        s
        for s in run["schedule"]
        if s["type"] == "release" and s["event"] == "plan.installed"
    ]
    assert first["delivered_ns"] < opened["mono_ns"] < retry["started_ns"]
    received.clear()
    async with asyncio.timeout(15):
        assert (await experiments.replay(tmp_path, entry))["digests"] == run["digests"]
