"""Read limits follow physical transmission and verified availability, not delivery."""

import asyncio
from copy import deepcopy
from types import SimpleNamespace

import pytest

from streampilot.core import Coordinator
from streampilot.evaluation import (
    _timing,
    archive,
    cases,
    driver,
    experiments,
    manifest,
)
from streampilot.execution import service
from streampilot.execution.scheduler import Session
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

SECOND = 10**9
READ = 15 * SECOND
KEY = "report-switch-01.B"
FIXTURE = cases.fixture(KEY)
STEPS = cases.scenario(KEY)["steps"]


def _start(policy, text):
    return {
        "client_event_id": "start",
        "goal_text": text,
        "policy": policy,
        "fixture_id": FIXTURE["fixture"],
    }


@pytest.mark.parametrize("policy", ["patch_async", "full_batch", "filter_only"])
@pytest.mark.parametrize(
    "phase,delta,total",
    [
        ("read.ready", READ + 1, False),
        ("dispatch", READ, False),
        ("tool.sent", READ + 1, False),
        ("returned", READ - 1, False),
        ("returned", READ, False),
        ("returned", READ + 1, False),
        ("returned", READ, True),
        ("tool.verified", READ + 1, False),
        ("callback.ready", READ + 1, False),
    ],
)
async def test_read_boundaries(tmp_path, monkeypatch, policy, phase, delta, total):
    step = deepcopy(STEPS[0])
    step["goal"]["entities"]["NVDA"]["display_years"] = [2025]
    step["changes"][0]["years"] = [2025]
    now = 0

    async def advance(event, _):
        nonlocal now
        if phase == event:
            now += delta

    accept = service.SourceService.accept
    execute = service.execute_node

    def handoff(self, envelope):
        nonlocal now
        accept(self, envelope)
        if phase == "dispatch":
            now += delta

    def compute(*args, **kwargs):
        nonlocal now
        result = execute(*args, **kwargs)
        if phase == "returned":
            now += delta
        return result

    monkeypatch.setattr(service.SourceService, "accept", handoff)
    monkeypatch.setattr(service, "execute_node", compute)
    async with Runtime(
        tmp_path,
        FIXTURE,
        planner=ReplayPlanner([step]),
        clock=lambda: now,
        checkpoint=advance,
        deadline_ns=READ if total else 180 * SECOND,
    ) as rt:
        run = (await rt.create(_start(policy, step["text"])))["run_id"]
        await asyncio.wait_for(rt.drain(run), 15)
        session = rt.sessions[run]
        state = await rt.snapshot(run)
        events = await rt.events(run)
        history = session.service.history()
        assert not state["inflight"] and not session.service.pending
        assert session.budget.tools == 1 and now == delta
        assert history[0]["type"] == "tool.sent"
        assert history[0]["mono_ns"] == (delta if phase == "read.ready" else 0)
        attempt = history[0]["attempt_id"]
        expired = phase in {"dispatch", "tool.sent", "returned"} and delta >= READ
        if not expired:
            assert state["status"] == "SUCCEEDED" and state["head_id"]
            assert [e["type"] for e in history] == [
                "tool.sent",
                "tool.verified",
                "callback.delivered",
            ]
            return
        reason = "RUN_TIMEOUT" if total else "READ_TIMEOUT"
        assert (state["status"], state["freeze_reason"]) == ("FAILED", reason)
        assert not state["head_id"] and not state["bindings"]
        (timeout,) = [e for e in events if e["type"] == "attempt.timed_out"]
        assert timeout["reason"] == reason and timeout["attempt_id"] == attempt
        assert timeout["transport_phase"] == phase
        assert [e["type"] for e in history] == (
            ["tool.sent", "tool.verified"] if phase == "returned" else ["tool.sent"]
        )
        assert all(e["type"] != "result.adopted" for e in events)
        assert attempt not in session.service.delivered


@pytest.mark.parametrize("policy", ["full_batch", "patch_async"])
@pytest.mark.parametrize("limit", [4, 5])
async def test_stale_pending_read_is_cancelled_and_charged_once(
    tmp_path, monkeypatch, advance_loop, policy, limit
):
    barriers = driver.Barriers()
    changed = barriers.hold("plan.installed", through_rev=2)
    entered = asyncio.Event()
    cancelled = asyncio.Event()
    execute = service.SourceService.execute

    async def pending(self, envelope, node, fixture):
        if (envelope["through_rev"], envelope["resource"]) == (1, "NVDA-24"):
            entered.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()
        return await execute(self, envelope, node, fixture)

    monkeypatch.setattr(service.SourceService, "execute", pending)
    async with (
        asyncio.timeout(60),
        Runtime(
            tmp_path,
            FIXTURE,
            planner=ReplayPlanner(STEPS),
            checkpoint=barriers,
            max_tools=limit,
        ) as rt,
    ):
        run = (await rt.create(_start(policy, STEPS[0]["text"])))["run_id"]
        await entered.wait()
        control = await rt.submit(
            run, {"kind": "revise", "client_event_id": "u2", "text": STEPS[1]["text"]}
        )
        assert control["dispatch_frozen"] and not cancelled.is_set()
        await changed.wait()
        advance_loop(16)
        await cancelled.wait()
        changed.release()
        await rt.drain(run)
        state = await rt.snapshot(run)
        events = await rt.events(run)
        session = rt.sessions[run]
        assert not state["inflight"] and not session.service.pending
        assert session.budget.tools == limit
        (timeout,) = [e for e in events if e["type"] == "attempt.timed_out"]
        assert timeout["reason"] == "READ_TIMEOUT"
        assert timeout["permit_epoch"] < control["epoch"] == timeout["epoch"]
        sent = [
            e for e in events if e["type"] == "tool.sent" and e["resource"] == "NVDA-24"
        ]
        assert sent[0]["attempt_id"] == timeout["attempt_id"]
        assert not any(
            e["type"] == "result.adopted" and e["attempt_id"] == timeout["attempt_id"]
            for e in events
        )
        if limit == 4:
            assert state["freeze_reason"] == "TOOL_BUDGET" and not state["head_id"]
        else:
            assert state["status"] == "SUCCEEDED" and len(sent) == 2
            assert sent[-1]["attempt_id"] != timeout["attempt_id"]
            assert sent[-1]["permit_epoch"] == control["epoch"]


def _driver_clock(patch):
    loop = asyncio.get_running_loop()
    offset = 0

    def advance_clock(ns):
        nonlocal offset
        offset += ns

    def clock():
        return int(loop.time() * SECOND) + offset

    class Timed(Runtime):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, clock=clock, **kwargs)

    patch.setattr(driver, "Runtime", Timed)
    patch.setattr(driver, "time", SimpleNamespace(monotonic_ns=clock))
    return advance_clock


async def _fault(root, m, patch, advance, target, phase):
    affected = []
    cancelled = []

    def matches(envelope, boundary):
        if (
            not affected
            and phase == boundary
            and (envelope["through_rev"], envelope["resource"]) == target
        ):
            affected.append(envelope["attempt_id"])
            advance(16)
            return True
        return False

    accept = service.SourceService.accept
    execute = service.SourceService.execute
    compute = service.execute_node
    checkpoint = driver.Barriers.__call__
    receipt = service.SourceService.deliver

    def deliver(self, envelope, result):
        matches(envelope, "before_receipt")
        receipt(self, envelope, result)
        matches(envelope, "after_receipt")

    async def held(self, name, fields):
        await checkpoint(self, name, fields)
        if name == "callback.ready":
            matches(fields, "delivery")

    def handoff(self, envelope):
        matches(envelope, "before_handoff")
        accept(self, envelope)
        matches(envelope, "dispatch")

    async def pending(self, envelope, node, fixture):
        if matches(envelope, "pending"):
            try:
                await asyncio.Future()
            finally:
                cancelled.append(envelope["attempt_id"])
        return await execute(self, envelope, node, fixture)

    def late(*args, **kwargs):
        result = compute(*args, **kwargs)
        matches(kwargs["permit"], "returned")
        return result

    _driver_clock(patch)
    patch.setattr(driver.Barriers, "__call__", held)
    patch.setattr(service.SourceService, "accept", handoff)
    patch.setattr(service.SourceService, "execute", pending)
    patch.setattr(service.SourceService, "deliver", deliver)
    patch.setattr(service, "execute_node", late)
    async with asyncio.timeout(60):
        await experiments.evaluate(root, m)
    assert len(affected) == 1 and cancelled == (affected if phase == "pending" else [])
    return affected[0]


@pytest.mark.parametrize("phase", ["dispatch", "pending", "returned"])
@pytest.mark.parametrize("total", [False, True])
@pytest.mark.parametrize(
    "key,mode,policy,target",
    [
        ("add-01.C", "end_to_end", "patch_async", (1, "NVDA-25")),
        ("report-switch-01.A", "same_state", "full_batch", (3, "INTC-24")),
        ("drop-03.B", "same_state", "patch_batch", (3, "AMD-25")),
    ],
)
async def test_timeout_is_reexecuted_offline(
    tmp_path, monkeypatch, advance_loop, phase, total, key, mode, policy, target
):
    m = manifest.build(
        case_ids=[key],
        mode=mode,
        policies=[policy],
        split="holdout" if key == "drop-03.B" else "dev",
        timeout_s=15 if total else 180,
        read_timeout_s=30 if total else 15,
    )
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        attempt = await _fault(tmp_path, m, patch, advance_loop, target, phase)
    data = archive.read_run(tmp_path, m, entry)
    reason = "RUN_TIMEOUT" if total else "READ_TIMEOUT"
    assert data["state"]["freeze_reason"] == reason
    assert not data["state"]["inflight"] and not data["state"]["head_id"]
    assert data["score"]["first_issue"]["category"] == "budget"
    assert not data["score"]["strict_success"]
    trace = [e for e in data["events"] if e.get("attempt_id") == attempt]
    assert not any(e["type"] == "result.adopted" for e in trace)
    if trace[-1]["type"] == "cancel.completed":
        # A sibling may observe this same overall deadline on its first
        # worker turn, before asyncio can deliver the pending timer.
        assert total and phase == "pending"
        assert any(
            e["type"] == "attempt.timed_out"
            and e["seq"] < trace[-1]["seq"]
            and e["reason"] == reason
            for e in data["events"]
        )
    else:
        assert (
            trace[-1]["type"] == "attempt.timed_out" and trace[-1]["reason"] == reason
        )
    async with asyncio.timeout(8):
        result = await experiments.replay(tmp_path, entry)
    assert result["digests"] == data["digests"]


@pytest.mark.parametrize("phase", ["pending", "returned", "dispatch"])
async def test_failed_shared_preparation_preserves_original_attempt(
    tmp_path, monkeypatch, advance_loop, phase
):
    m = manifest.build(
        case_ids=["add-01.B"], mode="same_state", policies=["patch_async", "full_batch"]
    )
    with monkeypatch.context() as patch:
        attempt = await _fault(tmp_path, m, patch, advance_loop, (1, "NVDA-25"), phase)
    sends = []
    accept = service.SourceService.accept

    def observe(self, envelope):
        accept(self, envelope)
        sends.append(envelope["attempt_id"])

    monkeypatch.setattr(service.SourceService, "accept", observe)
    for entry in m["runs"]:
        data = archive.read_run(tmp_path, m, entry)
        assert data["state"] == {
            "status": "NOT_STARTED",
            "freeze_reason": "READ_TIMEOUT",
        }
        assert not data["events"] and not data["service"] and not data["requests"]
        preparation = archive.read_prefix(tmp_path, m, entry)
        proof = preparation["read_failure"]
        assert proof["service"][0]["attempt_id"] == attempt
        with pytest.raises(ValueError):
            archive.check_read_failure(
                m, entry, preparation["error"], {**proof, "repeat": entry["repeat"] + 1}
            )
        before = len(sends)
        async with asyncio.timeout(8):
            result = await experiments.replay(tmp_path, entry)
        assert len(sends) - before == sum(
            e["type"] == "tool.sent" for e in proof["service"]
        )
        assert len(set(sends)) == len(sends) and attempt not in sends
        assert result["digests"] == data["digests"]


@pytest.mark.parametrize(
    "damage", ["reason", "identity", "phase", "time", "observation", "omitted"]
)
async def test_timeout_must_match_service_and_clock(
    tmp_path, monkeypatch, advance_loop, damage
):
    m = manifest.build(case_ids=["add-01.C"], policies=["patch_async"])
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        await _fault(tmp_path, m, patch, advance_loop, (1, "NVDA-25"), "returned")
    data = archive.read_run(tmp_path, m, entry)
    for stream in ("events", "observations"):
        (event,) = [e for e in data[stream] if e["type"] == "attempt.timed_out"]
        match damage:
            case "reason":
                event["reason"] = "RUN_TIMEOUT"
            case "identity":
                event["attempt_id"] = "another"
            case "phase":
                event["transport_phase"] = "pending"
            case "time":
                event["returned_ns"] = event["started_ns"]
            case "observation" if stream == "observations":
                event["reason"] = "RUN_TIMEOUT"
            case "omitted" if stream == "observations":
                data[stream].remove(event)
    with pytest.raises(ValueError):
        _timing.check(data)


async def test_timely_results_need_causal_receipts_and_exact_controls(tmp_path):
    m = manifest.build(case_ids=["add-01.A"], policies=["patch_async"])
    (entry,) = m["runs"]
    await experiments.evaluate(tmp_path, m)
    data = archive.read_run(tmp_path, m, entry)
    _timing.check(data)
    for kind, predecessor in [
        ("tool.sent", "dispatch.prepared"),
        ("tool.verified", "tool.sent"),
        ("callback.delivered", "tool.verified"),
    ]:
        altered = deepcopy(data)
        receipt = next(e for e in altered["service"] if e["type"] == kind)
        attempt = receipt["attempt_id"]
        first = next(
            e
            for e in altered["events"]
            if e["type"] == predecessor and e["attempt_id"] == attempt
        )
        observed = next(
            e
            for e in altered["observations"]
            if e["type"] == kind and e["attempt_id"] == attempt
        )
        observed["mono_ns"] = receipt["mono_ns"] = first["mono_ns"] - 1
        with pytest.raises(ValueError):
            _timing.check(altered)
    limits = {**data["limits"], "read_timeout_s": 1e-9}
    with pytest.raises(ValueError):
        _timing.check({**data, "limits": limits})
    for schedule in [data["schedule"][1:], data["schedule"][::-1]]:
        with pytest.raises(ValueError):
            _timing.check({**data, "schedule": schedule})


@pytest.mark.parametrize("point", ["tool.verified", "callback.ready"])
async def test_verified_before_cutoff_does_not_grant_authority_past_run_deadline(
    tmp_path, point
):
    now = 0

    async def checkpoint(name, _):
        nonlocal now
        if name == point:
            now = 30 * SECOND

    async with Runtime(
        tmp_path,
        FIXTURE,
        planner=ReplayPlanner(STEPS),
        clock=lambda: now,
        deadline_ns=30 * SECOND,
        checkpoint=checkpoint,
    ) as rt:
        run = (await rt.create(_start("full_async", STEPS[0]["text"])))["run_id"]
        await rt.drain(run)
        state = await rt.snapshot(run)
        events = await rt.events(run)
        assert state["freeze_reason"] == "RUN_TIMEOUT"
        assert not state["inflight"] and not state["verified_bindings"]
        assert not any(e["type"] == "result.adopted" for e in events)
        first = next(e for e in events if e["type"] == "tool.verified")
        last = [e for e in events if e.get("attempt_id") == first["attempt_id"]][-1]
        assert last["type"] == "cancel.completed"


@pytest.mark.parametrize("phase", ["delivery", "before_receipt", "after_receipt"])
async def test_total_cutoff_at_delivery_preserves_timely_verification(
    tmp_path, monkeypatch, advance_loop, phase
):
    m = manifest.build(case_ids=["add-01.C"], policies=["patch_async"], timeout_s=15)
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        attempt = await _fault(tmp_path, m, patch, advance_loop, (1, "NVDA-25"), phase)
    data = archive.read_run(tmp_path, m, entry)
    trace = [e for e in data["events"] if e.get("attempt_id") == attempt]
    ending = (
        ["cancel.completed"]
        if phase == "delivery"
        else ["result.received", "result.quarantined"]
    )
    assert [e["type"] for e in trace] == [
        "dispatch.prepared",
        "tool.sent",
        "tool.verified",
        *ending,
    ]
    assert [e["type"] for e in data["service"] if e["attempt_id"] == attempt] == [
        "tool.sent",
        "tool.verified",
        *([] if phase == "delivery" else ["callback.delivered"]),
    ]
    assert data["state"]["freeze_reason"] == trace[-1]["reason"] == "RUN_TIMEOUT"
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"]


@pytest.mark.parametrize("mode", ["end_to_end", "same_state"])
@pytest.mark.parametrize("phase", ["before_handoff", "delivery", "after_receipt"])
async def test_total_cutoff_at_physical_read_boundaries(
    tmp_path, monkeypatch, advance_loop, mode, phase
):
    m = manifest.build(
        case_ids=["add-01.C"], policies=["full_batch"], timeout_s=15, mode=mode
    )
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        attempt = await _fault(tmp_path, m, patch, advance_loop, (1, "NVDA-25"), phase)
    data = archive.read_run(tmp_path, m, entry)
    run = data
    if mode == "same_state":
        assert data["state"]["status"] == "NOT_STARTED" and not data["events"]
        run = archive.read_prefix(tmp_path, m, entry)["read_failure"]
    trace = [e for e in run["events"] if e.get("attempt_id") == attempt]
    receipts = [e["type"] for e in run["service"] if e["attempt_id"] == attempt]
    assert (
        run["state"]["freeze_reason"] == "RUN_TIMEOUT" and not run["state"]["inflight"]
    )
    if phase == "before_handoff":
        assert [e["type"] for e in trace] == ["dispatch.prepared", "dispatch.denied"]
        assert trace[-1]["reason"] == "EXPIRED" and not receipts
    else:
        assert trace[-1]["type"] == (
            "cancel.completed" if phase == "delivery" else "result.quarantined"
        )
        assert receipts[:2] == ["tool.sent", "tool.verified"]
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"]


@pytest.mark.parametrize("policy", ["full_batch", "patch_async"])
@pytest.mark.parametrize("returns", [False, True])
async def test_concurrent_pending_attempts_preserve_order_and_real_late_returns(
    tmp_path, monkeypatch, advance_loop, policy, returns
):
    key = "add-01.A"
    m = manifest.build(case_ids=[key], policies=[policy])
    (entry,) = m["runs"]
    execute = service.SourceService.execute
    entered, interrupted = [], []

    async def pending(self, envelope, node, fixture):
        entered.append(envelope["attempt_id"])
        if len(entered) == 3:
            advance_loop(16)
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            interrupted.append(envelope["attempt_id"])
            if not returns:
                raise
        return await execute(self, envelope, node, fixture)

    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(service.SourceService, "execute", pending)
        async with asyncio.timeout(60):
            await experiments.evaluate(tmp_path, m)
    data = archive.read_run(tmp_path, m, entry)
    timed = [e for e in data["events"] if e["type"] == "attempt.timed_out"]
    assert len(entered) == 3 and sorted(entered) == sorted(interrupted)
    assert [e["attempt_id"] for e in timed] == interrupted
    assert all(e["returned_after_cancel"] is returns for e in timed)
    assert all((e["returned_ns"] is not None) is returns for e in timed)
    assert not data["state"]["inflight"]
    assert not any(e["type"] == "callback.delivered" for e in data["service"])
    assert [e["type"] for e in data["service"]].count("tool.verified") == (
        3 if returns else 0
    )
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"]


@pytest.mark.parametrize("key", ["report-switch-01.B", "drop-03.B"])
async def test_obsolete_read_does_not_hold_up_a_new_plan_or_become_a_callback(
    tmp_path, monkeypatch, advance_loop, key
):
    m = manifest.build(
        case_ids=[key],
        policies=["full_batch"],
        split="dev" if key == KEY else "holdout",
    )
    (entry,) = m["runs"]
    target = 2 if key == KEY else 1
    execute = service.SourceService.execute
    checkpoint = driver.Barriers.__call__
    cancelled = []

    async def pending(self, envelope, node, fixture):
        if (envelope["through_rev"], envelope["resource"]) == (target, "AMD-25"):
            try:
                await asyncio.Future()
            finally:
                cancelled.append(envelope["attempt_id"])
        return await execute(self, envelope, node, fixture)

    async def installed(self, kind, fields):
        await checkpoint(self, kind, fields)
        if key == KEY and kind == "plan.installed" and fields["through_rev"] == 3:
            advance_loop(16)

    with monkeypatch.context() as patch:
        patch.setattr(service.SourceService, "execute", pending)
        patch.setattr(driver.Barriers, "__call__", installed)
        async with asyncio.timeout(60):
            await experiments.evaluate(tmp_path, m)
    data = archive.read_run(tmp_path, m, entry)
    (old,) = cancelled
    assert data["state"]["status"] == "SUCCEEDED"
    assert not data["state"]["inflight"]
    assert data["score"]["final_success"] and not data["score"]["strict_success"]
    assert data["missing"] and data["missing"][0]["event"] == "callback.received"
    assert [e["type"] for e in data["service"] if e["attempt_id"] == old] == [
        "tool.sent"
    ]
    end = [e for e in data["events"] if e.get("attempt_id") == old][-1]
    if key == KEY:
        assert (
            end["type"] == "attempt.timed_out"
            and data["score"]["first_issue"]["category"] == "budget"
        )
        assert any(
            e["resource"] == "NVDA-25" and e["type"] == "callback.delivered"
            for e in data["service"]
        )
    else:
        assert end["type"] == "cancel.completed"
        assert any(
            e["resource"] == "AMD-25"
            and e["type"] == "callback.delivered"
            and e["attempt_id"] != old
            for e in data["service"]
        )
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"]


@pytest.mark.parametrize("return_value", [False, True])
async def test_verified_value_is_available_even_if_worker_notification_is_delayed(
    tmp_path, monkeypatch, advance_loop, return_value
):
    step = deepcopy(STEPS[0])
    step["goal"]["entities"]["NVDA"]["display_years"] = [2025]
    step["changes"][0]["years"] = [2025]
    execute = service.SourceService.execute
    notified = []

    async def slow_notification(self, envelope, node, fixture):
        value = await execute(self, envelope, node, fixture)
        advance_loop(16)
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            if return_value:
                return value
            raise
        finally:
            notified.append(envelope["attempt_id"])

    monkeypatch.setattr(service.SourceService, "execute", slow_notification)
    async with (
        asyncio.timeout(60),
        Runtime(
            tmp_path,
            FIXTURE,
            planner=ReplayPlanner([step]),
        ) as rt,
    ):
        run = (await rt.create(_start("full_async", step["text"])))["run_id"]
        await rt.drain(run)
        state = await rt.snapshot(run)
        reads = rt.sessions[run].service
        assert state["status"] == "SUCCEEDED" and state["head_id"]
        assert notified == list(reads.delivered) and not reads.pending
        assert [e["type"] for e in reads.history()] == [
            "tool.sent",
            "tool.verified",
            "callback.delivered",
        ]


@pytest.mark.parametrize("mode", ["same_state", "end_to_end"])
async def test_expiry_at_reservation_never_sends_even_on_replay(
    tmp_path, monkeypatch, advance_loop, mode
):
    m = manifest.build(
        case_ids=["add-01.C"], policies=["full_batch"], timeout_s=15, mode=mode
    )
    (entry,) = m["runs"]
    dispatch = Coordinator.dispatch
    affected = []

    def block(self, permit, handoff):
        if permit["effect_class"] == "read" and not affected:
            affected.append(permit["action_id"])
            advance_loop(16)
        return dispatch(self, permit, handoff)

    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(Coordinator, "dispatch", block)
        await experiments.evaluate(tmp_path, m)
    data = archive.read_run(tmp_path, m, entry)
    if mode == "same_state":
        assert data["state"]["status"] == "NOT_STARTED" and not data["events"]
        run = archive.read_prefix(tmp_path, m, entry)["read_failure"]
    else:
        run = data
    (action,) = affected
    events = [e for e in run["events"] if e.get("action_id") == action]
    assert [e["type"] for e in events] == ["action.ready", "dispatch.denied"]
    assert events[-1]["reason"] == "EXPIRED" and "attempt_id" not in events[-1]
    assert not run["service"] and not run["state"]["inflight"]
    for damage in ("observation", "class", "action"):
        changed = deepcopy(run)
        for stream in ("observations", "events"):
            rows = changed[stream]
            denial = next(
                e
                for e in rows
                if e.get("action_id") == action and e["type"] == "dispatch.denied"
            )
            if damage == "class":
                denial.pop("effect_class")
            elif damage == "action":
                denial["action_id"] = "missing"
            elif stream == "observations":
                rows.remove(denial)
        with pytest.raises(ValueError):
            _timing.check(changed)
    sent = []
    accept = service.SourceService.accept

    def observe(self, envelope):
        sent.append(envelope["action_id"])
        return accept(self, envelope)

    monkeypatch.setattr(service.SourceService, "accept", observe)
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"] and not sent


@pytest.mark.parametrize("pending", [False, True])
async def test_timer_starts_at_physical_service_entry(
    tmp_path, monkeypatch, advance_loop, pending
):
    m = manifest.build(case_ids=["add-01.C"], policies=["patch_async"])
    (entry,) = m["runs"]
    record = service.SourceService._record
    execute = service.SourceService.execute
    target = []

    def stall(self, name, envelope, **kw):
        if name == "tool.sent" and not target:
            target.append(envelope["attempt_id"])
            advance_loop(16)
        record(self, name, envelope, **kw)

    async def fetch(self, envelope, *args):
        if pending and envelope["attempt_id"] in target:
            advance_loop(16)
            await asyncio.Future()
        return await execute(self, envelope, *args)

    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(service.SourceService, "_record", stall)
        patch.setattr(service.SourceService, "execute", fetch)
        await experiments.evaluate(tmp_path, m)
    data = archive.read_run(tmp_path, m, entry)
    assert data["score"]["strict_success"] is not pending
    if pending:
        (event,) = [e for e in data["events"] if e["type"] == "attempt.timed_out"]
        start = data["service"][0]["timer_started_ns"]
        assert event["timer_started_ns"] == start
        assert event["timer_observed_ns"] >= event["timer_deadline_ns"] == start + READ
        for key in ("timer_started_ns", "timer_deadline_ns", "timer_observed_ns"):
            altered = deepcopy(data)
            for stream in ("events", "observations"):
                for row in altered[stream]:
                    if row["type"] == "attempt.timed_out":
                        row[key] = start - 1
            with pytest.raises(ValueError):
                _timing.check(altered)
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"]


@pytest.mark.parametrize("policy", ["patch_async", "full_batch"])
@pytest.mark.parametrize("stall", [True, False])
async def test_independent_verification_survives_crossed_notices(
    tmp_path, monkeypatch, advance_loop, policy, stall
):
    m = manifest.build(case_ids=["add-01.A"], policies=[policy])
    (entry,) = m["runs"]
    execute = service.SourceService.execute
    first, second = asyncio.Event(), asyncio.Event()
    verified = []

    async def notify(self, envelope, *args):
        key = envelope["resource"]
        if key == "AMD-25":
            value = await execute(self, envelope, *args)
            verified.append(envelope["attempt_id"])
            first.set()
            await second.wait()
            return value
        await first.wait()
        if stall and key == "AMD-24":
            await asyncio.sleep(0)
            advance_loop(16)
            try:
                await asyncio.Future()
            finally:
                second.set()
        value = await execute(self, envelope, *args)
        verified.append(envelope["attempt_id"])
        if len(verified) == 3:
            second.set()
        return value

    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(service.SourceService, "execute", notify)
        async with asyncio.timeout(60):
            await experiments.evaluate(tmp_path, m)
    data = archive.read_run(tmp_path, m, entry)
    assert data["score"]["strict_success"] is not stall
    assert not data["state"]["inflight"]
    for stream in ("events", "service"):
        assert [
            e["attempt_id"] for e in data[stream] if e["type"] == "tool.verified"
        ] == verified
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"]


@pytest.mark.parametrize("case_id", ["drop-03.B", "global-05.B"])
@pytest.mark.parametrize("mode", ["same_state", "end_to_end"])
async def test_verification_can_precede_a_peer_timeout_without_notifying(
    tmp_path, monkeypatch, advance_loop, case_id, mode
):
    m = manifest.build(
        case_ids=[case_id], split="holdout", mode=mode, policies=["patch_async"]
    )
    (entry,) = m["runs"]
    execute = service.SourceService.execute
    target = cases.scenario(case_id)["resource"]
    ready = asyncio.Event()
    waiting = []

    async def hold(self, envelope, *args):
        if envelope["through_rev"] != 1:
            return await execute(self, envelope, *args)
        if envelope["resource"] == target:
            await execute(self, envelope, *args)
            ready.set()
            await asyncio.Future()
        await ready.wait()
        if not waiting:
            waiting.append(envelope["attempt_id"])
            advance_loop(16)
            await asyncio.Future()
        return await execute(self, envelope, *args)

    with monkeypatch.context() as patch:
        _driver_clock(patch)
        patch.setattr(service.SourceService, "execute", hold)
        async with asyncio.timeout(60):
            await experiments.evaluate(tmp_path, m)
    run = archive.read_run(tmp_path, m, entry)
    proof = run
    if mode == "same_state":
        assert run["state"]["status"] == "NOT_STARTED"
        proof = archive.read_prefix(tmp_path, m, entry)["read_failure"]
    assert waiting and any(
        e["type"] == "attempt.timed_out" and e["resource"] != target
        for e in proof["events"]
    )
    assert any(
        r["type"] == "tool.verified" and r["resource"] == target
        for r in proof["service"]
    )
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == run["digests"]


_NEW_READ = [
    "plan.installed",
    "read.ready",
    "tool.sent",
    "tool.verified",
    "callback.ready",
    "callback.received",
]


@pytest.mark.parametrize(
    "key,after,outcome",
    [
        (key, stage, "pending")
        for key in ("global-05.B", "drop-03.B")
        for stage in _NEW_READ
    ]
    + [
        ("global-05.B", stage, "pending")
        for stage in (
            "parse/NVDA/2024",
            "revenue/AMD/2025",
            "render",
            "action.ready",
            "graph.draft_verified",
            "publication.staged",
            "graph.workbook_verified",
            "publication",
        )
    ]
    + [
        ("global-05.B", stage, outcome)
        for stage in ("publication.staged", "graph.workbook_verified")
        for outcome in ("returned", "returned_after_cancel")
    ],
)
async def test_old_transport_expires_at_observed_progress(
    tmp_path, monkeypatch, advance_loop, key, after, outcome
):
    m = manifest.build(case_ids=[key], split="holdout", policies=["patch_async"])
    (entry,) = m["runs"]
    execute = service.SourceService.execute
    file = Session._file
    checkpoint = driver.Barriers.__call__
    old = {}
    release = asyncio.Event()
    completed = asyncio.Event()
    triggered = False

    async def overdue(self, envelope, *args):
        if (
            envelope["through_rev"] == 1
            and envelope["resource"] == cases.scenario(key)["resource"]
            and not old
        ):
            attempt = envelope["attempt_id"]
            old[attempt] = self.timestamp(attempt, "tool.sent")
            try:
                await release.wait()
            except asyncio.CancelledError:
                if outcome != "returned_after_cancel":
                    raise
        return await execute(self, envelope, *args)

    async def expire():
        nonlocal triggered
        assert old and not triggered
        triggered = True
        if outcome == "returned":
            # A synchronous overrun can return before the loop timer runs.
            advance_clock(READ)
            release.set()
        else:
            # Expire only the superseded transport, not the new wave.
            due = (next(iter(old.values())) + READ) / SECOND
            advance_loop(due - asyncio.get_running_loop().time() + 0.000001)
        await asyncio.wait_for(completed.wait(), 3)

    async def stage(self, fn, *args, **kw):
        if (fn.__name__, after) in {
            ("prepare_draft", "action.ready"),
            ("stage", "graph.draft_verified"),
            ("publish", "graph.workbook_verified"),
        }:
            await expire()
        result = await file(self, fn, *args, **kw)
        if (fn.__name__, after) in {
            ("stage", "publication.staged"),
            ("publish", "publication"),
        }:
            await expire()
        return result

    async def gate(self, name, fields):
        await checkpoint(self, name, fields)
        if name == "plan.installed" and fields.get("through_rev") == 2:
            # Leave a deterministic gap between the old and new read deadlines.
            # Advancing to the old deadline must not also expire the new wave
            # just because the event loop took longer than the first plan swap.
            advance_loop(2)
        if name == "attempt.timed_out" and fields["attempt_id"] in old:
            completed.set()
        if name == "node.adopted" and fields["node_id"] == after:
            await expire()
        if not triggered and name == after and fields.get("through_rev", 0) > 1:
            await expire()

    with monkeypatch.context() as patch:
        advance_clock = _driver_clock(patch)
        patch.setattr(service.SourceService, "execute", overdue)
        patch.setattr(Session, "_file", stage)
        patch.setattr(driver.Barriers, "__call__", gate)
        async with asyncio.timeout(60):
            await experiments.evaluate(tmp_path, m)
    data = archive.read_run(tmp_path, m, entry)
    assert data["score"]["final_success"] and not data["score"]["strict_success"]
    (event,) = [e for e in data["events"] if e["type"] == "attempt.timed_out"]
    previous = data["events"][event["seq"] - 2]
    assert event["attempt_id"] in old and event["epoch"] > event["permit_epoch"]
    assert triggered and completed.is_set()
    if outcome != "pending":
        assert previous["type"] == "tool.verified" and previous["attempt_id"] in old
        assert event["transport_phase"] == "returned"
        assert event["returned_ns"] >= event["started_ns"] + READ
        assert event["returned_after_cancel"] == (outcome == "returned_after_cancel")
        assert not any(
            row["type"] == "result.adopted" and row["attempt_id"] in old
            for row in data["events"]
        )
        previous = data["events"][event["seq"] - 3]
    if after not in _NEW_READ:
        assert (
            previous["node_id"]
            if previous["type"] == "node.adopted"
            else previous["type"]
        ) == after
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"]


@pytest.mark.parametrize(
    "policy,mode,older,reason",
    [
        ("patch_async", "end_to_end", "returned", "READ_TIMEOUT"),
        ("full_batch", "end_to_end", "pending", "RUN_TIMEOUT"),
        ("full_async", "same_state", None, "RUN_TIMEOUT"),
        ("patch_batch", "end_to_end", None, "READ_TIMEOUT"),
    ],
)
async def test_delayed_send_notice_expires_after_concurrent_work(
    tmp_path, monkeypatch, advance_loop, policy, mode, older, reason
):
    key = "global-05.B" if older else "add-01.A"
    target = cases.scenario(key)["resource"]
    m = manifest.build(
        case_ids=[key],
        split="holdout" if older else "dev",
        mode=mode,
        policies=[policy],
    )
    (entry,) = m["runs"]
    checkpoint = driver.Barriers.__call__
    execute = service.SourceService.execute
    close = Session.close
    outcomes = []
    old = {}
    cancelled = []
    progress = asyncio.Event()

    async def observe(self):
        state = self.core.snapshot(self.run)
        if state["status"] == "FAILED":
            outcomes.append((self.budget.tools, state["freeze_reason"]))
        await close(self)

    async def retire(self, envelope, *args):
        if older and envelope["through_rev"] == 1 and envelope["resource"] == target:
            attempt = envelope["attempt_id"]
            old[attempt] = self.timestamp(attempt, "tool.sent")
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                cancelled.append(attempt)
                if older == "pending":
                    raise
        return await execute(self, envelope, *args)

    async def delay(self, event, fields):
        await checkpoint(self, event, fields)
        if event == "attempt.timed_out" and fields["attempt_id"] in old:
            progress.set()
        if fields.get("through_rev") != 2:
            return
        if older and event == "plan.installed":
            # Separate the two timer deadlines independently of disk speed.
            advance_loop(1)
        if not older and event == "tool.verified" and fields["resource"] != target:
            progress.set()
        if event == "tool.sent" and fields["resource"] == target:
            due = driver.time.monotonic_ns() + READ
            if older:
                (start,) = old.values()
                first_due = (start + READ) / SECOND
                advance_loop(first_due - asyncio.get_running_loop().time() + 0.000001)
            await asyncio.wait_for(progress.wait(), 3)
            remaining = max(0, due - driver.time.monotonic_ns())
            advance_clock(remaining if reason == "READ_TIMEOUT" else 180 * SECOND)

    monkeypatch.setattr(Session, "close", observe)
    with monkeypatch.context() as patch:
        advance_clock = _driver_clock(patch)
        patch.setattr(service.SourceService, "execute", retire)
        patch.setattr(driver.Barriers, "__call__", delay)
        async with asyncio.timeout(60):
            await experiments.evaluate(tmp_path, m)
    data = archive.read_run(tmp_path, m, entry)
    assert data["state"]["freeze_reason"] == reason
    assert not data["state"]["inflight"] and not data["state"]["head_id"]
    assert not data["score"]["strict_success"]
    events = data["events"]
    timed = [e for e in events if e["type"] == "attempt.timed_out"]
    (current,) = [e for e in timed if e["transport_phase"] == "tool.sent"]
    assert current["reason"] == reason
    assert current["resource"] == target and current["permit_epoch"] == current["epoch"]
    (sent,) = [
        e
        for e in events
        if e["type"] == "tool.sent" and e["attempt_id"] == current["attempt_id"]
    ]
    intervening = events[sent["seq"] : current["seq"] - 1]
    if older:
        first = timed[0]
        assert first in intervening and cancelled == [first["attempt_id"]]
        assert first["transport_phase"] == older and first["reason"] == "READ_TIMEOUT"
        assert first["returned_after_cancel"] == (older == "returned")
        assert first["permit_epoch"] < current["permit_epoch"]
        assert first["version"] != current["version"]
        (missing,) = data["missing"]
        assert missing["event"] == "callback.received"
        assert missing["reason"] == ("TIMEOUT" if reason == "RUN_TIMEOUT" else reason)
    else:
        assert any(e["type"] == "tool.verified" for e in intervening)
    expired = {t["attempt_id"] for t in timed}
    assert not any(
        e["type"] == "result.adopted" and e["attempt_id"] in expired for e in events
    )
    sends = sum(e["type"] == "tool.sent" for e in data["service"])
    assert outcomes == [(sends, reason)]
    async with asyncio.timeout(5):
        replayed = await experiments.replay(tmp_path, entry)
    assert outcomes == [(sends, reason)] * 2
    assert replayed["digests"] == data["digests"]

    if older and reason == "RUN_TIMEOUT":
        # If the replacement really expires locally first, the recorded task
        # interruption will never come. Stop on the actual failure instead.
        expire = Session._expire_read

        async def late(self, read, phase, **kwargs):
            if (
                phase == "tool.sent"
                and read.envelope["epoch"] == current["epoch"]
                and read.envelope["resource"] == target
            ):
                advance_clock(READ)
            return await expire(self, read, phase, **kwargs)

        advance_clock = _driver_clock(monkeypatch)
        monkeypatch.setattr(Session, "_expire_read", late)
        with pytest.raises(ValueError, match="重放"):
            async with asyncio.timeout(3):
                await experiments.replay(tmp_path, entry)
        assert outcomes[-1][1] == "READ_TIMEOUT"


@pytest.mark.parametrize("mode", ["same_state", "end_to_end"])
async def test_receipts_interleaved_with_ready_computation(tmp_path, monkeypatch, mode):
    m = manifest.build(case_ids=["add-01.A"], policies=["patch_async"], mode=mode)
    (entry,) = m["runs"]
    execute = service.SourceService.execute
    order = ["AMD-24", "NVDA-25", "AMD-25"]
    gates = {key: asyncio.Event() for key in order}
    entered = []

    async def one_at_a_time(self, envelope, *args):
        resource = envelope["resource"]
        entered.append(resource)
        if len(entered) == len(order):
            gates[order[0]].set()
        await gates[resource].wait()
        value = await execute(self, envelope, *args)
        position = order.index(resource)
        if position + 1 < len(order):
            gates[order[position + 1]].set()
        return value

    with monkeypatch.context() as patch:
        patch.setattr(service.SourceService, "execute", one_at_a_time)
        async with asyncio.timeout(15):
            await experiments.evaluate(tmp_path, m)
    run = archive.read_run(tmp_path, m, entry)
    assert run["score"]["strict_success"]
    received = [e for e in run["events"] if e["type"] == "result.adopted"]
    assert [e["resource"] for e in received] == order
    first = next(e for e in run["events"] if e["type"] == "node.adopted")
    assert received[1]["seq"] < first["seq"] < received[2]["seq"]
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == run["digests"]


async def test_replay_does_not_advance_work_before_neutral_checkpoint(tmp_path):
    m = manifest.build(
        case_ids=["add-04.B"],
        split="holdout",
        mode="same_state",
        policies=["patch_async"],
    )
    (entry,) = m["runs"]
    await experiments.evaluate(tmp_path, m)
    run = archive.read_run(tmp_path, m, entry)
    assert run["score"]["strict_success"]
    assert "revenue/NVDA/2025" not in run["prefix"]["state"]["bindings"]
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == run["digests"]


@pytest.mark.parametrize("policy", ["patch_async", "full_batch"])
async def test_expired_computation_is_quarantined_and_replayable(
    tmp_path, monkeypatch, policy
):
    from streampilot.execution import scheduler

    m = manifest.build(
        case_ids=["add-01.A"], policies=[policy], mode="end_to_end", timeout_s=15
    )
    (entry,) = m["runs"]
    with monkeypatch.context() as patch:
        advance = _driver_clock(patch)
        execute = scheduler.execute_node

        def late(*args, **kwargs):
            result = execute(*args, **kwargs)
            advance(16 * SECOND)
            return result

        patch.setattr(scheduler, "execute_node", late)
        await experiments.evaluate(tmp_path, m)

    data = archive.read_run(tmp_path, m, entry)
    decision = next(e for e in data["events"] if e["type"] == "node.quarantined")
    assert decision["reason"] == data["state"]["freeze_reason"] == "RUN_TIMEOUT"
    assert not any(e["type"] == "publication" for e in data["events"])
    async with asyncio.timeout(8):
        replayed = await experiments.replay(tmp_path, entry)
    assert replayed["digests"] == data["digests"]
    altered = deepcopy(data)
    original = altered["events"][decision["seq"] - 1]
    original.update(reason="MATCH", type="node.adopted", decision="adopted")
    with pytest.raises(ValueError):
        _timing.check(altered)
