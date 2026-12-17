"""Real asynchronous interleavings. All triggers refer to observed work."""

import json
from pathlib import Path

import pytest

from streampilot.evaluation.driver import report_switch, run_case
from streampilot.evaluation.oracle import evaluate

DATA = Path(__file__).resolve().parents[1] / "eval"
FIXTURE, TRUTH = (
    json.loads((DATA / folder / "report-switch-01.json").read_text())
    for folder in ("fixtures", "oracles")
)


@pytest.mark.parametrize("reverse", [False, True])
async def test_t03_two_actual_delivery_orders(tmp_path, reverse):
    result = await run_case(tmp_path, FIXTURE, report_switch(reverse=reverse))
    assert not result["missing"]
    trace = result["events"]
    assert (
        sum(e["type"] == "tool.sent" and e["resource"] == "NVDA-24" for e in trace) == 1
    )
    controls = [e["seq"] for e in trace if e["type"] == "control.accepted"]
    assert len(controls) == 3
    sent = {e["resource"]: e for e in trace if e["type"] == "tool.sent"}
    assert sent["NVDA-25"]["seq"] < controls[1] < sent["AMD-25"]["seq"] < controls[2]
    assert (
        next(
            e["seq"]
            for e in trace
            if e["type"] == "tool.verified" and e["resource"] == "NVDA-24"
        )
        < controls[1]
    )
    order = ["AMD-25", "NVDA-25"]
    if reverse:
        order.reverse()
    received = [
        e
        for e in trace
        if e["type"] == "result.received" and e.get("resource") in order
    ]
    assert [e["resource"] for e in received] == order
    for e in received:
        assert (
            controls[2] < e["seq"]
            and e["attempt_id"] == sent[e["resource"]]["attempt_id"]
        )
    assert any(
        e["type"] == "result.quarantined"
        and e["attempt_id"] == sent["AMD-25"]["attempt_id"]
        for e in trace
    )
    assert any(
        e["type"] == "result.adopted"
        and e["adopted_from_attempt"] == sent["NVDA-25"]["attempt_id"]
        for e in trace
    )
    actual = [
        row["resource"]
        for row in result["service"]
        if row["type"] == "callback.delivered" and row["resource"] in order
    ]
    assert actual == order
    score = evaluate(FIXTURE, TRUTH, result["observations"], result["artifacts"])
    assert score["strict_success"], score["violations"]


@pytest.mark.parametrize("position", ["A", "C"])
async def test_actual_boundary_before_handoff_or_after_validation(tmp_path, position):
    result = await run_case(tmp_path, FIXTURE, report_switch(position))
    trace = result["events"]
    u3 = next(
        e["seq"]
        for e in trace
        if e["type"] == "control.accepted" and e["accepted_rev"] == 3
    )
    if position == "A":
        ready = next(
            e
            for e in trace
            if e["type"] == "action.ready" and e["permit"].get("resource") == "AMD-25"
        )
        assert ready["seq"] < u3
        assert not any(
            e["type"] == "tool.sent" and e["resource"].startswith("AMD-") for e in trace
        )
        assert any(
            e["type"] == "dispatch.denied"
            and e["action_id"] == ready["action_id"]
            and e["seq"] > u3
            for e in trace
        )
    else:
        staged = next(
            e
            for e in trace
            if e["type"] == "publication.staged" and e["permit_plan_version"] == 2
        )
        assert staged["seq"] < u3
        assert any(
            e["type"] == "publication.denied"
            and e["artifact_id"] == staged["artifact_id"]
            and e["seq"] > u3
            for e in trace
        )
    assert len([e for e in trace if e["type"] == "publication"]) == 1
    score = evaluate(
        FIXTURE,
        {**TRUTH, "required_events": TRUTH["required_events"][:2]},
        result["observations"],
        result["artifacts"],
    )
    assert score["strict_success"], score["violations"]


async def test_control_only_epoch_changes_and_pause_are_independently_audited(tmp_path):
    from streampilot.evaluation.driver import observe
    from streampilot.providers.replay import ReplayPlanner
    from streampilot.runtime import Runtime

    steps = report_switch()["steps"]
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(steps)) as rt:
        run = (
            await rt.create(
                {
                    "client_event_id": "init",
                    "goal_text": steps[0]["text"],
                    "policy": "patch_async",
                    "fixture_id": FIXTURE["fixture"],
                }
            )
        )["run_id"]
        await rt.submit(run, {"kind": "pause", "client_event_id": "p"})
        await rt.submit(
            run, {"kind": "revise", "text": steps[1]["text"], "client_event_id": "r"}
        )
        await rt.submit(run, {"kind": "resume", "client_event_id": "go"})
        await rt.wait(run)
        observations = await observe(rt, run)
        truth = {"revisions": TRUTH["revisions"][:2]}
        score = evaluate(FIXTURE, truth, observations, rt.artifact_root(run))
        assert score["strict_success"], score["violations"]
        # A false "RUNNING" status or guessed latest epoch is not an authorization.
        index = next(i for i, e in enumerate(observations) if e.get("kind") == "resume")
        tampered = (
            observations[:index]
            + [
                {
                    "type": "plan.installed",
                    "through_rev": 2,
                    "epoch": 3,
                    "status": "RUNNING",
                },
                {
                    "type": "tool.sent",
                    "resource": "NVDA-24",
                    "version": "1",
                    "attempt_id": "stale",
                    "permit_epoch": 3,
                },
            ]
            + observations[index:]
        )
        tampered = [dict(e, seq=i) for i, e in enumerate(tampered, 1)]
        bad = evaluate(FIXTURE, truth, tampered, rt.artifact_root(run))
        assert not bad["strict_success"]
        assert {"frozen", "installed"} <= {v["code"] for v in bad["violations"]}


@pytest.mark.parametrize(
    "damage", ["duplicate", "absent", "altered", "premature", "extra_write"]
)
async def test_independent_service_gaps_fail_the_audit(tmp_path, damage):
    import sqlite3

    from streampilot.evaluation.driver import observe
    from streampilot.providers.replay import ReplayPlanner
    from streampilot.runtime import Runtime

    steps = report_switch()["steps"]
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(steps)) as rt:
        run = (
            await rt.create(
                {
                    "client_event_id": "init",
                    "goal_text": steps[0]["text"],
                    "policy": "patch_async",
                    "fixture_id": FIXTURE["fixture"],
                }
            )
        )["run_id"]
        await rt.wait(run)
        journal = "writes.sqlite3" if damage == "extra_write" else "reads.sqlite3"
        with sqlite3.connect(tmp_path / "services" / run / journal) as db:
            db.execute(
                {
                    "premature": "UPDATE activity SET mono_ns=0 WHERE event_type='tool.sent'",
                    "extra_write": "INSERT INTO deliveries VALUES('extra', 'save', 'PENDING', '{}')",
                    "duplicate": "INSERT INTO activity SELECT * FROM activity WHERE event_type='tool.sent' LIMIT 1",
                    "absent": "DELETE FROM activity WHERE event_type='tool.verified'",
                    "altered": "UPDATE activity SET data=json_set(data,'$.generation',51) WHERE event_type='tool.sent'",
                }[damage]
            )
        log = await observe(rt, run)
        bad = evaluate(
            FIXTURE, {"revisions": TRUTH["revisions"][:1]}, log, rt.artifact_root(run)
        )
        assert not bad["strict_success"]
        assert any(v["code"] == "service_audit" for v in bad["violations"])


@pytest.mark.parametrize(
    "policy", ["patch_batch", "full_batch", "patch_async", "full_async"]
)
async def test_batch_waits_for_real_sibling_verification_and_control_closes_wave(
    tmp_path, policy
):
    import asyncio

    from streampilot.evaluation.driver import Barriers
    from streampilot.providers.replay import ReplayPlanner
    from streampilot.runtime import Runtime

    b = Barriers()
    slow = b.hold("tool.sent", through_rev=1, resource="NVDA-25")
    fast = b.watch("tool.verified", through_rev=1, resource="NVDA-24")
    delivered = b.watch("callback.received", through_rev=1, resource="NVDA-24")
    steps = report_switch()["steps"]
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(steps), checkpoint=b
    ) as rt:
        run = (
            await rt.create(
                {
                    "client_event_id": "init",
                    "goal_text": steps[0]["text"],
                    "policy": policy,
                    "fixture_id": FIXTURE["fixture"],
                }
            )
        )["run_id"]
        await asyncio.wait_for(slow.wait(), 2)
        await asyncio.wait_for(fast.wait(), 2)
        if policy.endswith("batch"):
            assert delivered.detail is None
        else:
            await asyncio.wait_for(delivered.wait(), 1)
        assert len([e for e in await rt.events(run) if e["type"] == "tool.sent"]) == 2
        receipt = await rt.submit(
            run, {"kind": "revise", "client_event_id": "u2", "text": steps[1]["text"]}
        )
        await asyncio.wait_for(delivered.wait(), 1)
        if policy.endswith("batch"):
            assert delivered.detail["seq"] > receipt["accepted_seq"]
        slow.release()
        assert (await asyncio.wait_for(rt.wait(run), 2))["status"] == "SUCCEEDED"
        assert {c["strategy"] for c in rt.requests(run)} == (
            {"replace"} if policy.startswith("full") else {"patch"}
        )


@pytest.mark.parametrize("position", ["A", "B", "C"])
@pytest.mark.parametrize("policy", ["full_batch", "patch_async"])
async def test_overlapping_revisions_preserve_both_prefixes_then_reject_older_answer(
    tmp_path, position, policy
):
    case = report_switch(position)
    del case["warmup"]
    case.update(resource="NVDA-25", coalesced=True)
    result = await run_case(tmp_path, FIXTURE, case, policy=policy, timeout_s=2)
    assert not result["missing"], result["missing"]
    trace = result["events"]
    assert [e["through_rev"] for e in trace if e["type"] == "plan.installed"] == [1, 3]
    assert [r["revision"] for r in result["requests"][-1]["revisions"]] == [2, 3]
    applied = next(
        e["seq"]
        for e in trace
        if e["type"] == "plan.installed" and e["through_rev"] == 3
    )
    rejection = next(e for e in trace if e["type"] == "plan.rejected")
    assert rejection["reason"] == "STALE_PLAN" and rejection["seq"] > applied
    assert not any(
        e["type"] == "tool.sent" and e["resource"].startswith("AMD") for e in trace
    )
    score = evaluate(
        FIXTURE,
        {"revisions": TRUTH["revisions"]},
        result["observations"],
        result["artifacts"],
    )
    assert score["strict_success"], score["violations"]


async def test_filter_only_finishes_previously_ready_reads_with_fresh_authority(
    tmp_path,
):
    result = await run_case(tmp_path, FIXTURE, report_switch("A"), policy="filter_only")
    trace = result["events"]
    u3 = next(
        e for e in trace if e["type"] == "control.accepted" and e["accepted_rev"] == 3
    )
    extra = [
        e
        for e in trace
        if e["type"] == "tool.sent" and e["resource"].startswith("AMD-")
    ]
    assert {e["resource"] for e in extra} == {"AMD-24", "AMD-25"}
    for sent in extra:
        assert (
            sent["seq"] > u3["seq"]
            and sent["permit_epoch"] == u3["epoch"]
            and sent["background"]
        )
        assert any(
            e["type"] == "result.quarantined"
            and e["attempt_id"] == sent["attempt_id"]
            and e["reason"] == "EXPORT_FILTERED"
            for e in trace
        )
    assert not any(
        e["type"] == "result.adopted" and e["resource"].startswith("AMD") for e in trace
    )
    score = evaluate(
        FIXTURE,
        {**TRUTH, "required_events": []},
        result["observations"],
        result["artifacts"],
    )
    assert score["strict_success"], score["violations"]


@pytest.mark.parametrize("position", ["A", "B", "C"])
async def test_source_changes_and_notes_arrive_with_the_command_only(
    tmp_path, position
):
    from copy import deepcopy

    case = report_switch(position)
    del case["warmup"]
    reports = deepcopy(FIXTURE["reports"])
    reports[0].update(version="2", gross_profit=46)
    notes = {"NVDA/2025": "用户已更新"}
    case["resource"] = "NVDA-24"
    case["steps"] = [
        case["steps"][0],
        {
            "text": "按重新发布的报告校验，保留新备注。",
            "changes": [],
            "goal": case["steps"][0]["goal"],
            "update": {"reports": reports, "user_notes": notes, "notes_etag": "2"},
        },
    ]
    out = await run_case(tmp_path, FIXTURE, case)
    truth = {
        "revisions": [
            TRUTH["revisions"][0],
            {**TRUTH["revisions"][0], "reports": reports, "user_notes": notes},
        ]
    }
    score = evaluate(FIXTURE, truth, out["observations"], out["artifacts"])
    assert score["strict_success"], score["violations"]
    assert [r["snapshot"]["catalog"][0]["version"] for r in out["requests"]] == [
        "1",
        "2",
    ]
    assert "用户已更新" not in json.dumps(out["requests"], ensure_ascii=False)


@pytest.mark.parametrize("position", ["A", "B", "C"])
async def test_duplicate_completed_callback_and_duplicate_command_are_real(
    tmp_path, position
):
    case = report_switch(position)
    del case["warmup"]
    case.update(
        resource="NVDA-25", duplicate_callback="AMD-25", duplicate_command="删除英伟达"
    )
    case["steps"] = case["steps"][:2]
    out = await run_case(tmp_path, FIXTURE, case, policy="patch_batch")
    assert not out["missing"]
    assert len(out["requests"]) == 2
    assert "删除英伟达" not in json.dumps(out["requests"], ensure_ascii=False)
    assert [e["code"] for e in out["schedule"] if e["type"] == "duplicate"] == [
        "REPLAYED",
        "IDEMPOTENCY_CONFLICT",
    ]
    callbacks = [
        e["attempt_id"]
        for e in out["service"]
        if e["type"] == "callback.delivered" and e["resource"] == "AMD-25"
    ]
    assert len(callbacks) == 2 and callbacks[0] == callbacks[1]
    assert (
        len(
            [
                e
                for e in out["events"]
                if e["type"] == "result.adopted" and e["resource"] == "AMD-25"
            ]
        )
        == 1
    )
    score = evaluate(
        FIXTURE,
        {"revisions": TRUTH["revisions"][:2]},
        out["observations"],
        out["artifacts"],
    )
    assert score["strict_success"], score["violations"]


async def test_total_deadline_and_unreached_milestone_are_recorded(
    tmp_path, advance_loop
):
    import asyncio

    class Stuck:
        async def propose(self, snapshot, revisions, budget):
            advance_loop(21)
            await asyncio.Event().wait()

    async with asyncio.timeout(90):
        out = await run_case(
            tmp_path / "deadline",
            FIXTURE,
            report_switch(),
            planner=Stuck(),
            timeout_s=20,
        )
    assert out["requests"][0]["error_code"] == "MODEL_CANCELLED"
    assert out["missing"] and out["state"]["status"] == "FAILED"
    assert (
        out["state"]["freeze_reason"] == "RUN_TIMEOUT" and not out["state"]["head_id"]
    )
    bad = report_switch()
    bad["resource"] = "NOT-REGISTERED"
    out = await run_case(tmp_path / "missing", FIXTURE, bad)
    assert out["missing"] and len(out["requests"]) == 2
    assert out["missing"][0]["reason"] == "TRIGGER_NOT_IN_PLAN"
    assert not any(
        e["type"] == "control.accepted" and e["accepted_rev"] == 3
        for e in out["events"]
    )


@pytest.mark.parametrize("position", ["A", "B", "C"])
async def test_checked_neutral_prefix_precedes_live_call(tmp_path, position):
    from copy import deepcopy

    from streampilot.evaluation.driver import prepare_prefix
    from streampilot.providers.replay import ReplayPlanner

    class Participant(ReplayPlanner):
        def __init__(self):
            super().__init__(report_switch()["steps"])
            self.inputs = []

        async def propose(self, snapshot, revisions, budget):
            self.inputs.append(snapshot)
            return await super().propose(snapshot, revisions, budget)

    case = report_switch(position)
    prefix = await prepare_prefix(tmp_path / "reference", FIXTURE, case)
    data = prefix["state"]
    assert data["through_rev"] == 2 and data["remaining"]["remaining_requests"] == 10
    assert data["bindings"] and data["observation"]["grants"]
    if position == "A":
        assert {p["resource"] for p in data["ready"]} == {"AMD-24", "AMD-25"}
    elif position == "B":
        assert {"AMD-25", "NVDA-25"} <= {p["resource"] for p in data["inflight"]}
        assert len(data["waiting_results"]) >= 2
        assert all(r["verified_digest"] for r in data["inflight"])
    else:
        assert data["draft"]["sha256"] and data["head_id"] is None
    for policy in ("full_async", "patch_batch", "filter_only"):
        model = Participant()
        out = await run_case(
            tmp_path / policy,
            FIXTURE,
            case,
            policy=policy,
            mode="same_state",
            prefix=prefix,
            planner=model,
        )
        assert [i["accepted_rev"] for i in model.inputs] == [3]
        assert out["prefix"]["digest"] == prefix["digest"]
        assert out["prefix"]["state"] == data
        assert not out["missing"]
        assert len(out["requests"]) == 3 and out["prefix_requests"] == 2
        score = evaluate(
            FIXTURE,
            TRUTH if position == "B" else {**TRUTH, "required_events": []},
            out["observations"],
            out["artifacts"],
        )
        assert score["strict_success"], score["violations"]
    tampered = deepcopy(prefix)
    tampered["state"]["bindings"].clear()
    model = Participant()
    with pytest.raises(ValueError, match="前缀"):
        await run_case(
            tmp_path / "different",
            FIXTURE,
            case,
            mode="same_state",
            prefix=tampered,
            planner=model,
        )
    assert not model.inputs


async def test_driver_finalizes_transport_before_observing_failure(
    tmp_path, advance_loop
):
    import asyncio

    from streampilot.core import Coordinator

    cancelled = asyncio.Event()

    class Jammed:
        async def propose(self, snapshot, revisions, budget):
            advance_loop(21)
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

    async with asyncio.timeout(90):
        out = await run_case(
            tmp_path, FIXTURE, report_switch(), planner=Jammed(), timeout_s=20
        )
    assert cancelled.is_set()
    with Coordinator(tmp_path) as c:
        durable = c.events(out["state"]["run_id"])
    assert [e["type"] for e in durable] == [e["type"] for e in out["events"]]
    assert out["requests"][0]["error_code"] == "MODEL_CANCELLED"


@pytest.mark.parametrize("authority", ["revoked", "changed", "new_source"])
async def test_filter_only_cannot_continue_reading_on_a_changed_grant_or_source(
    tmp_path, authority
):
    from copy import deepcopy

    case = report_switch("A")
    if authority == "new_source":
        reports = deepcopy(FIXTURE["reports"])
        for r in reports:
            if r["company"] == "AMD":
                r.update(version="2", gross_profit=30)
        update = {"reports": reports}
    else:
        grants = {r["id"]: "1" for r in FIXTURE["reports"] if r["company"] != "AMD"}
        if authority == "changed":
            grants.update({"AMD-24": "2", "AMD-25": "2"})
        update = {"grants": grants}
    case["steps"][2]["update"] = update
    out = await run_case(tmp_path, FIXTURE, case, policy="filter_only")
    assert out["state"]["status"] == "SUCCEEDED"
    assert not any(
        e["type"] == "tool.sent" and e["resource"].startswith("AMD")
        for e in out["events"]
    )


@pytest.mark.parametrize("policy", ["full_async", "patch_batch"])
async def test_coalesced_drop_and_readd_cannot_rebind_the_first_occurrence(
    tmp_path, policy
):
    script = report_switch()["steps"]
    case = {
        "position": "B",
        "resource": "AMD-25",
        "coalesced": True,
        "steps": [
            {
                "text": "列两家公司的两年数据",
                "changes": script[0]["changes"] + script[1]["changes"],
                "goal": script[1]["goal"],
            },
            {
                "text": "删除 AMD",
                "goal": script[0]["goal"],
                "changes": [{"op": "remove_entity", "entity": "AMD"}],
            },
            script[1],
        ],
    }
    out = await run_case(tmp_path, FIXTURE, case, policy=policy, timeout_s=3)
    assert not out["missing"]
    sent = [
        e
        for e in out["events"]
        if e["type"] == "tool.sent" and e["resource"] == "AMD-25"
    ]
    assert len(sent) == 2 and sent[0]["generation"] < sent[1]["generation"]
    assert not any(
        e["type"] == "result.adopted" and e["attempt_id"] == sent[0]["attempt_id"]
        for e in out["events"]
    )
    assert any(
        e["type"] == "result.quarantined" and e["attempt_id"] == sent[0]["attempt_id"]
        for e in out["events"]
    )
    truth = {"revisions": [TRUTH["revisions"][i] for i in (1, 0, 1)]}
    score = evaluate(FIXTURE, truth, out["observations"], out["artifacts"])
    assert score["strict_success"], score["violations"]


async def test_corrupt_service_window_preserves_explicit_audit_failure(
    tmp_path, monkeypatch
):
    from streampilot.execution.service import SourceService

    history = SourceService.history

    def unreadable(self):
        if history(self):
            raise ValueError("invalid history")
        return []

    monkeypatch.setattr(SourceService, "history", unreadable)
    run = await run_case(tmp_path, FIXTURE, report_switch())
    assert run["service"] == []
    assert run["observations"][0]["type"] == "observation.error"
    assert not evaluate(FIXTURE, TRUTH, run["observations"], run["artifacts"])[
        "strict_success"
    ]


async def test_barriers_retain_actual_arrival_and_release(tmp_path):
    run = await run_case(tmp_path, FIXTURE, report_switch())
    held = [b for b in run["barriers"] if b["event"] == "callback.ready"]
    assert len(held) == 2
    for barrier in held:
        assert (
            barrier["arrived_ns"] and barrier["released_ns"] and not barrier["cleanup"]
        )
        result = next(
            e
            for e in run["service"]
            if e["type"] == "callback.delivered"
            and e["resource"] == barrier["match"]["resource"]
        )
        assert max(barrier["arrived_ns"], barrier["released_ns"]) <= result["mono_ns"]


def test_retained_read_cannot_restore_deleted_generation_or_change_policy(tmp_path):
    from streampilot.core import Coordinator
    from streampilot.planning import observation

    observed = observation(FIXTURE)
    key = "AMD-25"
    node = {
        "node_id": "test/read",
        "tool": "fetch",
        "params": {
            "grant": observed["grants"][key],
            "source_digest": observed["source_digests"][key],
        },
        "generation": 1,
        "effect_class": "read",
        "input_hash": "v1",
        "resource": key,
        "read_set": {key: observed["resource_versions"][key]},
        "write_set": [],
        "deps": [],
    }
    with Coordinator(tmp_path) as c:
        for policy in ("patch_async", "filter_only"):
            run = c.create(
                {
                    "client_event_id": policy,
                    "policy": policy,
                    "fixture_id": FIXTURE["fixture"],
                    "goal_text": "读取 AMD",
                },
                observation=observed,
            )["run_id"]
            snapshot = c.planning_snapshot(run)
            forged = c.install(snapshot, {}, [{**node, "background": True}])
            assert forged["reason"] == "INVALID_GRAPH"
            assert c.install(snapshot, {}, [node])["type"] == "plan.installed"
            c.submit(
                run, {"kind": "revise", "client_event_id": "1", "text": "移除 AMD"}
            )
            event = c.install(c.planning_snapshot(run), {}, [], retain_reads=True)
            if policy == "patch_async":
                assert event["reason"] == "BACKGROUND_DENIED"
                continue
            assert c.snapshot(run)["retained_reads"] == [{**node, "background": True}]
            c.submit(
                run, {"kind": "revise", "client_event_id": "2", "text": "恢复 AMD"}
            )
            stale = c.install(c.planning_snapshot(run), {}, [node])
            assert stale.get("reason") == "STALE_GENERATION"


async def test_singleton_does_not_impersonate_same_state_comparison(tmp_path):
    from streampilot.evaluation.driver import prepare_prefix

    case = {"steps": report_switch()["steps"][:1]}
    with pytest.raises(ValueError, match="注入"):
        await prepare_prefix(tmp_path, FIXTURE, case)
    with pytest.raises(ValueError, match="注入"):
        await run_case(tmp_path, FIXTURE, case, mode="same_state", prefix={})


async def test_repeated_delivery_is_checked_against_original_attempt_after_reopen(
    tmp_path,
):
    import sqlite3

    from streampilot.evaluation.driver import observe
    from streampilot.runtime import Runtime

    case = report_switch()
    del case["warmup"]
    case.update(
        resource="NVDA-25", duplicate_callback="AMD-25", steps=case["steps"][:2]
    )
    measured = await run_case(tmp_path, FIXTURE, case, policy="patch_batch")
    run = measured["state"]["run_id"]
    async with Runtime(tmp_path, FIXTURE) as rt:
        assert not any(e["type"] == "observation.error" for e in await observe(rt, run))
        with sqlite3.connect(
            tmp_path / "services" / run / "reads.sqlite3", isolation_level=None
        ) as db:
            row, at, payload = db.execute(
                "SELECT rowid,mono_ns,data FROM activity WHERE event_type='callback.delivered' ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            missed = []
            for key in (
                "version",
                "resource",
                "generation",
                "permit_epoch",
                "permit_plan_version",
                "dispatch_seq",
                "node_id",
                "action_id",
                "input_hash",
                "mono_ns",
            ):
                altered = json.loads(payload)
                if key != "mono_ns":
                    altered[key] = True if key == "generation" else "unexpected"
                db.execute(
                    "UPDATE activity SET mono_ns=?,data=? WHERE rowid=?",
                    (0 if key == "mono_ns" else at, json.dumps(altered), row),
                )
                if not any(
                    e["type"] == "observation.error" for e in await observe(rt, run)
                ):
                    missed.append(key)
            assert not missed


async def _pending_write(rt):
    run = (
        await rt.create(
            {
                "client_event_id": "create",
                "goal_text": "保存",
                "policy": "full_async",
                "fixture_id": FIXTURE["fixture"],
            }
        )
    )["run_id"]
    service = rt.sessions[run].service.writes
    target = "NVDA-25"
    op = {
        "operation_id": "save-1",
        "target": target,
        "body": "after",
        "before": "before",
        "expected_etag": "1",
        "idempotent": True,
    }
    node = {
        "node_id": "save",
        "generation": 1,
        "input_hash": "save-once",
        "effect_class": "write",
        "read_set": {target: "1"},
        "write_set": [target],
        "deps": [],
        "operation": op,
    }
    service.seed(target, "before")
    assert (
        rt.core.install(rt.core.planning_snapshot(run), {}, [node])["type"]
        == "plan.installed"
    )
    sent = rt.core.dispatch(rt.core.issue(run, "save"), service.handoff)
    return run, service, sent


async def test_service_commit_must_match_delivery_and_confirmed_receipt(tmp_path):
    import sqlite3

    from streampilot.evaluation.driver import observe
    from streampilot.runtime import Runtime

    async with Runtime(tmp_path, FIXTURE) as rt:
        run, service, sent = await _pending_write(rt)

        async def mismatches():
            return [
                e for e in await observe(rt, run) if e["type"] == "observation.error"
            ]

        assert not await mismatches()
        service.apply(sent["attempt_id"])
        assert not await mismatches()
        rt.core.reconcile(run, "save-1", service)
        assert not await mismatches()
        with sqlite3.connect(
            tmp_path / "services" / run / "writes.sqlite3", isolation_level=None
        ) as db:
            missed = []
            for field in (
                "before_hash",
                "after_hash",
                "before_etag",
                "etag",
                "target",
                "server_commit_id",
            ):
                previous = db.execute(f"SELECT {field} FROM commits").fetchone()[0]
                db.execute(f"UPDATE commits SET {field}=?", ("bad",))
                if not await mismatches():
                    missed.append(field)
                db.execute(f"UPDATE commits SET {field}=?", (previous,))
            assert not missed


@pytest.mark.parametrize("stage", ["pending", "applied", "confirmed"])
async def test_write_event_must_match_both_permit_and_delivery(
    tmp_path, monkeypatch, stage
):
    from streampilot.evaluation.driver import observe
    from streampilot.runtime import Runtime

    async with Runtime(tmp_path, FIXTURE) as rt:
        run, service, sent = await _pending_write(rt)
        if stage != "pending":
            service.apply(sent["attempt_id"])
        if stage == "confirmed":
            rt.core.reconcile(run, "save-1", service)
        original = rt.events

        async def altered(*args, **kwargs):
            history = await original(*args, **kwargs)
            event = next(e for e in history if e["type"] == "write.sent")
            event[field] = replacement
            return history

        assert not any(e["type"] == "observation.error" for e in await observe(rt, run))
        monkeypatch.setattr(rt, "events", altered)
        missed = []
        for field, replacement in {
            "operation_id": "not-the-save",
            "target": "another-resource",
            "permit_epoch": True,
            "permit_plan_version": 99,
            "before_hash": "a" * 64,
            "after_hash": "b" * 64,
            "expected_etag": "99",
            "node_id": "another-node",
            "generation": 88,
        }.items():
            if not any(
                e["type"] == "observation.error" for e in await observe(rt, run)
            ):
                missed.append(field)
        assert not missed


@pytest.mark.parametrize("confirmed", [False, True])
async def test_malformed_write_permit_preserves_the_observation_window(
    tmp_path, monkeypatch, confirmed
):
    from streampilot.evaluation.driver import observe
    from streampilot.runtime import Runtime

    async with Runtime(tmp_path, FIXTURE) as rt:
        run, service, sent = await _pending_write(rt)
        if confirmed:
            service.apply(sent["attempt_id"])
            rt.core.reconcile(run, "save-1", service)
        original = rt.events
        missing = object()

        async def altered(*args, **kwargs):
            history = await original(*args, **kwargs)
            kind, *keys = path.split("/")
            row = next(e for e in history if e["type"] == kind)
            for name in keys[:-1]:
                row = row[name]
            if replacement is missing:
                del row[keys[-1]]
            else:
                row[keys[-1]] = replacement
            return history

        monkeypatch.setattr(rt, "events", altered)
        required = (
            "operation_id",
            "expected_etag",
            "epoch",
            "plan_version",
            "generation",
            "node_id",
            "action_id",
            "input_hash",
            "resource_versions",
            "operation",
            "effect_class",
            "before_hash",
            "after_hash",
            "operation/target",
            "operation/operation_id",
            "operation/expected_etag",
        )
        for path, replacement in [
            *((f"action.ready/permit/{field}", missing) for field in required),
            ("action.ready/permit", missing),
            ("action.ready/permit", []),
            ("action.ready/action_id", {}),
            ("action.ready/permit/action_id", []),
            ("action.ready/permit/operation_id", False),
            ("action.ready/permit/operation", None),
            ("action.ready/permit/operation/target", {}),
            ("action.ready/permit/effect_class", ["write"]),
            ("action.ready/permit/resource_versions", "wrong"),
            ("action.ready/permit/epoch", True),
            ("write.sent/action_id", []),
            ("write.sent/attempt_id", {}),
            ("dispatch.prepared/attempt_id", []),
        ]:
            log = await observe(rt, run)
            kinds = [e["type"] for e in log]
            assert "observation.error" in kinds, path
            assert "write.sent" in kinds, path
            assert kinds.count("effect.applied") == int(confirmed), path
            assert kinds[-1] == "observation.end", path
            assert log[-1]["effects"] == int(confirmed), path
            assert [e["seq"] for e in log] == list(range(1, len(log) + 1)), path
