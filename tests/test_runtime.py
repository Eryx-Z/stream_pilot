"""Exercise the asynchronous public API against the independent report reader."""

import asyncio
import json
from pathlib import Path

import pytest

from streampilot.evaluation.driver import observe, report_switch
from streampilot.evaluation.oracle import evaluate
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

DATA = Path(__file__).resolve().parents[1] / "eval"
FIXTURE, TRUTH = (
    json.loads((DATA / folder / "report-switch-01.json").read_text())
    for folder in ("fixtures", "oracles")
)
SCRIPT = report_switch()["steps"]
START = {
    "client_event_id": "start",
    "goal_text": SCRIPT[0]["text"],
    "policy": "patch_async",
    "fixture_id": FIXTURE["fixture"],
}


async def test_t01_uninterrupted_report_from_public_api(tmp_path):
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT)) as rt:
        receipt = await rt.create(START)
        run = receipt["run_id"]
        assert receipt["dispatch_frozen"]
        assert (await rt.create(START)) == receipt
        state = await asyncio.wait_for(rt.wait(run), timeout=3)
        assert state["status"] == "SUCCEEDED"
        assert state == await rt.snapshot(run)
        assert (await rt.read_published(run, state["head_id"])).startswith(b"PK")
        trace = await rt.events(run, after_seq=receipt["accepted_seq"])
        assert (
            sum(e["type"] == "tool.sent" and e["resource"] == "NVDA-24" for e in trace)
            == 1
        )
        assert trace[0]["seq"] == receipt["accepted_seq"] + 1
        log = await observe(rt, run)
        score = evaluate(
            FIXTURE, {"revisions": TRUTH["revisions"][:1]}, log, rt.artifact_root(run)
        )
        assert score["strict_success"], score["violations"]


async def test_t02_revision_after_parse_reuses_the_verified_branch(tmp_path):
    from streampilot.evaluation.driver import Barriers

    barriers = Barriers()
    parsed = barriers.hold("node.adopted", through_rev=1, node_id="parse/NVDA/2024")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=barriers
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(parsed.wait(), 2)
        receipt = await rt.submit(
            run,
            {"kind": "revise", "text": SCRIPT[1]["text"], "client_event_id": "next"},
        )
        assert receipt["accepted_rev"] == 2 and receipt["dispatch_frozen"]
        parsed.release()
        assert (await asyncio.wait_for(rt.wait(run), 3))["status"] == "SUCCEEDED"
        log = await observe(rt, run)
        score = evaluate(
            FIXTURE,
            {
                "revisions": TRUTH["revisions"][:2],
                "preserve_inputs": ["NVDA-24", "NVDA-25"],
            },
            log,
            rt.artifact_root(run),
        )
        assert score["strict_success"], score["violations"]
        assert any(
            e["type"] == "artifact.reused" and e["node_id"] == "parse/NVDA/2024"
            for e in log
        )


async def test_structured_attempt_limit_and_safe_stream_telemetry(tmp_path):
    class Broken:
        def __init__(self):
            self.inputs = []

        async def propose_with_telemetry(
            self, snapshot, revisions, budget, *, telemetry
        ):
            self.inputs.append((snapshot, revisions, budget))
            telemetry.first_token()
            telemetry.usage(
                token_usage={
                    "input_tokens": 10,
                    "output_tokens": 4,
                    "unknown": "hidden",
                },
                cost_usd="0.00",
            )
            if len(self.inputs) == 1:
                return '{"strategy":"patch","private_reasoning":"hidden"'
            if len(self.inputs) == 2:
                return {
                    "schema_version": 1,
                    "base_plan_version": 0,
                    "through_rev": 1,
                    "strategy": "patch",
                    "changes": [{"op": "unregistered", "credential": "hidden"}],
                }
            return await ReplayPlanner(SCRIPT).propose(snapshot, revisions, budget)

    planner = Broken()
    async with Runtime(tmp_path, FIXTURE, planner=planner) as rt:
        run = (await rt.create(START))["run_id"]
        assert (await asyncio.wait_for(rt.wait(run), 2))["status"] == "SUCCEEDED"
        calls = rt.requests(run)
        events = await rt.events(run)
        assert [s["strategy"] for s, _, _ in planner.inputs] == [
            "patch",
            "patch",
            "replace",
        ]
        assert [r["retry_index"] for r in calls] == [0, 1, 2]
        assert [r["fallback"] for r in calls] == [False, False, True]
        assert calls[0]["error_code"] == "INVALID_JSON"
        assert calls[1]["error_code"] == "UNKNOWN_OPERATION"
        assert all(
            c["started_ns"]
            <= c["first_token_ns"]
            <= c["completed_ns"]
            <= c["delivered_ns"]
            for c in calls
        )
        assert len({c["call_id"] for c in calls}) == 3
        assert "hidden" not in json.dumps([events, calls, planner.inputs])
        assert "gross_profit" not in json.dumps(planner.inputs)
        assert FIXTURE["fixture"] not in json.dumps(planner.inputs)
        assert all("token_usage" in c and c["cost_usd"] == "0.00" for c in calls)
        assert len([e for e in events if e["type"] == "model.started"]) == 3
        installed = next(e["seq"] for e in events if e["type"] == "plan.installed")
        assert all(e["seq"] > installed for e in events if e["type"] == "tool.sent")


async def test_unsupported_replay_waits_for_explicit_resolution(tmp_path):
    import pytest

    from streampilot.core import CoordinatorError

    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT)) as rt:
        run = (await rt.create({**START, "goal_text": "其他内容"}))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 1)
        assert state["status"] == "WAITING_USER" and state["conflicts"][0]["proposed"]
        assert (
            await rt.submit(
                run,
                {
                    "kind": "revise",
                    "text": SCRIPT[1]["text"],
                    "client_event_id": "amend",
                },
            )
        )["status"] == "WAITING_USER"
        with pytest.raises(CoordinatorError, match="冲突"):
            await rt.submit(run, {"kind": "resume", "client_event_id": "resume"})
        assert not any(e["type"] == "tool.sent" for e in await rt.events(run))


async def test_stopped_while_provider_stalls_and_replies_late(tmp_path):
    started, release = asyncio.Event(), asyncio.Event()

    class Slow(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            started.set()
            await release.wait()
            return await super().propose(snapshot, revisions, budget)

    async with Runtime(tmp_path, FIXTURE, planner=Slow(SCRIPT)) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(started.wait(), 1)
        stop = {"kind": "stop", "client_event_id": "s"}
        receipt = await asyncio.wait_for(rt.submit(run, stop), 1)
        assert receipt["status"] == "STOPPED"
        release.set()
        assert await rt.submit(run, stop) == receipt
        await asyncio.wait_for(rt.drain(run), 1)
        trace = await rt.events(run)
        assert sum(e["type"] == "control.quiesced" for e in trace) == 1
        assert any(
            e["type"] == "plan.rejected" and e["reason"] == "STALE_PLAN" for e in trace
        )
        assert not any(e["type"] in {"tool.sent", "publication"} for e in trace)
        assert (await rt.snapshot(run))["status"] == "STOPPED"


async def test_timeout_after_validation_cannot_reactivate_or_publish(
    tmp_path, advance_loop
):
    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    staged = b.hold("publication.staged", through_rev=1)
    release = asyncio.Event()

    class Stuck(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            if snapshot["accepted_rev"] == 2:
                advance_loop(31)
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    await release.wait()
            return await super().propose(snapshot, revisions, budget)

    async with Runtime(tmp_path, FIXTURE, planner=Stuck(SCRIPT), checkpoint=b) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(staged.wait(), 60)
        await rt.submit(
            run, {"kind": "revise", "client_event_id": "u2", "text": SCRIPT[1]["text"]}
        )
        staged.release()
        state = await asyncio.wait_for(rt.wait(run), 90)
        assert (
            state["status"] == "WAITING_USER"
            and state["freeze_reason"] == "MODEL_TIMEOUT"
        )
        assert not state["head_id"] and state["dispatch_frozen"]
        release.set()
        await asyncio.wait_for(rt.drain(run), 1)
        trace = await rt.events(run)
        assert any(
            e["type"] == "publication.denied" and e["reason"] == "STALE_EPOCH"
            for e in trace
        )
        assert rt.requests(run)[-1]["error_code"] == "MODEL_TIMEOUT"
        assert not any(e["type"] == "publication" for e in trace)


async def test_resume_edits_and_reopen_revalidate_without_new_language_call(tmp_path):
    from streampilot.evaluation.driver import Barriers

    points = Barriers()
    staged = points.hold("publication.staged")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=points
    ) as rt:
        first = await rt.create(START)
        run = first["run_id"]
        await asyncio.wait_for(staged.wait(), 2)
        await rt.submit(run, {"kind": "takeover", "client_event_id": "pause"})
        notes = {"NVDA/2025": "用户再次确认"}
        await rt.edit(
            run, {"user_notes": notes, "notes_etag": "updated", "focus": "new focus"}
        )
        assert (await rt.snapshot(run))["status"] == "PAUSED"
        old = await rt.events(run)
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT)) as rt:
        assert (await rt.snapshot(run))["status"] == "PAUSED"
        assert first == await rt.create(START)
        assert (await rt.events(run))[: len(old)] == old
        await rt.submit(run, {"kind": "resume", "client_event_id": "resume"})
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert state["status"] == "SUCCEEDED"
        assert state["observation"]["focus"] == "new focus"
        trace = await rt.events(run)
        assert sum(e["type"] == "model.started" for e in trace) == 1
        assert sum(e["type"] == "tool.sent" for e in trace) == 2
        score = evaluate(
            FIXTURE,
            {"revisions": [{**TRUTH["revisions"][0], "user_notes": notes}]},
            await observe(rt, run),
            rt.artifact_root(run),
        )
        assert score["strict_success"], score["violations"]


async def test_durable_pending_text_and_profile_mismatch(tmp_path):
    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    hold = b.hold("planner.completed")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=b
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(hold.wait(), 1)
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner([])) as rt:
        state = await asyncio.wait_for(rt.wait(run), 1)
        assert (
            state["status"] == "WAITING_USER"
            and state["freeze_reason"] == "PROFILE_MISMATCH"
        )
        assert state["conflicts"][0]["current"][0]["text"] == START["goal_text"]
        assert (
            len([e for e in await rt.events(run) if e["type"] == "model.started"]) == 1
        )


async def test_consumed_request_quota_survives_process_reopen(tmp_path):
    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    hold = b.hold("planner.completed")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=b, max_requests=1
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(hold.wait(), 1)
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), max_requests=1
    ) as rt:
        state = await asyncio.wait_for(rt.wait(run), 1)
        assert (
            state["status"] == "FAILED" and state["freeze_reason"] == "REQUEST_BUDGET"
        )
        assert not state["head_id"]
        assert sum(e["type"] == "model.started" for e in await rt.events(run)) == 1


async def test_actual_read_quota_and_timeout_do_not_count_computation(tmp_path):
    from streampilot.evaluation.driver import Barriers

    for maximum in (1, 2):
        async with Runtime(
            tmp_path / str(maximum),
            FIXTURE,
            planner=ReplayPlanner(SCRIPT),
            max_tools=maximum,
        ) as rt:
            run = (await rt.create(START))["run_id"]
            state = await asyncio.wait_for(rt.wait(run), 2)
            assert (state["status"] == "SUCCEEDED") == (maximum == 2)
            assert (
                sum(e["type"] == "tool.sent" for e in await rt.events(run)) <= maximum
            )
            if maximum == 1:
                assert (
                    state["status"] == "FAILED"
                    and state["freeze_reason"] == "TOOL_BUDGET"
                )
    b = Barriers()
    b.hold("tool.sent", resource="NVDA-24")
    async with Runtime(
        tmp_path / "timeout",
        FIXTURE,
        planner=ReplayPlanner(SCRIPT),
        checkpoint=b,
        read_timeout_s=0.05,
    ) as rt:
        run = (await rt.create(START))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert state["status"] == "FAILED" and not state["head_id"]
        trace = await rt.events(run)
        assert any(e["type"] == "attempt.timed_out" for e in trace)


async def test_clock_sidecar_failure_cannot_block_confirmed_stop(tmp_path):
    import sqlite3

    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    held = b.hold("read.ready")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=b
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(held.wait(), 2)
        with sqlite3.connect(tmp_path / "services" / run / "reads.sqlite3") as db:
            db.execute(
                "CREATE TRIGGER clock_lost BEFORE INSERT ON control_times BEGIN SELECT RAISE(ABORT,'CLOCK_LOST'); END"
            )
        stop = {"kind": "stop", "client_event_id": "quit"}
        ack = await rt.submit(run, stop)
        assert await rt.submit(run, stop) == ack
        trace = await rt.events(run)
        assert sum(e["type"] == "control.quiesced" for e in trace) == 1
        assert "t_accept_upper" not in trace[ack["accepted_seq"] - 1]


async def test_replay_uses_recorded_inputs_and_sanitized_faults_only(tmp_path):
    from streampilot.evaluation.driver import run_case
    from streampilot.providers.replay import RecordedPlanner

    class InitiallyBroken(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            if budget["retry_index"] == 0:
                return '{"reasoning":"should be omitted"'
            return await super().propose(snapshot, revisions, budget)

    first = await run_case(
        tmp_path / "first", FIXTURE, report_switch(), planner=InitiallyBroken(SCRIPT)
    )
    assert not first["missing"]
    assert "should be omitted" not in json.dumps(first["requests"])
    playback = RecordedPlanner(first["requests"])
    second = await run_case(
        tmp_path / "replay", FIXTURE, report_switch(), planner=playback
    )
    assert not second["missing"] and playback.remaining == 0
    assert second["public_inputs"] == first["public_inputs"]
    assert [r.get("error_code") for r in first["requests"]] == [
        r.get("error_code") for r in second["requests"]
    ]
    changed = report_switch()
    changed["steps"][0]["text"] = "完全不同"
    unmatched = await run_case(
        tmp_path / "mismatch",
        FIXTURE,
        changed,
        planner=RecordedPlanner(first["requests"]),
    )
    assert unmatched["state"]["freeze_reason"] == "REPLAY_MISMATCH"
    assert not any(e["type"] == "tool.sent" for e in unmatched["events"])


async def test_503_observation_retry_reloads_the_environment_and_freezes_on_failure(
    tmp_path,
):
    import sqlite3

    import pytest

    from streampilot.core import CoordinatorError
    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    held = b.hold("read.ready")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=b
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(held.wait(), 1)
        with sqlite3.connect(tmp_path / "state.sqlite3", isolation_level=None) as db:
            db.execute("""CREATE TRIGGER bad_observation BEFORE INSERT ON events
                WHEN NEW.type='resource.observed' BEGIN SELECT RAISE(ABORT,'DISK');END""")
            with pytest.raises(CoordinatorError) as exc:
                await rt.edit(run, {"focus": "new"})
            assert (
                exc.value.status_code == 503
                and (await rt.snapshot(run))["dispatch_frozen"]
            )
            held.release()
            db.execute("DROP TRIGGER bad_observation")
            retry = await rt.refresh(run)
        assert retry["reconfirmed"] and retry["focus"] == "new"
        assert (await asyncio.wait_for(rt.wait(run), 2))["status"] == "SUCCEEDED"
        assert all(
            e["permit_epoch"] == retry["epoch"]
            for e in await rt.events(run)
            if e["type"] == "tool.sent"
        )


async def test_service_write_gap_never_unlocks_execution_or_hangs_a_wave(tmp_path):
    import sqlite3

    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    gate = b.hold("read.ready")
    start = {**START, "policy": "patch_batch"}
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=b
    ) as rt:
        run = (await rt.create(start))["run_id"]
        await asyncio.wait_for(gate.wait(), 1)
        with sqlite3.connect(
            tmp_path / "services" / run / "reads.sqlite3", isolation_level=None
        ) as db:
            db.execute("""CREATE TRIGGER drop_verify BEFORE INSERT ON activity
                WHEN NEW.event_type='tool.verified' AND json_extract(NEW.data,'$.resource')='NVDA-24'
                BEGIN SELECT RAISE(ABORT,'DISK');END""")
        gate.release()
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert state["status"] == "FAILED" and not state["head_id"]
        await asyncio.wait_for(rt.drain(run), 1)
        assert not (await rt.snapshot(run))["inflight"]


async def test_revoked_grant_cannot_be_restored_by_a_partial_note_edit(tmp_path):
    import pytest

    from streampilot.core import CoordinatorError
    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    gate = b.hold("read.ready")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=b
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(gate.wait(), 1)
        await rt.submit(run, {"kind": "pause", "client_event_id": "pause"})
        await rt.edit(run, {"grants": {}})
        await rt.edit(run, {"user_notes": {"NVDA/2025": "new"}, "notes_etag": "2"})
        with pytest.raises(CoordinatorError, match="重新授权"):
            await rt.edit(run, {"grants": {"NVDA-24": "1", "NVDA-25": "1"}})
        await rt.submit(run, {"kind": "resume", "client_event_id": "resume"})
        gate.release()
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert (
            state["status"] == "WAITING_USER"
            and state["freeze_reason"] == "READ_DENIED"
        )
        assert not state["observation"]["grants"]
        assert not any(e["type"] == "tool.sent" for e in await rt.events(run))


async def test_stream_first_token_is_visible_without_executing_partial_output(tmp_path):
    token, release = asyncio.Event(), asyncio.Event()

    class Stream(ReplayPlanner):
        async def propose_with_telemetry(
            self, snapshot, revisions, budget, *, telemetry
        ):
            telemetry.first_token()
            token.set()
            await release.wait()
            return await super().propose(snapshot, revisions, budget)

    async with Runtime(tmp_path, FIXTURE, planner=Stream(SCRIPT)) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(token.wait(), 1)
        (req,) = rt.requests(run)
        assert req["first_token_ns"] >= req["started_ns"] and "proposal" not in req
        trace = await rt.events(run)
        assert any(e["type"] == "model.first_token" for e in trace)
        assert not any(e["type"] in ("plan.installed", "tool.sent") for e in trace)
        await rt.submit(run, {"kind": "stop", "client_event_id": "stop"})
        release.set()
        await asyncio.wait_for(rt.drain(run), 1)
        assert (await rt.snapshot(run))["status"] == "STOPPED"


async def test_replayed_edit_command_does_not_mutate_the_current_environment(tmp_path):
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT)) as rt:
        run = (await rt.create(START))["run_id"]
        await rt.submit(run, {"kind": "pause", "client_event_id": "p"})
        command = {
            "kind": "revise",
            "client_event_id": "two",
            "text": SCRIPT[1]["text"],
        }
        receipt = await rt.edit(run, {"focus": "first"}, command=command)
        await rt.edit(run, {"focus": "second"})
        state = await rt.snapshot(run)
        assert await rt.edit(run, {"focus": "first"}, command=command) == receipt
        assert await rt.snapshot(run) == state


async def test_cancelled_inference_does_not_leave_run_hanging(tmp_path):
    class SelfCancel:
        async def propose(self, snapshot, revisions, budget):
            raise asyncio.CancelledError()

    async with Runtime(tmp_path, FIXTURE, planner=SelfCancel()) as rt:
        run = (await rt.create(START))["run_id"]
        await rt.drain(run)
        state = await rt.snapshot(run)
        assert state["status"] == "WAITING_USER"
        assert rt.requests(run)[0]["error_code"] == "MODEL_CANCELLED"
        assert not state["bindings"] and not state["inflight"]


@pytest.mark.parametrize("stop", [False, True])
async def test_control_preempts_queued_provider_before_accounting(tmp_path, stop):
    from streampilot.evaluation.driver import Barriers

    calls = []

    class Planner(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            calls.append(snapshot["accepted_rev"])
            return await super().propose(snapshot, revisions, budget)

    b = Barriers()
    started = b.watch("planner.started", through_rev=1)
    async with Runtime(
        tmp_path, FIXTURE, planner=Planner(SCRIPT), max_requests=1, checkpoint=b
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.sleep(0)
        assert not calls
        command = (
            {"kind": "stop"} if stop else {"kind": "revise", "text": SCRIPT[1]["text"]}
        )
        await rt.submit(run, {**command, "client_event_id": "next"})
        state = await asyncio.wait_for(rt.wait(run), 2)
        await asyncio.wait_for(rt.drain(run), 2)
        trace = await rt.events(run)
        assert started.detail is None
        assert state["status"] == ("STOPPED" if stop else "SUCCEEDED")
        assert calls == ([] if stop else [2])
        assert calls == [r["through_rev"] for r in rt.requests(run)]
        for kind in ("model.started", "model.completed"):
            assert calls == [e["through_rev"] for e in trace if e["type"] == kind]


@pytest.mark.parametrize("mode", ["invalid", "valid", "clarify", "error", "delivery"])
async def test_total_deadline_blocks_repairs_and_installation(tmp_path, mode):
    deadline = 180_000_000_000
    now = 0
    calls = []

    class Planner(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            nonlocal now
            calls.append(budget)
            if mode != "delivery":
                now = deadline
            if mode == "invalid":
                return "{"
            if mode == "clarify":
                return await ReplayPlanner().propose(snapshot, revisions, budget)
            if mode == "error":
                raise OSError()
            return await super().propose(snapshot, revisions, budget)

    async def checkpoint(event, fields):
        nonlocal now
        if mode == "delivery" and event == "planner.completed":
            now = deadline

    async with Runtime(
        tmp_path,
        FIXTURE,
        planner=Planner(SCRIPT),
        clock=lambda: now,
        deadline_ns=deadline,
        checkpoint=checkpoint,
    ) as rt:
        run = (await rt.create(START))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert state["status"] == "FAILED" and state["freeze_reason"] == "RUN_TIMEOUT"
        assert len(calls) == len(rt.requests(run)) == 1
        assert not any(
            e["type"] in {"plan.installed", "tool.sent", "publication"}
            for e in await rt.events(run)
        )


async def test_run_limit_interrupts_inference_without_changing_prompt_budget(
    tmp_path, advance_loop
):
    import time

    calls = []
    cancelled = asyncio.Event()

    class Stuck:
        async def propose(self, snapshot, revisions, budget):
            calls.append(budget)
            advance_loop(21)
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

    async with Runtime(
        tmp_path,
        FIXTURE,
        planner=Stuck(),
        deadline_ns=time.monotonic_ns() + 20_000_000_000,
    ) as rt:
        run = (await rt.create(START))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 90)
        await asyncio.wait_for(cancelled.wait(), 60)
        assert state["status"] == "FAILED" and state["freeze_reason"] == "RUN_TIMEOUT"
        assert calls[0]["timeout_s"] == 30
        (call,) = rt.requests(run)
        assert call["error_code"] == "MODEL_CANCELLED"
        assert call["invoked_ns"] >= call["started_ns"] and call["returned_ns"] is None
        assert "cost_usd" not in call


@pytest.mark.parametrize("revision, changed", [(1, True), (2, True), (2, False)])
async def test_delivered_replay_prefix_is_bound_to_accepted_text_on_reopen(
    tmp_path, revision, changed
):
    from copy import deepcopy

    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    hold = b.hold("planner.completed", through_rev=revision)
    installed = b.hold("plan.installed", through_rev=1)
    original = ReplayPlanner()
    async with Runtime(tmp_path, FIXTURE, planner=original, checkpoint=b) as rt:
        original.supply(SCRIPT[0])
        run = (await rt.create(START))["run_id"]
        if revision == 2:
            await asyncio.wait_for(installed.wait(), 2)
            original.supply(SCRIPT[1])
            update = {
                "kind": "revise",
                "text": SCRIPT[1]["text"],
                "client_event_id": "update",
            }
            accepted = await rt.submit(run, update)
        await asyncio.wait_for(hold.wait(), 2)
    new = ReplayPlanner()
    for i, step in enumerate(deepcopy(SCRIPT[:revision]), 1):
        if i == revision and changed:
            old = "NVDA" if revision == 1 else "AMD"
            step["goal"]["entities"]["INTC"] = step["goal"]["entities"].pop(old)
            step["changes"][0]["entity"] = "INTC"
        new.supply(step)
    async with Runtime(tmp_path, FIXTURE, planner=new) as rt:
        if revision == 2:
            # A retried revision must not repeat an environment edit after recovery.
            retry = await rt.edit(run, {"focus": "duplicate"}, command=update)
            assert retry == accepted
            assert rt.sessions[run].service.observe()["focus"] != "duplicate"
        state = await asyncio.wait_for(rt.wait(run), 2)
        if changed:
            assert (
                state["status"] == "WAITING_USER"
                and state["freeze_reason"] == "PROFILE_MISMATCH"
            )
            assert not any(e["type"] == "tool.sent" for e in await rt.events(run))
            assert not rt.requests(run)
            assert original.profile_id != new.profile_id
        else:
            assert state["status"] == "SUCCEEDED" and state["accepted_rev"] == 2
            assert original.profile_id == new.profile_id


@pytest.mark.parametrize("with_text", [False, True])
@pytest.mark.parametrize("revoke", [False, True])
async def test_environment_update_and_publish_have_a_single_order(
    tmp_path, monkeypatch, revoke, with_text
):
    import threading

    from streampilot.core import CoordinatorError

    loop = asyncio.get_running_loop()
    publishing = asyncio.Event()
    saved, published = threading.Event(), threading.Event()
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT)) as rt:
        original = rt.core.publish

        def publish(*args, **kwargs):
            loop.call_soon_threadsafe(publishing.set)
            assert saved.wait(2)
            result = original(*args, **kwargs)
            published.set()
            return result

        monkeypatch.setattr(rt.core, "publish", publish)
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(publishing.wait(), 2)
        service = rt.sessions[run].service
        edit = service.edit

        def save(update):
            edit(update)
            saved.set()
            published.wait(0.1)

        monkeypatch.setattr(service, "edit", save)
        notes = {"NVDA/2025": "发布前的最新备注"}
        update = {"user_notes": notes, "notes_etag": "new"}
        if revoke:
            grants = service.observe()["grants"]
            del grants["NVDA-25"]
            update = {"grants": grants}
        command = (
            {"kind": "revise", "text": SCRIPT[1]["text"], "client_event_id": "edit"}
            if with_text
            else None
        )
        await rt.edit(run, update, command=command)
        state = await asyncio.wait_for(rt.wait(run), 2)
        await asyncio.wait_for(rt.drain(run), 2)
        assert any(e["type"] == "publication.denied" for e in await rt.events(run))
        if revoke:
            assert state["dispatch_frozen"] and not rt.core.publications(run)
            assert "NVDA-25" not in state["observation"]["grants"]
            return
        assert state["status"] == "SUCCEEDED"
        revisions = TRUTH["revisions"][: state["accepted_rev"]]
        expected = {"revisions": [{**v, "user_notes": notes} for v in revisions]}
        score = evaluate(
            FIXTURE, expected, await observe(rt, run), rt.artifact_root(run)
        )
        assert score["strict_success"], score["violations"]
        with pytest.raises(CoordinatorError, match="终结"):
            await rt.edit(run, {"user_notes": {}, "notes_etag": "too-late"})
        assert service.observe()["user_notes"] == notes


async def test_repair_transport_uses_remaining_time_under_adjustable_clock(
    tmp_path, advance_loop
):
    deadline = 180_000_000_000
    now = 0
    calls = []

    class BadThenStuck:
        async def propose(self, snapshot, revisions, budget):
            calls.append(budget)
            if len(calls) == 1:
                return "{"
            advance_loop(21)
            await asyncio.Event().wait()

    async def hold_first_reply(event, fields):
        nonlocal now
        if event == "planner.completed" and not fields["retry_index"]:
            now = deadline - 20_000_000_000

    async with Runtime(
        tmp_path,
        FIXTURE,
        planner=BadThenStuck(),
        checkpoint=hold_first_reply,
        clock=lambda: now,
        deadline_ns=deadline,
    ) as rt:
        run = (await rt.create(START))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 90)
        assert state["status"] == "FAILED" and state["freeze_reason"] == "RUN_TIMEOUT"
        assert [item["timeout_s"] for item in calls] == [30, 30]
        assert len(rt.requests(run)) == 2


async def test_missing_delivered_replay_binding_cannot_recover(tmp_path):
    import sqlite3

    from streampilot.evaluation.driver import Barriers

    b = Barriers()
    hold = b.hold("planner.completed")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=b
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(hold.wait(), 2)
    with sqlite3.connect(tmp_path / "services" / run / "reads.sqlite3") as db:
        db.execute("DELETE FROM replay_bindings")
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT)) as rt:
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert (
            state["status"] == "WAITING_USER"
            and state["freeze_reason"] == "PROFILE_MISMATCH"
        )
        assert not rt.requests(run)


@pytest.mark.parametrize("change", ["profile", "step", "none"])
async def test_replay_subclass_checks_configuration_as_well_as_delivered_steps(
    tmp_path, change
):
    from copy import deepcopy

    from streampilot.evaluation.driver import Barriers

    class RoutingPlanner(ReplayPlanner):
        def __init__(self, tag, steps):
            super().__init__(steps)
            self.tag = tag

        @property
        def profile_id(self):
            return self.tag

    b = Barriers()
    hold = b.hold("planner.completed")
    async with Runtime(
        tmp_path, FIXTURE, planner=RoutingPlanner("route-A", SCRIPT), checkpoint=b
    ) as rt:
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(hold.wait(), 2)
    steps = deepcopy(SCRIPT)
    if change == "step":
        steps[0]["changes"][0]["entity"] = "INTC"
    planner = RoutingPlanner("route-B" if change == "profile" else "route-A", steps)
    async with Runtime(tmp_path, FIXTURE, planner=planner) as rt:
        state = await asyncio.wait_for(rt.wait(run), 2)
        if change == "none":
            assert state["status"] == "SUCCEEDED"
        else:
            assert state["status"] == "WAITING_USER"
            assert state["freeze_reason"] == "PROFILE_MISMATCH"
            assert not rt.requests(run)
            assert not any(e["type"] == "tool.sent" for e in await rt.events(run))
