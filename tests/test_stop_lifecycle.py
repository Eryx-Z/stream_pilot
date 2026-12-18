"""Stop receipts must describe the work still in flight at quiescence."""

import asyncio
import sqlite3
from contextlib import closing

import pytest
from test_coordinator import begin, command, node
from test_providers import chat, packet, service
from test_recovery import write
from test_runtime import FIXTURE, SCRIPT, START

from streampilot.core import Coordinator
from streampilot.evaluation.driver import Barriers
from streampilot.providers import transport
from streampilot.providers.live import local_provider
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

STOP = command("stop", "stop")


@pytest.mark.parametrize(
    "checkpoint,failed_event",
    [("read.ready", "dispatch.denied"), ("callback.ready", "control.quiesced")],
)
async def test_stop_retry_finishes_interrupted_confirmation(
    tmp_path, checkpoint, failed_event
):
    barriers = Barriers()
    held = barriers.hold(checkpoint, resource="NVDA-25")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=barriers
    ) as rt:
        run = (await rt.create(START))["run_id"]
        work = await asyncio.wait_for(held.wait(), 3)
        with closing(sqlite3.connect(tmp_path / "state.sqlite3")) as db:
            db.execute(f"""CREATE TRIGGER interrupt_stop BEFORE INSERT ON events
                WHEN NEW.type='{failed_event}'
                BEGIN SELECT RAISE(ABORT,'interrupted stop'); END""")
            with pytest.raises(sqlite3.IntegrityError, match="interrupted stop"):
                await rt.submit(run, STOP)
            db.execute("DROP TRIGGER interrupt_stop")
        receipt = rt.core.receipt(run, STOP)
        assert receipt["status"] == "STOPPED"
        assert not any(e["type"] == "control.quiesced" for e in await rt.events(run))
        assert await rt.submit(run, STOP) == receipt
        assert not rt.sessions[run].queue
        held.release()
        await asyncio.wait_for(rt.drain(run), 3)
        assert await rt.submit(run, STOP) == receipt
        events = await rt.events(run, receipt["accepted_seq"] - 1)
        assert [e["type"] for e in events if e["type"].startswith("control.")] == [
            "control.accepted",
            "control.quiesced",
        ]
        (confirmed,) = [e for e in events if e["type"] == "control.quiesced"]
        assert confirmed["inflight_external"] == (
            [work["attempt_id"]] if checkpoint == "callback.ready" else []
        )
        assert not any(e["type"] in {"tool.sent", "publication"} for e in events)


@pytest.mark.parametrize("checkpoint", ["tool.sent", "callback.ready"])
async def test_stop_and_close_settles_local_read_once(tmp_path, checkpoint):
    barriers = Barriers()
    held = barriers.hold(checkpoint, resource="NVDA-25")
    async with Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT), checkpoint=barriers
    ) as rt:
        run = (await rt.create(START))["run_id"]
        attempt = (await asyncio.wait_for(held.wait(), 3))["attempt_id"]
        stop = await rt.submit(run, STOP)
        (receipt,) = [
            e for e in await rt.events(run) if e["type"] == "control.quiesced"
        ]
        assert attempt in receipt["inflight_external"]
        assert any(
            a["attempt_id"] == attempt for a in (await rt.snapshot(run))["inflight"]
        )

    assert held.cancelled_ns is not None
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(SCRIPT)) as rt:
        assert await rt.submit(run, STOP) == stop
        await asyncio.wait_for(rt.drain(run), 3)
        state = await rt.snapshot(run)
        assert state["status"] == "STOPPED" and state["epoch"] == stop["epoch"]
        assert not state["inflight"] and not state["head_id"]
        trace = await rt.events(run)
        (cancelled,) = [
            e
            for e in trace
            if e["type"] == "cancel.completed" and e["attempt_id"] == attempt
        ]
        assert cancelled["seq"] > receipt["seq"]
        assert cancelled["clock_id"] == receipt["clock_id"]
        assert sum(e["type"] == "control.quiesced" for e in trace) == 1
        assert not {"run.recovered", "publication", "attempt.timed_out"} & {
            e["type"] for e in trace
        }


def test_recovery_retires_abandoned_local_attempts_but_preserves_writes(tmp_path):
    with Coordinator(tmp_path) as core:
        run = begin(core, node(), node("b"), write())
        first, second, external = [
            core.dispatch(core.issue(run, name), lambda _: None)["attempt_id"]
            for name in ("a", "b", "save")
        ]
        core.verified(run, second, {"b": 1})
        core.request_cancel(run, second)
        stop = core.submit(run, STOP)
        core.quiesce(run, keys_released=True)
        # The worker process disappears before it acknowledges cancellation.

    for _ in range(2):
        with Coordinator(tmp_path) as core:
            state = core.snapshot(run)
            assert state["status"] == "STOPPED" and state["epoch"] == stop["epoch"]
            assert [a["attempt_id"] for a in state["inflight"]] == [external]
            assert state["pending_writes"][0]["attempt_id"] == external
            trace = core.events(run)
            assert not any(e["type"] == "run.recovered" for e in trace)
            assert [
                e["attempt_id"] for e in trace if e["type"] == "cancel.completed"
            ] == [first, second]


@pytest.mark.parametrize("phase", ["before_send", "sent", "settling", "returned"])
async def test_stop_lists_only_outstanding_http_requests(tmp_path, monkeypatch, phase):
    entered, release = asyncio.Event(), asyncio.Event()
    barriers = Barriers()
    returned = barriers.hold("planner.completed")
    post = transport.post

    async def gated_post(*args, **kwargs):
        if phase == "before_send":
            entered.set()
            await release.wait()
        reply = await post(*args, **kwargs)
        if phase == "settling":
            # The adapter has more work, but the HTTP request has returned.
            entered.set()
            await release.wait()
        return reply

    monkeypatch.setattr(transport, "post", gated_post)

    async def respond(writer, body):
        if phase == "sent":
            entered.set()
            await release.wait()
        for frame in chat(body):
            await packet(writer, frame)

    async with (
        service(respond) as (url, seen),
        Runtime(
            tmp_path,
            FIXTURE,
            planner=local_provider(base_url=url).factory(),
            checkpoint=barriers,
        ) as rt,
    ):
        run = (await rt.create(START))["run_id"]
        boundary = returned if phase == "returned" else entered
        await asyncio.wait_for(boundary.wait(), 3)
        (call,) = rt.requests(run)
        assert len(seen) == int(phase != "before_send")
        stop = await asyncio.wait_for(rt.submit(run, STOP), 1)
        assert stop["status"] == "STOPPED" and not release.is_set()
        (event,) = [e for e in await rt.events(run) if e["type"] == "control.quiesced"]
        assert event["inflight_external"] == (
            [call["request_id"]] if phase == "sent" else []
        )
        assert event.get("inflight_models", []) == (
            [{"request_id": call["request_id"], "call_id": call["call_id"]}]
            if phase == "sent"
            else []
        )
        release.set()
        returned.release()
        await asyncio.wait_for(rt.drain(run), 3)
        assert await rt.submit(run, STOP) == stop
        assert (await rt.snapshot(run))["status"] == "STOPPED"
        trace = await rt.events(run)
        assert sum(e["type"] == "control.quiesced" for e in trace) == 1
        assert any(
            e["type"] == "plan.rejected" and e["reason"] == "STALE_PLAN" for e in trace
        )
        assert not {"plan.installed", "tool.sent", "publication"} & {
            e["type"] for e in trace
        }
    assert len(seen) == int(phase != "before_send")


async def test_stop_preserves_late_read_alongside_pending_model(tmp_path):
    barriers = Barriers()
    held = barriers.hold("callback.ready", resource="NVDA-25")
    entered, release = asyncio.Event(), asyncio.Event()

    async def respond(writer, body):
        if len(seen) == 2:
            entered.set()
            await release.wait()
        for frame in chat(body):
            await packet(writer, frame)

    async with (
        service(respond) as (url, seen),
        Runtime(
            tmp_path,
            FIXTURE,
            planner=local_provider(base_url=url).factory(),
            checkpoint=barriers,
        ) as rt,
    ):
        run = (await rt.create(START))["run_id"]
        attempt = (await asyncio.wait_for(held.wait(), 3))["attempt_id"]
        await rt.submit(run, command("edit", "revise", text=SCRIPT[1]["text"]))
        await asyncio.wait_for(entered.wait(), 3)
        _, pending = rt.requests(run)
        await rt.submit(run, STOP)
        (stop,) = [e for e in await rt.events(run) if e["type"] == "control.quiesced"]
        assert stop["inflight_external"] == [attempt, pending["request_id"]]
        held.release()
        release.set()
        await asyncio.wait_for(rt.drain(run), 3)
        assert not (await rt.snapshot(run))["inflight"]

    with Coordinator(tmp_path) as core:
        events = core.events(run, stop["seq"])
        assert any(
            e["type"] == "result.quarantined" and e["attempt_id"] == attempt
            for e in events
        )
        assert not {"tool.sent", "publication", "cancel.completed"} & {
            e["type"] for e in events
        }
