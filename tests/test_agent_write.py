"""The model can request one pre-authorized operation. Only the journal can confirm it."""

import asyncio
import json
import threading
import time
from dataclasses import asdict, replace

import pytest
from support.model_context import records
from support.model_responses import call, completed, done, message

from streampilot.agent import (
    Agent,
    AgentRuntime,
    Finish,
    Limits,
    NativeProtocol,
    ReadTool,
    Session,
    Text,
    ToolCall,
    WriteTool,
    dump_trace,
    replay_trace,
)
from streampilot.core import Coordinator, CoordinatorError
from streampilot.execution.conditional import register
from streampilot.execution.contracts import Contract, ReceiptCheck
from streampilot.execution.operations import LocalService

NAME = "κ-19"
BODY = "private value"


class CachedWrite(Contract):
    """Expose a secondary failure independently of the primary write proof."""

    def validate(self, receipt):
        if receipt["state"] == "APPLIED":
            return ReceiptCheck(secondary_failures=("cache_refresh",))
        return ReceiptCheck()


CACHED = CachedWrite("cached.v1", supports_lookup=True, supports_conditional_write=True)


class CachedStore(LocalService):
    _contract = CACHED


@pytest.fixture
def app(tmp_path):
    with (
        Coordinator(tmp_path / "journal", contracts=(CACHED,)) as c,
        CachedStore(tmp_path / "service.sqlite") as store,
    ):
        store.seed("A", None)
        before = store.snapshot("A")
        run = register(
            c,
            "trusted-1",
            {"contract": asdict(CACHED)},
            fixture_id=CACHED.completion_validator,
            action="replace",
            namespace="cached",
            prepare=lambda: {
                "service_id": before["service_id"],
                "target": before["target"],
                "expected_etag": before["etag"],
                "before": before["value"],
                "body": BODY,
            },
        )
        yield WriteTool(
            NAME,
            c,
            run,
            service=store,
            handoff=store.send,
            authorize=lambda t, call: t.revision == 1,
            description="Apply the approved change exactly once.",
        )


def allowed(t, text):
    return text == "ok" and t.write is not None and t.write.state == "APPLIED"


async def normal(turn):
    if turn.write is None:
        yield ToolCall(NAME)
    else:
        yield Text("ok")
        yield Finish()


def agent(write, model=normal, *, verify=allowed, tools=None, **options):
    return AgentRuntime(model, tools or {}, write=write, verify=verify, **options)


def ledger(app):
    return app.coordinator.snapshot(app.run_id)


@pytest.mark.parametrize("field", ["authorize", "handoff"])
def test_write_rejects_async_callable_objects_before_permit_claim(app, field):
    class AsyncCallback:
        async def __call__(self, *_):
            return True

    with pytest.raises(TypeError, match=f"synchronous {field}"):
        replace(app, **{field: AsyncCallback()})
    assert not ledger(app)["operations"] and not app.service.deliveries()


async def test_large_finite_write_timeout_can_be_converted_to_nanoseconds(app):
    result = await agent(app).run("go", timeout=1e300)
    assert result.text == "ok" and len(app.service.deliveries()) == 1


async def test_immediate_session_cancel_closes_trace_and_withdraws_permit(
    app, task_factory
):
    session = Session(agent(app), "go", timeout=2)
    session.cancel()
    async with asyncio.timeout(2):
        result = await session.result()
        events = [event async for event in session.events()]
    assert result.reason == "CANCELLED" and result.write is None
    assert tuple(events) == result.events and events[-1].kind == "run.cancelled"
    assert ledger(app)["status"] == "STOPPED" and not app.service.deliveries()
    replay_trace(dump_trace(result))


async def test_handoff_rejects_reentrant_control_until_delivery_returns(
    app, task_factory
):
    def send(envelope):
        with pytest.raises(RuntimeError):
            runtime.amend("change while handing off")
        with pytest.raises(RuntimeError):
            runtime.cancel()
        return app.handoff(envelope)

    runtime = agent(replace(app, handoff=send))
    result = await runtime.run("go", timeout=2)
    assert result.text == "ok" and result.revision == 1
    assert result.write.state == "APPLIED" and len(app.service.deliveries()) == 1
    assert [
        e.kind for e in replay_trace(dump_trace(result)) if e.kind.startswith("write.")
    ] == ["write.proposed", "write.checking", "write.resolved"]


async def test_explicit_finish_neither_shadows_nor_bypasses_required_write(app):
    async def model(request):
        yield completed(call(name="submit", arguments='{"text":"ok"}'))

    worker = Agent(
        model, {}, protocol=NativeProtocol(finish_tool="submit"), verify=lambda *_: True
    )
    with pytest.raises(ValueError, match="submit"):
        worker.adapter(write=replace(app, name="submit"))
    result = await worker.start("go", write=app, timeout=2).result()
    assert result.reason == "WRITE_REQUIRED"
    assert not app.service.deliveries() and not ledger(app)["operations"]


@pytest.mark.parametrize("native", [False, True], ids=["jsonl", "responses"])
async def test_edit_hides_the_write_and_rejects_an_unsolicited_call(app, native):
    requests = []

    async def model(request):
        requests.append(request)
        if native:
            yield completed(call(name="apply", arguments="{}"))
        else:
            yield '{"type":"TOOL_CALL","name":"apply","arguments":{}}'

    protocol = NativeProtocol(question_tool=None) if native else None
    worker = Agent(model, {}, protocol=protocol, verify=allowed)
    async with worker.start("go", write=replace(app, name="apply")) as session:
        session.amend("read only")
        result = await session.result()

    (request,) = requests
    if native:
        assert not request["tools"]
    else:
        assert app.description not in request[0]["content"]
    assert result.reason == "WRITE_REVOKED" and result.write is None
    assert not app.service.deliveries() and not ledger(app)["operations"]
    replay_trace(dump_trace(result))


@pytest.mark.parametrize(
    "ending",
    ["clean", "truncated", "changed", "namespace", "trailing", "denied", "preface"],
)
async def test_native_write_requires_stream_confirmation_and_authorization(app, ending):
    requests = []
    action = replace(app, name="apply", authorize=lambda *_: ending != "denied")

    async def model(request):
        requests.append(request)
        if len(requests) > 1:
            yield completed(message("ok"))
            return
        item = call(name="apply", arguments="{}")
        if ending == "preface":
            yield completed(message("checking"), item)
            return
        yield done(item)
        await asyncio.sleep(0)
        assert not app.service.deliveries()
        if ending == "truncated":
            return
        if ending == "changed":
            item = item | {"arguments": '{"key":"wrong"}'}
        if ending == "namespace":
            item = item | {"namespace": "remote"}
        yield completed(item)
        if ending == "trailing":
            yield {"type": "error"}

    worker = Agent(
        model, {}, protocol=NativeProtocol(question_tool=None), verify=allowed
    )
    result = await worker.start("go", write=action, timeout=3).result()
    replay_trace(dump_trace(result))
    if ending != "clean":
        assert result.status == "BLOCKED" and not result.write
        assert not app.service.deliveries() and not ledger(app)["operations"]
        return

    assert result.text == "ok" and len(app.service.deliveries()) == 1
    assert requests[0]["tools"][0]["name"] == "apply" and not requests[1]["tools"]
    assert records(requests[1]["input"][0]["content"])[-1]["write"] == {
        "name": "apply",
        "state": "APPLIED",
        "call_id": "m1.t1",
        "secondary_failures": ["cache_refresh"],
    }
    for secret in (
        app.run_id,
        BODY,
        result.write.attempt_id,
        result.write.operation_id,
    ):
        assert secret not in str(requests)


async def test_chat_uses_sealed_operation_and_only_sanitized_confirmation(app):
    seen = []

    async def model(messages):
        seen.append(messages)
        if len(seen) == 1:
            yield (
                json.dumps({"type": "TOOL_CALL", "name": NAME, "arguments": {}}) + "\n"
            )
            await asyncio.sleep(0.01)
            assert not app.service.deliveries() and not ledger(app)["operations"]
        else:
            yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    worker = Agent(model, {}, verify=allowed)
    async with worker.start("go", write=app) as session:
        result = await session.result()
    assert result.text == "ok"
    assert result.receipts == ()
    assert result.write.secondary_failures == ("cache_refresh",)
    assert result.write.state == "APPLIED" and not result.write.residual
    (op,) = ledger(app)["operations"]
    assert result.write.attempt_id == op["attempt_id"]
    assert result.write.operation_id == op["operation_id"]
    assert len(app.service.commits()) == len(app.service.deliveries()) == 1
    assert app.service.read("A")["value"] == BODY
    assert NAME in seen[0][0]["content"] and NAME not in seen[1][0]["content"]
    assert all("write" not in line for line in records(seen[0][1]["content"]))
    assert records(seen[1][1]["content"])[-1]["write"] == {
        "name": NAME,
        "state": "APPLIED",
        "call_id": "m1.t1",
        "secondary_failures": ["cache_refresh"],
    }
    trace = dump_trace(result)
    for secret in (
        app.run_id,
        BODY,
        op["operation_id"],
        op["attempt_id"],
        app.service.service_id,
        CACHED.completion_validator,
    ):
        assert secret not in (trace + str(seen))
    kinds = [e.kind for e in replay_trace(trace)]
    assert (
        kinds.index("write.proposed")
        < kinds.index("inference.completed")
        < kinds.index("write.checking")
    )
    assert kinds.index("write.resolved") < kinds.index("finish.proposed")
    with pytest.raises(CoordinatorError):
        worker.start("again", write=app)


@pytest.mark.parametrize(
    "reason",
    [
        "arguments",
        "mixed",
        "tail",
        "question",
        "double",
        "failed",
        "denied",
        "raises",
        "early_finish",
        "budget",
        "partial_text",
    ],
)
async def test_no_delivery_from_invalid_or_unauthorized_stream(app, reason):
    async def model(turn):
        if reason == "early_finish":
            yield Text("ok")
            yield Finish()
            return
        if reason == "partial_text":
            yield Text("private")
        if reason == "mixed":
            yield ToolCall("read")
        yield ToolCall(
            NAME, {"idempotent": True, "target": "B"} if reason == "arguments" else {}
        )
        if reason == "failed":
            raise OSError
        if reason == "tail":
            yield Finish()
        if reason == "question":
            yield Text("?", question=True)
        if reason == "double":
            yield ToolCall(NAME)

    def grant(turn, call):
        if reason == "raises":
            raise ValueError
        return 1 if reason == "denied" else True

    runtime = agent(
        replace(app, authorize=grant),
        model,
        verify=lambda t, s: True,
        limits=Limits(max_tools=0 if reason == "budget" else 3),
    )
    result = await runtime.run("go")
    assert result.status == "BLOCKED" and not result.write
    assert not app.service.deliveries() and not ledger(app)["operations"]
    replay_trace(dump_trace(result))


@pytest.mark.parametrize(
    "control", ["amend", "revise", "cancel", "kernel", "authorize"]
)
async def test_edit_or_revoke_before_eos_revokes_durable_authority(app, control):
    def grant(turn, call):
        if control == "authorize":
            runtime.cancel()
        return True

    async def model(turn):
        if turn.revision > 1:
            yield Text("new")
            yield Finish()
        else:
            yield ToolCall(NAME)
            await asyncio.sleep(0)
            if control == "cancel":
                runtime.cancel()
            elif control == "kernel":
                app.coordinator.submit(
                    app.run_id, {"client_event_id": "stop", "kind": "stop"}
                )
            elif control != "authorize":
                getattr(runtime, control)("new")

    runtime = agent(
        replace(app, authorize=grant), model, verify=lambda t, s: s == "new"
    )
    result = await runtime.run("go", timeout=2)
    assert not app.service.deliveries() and not ledger(app)["operations"]
    if control in ("amend", "revise"):
        assert result.text == "new"
    else:
        assert result.status == ("BLOCKED" if control == "kernel" else "CANCELLED")
    assert ledger(app)["status"] == "STOPPED"
    replay_trace(dump_trace(result))


@pytest.mark.parametrize(
    "fault", ["pending", "absent", "conflict", "lost", "lost_before", "readback"]
)
async def test_no_blind_retry_or_synthetic_success(app, fault):
    store = app.service

    def send(envelope):
        if fault == "lost_before":
            raise OSError
        store.handoff(envelope)
        attempt = envelope["attempt_id"]
        if fault == "absent":
            store.reject(attempt)
        if fault == "lost":
            store.apply(attempt)
            raise OSError
        if fault == "conflict":
            store.edit("A", "other")
            store.apply(attempt)

    class Broken:
        def lookup(self, op):
            raise RuntimeError("unknown")

        def read(self, target):
            raise AssertionError

    bound = replace(
        app, handoff=send, service=Broken() if fault == "readback" else store
    )
    result = await agent(bound).run("go", timeout=2)
    assert len(store.deliveries()) == int(fault != "lost_before")
    assert len(store.commits()) == int(fault == "lost")
    if fault == "lost":
        assert result.text == "ok"
        assert result.write.state == "APPLIED"
    else:
        assert result.status == "BLOCKED" and result.text is None
        assert result.write.state == {"absent": "ABSENT", "conflict": "CONFLICT"}.get(
            fault, "UNKNOWN"
        )
    assert result.write.operation_id == ledger(app)["operations"][0]["operation_id"]
    replay_trace(dump_trace(result))


async def test_authorization_sees_all_reads_before_delivery(app):
    delayed = asyncio.Event()
    reads = []
    attempts = []

    async def read(call):
        if call.name == "slow":
            await delayed.wait()
        reads.append(call.name)
        delayed.set()
        return call.name == "fast"

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("fast")
            yield ToolCall("slow")
        else:
            yield ToolCall(NAME)

    def approve(turn, call):
        values = {r.call.name: r.value for r in turn.receipts}
        attempts.append(values)
        return all(values.values())

    tool = ReadTool(read, lambda t, c: True)
    runtime = agent(
        replace(app, authorize=approve),
        model,
        tools={"fast": tool, "slow": tool},
        verify=lambda t, s: True,
    )
    result = await runtime.run("go", timeout=2)
    assert reads == ["fast", "slow"] and attempts == [{"fast": True, "slow": False}]
    assert result.status == "BLOCKED" and not app.service.deliveries()
    replay_trace(dump_trace(result))
    forged = json.loads(dump_trace(result))
    forged["events"][-1].update(kind="run.completed", detail="VERIFIED")
    with pytest.raises(ValueError):
        replay_trace(json.dumps(forged))


@pytest.mark.parametrize("control", ["amend", "cancel", "deadline", "external_stop"])
@pytest.mark.parametrize("lost_ack", [True, False])
async def test_control_during_lookup_preserves_real_effect(app, control, lost_ack):
    signal = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()

    class Delayed:
        def lookup(self, op):
            loop.call_soon_threadsafe(signal.set)
            assert release.wait(2)
            return app.service.lookup(op)

        def read(self, target):
            return app.service.snapshot(target)

    def send(envelope):
        app.handoff(envelope)
        if lost_ack:
            raise OSError("lost")

    runtime = agent(replace(app, service=Delayed(), handoff=send))
    async with asyncio.timeout(3):
        job = asyncio.create_task(
            runtime.run("go", timeout=0.12 if control == "deadline" else 2)
        )
        try:
            await signal.wait()
            if control == "amend":
                runtime.amend("stop and do something else")
            elif control == "cancel":
                runtime.cancel()
            elif control == "external_stop":
                app.coordinator.submit(
                    app.run_id, {"client_event_id": "abort", "kind": "stop"}
                )
            if control in ("cancel", "deadline"):
                # A remote readback can outlive the caller. It must not own
                # the journal or hold the session open past its deadline.
                result = await asyncio.wait_for(asyncio.shield(job), 0.75)
                assert result.reason == (
                    "DEADLINE" if control == "deadline" else "CANCELLED"
                )
                assert result.write.state == "UNKNOWN"
                assert ledger(app)["operations"][0]["state"] == "UNKNOWN"
                confirmed = app.coordinator.reconcile(
                    app.run_id,
                    result.write.operation_id,
                    app.service,
                    signal_id="ready",
                )
                assert (
                    confirmed["operation_state"] == "APPLIED" and confirmed["residual"]
                )
        finally:
            release.set()
        result = await job
    assert result.status == ("CANCELLED" if control == "cancel" else "BLOCKED")
    assert not result.text and len(app.service.commits()) == 1
    assert result.write.attempt_id == app.service.commits()[0]["attempt_id"]
    assert ledger(app)["operations"][0]["state"] == "APPLIED"
    if control not in ("deadline", "cancel"):
        assert result.write.residual and result.write.state == "APPLIED"
        assert any(
            e["type"] == "effect.residual" for e in app.coordinator.events(app.run_id)
        )
    replay_trace(dump_trace(result))


async def test_recheck_after_application_verify_and_duplicate_request(app):
    def stop(turn, text):
        app.coordinator.submit(
            app.run_id, {"client_event_id": "stop-after", "kind": "stop"}
        )
        return True

    result = await agent(app, verify=stop).run("go")
    assert result.status == "BLOCKED" and result.write.state == "APPLIED"
    assert result.write.residual
    assert len(app.service.commits()) == 1
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("failure", ["lookup", "read", "nan", "unicode", "cancel"])
async def test_bad_readback_releases_check_for_a_later_signal(app, failure):
    class Broken:
        def lookup(self, op):
            if failure == "lookup":
                raise RuntimeError
            if failure == "cancel":
                raise asyncio.CancelledError
            receipt = app.service.lookup(op)
            if failure == "nan":
                receipt["extra"] = float("nan")
            return receipt

        def read(self, target):
            if failure == "read":
                raise RuntimeError
            observed = app.service.snapshot(target)
            if failure == "unicode":
                observed["extra"] = "\udfff"
            return observed

    result = await agent(replace(app, service=Broken())).run("go")
    assert result.reason == "WRITE_UNCONFIRMED" and result.write.state == "UNKNOWN"
    event = app.coordinator.reconcile(
        app.run_id, result.write.operation_id, app.service, signal_id="restored"
    )
    assert event.get("operation_state") == "APPLIED"
    assert len(app.service.commits()) == len(app.service.deliveries()) == 1
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("when", ["model", "authorize", "worker"])
async def test_stop_prevents_dependent_reads_and_inference(app, when):
    calls, authorizations, executed = [], [], []

    def stop():
        app.coordinator.submit(app.run_id, {"client_event_id": "stop", "kind": "stop"})

    async def model(turn):
        calls.append(turn.inference_id)
        if not turn.write:
            yield ToolCall(NAME)
        elif not turn.receipts:
            if when == "model":
                stop()
            yield ToolCall("x")
        else:
            yield Text("ok")
            yield Finish()

    def grant(turn, call):
        authorizations.append(call.name)
        if when == "authorize":
            stop()
        return True

    async def execute(call):
        executed.append(call.name)
        if when == "worker":
            stop()
        return False

    result = await agent(app, model, tools={"x": ReadTool(execute, grant)}).run("go")
    assert result.reason == "WRITE_UNCONFIRMED" and result.write.residual
    assert calls == ["m1", "m2"]
    assert authorizations == ([] if when == "model" else ["x"])
    assert executed == (["x"] if when == "worker" else [])
    replay_trace(dump_trace(result))


async def test_cancel_after_amend_takes_priority_even_after_write(app):
    async def model(turn):
        if turn.write:
            runtime.amend("another")
            runtime.cancel()
        else:
            yield ToolCall(NAME)

    runtime = agent(app, model)
    result = await runtime.run("go")
    assert result.status == "CANCELLED" and result.write.residual
    replay_trace(dump_trace(result))


async def test_deadline_crossed_during_final_journal_query(app, monkeypatch):
    checked = False
    current = app.coordinator.write_confirmed

    def verify(turn, text):
        nonlocal checked
        checked = True
        return True

    def query(*args):
        if checked:
            time.sleep(0.12)
        return current(*args)

    monkeypatch.setattr(app.coordinator, "write_confirmed", query)
    result = await agent(app, verify=verify).run("go", timeout=0.09)
    assert checked and result.reason == "DEADLINE" and result.text is None
    replay_trace(dump_trace(result))


async def test_dedicated_write_cannot_get_a_second_permit(app):
    c, run = app.coordinator, app.run_id
    c.claim_write(run, ttl_ns=1_000_000_000)
    with pytest.raises(CoordinatorError):
        c.claim_write(run, ttl_ns=1_000_000_000)
    assert not app.service.deliveries()


async def test_duplicate_after_success_does_not_send_again(app):
    async def model(turn):
        yield ToolCall(NAME)

    result = await agent(app, model).run("go")
    assert result.reason == "WRITE_ALREADY_REQUESTED"
    assert len(app.service.commits()) == len(app.service.deliveries()) == 1
    replay_trace(dump_trace(result))


def test_claim_rejects_revoked_authorization(app):
    c, run = app.coordinator, app.run_id
    c.submit(run, {"client_event_id": "revocation", "kind": "revise", "text": "other"})
    with pytest.raises(CoordinatorError) as error:
        c.claim_write(run, ttl_ns=5_000_000_000)
    assert error.value.code == "WRITE_UNAVAILABLE"
    assert not app.service.deliveries()


@pytest.mark.parametrize("phase", ["lookup", "read"])
@pytest.mark.parametrize("repeat", [True, False])
async def test_caller_cancel_closes_journal_before_background_worker_returns(
    app, phase, repeat
):
    entered = asyncio.Event()
    release, stopped = threading.Event(), threading.Event()
    loop = asyncio.get_running_loop()
    calls = []

    class Paused:
        def pause(self, method):
            calls.append(method)
            if phase == method:
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(3)
                stopped.set()

        def lookup(self, key):
            self.pause("lookup")
            return app.service.lookup(key)

        def read(self, key):
            self.pause("read")
            return app.service.snapshot(key)

    runtime = agent(replace(app, service=Paused()))
    job = asyncio.create_task(runtime.run("go", timeout=2))
    async with asyncio.timeout(4):
        try:
            await entered.wait()
            job.cancel()
            if repeat:
                loop.call_soon(job.cancel)
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(asyncio.shield(job), 0.75)
            (operation,) = ledger(app)["operations"]
            assert (
                operation["state"] == "UNKNOWN" and ledger(app)["status"] == "STOPPED"
            )
            event = await app.coordinator.reconcile_async(
                app.run_id, operation["operation_id"], app.service, signal_id="ready"
            )
            assert event["residual"] and event["operation_state"] == "APPLIED"
            count = len(app.coordinator.events(app.run_id))
        finally:
            release.set()
        assert await asyncio.to_thread(stopped.wait, 1)
        assert calls == (["lookup"] if phase == "lookup" else ["lookup", "read"])
        assert len(app.coordinator.events(app.run_id)) == count
        assert len(app.service.commits()) == len(app.service.deliveries()) == 1
        assert [event.kind async for event in runtime.listen()][-1] == "run.cancelled"


@pytest.mark.parametrize("failure", ["proxy", "executor", "sync"])
async def test_recovery_after_adapter_cannot_even_start(app, failure, monkeypatch):
    class Broken:
        @property
        def lookup(self):
            raise RuntimeError

        def read(self, key):
            return app.service.snapshot(key)

    async def unavailable(*args):
        raise RuntimeError

    c, run = app.coordinator, app.run_id
    sent = c.dispatch(c.claim_write(run, ttl_ns=5_000_000_000), app.handoff)
    op = sent["operation_id"]
    if failure == "sync":
        event = c.reconcile(run, op, Broken())
    elif failure == "proxy":
        event = await c.reconcile_async(run, op, Broken())
    else:
        monkeypatch.setattr(asyncio, "to_thread", unavailable)
        event = await c.reconcile_async(run, op, app.service)
    assert event["operation_state"] == "UNKNOWN"
    assert (
        c.reconcile(run, op, app.service, signal_id="ready")["operation_state"]
        == "APPLIED"
    )


@pytest.mark.parametrize("control", ["cancel", "deadline"])
async def test_preempted_check_reports_possible_until_an_actual_lookup(app, control):
    def send(envelope):
        app.service.send(envelope)
        if control == "deadline":
            time.sleep(0.11)

    runtime = agent(replace(app, handoff=send))
    job = asyncio.create_task(
        runtime.run("go", timeout=0.08 if control == "deadline" else 2)
    )
    async for event in runtime.listen():
        if event.kind == "write.checking" and control == "cancel":
            runtime.cancel()
    result = await job
    assert result.reason == ("CANCELLED" if control == "cancel" else "DEADLINE")
    assert result.write.state == ledger(app)["operations"][0]["state"] == "POSSIBLE"
    assert not any(
        e["type"] == "reconcile.started" for e in app.coordinator.events(app.run_id)
    )
    replay_trace(dump_trace(result))
    event = app.coordinator.reconcile(
        app.run_id, result.write.operation_id, app.service
    )
    assert event["operation_state"] == "APPLIED" and event["residual"]
    assert len(app.service.commits()) == 1


async def test_failed_withdrawal_blocks_even_if_next_edit_succeeds(app, monkeypatch):
    submit = app.coordinator.submit

    def fail_once(*args, **kwargs):
        monkeypatch.setattr(app.coordinator, "submit", submit)
        raise OSError("stop failed")

    async def model(turn):
        runtime.revise("replacement")
        runtime.amend("additional instruction")
        yield ToolCall(NAME)

    runtime = agent(app, model)
    monkeypatch.setattr(app.coordinator, "submit", fail_once)
    result = await runtime.run("go", timeout=1)
    assert result.reason == "WRITE_WITHDRAWAL_FAILED"
    assert ledger(app)["status"] == "STOPPED"
    assert not app.service.deliveries()
    replay_trace(dump_trace(result))
