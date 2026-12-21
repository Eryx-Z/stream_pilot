"""Offline adapter and coordinator, driven by actual asyncio handoffs."""

import asyncio
from dataclasses import replace

import pytest

from streampilot.execution.progress_session import ProgressSession
from streampilot.planning.progress import Receipt
from streampilot.planning.requirements import Goal, StepSpec, derive_requirements


def plan(revision=1, *, lookup=True, **changes):
    catalog = {
        "file": StepSpec("A", "read", ("valid",)),
        "contact": replace(
            StepSpec(
                "B1",
                "lookup",
                ("unique",),
                selectors=("/recipient/id",),
                required_values=("id",),
            ),
            **changes,
        ),
        "draft": StepSpec("B2", "draft_local", ("saved",), deps=("contact",)),
        "directory": StepSpec("C", "list", ("listed",)),
    }
    keys = ("file", "draft", "directory") if lookup else ("file", "directory")
    return derive_requirements(Goal(revision, keys), catalog, set())


def reply(job, ok=True, **kwargs):
    return Receipt(
        job.ticket,
        ((job.spec.required_facts[0], ok),),
        (("id", "42"),) if job.spec.node_id == "B1" else (),
        **kwargs,
    )


async def prefix():
    s = ProgressSession(plan(), slots=2)
    q = asyncio.Queue()
    runner = asyncio.create_task(s.run(q.put_nowait, timeout=2))
    a, b = await q.get(), await q.get()
    assert (a.spec.node_id, b.spec.node_id) == ("A", "B1")
    assert q.empty()
    assert s.accept(reply(a)) == "accepted"
    c = await q.get()
    assert c.spec.node_id == "C"
    assert s.accept(reply(c)) == "accepted"
    await asyncio.sleep(0)
    snapshot = s.snapshot()
    assert s.accept(reply(c)) == "duplicate"
    assert s.snapshot() == snapshot and q.empty()
    return s, runner, q, b


@pytest.mark.parametrize("ok", [True, False])
async def test_t06_t07_independent_work_and_business_failure(ok):
    async with asyncio.timeout(3):
        s, runner, q, b = await prefix()
        assert s.choice().wait_for == (b.ticket,)
        contact = reply(b, ok)
        s.accept(contact)
        if ok:
            draft = await q.get()
            assert draft.spec.node_id == "B2"
            assert draft.inputs == (contact,) and draft.ticket.inputs == (contact.ref,)
            assert dict(draft.inputs[0].values)["id"] == "42"
            s.accept(reply(draft))
        result = await runner
        assert result.kind == ("RETURN" if ok else "BLOCK")
        assert q.empty()


async def test_t02_t04_t05_revoke_before_handoff_and_coalesced_readd():
    async with asyncio.timeout(3):
        s, runner, q, b = await prefix()
        s.revise(2, ("/recipient",))
        s.revise(3, ("/recipient",))
        assert not s.install(plan(2, lookup=False))
        assert s.install(plan(2, lookup=False), plan(3))
        assert not s.install(plan(2, lookup=False))
        assert s.accept(reply(b)) == "quarantined"
        new = await q.get()
        assert new.ticket.generation == 2 and new.spec.node_id == "B1"
        s.accept(reply(new))
        draft = await q.get()
        assert draft.spec.node_id == "B2" and draft.spec.generation == 2
        s.stop()
        assert s.accept(reply(draft)) == "quarantined"
        assert (await runner).reason == "stopped" and q.empty()

    s = ProgressSession(plan())
    old = s.snapshot()
    s.revise(2, ("/recipient",))
    assert not s.dispatch(old, pytest.fail)
    assert s.install(plan(2))
    assert not s.dispatch(old, pytest.fail)
    assert not s.snapshot().tickets


async def test_t14_foreign_identity_duplicate_and_conflicting_result():
    async with asyncio.timeout(3):
        s, runner, q, b = await prefix()
        assert s.accept(replace(reply(b), ticket=replace(b.ticket))) == "unknown"
        assert s.choice().kind == "IDLE"
        assert s.accept(reply(b)) == "accepted"
        assert s.accept(reply(b, False)) == "conflict"
        assert (await runner).kind == "BLOCK" and q.empty()
        assert not s.receipts


@pytest.mark.parametrize(
    "path,keep",
    [
        ("/recipient/idx", True),
        ("/recipient", False),
        ("/recipient/id", False),
        ("/late/name", False),
    ],
)
async def test_final_reads_include_intermediate_edits(path, keep):
    s = ProgressSession(plan())
    jobs = []
    s.dispatch(s.snapshot(), jobs.append)
    s.dispatch(s.snapshot(), jobs.append)
    a, b = jobs
    s.revise(2, (path,))
    s.revise(3, (path,))
    assert s.install(plan(2), plan(3))
    assert s.accept(reply(a)) == "accepted"
    result = s.accept(reply(b, reads=("/late",)))
    assert result == ("accepted" if keep else "quarantined")
    assert (b.ticket in s.snapshot().tickets) == keep
    assert s.choice().node_ids == (("B2",) if keep else ("B1",))


async def test_recheck_completed_reads_and_versions_on_install():
    s = ProgressSession(plan())
    jobs = []
    for _ in range(3):
        s.dispatch(s.snapshot(), jobs.append)
        s.accept(reply(jobs[-1], reads=("/late",) if len(jobs) == 2 else ()))
    s.revise(2, ("/late/key",))
    assert s.install(plan(2))
    assert s.snapshot().tickets == (jobs[0].ticket,)
    s.dispatch(s.snapshot(), jobs.append)
    s.revise(3, ())
    assert s.install(plan(3, read_set=(("contacts", "v2"),)))
    assert s.accept(reply(jobs[-1])) == "quarantined"


async def test_immediate_callback_pause_timeout_and_slot_release():
    s = ProgressSession(plan(), slots=1)
    s.pause()
    jobs = []

    def handoff(job):
        jobs.append(job)
        assert s.accept(reply(job)) == "accepted"

    runner = asyncio.create_task(s.run(handoff, timeout=1))
    await asyncio.sleep(0)
    assert not jobs
    s.resume()
    assert (await runner).kind == "RETURN"
    assert len(jobs) == 4

    s = ProgressSession(plan(), slots=1)
    jobs.clear()
    assert (await s.run(jobs.append, timeout=0.02)).reason == "deadline"
    assert len(jobs) == 1
    assert s.accept(reply(jobs[0])) == "quarantined"


@pytest.mark.parametrize(
    "coverage,keep", [("unknown", False), ("coarse", True), ("complete", True)]
)
async def test_unrelated_change_and_visibility_during_freeze(coverage, keep):
    s = ProgressSession(plan(coverage=coverage))
    jobs = []
    for _ in range(2):
        s.dispatch(s.snapshot(), jobs.append)
    s.revise(2, ("/other",))
    assert s.accept(reply(jobs[1])) == "deferred"
    assert not s.receipts
    assert s.install(plan(2, coverage=coverage))
    assert bool(s.receipts) == keep


async def test_unconfirmed_cancellation_retains_slot_until_late_delivery():
    s = ProgressSession(plan(), slots=1)
    jobs = []
    s.dispatch(s.snapshot(), jobs.append)
    s.accept(reply(jobs[0]))
    s.dispatch(s.snapshot(), jobs.append)
    s.revise(2, ("/recipient/id",))
    assert s.install(plan(2))
    assert s.choice().reason == "slots"
    assert not s.dispatch(s.snapshot(), jobs.append)
    assert s.accept(reply(jobs[1])) == "quarantined"
    assert s.dispatch(s.snapshot(), jobs.append)
    assert jobs[-1].spec.generation == 2


async def test_receipt_between_snapshot_and_wait_cannot_be_lost(monkeypatch):
    s = ProgressSession(plan())
    jobs = []
    original = s.choice

    def choose():
        decision = original()
        if decision.reason == "await receipts":
            (pending,) = decision.wait_for
            assert pending is jobs[1].ticket
            s.accept(reply(jobs[1]))
        return decision

    def deliver(job):
        jobs.append(job)
        if job.spec.node_id != "B1":
            s.accept(reply(job))

    monkeypatch.setattr(s, "choice", choose)
    assert (await s.run(deliver, timeout=1)).kind == "RETURN"
    assert [job.spec.node_id for job in jobs] == ["A", "B1", "C", "B2"]


async def test_invalid_install_is_atomic_and_effects_are_never_handed_off():
    s = ProgressSession(plan())
    s.revise(2, ("/recipient",))
    s.revise(3, ())
    before = s.snapshot()
    with pytest.raises(ValueError, match="resource version"):
        s.install(plan(2), plan(3, read_set=(("contacts", ""),)))
    assert before == s.snapshot() and s.choice().reason == "control"
    assert s.install(plan(2), plan(3))
    generations = {
        step.spec.node_id: step.spec.generation for step in s.snapshot().plan.steps
    }
    assert generations == {"A": 1, "B1": 2, "B2": 2, "C": 1}

    send = StepSpec(
        "send", "send", ("confirmed_effect",), source="tool_contract", capability="send"
    )
    guarded = ProgressSession(
        derive_requirements(Goal(1, ("send",)), {"send": send}, {"send"})
    )
    assert (await guarded.run(pytest.fail, timeout=1)).reason == "external effect"


def mixed_workers(revision=1, *, second_model=True):
    catalog = {
        "first": StepSpec("M", "classify", ("checked",)),
        "second": StepSpec("N", "classify", ("checked",)),
        "file": StepSpec("T", "read", ("valid",)),
        "join": StepSpec("J", "join", ("checked",), deps=("first", "file")),
    }
    keys = ("first", "second", "join") if second_model else ("join",)
    return derive_requirements(Goal(revision, keys), catalog, set())


def checked(job, result):
    assert result == job.spec.node_id
    return reply(job)


async def test_async_model_does_not_block_tools_and_idle_is_not_a_job():
    s = ProgressSession(mixed_workers(), slots=1, model_actions={"classify"})
    arrivals = asyncio.Queue()
    release = asyncio.Event()
    called = []

    async def model(job):
        called.append(job.spec.node_id)
        if job.spec.node_id == "M":
            await release.wait()
        return job.spec.node_id

    async def tool(job):
        called.append(job.spec.node_id)
        if job.spec.node_id == "J":
            assert [r.ticket.node_id for r in job.inputs] == ["M", "T"]
        return job.spec.node_id

    def verify(job, response):
        arrivals.put_nowait(job.spec.node_id)
        return checked(job, response)

    async with asyncio.timeout(2):
        run = asyncio.create_task(
            s.run_async(model=model, tool=tool, verify=verify, timeout=1)
        )
        assert await arrivals.get() == "T"
        # The second model was ahead of T in the graph but its only slot is occupied.
        await asyncio.sleep(0)
        assert called == ["M", "T"] and not run.done()
        assert s.choice().kind == "IDLE" and s.choice().reason == "slots"
        release.set()
        assert (await run).kind == "RETURN"
    assert called == ["M", "T", "N", "J"]
    assert s.idle_spans
    assert all(i.end_ns >= i.start_ns and i.sources for i in s.idle_spans)
    assert any(
        i.wake == "model_completed"
        and len(i.sources) == 1
        and i.sources[0] == f"model:{i.attempt_id}"
        for i in s.idle_spans
    )


async def test_idle_revision_wakes_and_old_model_cannot_supply_new_input():
    s = ProgressSession(mixed_workers(second_model=False), model_actions={"classify"})
    entered, release = asyncio.Event(), asyncio.Event()
    calls, joined = [], []

    async def model(job):
        calls.append(job.ticket.generation)
        if len(calls) == 1:
            entered.set()
            await release.wait()
        return job.spec.node_id

    async def tool(job):
        if job.spec.node_id == "J":
            joined.append(job.inputs[0].ticket.generation)
        return job.spec.node_id

    async with asyncio.timeout(2):
        run = asyncio.create_task(
            s.run_async(model=model, tool=tool, verify=checked, timeout=1)
        )
        await entered.wait()
        while not s.idle or not s.receipts:
            await asyncio.sleep(0)
        s.revise(2, ("/recipient",))
        await asyncio.sleep(0)
        assert s.choice().reason == "control"
        assert s.install(mixed_workers(2, second_model=False))
        assert s.choice().reason == "slots"
        release.set()
        assert (await run).kind == "RETURN"
    assert calls == [1, 2] and joined == [2]
    assert any(i.wake == "revision" and i.revision == 1 for i in s.idle_spans)
    assert all(r.ticket.generation == 2 for r in s.receipts if r.ticket.node_id == "M")


async def test_no_wake_source_blocks_even_with_deadline_and_no_hidden_model_calls():
    missing = derive_requirements(Goal(1, ("unmapped",)), {}, set())
    s = ProgressSession(missing)
    result = await s.run_async(
        model=pytest.fail, tool=pytest.fail, verify=pytest.fail, timeout=1
    )
    assert result.kind == "BLOCK" and not s.idle_spans
    broken = ProgressSession(plan())
    from streampilot.execution.decisions import Decision

    broken.choice = lambda: Decision("IDLE", "await receipts", "missing")
    result = await broken.run(pytest.fail, timeout=1)
    assert (result.kind, result.reason) == ("BLOCK", "no wakeup source")
    assert not broken.idle_spans


async def test_stop_or_deadline_cancels_model_and_closes_idle():
    for cause in ("stopped", "deadline"):
        s = ProgressSession(
            mixed_workers(second_model=False), model_actions={"classify"}
        )
        started, cancelled = asyncio.Event(), asyncio.Event()

        async def model(job, started=started, cancelled=cancelled):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        async def tool(job):
            return job.spec.node_id

        async with asyncio.timeout(2):
            run = asyncio.create_task(
                s.run_async(
                    model=model,
                    tool=tool,
                    verify=checked,
                    timeout=1 if cause == "stopped" else 0.05,
                )
            )
            await started.wait()
            if cause == "stopped":
                while not s.idle or not s.receipts:
                    await asyncio.sleep(0)
                s.stop()
            result = await run
        assert result.kind == "BLOCK" and result.reason == cause
        assert cancelled.is_set() and not s.idle
        assert s.idle_spans[-1].wake == cause


@pytest.mark.parametrize("failure", ["error", "foreign", "unverified"])
async def test_worker_failure_cannot_finish_or_leave_an_orphan_wait(failure):
    s = ProgressSession(mixed_workers(second_model=False), model_actions={"classify"})

    async def worker(job):
        if job.worker == "model" and failure == "error":
            raise ValueError("provider error")
        return job.spec.node_id

    def verify(job, raw):
        if job.worker == "model":
            if failure == "foreign":
                return replace(reply(job), ticket=replace(job.ticket))
            return reply(job, False)
        return checked(job, raw)

    result = await s.run_async(tool=worker, model=worker, verify=verify, timeout=1)
    assert result.kind == "BLOCK" and result.reason != "deadline"
    assert not s.idle and all(t.node_id != "J" for t in s.snapshot().tickets)


async def test_model_is_rechecked_between_registration_and_provider_entry(monkeypatch):
    s = ProgressSession(mixed_workers(second_model=False), model_actions={"classify"})
    dispatch = s._dispatch
    invoked = []

    def interrupt(snapshot, handoff):
        def register(job):
            handoff(job)
            if job.worker == "model" and job.ticket.generation == 1:
                s.revise(2, ("/input",))
                assert s.install(mixed_workers(2, second_model=False))

        return dispatch(snapshot, register)

    async def worker(job):
        invoked.append((job.spec.node_id, job.ticket.generation))
        return job.spec.node_id

    monkeypatch.setattr(s, "_dispatch", interrupt)
    result = await s.run_async(tool=worker, model=worker, verify=checked, timeout=1)
    assert result.kind == "RETURN"
    assert ("M", 1) not in invoked and ("M", 2) in invoked
    assert len(invoked) == 3


def worker_plan(revision, *keys):
    catalog = {
        "t": StepSpec("T", "read", ("ok",)),
        "m": StepSpec("M", "classify", ("ok",)),
    }
    return derive_requirements(Goal(revision, keys), catalog, set())


async def test_cancel_before_coroutine_entry_frees_the_slot_for_recovery():
    s = ProgressSession(worker_plan(1, "t", "unmapped"), slots=1)
    calls = []

    async def worker(job):
        calls.append(job.spec.node_id)
        return job.spec.node_id

    async def drive():
        return await s.run_async(tool=worker, model=worker, verify=checked, timeout=1)

    assert (await drive()).reason == "unresolved requirement"
    assert calls == [] and not s.snapshot().tickets
    s.revise(2, ("/goal",))
    assert s.install(worker_plan(2, "t"))
    assert (await drive()).kind == "RETURN"
    assert calls == ["T"]


@pytest.mark.parametrize("during_cleanup", ["revise", "stop"])
async def test_controls_during_worker_cleanup_supersede_provisional_return(
    during_cleanup,
):
    s = ProgressSession(worker_plan(1, "m", "t"), model_actions={"classify"})
    tool_done = asyncio.Event()
    closing, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def model(job):
        calls.append(job.ticket.generation)
        if len(calls) == 1:
            try:
                await asyncio.Event().wait()
            finally:
                closing.set()
                await release.wait()
        return job.spec.node_id

    async def tool(job):
        tool_done.set()
        return job.spec.node_id

    async with asyncio.timeout(2):
        run = asyncio.create_task(
            s.run_async(tool=tool, model=model, verify=checked, timeout=1)
        )
        await tool_done.wait()
        s.revise(2, ("/intent",))
        assert s.install(worker_plan(2, "t"))
        await closing.wait()
        try:
            with pytest.raises(RuntimeError, match="already running"):
                await s.run(pytest.fail, timeout=1)
            if during_cleanup == "revise":
                s.revise(3, ("/intent",))
                assert s.install(worker_plan(3, "m", "t"))
            else:
                s.stop()
        finally:
            release.set()
        result = await run
    if during_cleanup == "revise":
        assert result.kind == "RETURN" and calls == [1, 2]
        assert {r.ticket.node_id for r in s.receipts} == {"M", "T"}
    else:
        assert result.kind == "BLOCK" and result.reason == "stopped"


async def test_malformed_receipt_read_set_ends_in_block():
    s = ProgressSession(worker_plan(1, "t"))

    async def tool(job):
        return "raw"

    def verify(job, raw):
        return reply(job, reads=("not-a-pointer",))

    result = await s.run_async(tool=tool, model=pytest.fail, verify=verify, timeout=1)
    assert result.kind == "BLOCK" and "tool failed" in result.reason
    assert not s.snapshot().tickets and not s.idle


async def test_async_owner_rejects_manual_dispatch_and_unverified_callback():
    s = ProgressSession(worker_plan(1, "m"), model_actions={"classify"})
    entered, release = asyncio.Event(), asyncio.Event()
    verified = []

    async def model(job):
        entered.set()
        await release.wait()
        return "M"

    def verify(job, raw):
        verified.append(job.ticket)
        return checked(job, raw)

    async with asyncio.timeout(2):
        run = asyncio.create_task(
            s.run_async(tool=pytest.fail, model=model, verify=verify, timeout=1)
        )
        try:
            await asyncio.sleep(0)
            assert not s.dispatch(s.snapshot(), pytest.fail)
            await entered.wait()
            (ticket,) = s.snapshot().tickets
            assert s.accept(Receipt(ticket, (("ok", True),))) == "unknown"
            assert not s.receipts and not verified
        finally:
            release.set()
            result = await run
        assert result.kind == "RETURN" and verified == [ticket]


async def test_async_driver_cannot_inherit_unverified_manual_tickets():
    s = ProgressSession(worker_plan(1, "t"))
    assert s.dispatch(s.snapshot(), lambda job: s.accept(reply(job)))
    with pytest.raises(RuntimeError, match="driver"):
        await s.run_async(
            tool=pytest.fail, model=pytest.fail, verify=pytest.fail, timeout=1
        )


@pytest.mark.parametrize("signal", ["stop", "deadline"])
async def test_cleanup_responds_to_stop_and_absolute_deadline(signal):
    s = ProgressSession(worker_plan(1, "m", "t"), model_actions={"classify"})
    tool_done, cleanup, retired = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def model(job):
        try:
            await asyncio.Event().wait()
        finally:
            cleanup.set()
            try:
                await asyncio.Event().wait()
            finally:
                retired.set()

    async def tool(job):
        tool_done.set()
        return "T"

    async with asyncio.timeout(1):
        run = asyncio.create_task(
            s.run_async(
                tool=tool,
                model=model,
                verify=checked,
                timeout=2 if signal == "stop" else 0.1,
            )
        )
        await tool_done.wait()
        s.revise(2, ("/intent",))
        assert s.install(worker_plan(2, "t"))
        await cleanup.wait()
        if signal == "stop":
            s.stop()
        result = await run
    assert result.kind == "BLOCK" and retired.is_set()
    assert result.reason == ("stopped" if signal == "stop" else "deadline")


@pytest.mark.parametrize("part", ["facts", "values", "reads", "nested"])
async def test_mutable_receipt_never_enters_evidence(part):
    s = ProgressSession(worker_plan(1, "t"))

    async def tool(job):
        return job.spec.node_id

    def verify(job, raw):
        if part == "nested":
            return Receipt(job.ticket, (["ok", True],))
        return replace(reply(job), **{part: [("ok", True)] if part == "facts" else []})

    result = await s.run_async(tool=tool, model=pytest.fail, verify=verify, timeout=1)
    assert result.kind == "BLOCK" and not s.receipts
    assert s.choice().kind == "BLOCK" and not s.snapshot().tickets


async def test_slot_idle_includes_other_pending_dependencies():
    s = ProgressSession(mixed_workers(), model_actions={"classify"})
    jobs = []

    for _ in range(2):
        assert s.dispatch(s.snapshot(), jobs.append)
    assert [j.spec.node_id for j in jobs] == ["M", "T"]
    choice = s.choice()
    assert choice.reason == "slots"
    assert choice.wait_for == tuple(job.ticket for job in jobs)
