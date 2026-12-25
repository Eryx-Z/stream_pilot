"""Control and permit interleavings. Every instance opens a real SQLite database."""

from itertools import count

import pytest

from streampilot.core import Coordinator, CoordinatorError

CREATE = {
    "client_event_id": "u1",
    "goal_text": "英伟达",
    "policy": "patch_async",
    "fixture_id": "test",
}


def command(key, kind, **fields):
    return dict(client_event_id=key, kind=kind, **fields)


def test_t15_creation_and_command_replay_survive_restart(tmp_path):
    with Coordinator(tmp_path, clock=count(10).__next__, clock_id="test") as c:
        first = c.create(CREATE)
        run = first["run_id"]
        assert c.create(dict(reversed(CREATE.items()))) == first
        assert first["accepted_rev"] == first["epoch"] == first["accepted_seq"] == 1
        assert first["dispatch_frozen"] and first["status"] == "REPLANNING"
        u2 = command("u2", "revise", text="  再加 AMD。 ", observed_seq=0)
        receipt = c.submit(run, u2)
        assert receipt["accepted_rev"] == receipt["epoch"] == 2
        assert c.submit(run, u2) == receipt
        for action in (
            lambda: c.create({**CREATE, "goal_text": "别的目标"}),
            lambda: c.submit(run, {**u2, "text": "不同指令"}),
            lambda: c.submit(run, command("u1", "stop")),
        ):
            with pytest.raises(CoordinatorError) as error:
                action()
            assert error.value.status_code == 409
            assert error.value.code == "IDEMPOTENCY_CONFLICT"
            assert error.value.as_dict()["current_seq"] == 2
        assert [e["seq"] for e in c.events(run)] == [1, 2]
        (event,) = c.events(run, after_seq=1)
        assert event["type"] == "control.accepted"
        assert event["clock_id"] == "test"
        assert event["t_in"] <= event["t_accept"] == event["mono_ns"]
        assert event["queue_ms"] == (event["t_accept"] - event["t_in"]) / 1e6
        assert event["run_id"] == run and event["trace_id"]
        assert event["epoch"] == 2 and event["plan_version"] == 0

    with Coordinator(tmp_path) as c:
        assert c.create(CREATE) == first
        assert c.submit(run, u2) == receipt
        assert c.snapshot(run)["accepted_rev"] == 2
        assert [r["text"] for r in c.planning_snapshot(run)["revisions"]] == [
            "英伟达",
            "  再加 AMD。 ",
        ]


def node(name="a", generation=1, version="1", **fields):
    return {
        "node_id": name,
        "generation": generation,
        "input_hash": f"{name}:{version}",
        "effect_class": "read",
        "resource": name,
        "read_set": {name: version},
        "write_set": [],
        "deps": [],
        **fields,
    }


def begin(c, *nodes, observation=None):
    run = c.create(CREATE, observation=observation)["run_id"]
    installed = c.install(
        c.planning_snapshot(run), {"companies": ["NVDA"]}, list(nodes)
    )
    assert installed["type"] == "plan.installed"
    return run


def test_t08_newer_plan_covers_both_pending_revisions_and_wins(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    started, release = Barrier(2, timeout=5), Barrier(2, timeout=5)
    with Coordinator(tmp_path) as c, ThreadPoolExecutor(1) as pool:
        run = begin(c, node())
        c.submit(run, command("u2", "revise", text="加入 AMD"))

        def delayed():
            older = c.planning_snapshot(run)
            started.wait()
            release.wait()
            return c.install(
                older, {"companies": ["NVDA", "AMD"]}, [node(), node("amd")]
            )

        slow = pool.submit(delayed)
        started.wait()
        c.submit(run, command("u3", "revise", text="替换为 Intel"))
        latest = c.planning_snapshot(run)
        assert latest["goal"] == {"companies": ["NVDA"]}
        assert [r["text"] for r in latest["revisions"]] == ["加入 AMD", "替换为 Intel"]
        event = c.install(
            latest, {"companies": ["NVDA", "INTC"]}, [node(), node("intc")]
        )
        release.wait()
        assert event["type"] == "plan.installed" and event["through_rev"] == 3
        assert event["epoch"] == 3 and event["request_id"] == latest["request_id"]
        assert slow.result()["reason"] == "STALE_PLAN"
        end = c.snapshot(run)
        assert end["goal"] == {"companies": ["NVDA", "INTC"]}
        assert end["plan_version"] == 2 and end["status"] == "RUNNING"
        assert end["applied_rev"] == end["accepted_rev"] == 3
        assert [n["node_id"] for n in end["nodes"]] == ["a", "intc"]
        assert [
            e["through_rev"] for e in c.events(run) if e["type"] == "plan.installed"
        ] == [1, 3]


def observation(etag="a", note="原备注", focus="表格"):
    return {
        "notes_etag": etag,
        "user_notes": {"NVDA/2025": note},
        "focus": focus,
        "resource_versions": {"a": "1"},
    }


@pytest.mark.parametrize("kind", ["pause", "takeover"])
def test_t10_explicit_resume_requires_new_observation(tmp_path, kind):
    with Coordinator(tmp_path) as c:
        run = begin(c, node(), observation=observation())
        paused = c.submit(run, command("pause", kind))
        assert paused["status"] == "PAUSED" and paused["accepted_rev"] == 1
        queued = c.submit(run, command("u2", "revise", text="新增同比"))
        assert queued["status"] == "PAUSED" and queued["accepted_rev"] == 2
        with pytest.raises(CoordinatorError, match="规划"):
            c.planning_snapshot(run)
    with Coordinator(tmp_path) as c:
        assert c.snapshot(run)["status"] == "PAUSED"
        assert c.snapshot(run)["epoch"] > queued["epoch"]
        resume = command("continue", "resume")
        with pytest.raises(CoordinatorError) as error:
            c.submit(run, resume)
        assert error.value.code == "OBSERVATION_REQUIRED"
        changed = observation("b", "我自己改的备注", "其他工作簿")
        receipt = c.submit(run, resume, observation=changed)
        assert receipt["status"] == "REPLANNING" and receipt["accepted_rev"] == 2
        planning = c.planning_snapshot(run)
        assert planning["observation"] == changed
        assert [r["text"] for r in planning["revisions"]] == ["新增同比"]
        assert (
            c.install(planning, planning["goal"], [node()])["type"] == "plan.installed"
        )
        assert (
            c.snapshot(run)["observation"]["user_notes"]["NVDA/2025"]
            == "我自己改的备注"
        )


def test_failed_control_transaction_latches_until_exact_retry(tmp_path):
    from sqlite3 import OperationalError

    failures = [False]

    def checkpoint(point):
        if failures[0] and point == "control.before_commit":
            failures[0] = False
            raise OperationalError("write failed")

    amendment = command("u2", "revise", text="撤回")
    with Coordinator(tmp_path, checkpoint=checkpoint) as c:
        run = begin(c, node())
        failures[0] = True
        with pytest.raises(CoordinatorError) as error:
            c.submit(run, amendment)
        assert error.value.status_code == 503 and error.value.as_dict()["retryable"]
        assert c.snapshot(run)["dispatch_frozen"]
        assert [
            e["accepted_rev"] for e in c.events(run) if e["type"] == "control.accepted"
        ] == [1]
        with pytest.raises(CoordinatorError):
            c.submit(run, command("u3", "revise", text="不同操作"))
        with pytest.raises(CoordinatorError) as retry:
            c.observe(c.snapshot(run), observation())
        assert retry.value.code == "CONTROL_FAILED"
        assert c.create(CREATE)["accepted_rev"] == 1
        assert c.snapshot(run)["dispatch_frozen"]
    with Coordinator(tmp_path) as c:
        with pytest.raises(CoordinatorError):
            c.planning_snapshot(run)
        assert c.submit(run, amendment)["accepted_rev"] == 2
        new = c.planning_snapshot(run)
        assert c.install(new, {}, [node()])["type"] == "plan.installed"


@pytest.mark.parametrize(
    "bad",
    [
        {"foo": "x"},
        {"client_event_id": None},
        {"observed_seq": True},
        {"kind": "create"},
        {"text": ""},
        {"text": ["n"]},
        {"observed_seq": -1},
        {"kind": "pause", "text": "x"},
    ],
)
def test_invalid_control_never_accepted(tmp_path, bad):
    with Coordinator(tmp_path) as c:
        run = c.create(CREATE)["run_id"]
        with pytest.raises(CoordinatorError) as error:
            c.submit(run, {**command("key", "revise", text="x"), **bad})
        assert error.value.status_code == 422
        assert c.snapshot(run)["seq"] == 1


def test_t09_stop_between_planning_and_handoff_is_irreversible(tmp_path):
    sent = []
    with Coordinator(tmp_path) as c:
        run = begin(c, node(), node("b"))
        attempt = c.dispatch(c.issue(run, "a"), sent.append)["attempt_id"]
        pending = c.issue(run, "b")
        c.submit(run, command("u2", "revise", text="加入 Intel"))
        old = c.planning_snapshot(run)
        stop = c.submit(run, command("stop", "stop"))
        assert stop["status"] == "STOPPED"
        assert not any(e["type"] == "control.quiesced" for e in c.events(run))
        assert c.install(old, {}, [node()])["reason"] == "STALE_PLAN"
        assert c.dispatch(pending, sent.append)["type"] == "dispatch.denied"
        assert c.verified(run, attempt, {"a": 1})["type"] == "tool.verified"
        assert c.complete(run, attempt, {"a": 1})["type"] == "result.quarantined"
        with pytest.raises(CoordinatorError):
            c.quiesce(run, keys_released=False)
        quiesced = c.quiesce(run, keys_released=True)
        assert (
            quiesced["type"] == "control.quiesced"
            and quiesced["seq"] > stop["accepted_seq"]
        )
        assert not quiesced["inflight_external"]
    with Coordinator(tmp_path) as c:
        assert c.snapshot(run)["status"] == "STOPPED"
        assert not c.snapshot(run)["bindings"] and c.snapshot(run)["head_id"] is None
        assert c.dispatch(pending, sent.append)["type"] == "dispatch.denied"
        assert len(sent) == 1 and sent[0]["attempt_id"] == attempt
        with pytest.raises(CoordinatorError) as error:
            c.submit(run, command("resume", "resume"), observation=observation())
        assert error.value.status_code == 409
        assert c.submit(run, command("stop", "stop")) == stop


def test_permits_cannot_be_rewritten_replayed_or_split_by_nested_control(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, node(), node("b"))
        permit = c.issue(run, "a")
        deliveries = []

        def handoff(envelope):
            with pytest.raises(RuntimeError, match="重入"):
                c.submit(run, command("interrupt", "stop"))
            deliveries.append(envelope)

        assert (
            c.dispatch({**permit, "node_id": "b"}, handoff)["reason"]
            == "INVALID_PERMIT"
        )
        sent = c.dispatch(permit, handoff)
        assert sent["type"] == "tool.sent" and sent["permit_epoch"] == permit["epoch"]
        assert c.dispatch(permit, handoff)["type"] == "dispatch.denied"
        assert (
            len(deliveries) == 1 and deliveries[0]["attempt_id"] == sent["attempt_id"]
        )
        assert all(e.get("kind") != "stop" for e in c.events(run))


def test_slots_held_until_explicit_cancellation_or_completion(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, *[node(name) for name in "abcd"])
        sent = []
        attempts = [
            c.dispatch(c.issue(run, name), sent.append)["attempt_id"] for name in "abc"
        ]
        queued = c.issue(run, "d")
        c.request_cancel(run, attempts[0])
        assert c.dispatch(queued, sent.append)["reason"] == "READ_LIMIT"
        c.cancelled(run, attempts[0])
        assert c.dispatch(queued, sent.append)["type"] == "tool.sent"
        assert [item["resource"] for item in sent] == list("abcd")
        assert len(c.snapshot(run)["inflight"]) == 3


@pytest.mark.parametrize("late_first", [True, False])
def test_only_fresh_verified_reads_survive_a_revision(tmp_path, late_first):
    with Coordinator(tmp_path) as c:
        run = begin(c, node(), node("drop"), node("rebuilt"))
        sent = []
        for name in ("a", "drop", "rebuilt"):
            c.dispatch(c.issue(run, name), sent.append)
        c.submit(run, command("u2", "revise", text="删掉两个对象"))
        c.submit(run, command("u3", "revise", text="重新添加一个"))
        latest = c.planning_snapshot(run)
        if not late_first:
            c.install(latest, {}, [node(), node("rebuilt", generation=2)])
        for envelope in sent:
            attempt = envelope["attempt_id"]
            result = {"source": envelope["resource"]}
            c.verified(run, attempt, result)
            outcome = c.complete(run, attempt, result)
            if late_first or envelope["resource"] != "a":
                assert outcome["type"] == "result.quarantined"
            assert c.complete(run, attempt, result) == outcome
        if late_first:
            assert not c.snapshot(run)["bindings"]
            c.install(latest, {}, [node(), node("rebuilt", generation=2)])
        end = c.snapshot(run)
        assert set(end["bindings"]) == {"a"} and end["bindings"]["a"]["value"] == {
            "source": "a"
        }
        adopted = [e for e in c.events(run) if e["type"] == "result.adopted"]
        assert [(e["attempt_id"], e["generation"], e["version"]) for e in adopted] == [
            (sent[0]["attempt_id"], 1, "1")
        ]
        assert adopted[0]["adopted_into"] == 2 and adopted[0]["permit_epoch"] == 1
        assert [e["sources"] for e in c.events(run) if e["type"] == "sources.active"][
            -1
        ] == {"a": "1"}
        c.submit(run, command("u4", "revise", text="保持 a"))
        c.install(c.planning_snapshot(run), {}, [node()])
        assert c.snapshot(run)["bindings"] == end["bindings"]
        assert sum(e["type"] == "result.adopted" for e in c.events(run)) == 1


def test_verified_body_and_current_versions_required_for_binding(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, node(), node("b"))
        a, b = [
            c.dispatch(c.issue(run, name), lambda e: None)["attempt_id"]
            for name in "ab"
        ]
        c.verified(run, a, 1)
        assert c.complete(run, b, 2)["reason"] == "UNVERIFIED"
        c.submit(run, command("u2", "revise", text="修改来源"))
        c.install(c.planning_snapshot(run), {}, [node(version="2"), node("b")])
        assert c.complete(run, a, 1)["type"] == "result.quarantined"
        assert not c.snapshot(run)["bindings"]


def test_conflicting_callback_freezes_without_replacing_first_result(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, node())
        attempt = c.dispatch(c.issue(run, "a"), lambda e: None)["attempt_id"]
        c.verified(run, attempt, 10)
        assert c.complete(run, attempt, 10)["type"] == "result.adopted"
        assert c.complete(run, attempt, 11)["reason"] == "RESULT_CONFLICT"
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert not c.snapshot(run)["bindings"]
        assert len(c.snapshot(run)["conflicts"]) == 1
        c.submit(run, command("u2", "revise", text="再加一家公司"))
        assert c.snapshot(run)["status"] == "WAITING_USER"
        with pytest.raises(CoordinatorError):
            c.submit(run, command("resume", "resume"), observation=observation())
    with Coordinator(tmp_path) as c:
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert c.snapshot(run)["conflicts"][0]["reason"] == "RESULT_CONFLICT"


def test_deadline_expires_after_reservation_before_transport(tmp_path):
    now = [0]

    def checkpoint(point):
        if point == "dispatch.before_handoff":
            now[0] = 20

    with Coordinator(tmp_path, clock=lambda: now[0], checkpoint=checkpoint) as c:
        run = begin(c, node())
        delivered = []
        denied = c.dispatch(c.issue(run, "a", deadline_ns=10), delivered.append)
        assert denied["type"] == "dispatch.denied" and denied["reason"] == "EXPIRED"
        assert not delivered and not c.snapshot(run)["inflight"]
        assert not any(e["type"] == "tool.sent" for e in c.events(run))
        assert c.dispatch(c.issue(run, "a"), delivered.append)["type"] == "tool.sent"


def test_failure_is_guarded_by_current_version_and_persists(tmp_path):
    with Coordinator(tmp_path) as c:
        run = c.create(CREATE)["run_id"]
        old = c.planning_snapshot(run)
        c.install(old, {}, [node()])
        obsolete = c.issue(run, "a")
        c.submit(run, command("u2", "revise", text="新目标"))
        latest = c.planning_snapshot(run)
        assert c.fail(old, "OLD_TIMEOUT")["type"] == "failure.denied"
        c.install(latest, {}, [node()])
        assert c.fail(obsolete, "OLD_FAILURE")["type"] == "failure.denied"
        assert c.snapshot(run)["status"] == "RUNNING"
        active = c.issue(run, "a")
        event = c.fail(active, "BUDGET_EXHAUSTED")
        assert event["type"] == "run.failed" and event["reason"] == "BUDGET_EXHAUSTED"
        assert not event["pending_writes"] and not event["conflicts"]
        assert (
            c.dispatch(active, lambda _: pytest.fail("must be frozen"))["type"]
            == "dispatch.denied"
        )
    with Coordinator(tmp_path) as c:
        assert c.snapshot(run)["status"] == "FAILED"
        assert c.snapshot(run)["freeze_reason"] == "BUDGET_EXHAUSTED"
        with pytest.raises(CoordinatorError):
            c.submit(run, command("u3", "revise", text="不可继续"))


def test_observed_resource_change_invalidates_old_planner_and_old_permits(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, node(), observation=observation())
        old = c.snapshot(run)
        permit = c.issue(run, "a")
        updated = {**observation(), "resource_versions": {"a": "2"}}
        c.observe(old, updated)
        assert (
            c.dispatch(permit, lambda _: pytest.fail("stale"))["reason"]
            == "STALE_EPOCH"
        )
        current = c.planning_snapshot(run)
        assert c.install(current, {}, [node()])["reason"] == "RESOURCE_CHANGED"
        assert c.observe(old, observation())["reason"] == "STALE_OBSERVATION"
        c.install(current, {}, [node(version="2")])
        assert c.snapshot(run)["observation"] == updated


def test_plan_cannot_resurrect_same_generation_after_removal(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, node())
        c.submit(run, command("u2", "revise", text="撤回"))
        c.install(c.planning_snapshot(run), {}, [])
        c.submit(run, command("u3", "revise", text="重新添加"))
        request = c.planning_snapshot(run)
        assert c.install(request, {}, [node()])["reason"] == "STALE_GENERATION"
        assert c.install(request, {}, [node(generation=2)])["type"] == "plan.installed"


def test_held_verifier_cannot_delay_stop_or_publish_late(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    started, release = Event(), Event()

    def verify(raw):
        started.set()
        return release.wait(5) and raw == b"draft"

    with Coordinator(tmp_path) as c, ThreadPoolExecutor(2) as pool:
        run = begin(
            c, node("pub", effect_class="publish", read_set={}, write_set=["head"])
        )
        permit = c.issue(run, "pub")
        staged = pool.submit(
            c.stage,
            permit,
            b"draft",
            {"sources": {}, "members": [], "reasons": {}},
            verify=verify,
        )
        assert started.wait(3)
        try:
            assert (
                pool.submit(c.submit, run, command("stop", "stop")).result(2)["status"]
                == "STOPPED"
            )
        finally:
            release.set()
        draft = staged.result(2)
        assert c.publish(permit, draft)["type"] == "publication.denied"
        assert c.publications(run) == []


def test_checkpoint_records_last_precommit_sample_and_only_one_writer(tmp_path):
    now = [1]

    def advance(name):
        if name == "control.before_commit":
            now[0] += 10

    with Coordinator(tmp_path, clock=lambda: now[0], checkpoint=advance) as c:
        with pytest.raises(BlockingIOError):
            Coordinator(tmp_path)
        run = c.create(CREATE)["run_id"]
        (event,) = c.events(run)
        assert event["t_accept"] == 11 and event["t_in"] == 1


def test_failed_recovery_releases_writer_and_rolls_back(tmp_path):
    with Coordinator(tmp_path) as c:
        run = c.create(CREATE)["run_id"]

    def broken_clock():
        raise OSError("clock unavailable")

    with pytest.raises(OSError, match="clock unavailable"):
        Coordinator(tmp_path, clock=broken_clock)
    with Coordinator(tmp_path) as reopened:
        assert reopened.snapshot(run)["epoch"] == 2
        assert [e["type"] for e in reopened.events(run)] == [
            "control.accepted",
            "run.recovered",
        ]


def test_verified_snapshot_distinguishes_cached_and_outstanding_work(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, node(), node("b"))
        sent = []
        for key in ["a", "b"]:
            attempt = c.dispatch(c.issue(run, key), sent.append)["attempt_id"]
            c.verified(run, attempt, {"data": key})
        c.complete(run, sent[0]["attempt_id"], {"data": "a"})
        c.submit(run, command("u2", "revise", text="再加一家"))
        state = c.snapshot(run)
        assert not state["bindings"]
        assert set(state["verified_bindings"]) == {"a"}
        assert state["verified_bindings"]["a"]["attempt_id"] == sent[0]["attempt_id"]
        assert state["inflight"][0]["attempt_id"] == sent[1]["attempt_id"]
        assert state["inflight"][0]["verified_digest"]


def test_model_telemetry_cannot_forge_business_events(tmp_path):
    with Coordinator(tmp_path) as c:
        run = c.create(CREATE)["run_id"]
        request = c.planning_snapshot(run)
        event = c.record(
            run,
            "model.completed",
            request_id=request["request_id"],
            model="offline",
            prompt_hash="hash",
            strategy="patch",
            validation_errors=[],
            fallback=False,
        )
        assert event == c.events(run)[-1] and event["model"] == "offline"
        for kind, fields in [
            ("publication", {}),
            ("control.accepted", {}),
            ("model.completed", {"epoch": 8}),
            ("model.completed", {"reasoning": "private"}),
        ]:
            with pytest.raises(CoordinatorError):
                c.record(run, kind, **fields)
        assert c.snapshot(run)["seq"] == event["seq"]


@pytest.mark.parametrize("action", ["fail", "observe"])
@pytest.mark.parametrize("kind", ["timed_out", "cancelled", "deadline", "completed"])
def test_inactive_permit_cannot_change_a_same_epoch_run(tmp_path, kind, action):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    now = [1]
    with (
        Coordinator(tmp_path, clock=lambda: now[0]) as c,
        ThreadPoolExecutor(1) as worker,
    ):
        run = begin(c, node())
        stale = c.issue(run, "a", deadline_ns=10)
        ready, release = Barrier(2, timeout=5), Barrier(2, timeout=5)

        def delayed():
            ready.wait()
            release.wait()
            if action == "fail":
                return c.fail(stale, "LATE_ERROR")
            return c.observe(stale, observation("old", "late", "old focus"))

        late = worker.submit(delayed)
        ready.wait()
        sent = c.dispatch(stale, lambda e: None)
        if kind == "deadline":
            now[0] = 10
        else:
            if kind != "completed":
                c.cancelled(run, sent["attempt_id"], timed_out=kind == "timed_out")
                sent = c.dispatch(c.issue(run, "a"), lambda e: None)
            c.verified(run, sent["attempt_id"], 42)
            c.complete(run, sent["attempt_id"], 42)
        before = c.snapshot(run)
        release.wait()
        assert late.result()["type"] == (
            "failure.denied" if action == "fail" else "observation.denied"
        )
        after = c.snapshot(run)
        assert before["epoch"] == after["epoch"] == 1 and after["status"] == "RUNNING"
        assert (
            before["bindings"] == after["bindings"]
            and before["observation"] == after["observation"]
        )


@pytest.mark.parametrize("action", ["fail", "observe"])
@pytest.mark.parametrize("completed", [False, True])
def test_superseded_unused_permit_is_not_authority(tmp_path, action, completed):
    with Coordinator(tmp_path) as c:
        run = begin(c, node())
        unused = c.issue(run, "a")
        sent = c.dispatch(c.issue(run, "a"), lambda e: None)
        assert (
            c.dispatch(unused, lambda _: pytest.fail("duplicate"))["reason"]
            == "IN_FLIGHT"
        )
        if completed:
            c.verified(run, sent["attempt_id"], 42)
            c.complete(run, sent["attempt_id"], 42)
            assert (
                c.dispatch(unused, lambda _: pytest.fail("duplicate"))["reason"]
                == "ALREADY_BOUND"
            )
        first = c.snapshot(run)
        if action == "fail":
            assert c.fail(unused, "late")["type"] == "failure.denied"
        else:
            assert c.observe(unused, observation())["type"] == "observation.denied"
        after = c.snapshot(run)
        assert after["status"] == "RUNNING" and after["epoch"] == first["epoch"]
        assert (
            after["bindings"] == first["bindings"]
            and after["inflight"] == first["inflight"]
        )


@pytest.mark.parametrize("kind", ["pending", "publish", "snapshot", "read_limit"])
def test_authorized_failure_paths_remain_available(tmp_path, kind):
    with Coordinator(tmp_path) as c:
        run = begin(
            c,
            *[node(k) for k in "abcd"],
            node("pub", effect_class="publish", read_set={}, write_set=["head"]),
        )
        if kind == "snapshot":
            context = c.snapshot(run)
        elif kind == "publish":
            context = c.issue(run, "pub")
        elif kind == "pending":
            context = c.issue(run, "a")
            c.dispatch(context, lambda e: None)
        else:
            for name in "abc":
                c.dispatch(c.issue(run, name), lambda e: None)
            context = c.issue(run, "d")
            assert c.dispatch(context, lambda e: None)["reason"] == "READ_LIMIT"
        assert c.fail(context, "unrecoverable")["type"] == "run.failed"


@pytest.mark.parametrize("received_at", [199, 200, 201])
def test_compute_permit_expires_at_commit_and_cannot_be_reused(tmp_path, received_at):
    now = 100
    with Coordinator(tmp_path, clock=lambda: now) as c:
        calc = node("mean", effect_class="compute", read_set={})
        run = begin(c, calc)
        sent = c.dispatch(c.issue(run, "mean", deadline_ns=200), lambda _: None)
        now = received_at
        decision = c.complete(run, sent["attempt_id"], 105)
        timely = now < 200
        assert decision["reason"] == ("MATCH" if timely else "RUN_TIMEOUT")
        assert decision["type"] == ("node.adopted" if timely else "node.quarantined")
        assert ("mean" in c.snapshot(run)["bindings"]) is timely
        c.submit(run, command("u2", "revise", text="保持汇总不变"))
        c.install(c.planning_snapshot(run), {}, [calc])
        assert ("mean" in c.snapshot(run)["bindings"]) is timely


def test_prepared_creation_isolated_from_mutation_and_concurrent_replay(tmp_path):
    with Coordinator(tmp_path) as c:
        request = dict(CREATE)
        prepared = c.prepare_create(request)
        request["goal_text"] = "changed after validation"
        assert prepared.receipt() is None
        first = c.create(CREATE)
        assert prepared.receipt() == first
        assert prepared.register(observation=None, attachment=None) == first
        assert len(c.events(first["run_id"])) == 1


def test_restart_retires_stopped_reads_only_once(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, node())
        sent = c.dispatch(c.issue(run, "a"), lambda _: None)
        c.submit(run, command("halt", "stop"))

    with Coordinator(tmp_path) as c:
        events = c.events(run)
        assert events[-1]["type"] == "cancel.completed"
        assert events[-1]["attempt_id"] == sent["attempt_id"]
        assert c.snapshot(run)["inflight"] == []

    with Coordinator(tmp_path) as c:
        assert c.events(run) == events
