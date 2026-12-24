"""Crash cuts through a real transport boundary and immutable file publication."""

import multiprocessing as mp
import os

import pytest
from test_coordinator import CREATE, begin, command, node

from streampilot.core import Coordinator, CoordinatorError

PUBLISH = node("publish", effect_class="publish", read_set={}, write_set=["head"])
PROVENANCE = {"sources": {}, "members": [], "reasons": {}}


def stage(c, run, data):
    permit = c.issue(run, "publish")
    draft = c.stage(permit, data, PROVENANCE, verify=lambda actual: actual == data)
    return permit, draft


def test_t07_frozen_before_publication_and_planner_timeout(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, PUBLISH)
        permit, draft = stage(c, run, b"private")
        assert c.snapshot(run)["head_id"] is None
        assert "path" not in draft
        c.submit(run, command("u2", "revise", text="改变口径"))
        denied = c.publish(permit, draft)
        assert denied["reason"] == "STALE_EPOCH"
        assert not c.publications(run)
        timeout = c.wait_for_user(c.planning_snapshot(run), "MODEL_TIMEOUT")
        assert timeout["reason"] == "MODEL_TIMEOUT"
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert c.publish(permit, draft)["type"] == "publication.denied"
        assert not c.publications(run)
        with pytest.raises(CoordinatorError):
            c.read_published(run, draft["artifact_id"])


def _crash_publication(root, point):
    def checkpoint(name):
        if point == name:
            os._exit(67)

    with Coordinator(root, checkpoint=checkpoint) as c:
        run = begin(c, PUBLISH)
        permit, draft = stage(c, run, b"committed baseline")
        c.publish(permit, draft, final=False)
        point = point.removeprefix("new.")
        permit, draft = stage(c, run, b"new version")
        c.publish(permit, draft)


@pytest.mark.parametrize(
    ("checkpoint", "new"),
    [
        ("new.publication.staged", False),
        ("new.publication.before_commit", False),
        ("new.publication.after_commit", True),
    ],
)
def test_t17_process_crash_at_publication(tmp_path, checkpoint, new):
    process = mp.get_context("spawn").Process(
        target=_crash_publication, args=(tmp_path, checkpoint)
    )
    process.start()
    process.join(10)
    assert process.exitcode == 67
    with Coordinator(tmp_path) as c:
        run = c.create(CREATE)["run_id"]
        state = c.snapshot(run)
        assert state["status"] == ("SUCCEEDED" if new else "REPLANNING")
        publications = c.publications(run)
        assert len(publications) == 1 + new
        assert (
            c.read_published(run, publications[0]["head_id"]) == b"committed baseline"
        )
        assert c.read_published(run, state["head_id"]) == (
            b"new version" if new else b"committed baseline"
        )
        assert publications[-1]["head_id"] == state["head_id"]
        assert [p["seq"] for p in publications] == [
            e["seq"] for e in c.events(run) if e["type"] == "publication"
        ]
        other = c.create({**CREATE, "client_event_id": "other"})["run_id"]
        with pytest.raises(CoordinatorError) as error:
            c.read_published(other, state["head_id"])
        assert error.value.status_code == 404


def test_verification_proof_is_bound_to_actual_bytes_and_previous_head(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, PUBLISH)
        with pytest.raises(CoordinatorError, match="校验"):
            c.stage(c.issue(run, "publish"), b"x", PROVENANCE, verify=lambda _: False)
        permit, draft = stage(c, run, b"first")
        other, another = stage(c, run, b"second")
        assert c.publish(permit, another)["reason"] == "INVALID_PROOF"
        first = c.publish(permit, draft, final=False)
        assert first["type"] == "publication"
        assert c.publish(other, another)["reason"] == "HEAD_CONFLICT"
        permit, draft = stage(c, run, b"third")
        path = next(c.artifact_root(run).rglob(f"{draft['sha256']}/report.xlsx"))
        assert path.stat().st_mode & 0o777 == 0o400
        path.chmod(0o600)  # Deliberate corruption, outside the public read API.
        path.write_bytes(b"tampered")
        assert c.publish(permit, draft)["reason"] == "DIGEST_MISMATCH"
        assert len(c.publications(run)) == 1
        assert c.read_published(run, first["head_id"]) == b"first"
        with pytest.raises(CoordinatorError):
            c.read_published(run, "../../state.sqlite3")


def write(name="save", *, idempotent=True, body="saved"):
    return node(
        name,
        effect_class="write",
        read_set={"field": "1"},
        write_set=["field"],
        operation={
            "operation_id": name,
            "target": "field",
            "expected_etag": "1",
            "before": "old",
            "body": body,
            "idempotent": idempotent,
        },
    )


def test_t11_lost_receipt_is_looked_up_before_business_read(tmp_path):
    from streampilot.execution.operations import LocalService

    with (
        LocalService(tmp_path / "business.sqlite3") as service,
        Coordinator(tmp_path) as c,
    ):
        service.seed("field", "old")
        run = begin(c, write(), PUBLISH)
        permit = c.issue(run, "save")
        sent = c.dispatch(permit, service.send)
        assert (
            sent["type"] == "write.sent" and service.read("field")["value"] == "saved"
        )
        assert c.snapshot(run)["pending_writes"][0]["operation_id"] == "save"
        assert (
            c.dispatch(c.issue(run, "save"), service.send)["type"] == "dispatch.denied"
        )
        pub, draft = stage(c, run, b"answer")
        assert c.publish(pub, draft)["reason"] == "PENDING_WRITE"
        seen = []

        class Observer:
            def lookup(self, operation_id):
                seen.append(operation_id)
                return service.lookup(operation_id)

            def read(self, target):
                seen.append(target)
                return service.read(target)

        receipt = c.reconcile(run, "save", Observer())
        assert seen == ["save", "field"]
        assert receipt["receipt_state"] == "APPLIED"
        assert receipt["server_commit_id"] == service.commits()[0]["server_commit_id"]
        assert not c.snapshot(run)["pending_writes"]
        assert (
            c.dispatch(c.issue(run, "save"), service.send)["reason"]
            == "ALREADY_APPLIED"
        )
        assert c.publish(pub, draft)["type"] == "publication"
        assert len(service.commits()) == len(service.deliveries()) == 1


def _crash_after_send(root, point):
    from streampilot.execution.operations import LocalService

    def checkpoint(name):
        if point == name:
            os._exit(69)

    with (
        LocalService(root / "business.sqlite3") as service,
        Coordinator(root, checkpoint=checkpoint) as c,
    ):
        service.seed("field", "old")
        run = begin(c, write())
        c.dispatch(c.issue(run, "save"), service.send)


@pytest.mark.parametrize("point", ["dispatch.after_handoff", "dispatch.before_handoff"])
def test_t16_possible_delivery_is_durable_even_with_no_local_sent_record(
    tmp_path, point
):
    from streampilot.execution.operations import LocalService

    process = mp.get_context("spawn").Process(
        target=_crash_after_send, args=(tmp_path, point)
    )
    process.start()
    process.join(10)
    assert process.exitcode == 69
    with (
        LocalService(tmp_path / "business.sqlite3") as service,
        Coordinator(tmp_path) as c,
    ):
        run = c.create(CREATE)["run_id"]
        recovered = c.snapshot(run)
        assert recovered["epoch"] == 2 and recovered["dispatch_frozen"]
        assert recovered["pending_writes"][0]["state"] == "UNKNOWN"
        assert not any(e["type"] == "write.sent" for e in c.events(run))
        with pytest.raises(CoordinatorError):
            c.planning_snapshot(run)
        result = c.reconcile(run, "save", service)
        if point == "dispatch.after_handoff":
            assert result["receipt_state"] == "APPLIED"
            c.install(c.planning_snapshot(run), {}, [write()])
            assert (
                c.dispatch(c.issue(run, "save"), service.send)["reason"]
                == "ALREADY_APPLIED"
            )
            assert len(service.commits()) == len(service.deliveries()) == 1
        else:
            assert result["receipt_state"] == "UNKNOWN"
            assert c.snapshot(run)["status"] == "WAITING_USER"
            assert not service.commits() and not service.deliveries()


@pytest.mark.parametrize(
    "control,expected",
    [("pause", "PAUSED"), (None, "WAITING_USER"), ("stop", "STOPPED")],
)
def test_t12_unknown_receipt_with_user_edit_cannot_overwrite(
    tmp_path, control, expected
):
    from test_coordinator import observation

    from streampilot.execution.operations import LocalService

    with (
        LocalService(tmp_path / "service.sqlite3") as service,
        Coordinator(tmp_path) as c,
    ):
        service.seed("field", "old")
        run = begin(c, write())
        c.dispatch(c.issue(run, "save"), service.send)
        if control:
            c.submit(run, command("control", control))
        service.edit("field", "user value")

        class HiddenReceipt:
            def lookup(self, operation_id):
                return {"operation_id": operation_id, "state": "UNKNOWN"}

            def read(self, target):
                return service.read(target)

        result = c.reconcile(run, "save", HiddenReceipt())
        assert result["receipt_state"] == "CONFLICT" and result["reason"] == "USER_EDIT"
        assert c.snapshot(run)["status"] == expected
        (conflict,) = c.snapshot(run)["conflicts"]
        assert [conflict[k] for k in ("before", "current", "proposed")] == [
            "old",
            "user value",
            "saved",
        ]
        assert conflict["resource_version"] == "3"
        with pytest.raises(CoordinatorError):
            c.issue(run, "save")
        resolve = command(
            "resolve",
            "resolve",
            conflict_id=conflict["conflict_id"],
            resource_version="3",
            decision="keep_current",
        )
        with pytest.raises(CoordinatorError) as rejected:
            c.submit(run, {**resolve, "resource_version": "2"})
        assert rejected.value.status_code == 409
        if control != "stop":
            service.edit("field", "newer edit")
            c.reconcile(run, "save", service)
            with pytest.raises(CoordinatorError):
                c.submit(run, resolve)
            (latest,) = c.snapshot(run)["conflicts"]
            assert (
                latest["resource_version"] == "4" and latest["current"] == "newer edit"
            )
            c.submit(
                run,
                {
                    **resolve,
                    "resource_version": "4",
                    "conflict_id": latest["conflict_id"],
                },
            )
            assert c.snapshot(run)["status"] == expected
            assert not c.snapshot(run)["pending_writes"]
            c.submit(
                run,
                command("resume", "resume"),
                observation={**observation(), "resource_versions": {"field": "4"}},
            )
            assert (
                c.install(c.planning_snapshot(run), {}, [])["type"] == "plan.installed"
            )
            assert service.read("field")["value"] == "newer edit"
        else:
            assert service.read("field")["value"] == "user value"
        assert len(service.deliveries()) == len(service.commits()) == 1
    with Coordinator(tmp_path) as c:
        if control == "stop":
            assert (
                c.snapshot(run)["status"] == "STOPPED" and c.snapshot(run)["conflicts"]
            )


@pytest.mark.parametrize(
    "idempotent,retry_applied", [(True, True), (True, False), (False, False)]
)
def test_retry_requires_authoritative_absence_and_same_id_at_most_once(
    tmp_path, idempotent, retry_applied
):
    from streampilot.execution.operations import LocalService

    with (
        LocalService(tmp_path / "business.sqlite3") as service,
        Coordinator(tmp_path) as c,
    ):
        service.seed("field", "old")
        run = begin(c, write(idempotent=idempotent))
        old = c.dispatch(c.issue(run, "save"), service.handoff)
        assert (
            c.dispatch(c.issue(run, "save"), service.handoff)["reason"]
            == "RECONCILE_REQUIRED"
        )
        service.reject(old["attempt_id"])
        assert c.reconcile(run, "save", service)["receipt_state"] == "ABSENT"
        if idempotent:
            second = c.dispatch(c.issue(run, "save"), service.handoff)
            assert second["attempt_id"] != old["attempt_id"]
            assert second["operation_id"] == old["operation_id"]
            if retry_applied:
                service.apply(second["attempt_id"])
                assert c.reconcile(run, "save", service)["receipt_state"] == "APPLIED"
            else:
                service.reject(second["attempt_id"])
                assert c.reconcile(run, "save", service)["reason"] == "RETRY_UNSAFE"
        if retry_applied:
            assert (
                c.dispatch(c.issue(run, "save"), service.handoff)["type"]
                == "dispatch.denied"
            )
        else:
            assert c.snapshot(run)["status"] == "WAITING_USER"
        assert len(service.deliveries()) == 1 + idempotent
        assert len(service.commits()) == int(retry_applied)


@pytest.mark.parametrize(
    "extra", [{"target": "another-field"}, {"server_commit_id": "still-applied"}]
)
def test_contradictory_absence_cannot_authorize_a_retry(tmp_path, extra):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        sent = c.dispatch(c.issue(run, "save"), service.handoff)
        retry = c.issue(run, "save")

        class Contradictory:
            def lookup(self, operation_id):
                return {
                    "operation_id": operation_id,
                    "attempt_id": sent["attempt_id"],
                    "state": "ABSENT",
                    **extra,
                }

            def read(self, target):
                return service.read(target)

        result = c.reconcile(run, "save", Contradictory())
        assert result["reason"] == "RECEIPT_CONFLICT"
        assert c.snapshot(run)["inflight"][0]["attempt_id"] == sent["attempt_id"]
        assert not c.snapshot(run)["conflicts"][0]["choices"]
        assert c.dispatch(retry, service.handoff)["type"] == "dispatch.denied"
        assert len(service.deliveries()) == 1
        service.reject(sent["attempt_id"])
        assert c.reconcile(run, "save", service)["receipt_state"] == "ABSENT"
        assert not c.snapshot(run)["inflight"] and not c.snapshot(run)["conflicts"]


def test_stop_reports_a_pending_delivery_despite_user_edit(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service:
        service.seed("field", "old")
        with Coordinator(tmp_path) as c:
            run = begin(c, write())
            attempt = c.dispatch(c.issue(run, "save"), service.handoff)["attempt_id"]
            service.edit("field", "manual change")
            assert c.reconcile(run, "save", service)["reason"] == "USER_EDIT"
            assert not c.snapshot(run)["conflicts"][0]["choices"]
            assert service.deliveries()[0]["state"] == "PENDING"
            c.submit(run, command("stop", "stop"))
            receipt = c.quiesce(run, keys_released=True)
            assert receipt["inflight_external"] == [attempt]

        with Coordinator(tmp_path) as c:
            assert c.snapshot(run)["inflight"][0]["attempt_id"] == attempt
            service.apply(attempt)
            assert service.lookup("save")["state"] == "ABSENT"
            assert c.reconcile(run, "save", service)["reason"] == "USER_EDIT"
            assert not c.snapshot(run)["inflight"]
            assert c.snapshot(run)["status"] == "STOPPED"
            assert service.read("field")["value"] == "manual change"


def test_landing_after_stop_is_reported_as_residual_even_after_reopen(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service.sqlite3") as service:
        service.seed("field", "old")
        with Coordinator(tmp_path) as c:
            run = begin(c, write())
            sent = c.dispatch(c.issue(run, "save"), service.handoff)
            c.submit(run, command("stop", "stop"))
            assert c.quiesce(run, keys_released=True)["inflight_external"] == [
                sent["attempt_id"]
            ]
            assert c.reconcile(run, "save", service)["receipt_state"] == "UNKNOWN"
            assert c.snapshot(run)["status"] == "STOPPED"
        service.apply(sent["attempt_id"])
        with Coordinator(tmp_path) as c:
            actual = c.reconcile(run, "save", service)
            assert (
                actual["residual"]
                and actual["server_commit_id"]
                == service.commits()[0]["server_commit_id"]
            )
            assert c.snapshot(run)["status"] == "STOPPED"
            assert not c.snapshot(run)["pending_writes"]
            assert len(service.commits()) == len(service.deliveries()) == 1


def test_expired_write_after_reservation_can_be_safely_reissued(tmp_path):
    from streampilot.execution.operations import LocalService

    now = [0]

    def checkpoint(name):
        if name == "dispatch.before_handoff":
            now[0] = 20

    with (
        LocalService(tmp_path / "business.sqlite3") as service,
        Coordinator(tmp_path, clock=lambda: now[0], checkpoint=checkpoint) as c,
    ):
        service.seed("field", "old")
        run = begin(c, write(idempotent=False))
        denied = c.dispatch(c.issue(run, "save", deadline_ns=10), service.send)
        assert denied["reason"] == "EXPIRED"
        assert not c.snapshot(run)["pending_writes"] and not service.deliveries()
        assert c.dispatch(c.issue(run, "save"), service.send)["type"] == "write.sent"
        assert len(service.commits()) == 1


@pytest.mark.parametrize("landing", ["apply", "reject"])
def test_unknown_operation_requires_proof_before_resolution(tmp_path, landing):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        sent = c.dispatch(c.issue(run, "save"), service.handoff)
        assert c.reconcile(run, "save", service)["receipt_state"] == "UNKNOWN"
        (item,) = c.snapshot(run)["conflicts"]
        with pytest.raises(CoordinatorError) as error:
            c.submit(
                run,
                command(
                    "answer",
                    "resolve",
                    conflict_id=item["conflict_id"],
                    resource_version=item["resource_version"],
                    decision="keep_current",
                ),
            )
        assert error.value.code == "RECONCILE_REQUIRED"
        assert c.snapshot(run)["pending_writes"][0]["state"] == "UNKNOWN"
        getattr(service, landing)(sent["attempt_id"])
        final = c.reconcile(run, "save", service)
        assert final["receipt_state"] == ("APPLIED" if landing == "apply" else "ABSENT")
        assert (
            not c.snapshot(run)["conflicts"] and not c.snapshot(run)["pending_writes"]
        )
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert len(service.deliveries()) == 1


def test_withdrawal_after_delivery_is_checked_again_on_install(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        sent = c.dispatch(c.issue(run, "save"), service.handoff)
        c.submit(run, command("u2", "revise", text="撤回保存"))
        service.apply(sent["attempt_id"])
        c.reconcile(run, "save", service)
        c.install(c.planning_snapshot(run), {}, [])
        (residual,) = [e for e in c.events(run) if e["type"] == "effect.residual"]
        assert (
            residual["operation_id"] == "save"
            and residual["attempt_id"] == sent["attempt_id"]
        )
        assert residual["server_commit_id"] == service.commits()[0]["server_commit_id"]
        assert residual["permit_epoch"] == 1 and residual["epoch"] == 2
        assert len(service.deliveries()) == len(service.commits()) == 1


@pytest.mark.parametrize("missing", ["timeout", None, {}, {"state": "UNKNOWN"}])
def test_unreachable_operation_log_still_reads_current_user_value(tmp_path, missing):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        c.dispatch(c.issue(run, "save"), service.send)
        service.edit("field", "hand edit")

        class MissingReceipt:
            def lookup(self, operation_id):
                if missing == "timeout":
                    raise TimeoutError
                return missing

            def read(self, target):
                return service.read(target)

        assert c.reconcile(run, "save", MissingReceipt())["reason"] == "USER_EDIT"
        (item,) = c.snapshot(run)["conflicts"]
        assert item["current"] == "hand edit"
        assert not item["choices"]


def test_old_receipt_is_not_proof_after_a_plan_change(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write(), PUBLISH)
        c.dispatch(c.issue(run, "save"), service.send)
        c.reconcile(run, "save", service)
        c.submit(run, command("u2", "revise", text="维持原保存要求"))
        service.edit("field", "user edit")
        c.install(c.planning_snapshot(run), {}, [write(), PUBLISH])
        permit, draft = stage(c, run, b"answer")
        assert c.publish(permit, draft)["reason"] == "PENDING_WRITE"
        assert c.reconcile(run, "save", service)["reason"] == "USER_EDIT"
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert not c.publications(run) and len(service.commits()) == 1


def test_other_attempts_equal_value_receipt_cannot_authorize_publication(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write(), PUBLISH)
        c.dispatch(c.issue(run, "save"), service.send)

        class WrongAttempt:
            def lookup(self, operation_id):
                return {**service.lookup(operation_id), "attempt_id": "another"}

            def read(self, target):
                return service.read(target)

        assert c.reconcile(run, "save", WrongAttempt())["reason"] == "RECEIPT_CONFLICT"
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert not c.publications(run)


def test_failed_control_cannot_be_bypassed_by_ready_write_or_publication(tmp_path):
    from streampilot.execution.operations import LocalService

    enabled = [False]

    def fault(name):
        if enabled[0] and name == "control.before_commit":
            raise OSError("lost durable storage")

    with (
        LocalService(tmp_path / "service") as service,
        Coordinator(tmp_path, checkpoint=fault) as c,
    ):
        service.seed("field", "old")
        run = begin(c, write(), PUBLISH)
        permit = c.issue(run, "save")
        publication, draft = stage(c, run, b"x")
        enabled[0] = True
        with pytest.raises(CoordinatorError):
            c.submit(run, command("stop", "stop"))
        assert c.dispatch(permit, service.send)["reason"] == "STATE_CHANGED"
        assert c.publish(publication, draft)["reason"] == "STATE_CHANGED"
        assert not service.deliveries() and not c.publications(run)
        enabled[0] = False
        assert c.submit(run, command("stop", "stop"))["status"] == "STOPPED"


def test_publish_cannot_omit_a_planned_read_or_swap_source_version(tmp_path):
    with Coordinator(tmp_path) as c:
        run = begin(c, node(), PUBLISH)
        with pytest.raises(CoordinatorError):
            stage(c, run, b"empty answer")
        result = c.dispatch(c.issue(run, "a"), lambda _: None)
        attempt = result["attempt_id"]
        c.verified(run, attempt, 1)
        c.complete(run, attempt, 1)
        permit = c.issue(run, "publish")
        with pytest.raises(CoordinatorError):
            c.stage(
                permit,
                b"bad",
                {**PROVENANCE, "sources": {"field": {"a": "2"}}},
                verify=lambda _: True,
            )
        valid = {**PROVENANCE, "sources": {"field": {"a": "1"}}}
        draft = c.stage(permit, b"good", valid, verify=lambda _: True)
        assert c.publish(permit, draft)["type"] == "publication"
        assert c.publications(run)[0]["provenance"] == valid


def test_confirmed_service_commit_survives_inconsistent_later_lookup(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        sent = c.dispatch(c.issue(run, "save"), service.send)
        c.reconcile(run, "save", service)

        class Misleading:
            def lookup(self, operation_id):
                return {
                    "operation_id": operation_id,
                    "state": "ABSENT",
                    "attempt_id": sent["attempt_id"],
                }

            def read(self, target):
                return {"target": target, "etag": "1", "value": "old"}

        assert c.reconcile(run, "save", Misleading())["reason"] == "RECEIPT_CONFLICT"
        assert c.snapshot(run)["status"] == "WAITING_USER"
        receipt = c.submit(run, command("stop", "stop"))
        accepted, residual = c.events(run, receipt["accepted_seq"] - 1)
        assert residual["type"] == "effect.residual"
        assert residual["mono_ns"] == accepted["t_accept"] == accepted["mono_ns"]
        assert "t_accept" not in residual and "queue_ms" not in residual
        assert residual["server_commit_id"] == service.commits()[0]["server_commit_id"]


def test_confirmed_current_write_can_satisfy_explicit_publish_dependency(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write(), {**PUBLISH, "deps": ["save"]})
        c.dispatch(c.issue(run, "save"), service.send)
        with pytest.raises(CoordinatorError, match="上游"):
            c.issue(run, "publish")
        c.reconcile(run, "save", service)
        permit, draft = stage(c, run, b"verified")
        assert c.publish(permit, draft)["type"] == "publication"
        assert len(service.commits()) == 1


@pytest.mark.parametrize("landed", [True, False])
def test_old_readback_cannot_authorize_current_epoch(tmp_path, landed):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from streampilot.execution.operations import LocalService

    with (
        LocalService(tmp_path / "service") as service,
        Coordinator(tmp_path) as c,
        ThreadPoolExecutor(2) as pool,
    ):
        service.seed("field", "old")
        run = begin(c, write(), PUBLISH)
        sent = c.dispatch(c.issue(run, "save"), service.handoff)
        if landed:
            service.apply(sent["attempt_id"])
        else:
            service.reject(sent["attempt_id"])
        got_read, release = Event(), Event()

        class HeldReadback:
            def lookup(self, operation_id):
                return service.lookup(operation_id)

            def read(self, field):
                stale = service.read(field)
                got_read.set()
                assert release.wait(5)
                return stale

        slow = pool.submit(c.reconcile, run, "save", HeldReadback())
        assert got_read.wait(3)
        try:
            ack = pool.submit(
                c.submit, run, command("u2", "revise", text="保持保存要求")
            ).result(2)
            assert ack["epoch"] == 2
            service.edit("field", "changed by user")
        finally:
            release.set()
        event = slow.result(3)
        assert event["observed_epoch"] == 1 and event["epoch"] == 2
        assert event["receipt_state"] == ("APPLIED" if landed else "ABSENT")
        assert c.snapshot(run)["pending_writes"][0]["state"] == "RECHECK"
        with pytest.raises(CoordinatorError, match="对账"):
            c.planning_snapshot(run)
        assert c.reconcile(run, "save", service)["reason"] == "USER_EDIT"
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert service.read("field")["value"] == "changed by user"
        assert len(service.deliveries()) == 1 and not c.publications(run)


def _keep(item):
    return command(
        "裁决",
        "resolve",
        conflict_id=item["conflict_id"],
        resource_version=item["resource_version"],
        decision="keep_current",
    )


@pytest.mark.parametrize("same_value_edit", [False, True])
def test_service_lands_between_lookup_and_read(tmp_path, same_value_edit):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        sent = c.dispatch(c.issue(run, "save"), service.handoff)

        class Crossing:
            def lookup(self, operation_id):
                first = service.lookup(operation_id)
                service.apply(sent["attempt_id"])
                return first

            def read(self, target):
                return service.read(target)

        c.reconcile(run, "save", Crossing())
        assert c.snapshot(run)["pending_writes"]
        if same_value_edit:
            service.edit("field", "saved")
        proof = c.reconcile(run, "save", service)
        if same_value_edit:
            assert proof["reason"] == "USER_EDIT"
            (item,) = c.snapshot(run)["conflicts"]
            assert item["resource_version"] == "3"
        else:
            assert proof["receipt_state"] == "APPLIED"
            assert not c.snapshot(run)["conflicts"]
            assert c.snapshot(run)["operations"][0]["state"] == "APPLIED"
        assert len(service.deliveries()) == len(service.commits()) == 1


def test_old_attempt_absence_cannot_waive_an_unconfirmed_retry(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        first = c.dispatch(c.issue(run, "save"), service.handoff)
        service.reject(first["attempt_id"])
        c.reconcile(run, "save", service)
        old = service.lookup("save")
        retry = c.dispatch(c.issue(run, "save"), service.handoff)
        service.edit("field", "actual edit")

        class Stale:
            def lookup(self, key):
                return old

            def read(self, key):
                return service.read(key)

        c.reconcile(run, "save", Stale())
        (item,) = c.snapshot(run)["conflicts"]
        with pytest.raises(CoordinatorError) as err:
            c.submit(run, _keep(item))
        assert err.value.status_code == 409
        assert c.snapshot(run)["pending_writes"][0]["attempt_id"] == retry["attempt_id"]
        service.reject(retry["attempt_id"])
        assert c.reconcile(run, "save", service)["reason"] == "USER_EDIT"
        (fresh,) = c.snapshot(run)["conflicts"]
        assert fresh["current"] == "actual edit"
        c.submit(run, _keep(fresh))
        assert not c.snapshot(run)["pending_writes"]
        assert not service.commits()


def test_new_observation_invalidates_an_older_conflict_resolution(tmp_path):
    from test_coordinator import observation

    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        c.dispatch(c.issue(run, "save"), service.send)
        service.edit("field", "user edit")
        c.reconcile(run, "save", service)
        (old,) = c.snapshot(run)["conflicts"]
        service.edit("field", "newer user edit")
        updated = {
            **observation(),
            "resource_versions": {"field": service.read("field")["etag"]},
        }
        c.observe(c.snapshot(run), updated)
        with pytest.raises(CoordinatorError) as err:
            c.submit(run, _keep(old))
        assert err.value.code == "STALE_CONFLICT"
        assert c.snapshot(run)["pending_writes"]
        c.reconcile(run, "save", service)
        (fresh,) = c.snapshot(run)["conflicts"]
        assert fresh["current"] == "newer user edit"
        c.submit(run, _keep(fresh))
        assert not c.snapshot(run)["conflicts"]


@pytest.mark.parametrize("reopen", [False, True])
def test_failed_observation_freezes_until_reconfirmed_or_stopped(tmp_path, reopen):
    import sqlite3

    from test_coordinator import observation

    original = observation()
    fresh = observation("b", "用户新备注", "新窗口")
    c = Coordinator(tmp_path)
    try:
        run = begin(c, PUBLISH, observation=original)
        marker, draft = stage(c, run, b"obsolete")
        before = c.snapshot(run)
        with sqlite3.connect(tmp_path / "state.sqlite3") as fault:
            fault.execute("""CREATE TRIGGER reject_observation BEFORE INSERT ON events
                WHEN NEW.type='resource.observed' BEGIN SELECT RAISE(ABORT,'disk failed'); END""")
            with pytest.raises(CoordinatorError) as failure:
                c.observe(before, fresh)
            assert failure.value.status_code == 503
            fault.execute("DROP TRIGGER reject_observation")
        assert not any(e["type"] == "resource.observed" for e in c.events(run))
        if reopen:
            c.close()
            c = Coordinator(tmp_path)
        state = c.snapshot(run)
        assert state["dispatch_frozen"] and state["freeze_reason"] == "CONTROL_FAILED"
        assert c.publish(marker, draft)["type"] == "publication.denied"
        assert not c.publications(run)
        with pytest.raises(CoordinatorError):
            c.planning_snapshot(run)
        with pytest.raises(CoordinatorError):
            c.submit(run, command("u2", "revise", text="不能跳过观察"))
        with pytest.raises(CoordinatorError):
            c.observe(state, {"focus": "only"})
        with pytest.raises(CoordinatorError):
            c.observe(before, original)
        with pytest.raises(CoordinatorError):
            c.observe(c.snapshot(run), original)
        assert c.snapshot(run)["dispatch_frozen"]
        event = c.observe(c.snapshot(run), fresh)
        assert event["type"] == "resource.observed" and event["epoch"] > before["epoch"]
        assert c.planning_snapshot(run)["observation"] == fresh
        assert c.publish(marker, draft)["reason"] == "STALE_EPOCH"
        assert not c.publications(run)
    finally:
        c.close()


@pytest.mark.parametrize("failure_point", ["insert", "commit"])
@pytest.mark.parametrize("reopen", [False, True])
def test_rejected_observation_audit_failure_cannot_latch_stale_data(
    tmp_path, reopen, failure_point
):
    import sqlite3

    from test_coordinator import observation

    fresh = observation()
    c = Coordinator(tmp_path)
    try:
        run = begin(c, node(), observation=fresh)
        stale = c.issue(run, "a")
        first = c.dispatch(stale, lambda _: None)
        c.cancelled(run, first["attempt_id"], timed_out=True)
        retry = c.dispatch(c.issue(run, "a"), lambda _: None)
        c.verified(run, retry["attempt_id"], 42)
        c.complete(run, retry["attempt_id"], 42)
        before = c.snapshot(run)
        with sqlite3.connect(tmp_path / "state.sqlite3") as fault:
            if failure_point == "insert":
                statement = "SELECT RAISE(ABORT,'audit insert failed')"
            else:
                # An invalid deferred FK fails on COMMIT after the audit INSERT succeeded.
                fault.execute("""CREATE TABLE audit_fault (
                    missing TEXT REFERENCES runs(run_id) DEFERRABLE INITIALLY DEFERRED)""")
                statement = "INSERT INTO audit_fault VALUES('missing')"
            fault.execute(f"""CREATE TRIGGER reject_denial AFTER INSERT ON events
                WHEN NEW.type='observation.denied' BEGIN {statement}; END""")
            with pytest.raises(CoordinatorError) as error:
                c.observe(stale, observation("old", "obsolete", "old focus"))
            fault.execute("DROP TRIGGER reject_denial")
        assert error.value.status_code == 503 and error.value.code == "AUDIT_FAILED"
        assert c.snapshot(run) == before
        assert error.value.as_dict()["current_seq"] == before["seq"]
        if reopen:
            c.close()
            c = Coordinator(tmp_path)
            assert c.planning_snapshot(run)["observation"] == fresh
        event = c.observe(c.snapshot(run), fresh)
        assert event["type"] == "resource.observed" and not event["changed"]
        assert c.snapshot(run)["observation"] == fresh
        assert c.snapshot(run)["verified_bindings"] == before["verified_bindings"]
    finally:
        c.close()


def test_unreadable_permit_still_latches_an_unclassified_observation(tmp_path):
    import sqlite3

    from test_coordinator import observation

    with Coordinator(tmp_path) as c:
        run = begin(c, node(), observation=observation())
        current = c.issue(run, "a")
        changed = observation("b", "新备注", "新窗口")
        with sqlite3.connect(tmp_path / "state.sqlite3") as fault:
            # Make the authority lookup itself fail before the denial branch.
            fault.execute("ALTER TABLE permits RENAME TO unavailable")
            try:
                with pytest.raises(CoordinatorError) as error:
                    c.observe(current, changed)
            finally:
                fault.execute("ALTER TABLE unavailable RENAME TO permits")
        assert error.value.code == "CONTROL_FAILED"
        assert c.snapshot(run)["dispatch_frozen"]
        assert c.observe(c.snapshot(run), changed)["reconfirmed"]
        assert (
            c.dispatch(current, lambda _: pytest.fail("obsolete"))["reason"]
            == "STALE_EPOCH"
        )


@pytest.mark.parametrize(
    "before,actual", [(1, True), (False, 0), ({"flags": [0]}, {"flags": [False]})]
)
def test_t12_json_type_mismatch_rejects_before_mutation(tmp_path, before, actual):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "db") as service, Coordinator(tmp_path) as c:
        service.seed("field", actual)
        op = write()
        op["operation"]["before"] = before
        run = begin(c, op, PUBLISH)
        c.dispatch(c.issue(run, "save"), service.send)
        assert service.deliveries()[0]["state"] == "CONFLICT"
        assert not service.commits()
        assert service.read("field") == {
            "value": actual,
            "target": "field",
            "etag": "1",
        }
        assert c.reconcile(run, "save", service)["reason"] == "USER_EDIT"
        assert c.snapshot(run)["status"] == "WAITING_USER"


def test_t11_missing_readback_is_not_a_confirmed_null(tmp_path):
    from streampilot.execution.operations import LocalService

    class Partial(LocalService):
        def read(self, target):
            row = super().read(target)
            del row["value"]
            return row

    database = tmp_path / "db"
    with Partial(database) as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write(body=None), PUBLISH)
        c.dispatch(c.issue(run, "save"), service.send)
        permit, draft = stage(c, run, b"private")
        receipt = c.reconcile(run, "save", service)
        assert receipt["receipt_state"] == "UNKNOWN"
        assert receipt["after_hash"] is None
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert c.publish(permit, draft)["type"] == "publication.denied"
        assert not c.publications(run)
        with LocalService(database) as complete:
            full = c.reconcile(run, "save", complete)
            assert full["receipt_state"] == "APPLIED" and full["after_hash"]
            assert not c.snapshot(run)["pending_writes"]
            assert len(complete.commits()) == 1


@pytest.mark.parametrize(
    "field",
    ["etag", "server_commit_id", "receipt_etag", "missing_etag", "missing_hash"],
)
def test_t11_malformed_readback_version_cannot_confirm_or_abort_reconciliation(
    tmp_path, field
):
    from streampilot.execution.operations import LocalService

    class Partial(LocalService):
        def read(self, target):
            row = super().read(target)
            if field == "etag":
                row[field] = ["invalid"]
            return row

        def lookup(self, operation_id):
            row = super().lookup(operation_id)
            if field == "server_commit_id":
                row[field] = ["invalid"]
            elif field == "missing_etag":
                del row["etag"]
            elif field == "receipt_etag":
                row["etag"] = ["invalid"]
            elif field == "missing_hash":
                del row["before_hash"]
            return row

    database = tmp_path / "db"
    with LocalService(database) as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write(body=None), PUBLISH)
        c.dispatch(c.issue(run, "save"), service.send)
        with Partial(database) as incomplete:
            receipt = c.reconcile(run, "save", incomplete)
        assert receipt["receipt_state"] == "UNKNOWN"
        assert c.snapshot(run)["status"] == "WAITING_USER"
        assert not c.publications(run)
        assert c.reconcile(run, "save", service)["receipt_state"] == "APPLIED"
        assert not c.snapshot(run)["conflicts"]
        assert len(service.commits()) == 1


@pytest.mark.parametrize("off_loop", [False, True])
async def test_older_readback_cannot_replace_a_newer_commit(tmp_path, off_loop):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "db") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        c.dispatch(c.issue(run, "save"), service.send)

        class Superseded:
            def lookup(self, key):
                c.reconcile(run, key, service)
                return {"state": "UNKNOWN", "operation_id": key}

            read = service.read

        if off_loop:
            event = await c.reconcile_async(run, "save", Superseded())
        else:
            event = c.reconcile(run, "save", Superseded())
        assert event["reason"] == "STALE_READBACK"
        snapshot = c.snapshot(run)
        assert not snapshot["conflicts"] and not snapshot["pending_writes"]
        (op,) = snapshot["operations"]
        assert op["state"] == op["receipt"]["state"] == "APPLIED"
        assert op["confirmed_commit"] == service.commits()[0]["server_commit_id"]
