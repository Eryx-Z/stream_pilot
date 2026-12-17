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


def test_unreachable_operation_log_still_reads_current_user_value(tmp_path):
    from streampilot.execution.operations import LocalService

    with LocalService(tmp_path / "service") as service, Coordinator(tmp_path) as c:
        service.seed("field", "old")
        run = begin(c, write())
        c.dispatch(c.issue(run, "save"), service.send)
        service.edit("field", "hand edit")

        class LookupTimeout:
            def lookup(self, operation_id):
                raise TimeoutError

            def read(self, target):
                return service.read(target)

        assert c.reconcile(run, "save", LookupTimeout())["reason"] == "USER_EDIT"
        (item,) = c.snapshot(run)["conflicts"]
        assert item["current"] == "hand edit"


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
        c.submit(run, command("stop", "stop"))
        (residual,) = [e for e in c.events(run) if e["type"] == "effect.residual"]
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
