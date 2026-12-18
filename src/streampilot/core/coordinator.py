"""Synchronous serialization points for async workers and control callers."""

import time
from collections.abc import Callable
from contextlib import AbstractContextManager
from pathlib import Path
from threading import Lock
from typing import Self

from streampilot.execution.operations import Readback

from . import actions, conflicts, control, effects, plans, publication, results
from .journal import CoordinatorError, Journal, digest


class Coordinator:
    def __init__(
        self,
        root: Path,
        *,
        clock: Callable[[], int] = time.monotonic_ns,
        clock_id: str | None = None,
        checkpoint: Callable[[str], None] | None = None,
    ):
        self._j = Journal(Path(root), clock, clock_id, checkpoint)
        self._environment = Lock()
        try:
            control.recover(self._j)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        self._j.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def create(self, request: dict, *, observation: dict | None = None) -> dict:
        return control.accept(self._j, None, request, observation)

    def submit(
        self, run_id: str, command: dict, *, observation: dict | None = None
    ) -> dict:
        return control.accept(self._j, run_id, command, observation)

    def events(self, run_id: str, after_seq: int = 0) -> list[dict]:
        return self._j.events(run_id, after_seq)

    def run_ids(self) -> list[str]:
        """Local startup inventory. The public client can only address known runs."""
        with self._j.gate():
            return [
                row[0]
                for row in self._j.db.execute("SELECT run_id FROM runs ORDER BY rowid")
            ]

    def snapshot(self, run_id: str) -> dict:
        j = self._j
        with j.gate():
            run = j.run(run_id)
            if run_id in j.faults:
                run["freeze_reason"] = "CONTROL_FAILED"
            verified = actions.bound(j, run)
            return {
                **run,
                "dispatch_frozen": run["status"] != "RUNNING" or run_id in j.faults,
                "bindings": verified if actions.active(j, run) else {},
                "verified_bindings": verified,
                "conflicts": conflicts.pending(j, run),
                "operations": effects.operations(j, run),
                "pending_writes": effects.pending(j, run),
                "inflight": actions.inflight(j, run),
                **plans.current(j, run),
            }

    def planning_snapshot(self, run_id: str) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            return plans.request(j, j.run(run_id))

    def install(
        self,
        snapshot: dict,
        goal: dict,
        nodes: list[dict],
        *,
        metadata: dict | None = None,
        retain_reads: bool = False,
    ) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            return plans.install(j, snapshot, goal, nodes, metadata or {}, retain_reads)

    def issue(
        self, run_id: str, node_id: str, *, deadline_ns: int | None = None
    ) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            return actions.issue(j, j.run(run_id), node_id, deadline_ns)

    def dispatch(
        self,
        permit: dict,
        handoff: Callable[[dict], object],
        *,
        reservation_expired: bool = False,
    ) -> dict:
        return actions.dispatch(
            self._j, permit, handoff, reservation_expired=reservation_expired
        )

    def verified(self, run_id: str, attempt_id: str, result: object) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            return results.verified(j, j.run(run_id), attempt_id, result)

    def complete(
        self,
        run_id: str,
        attempt_id: str,
        result: object,
        *,
        delivery_expired: bool = False,
    ) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            return results.complete(
                j, j.run(run_id), attempt_id, result, delivery_expired
            )

    def request_cancel(self, run_id: str, attempt_id: str) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            return actions.cancel(j, j.run(run_id), attempt_id, "CANCELLING")

    def cancelled(
        self,
        run_id: str,
        attempt_id: str,
        *,
        timed_out: bool = False,
        timeout: actions.ReadTimeout | None = None,
    ) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            return actions.cancel(
                j,
                j.run(run_id),
                attempt_id,
                "TIMED_OUT" if timed_out else "CANCELLED",
                timeout,
            )

    def quiesce(self, run_id: str, *, keys_released: bool) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            run = j.run(run_id)
            if run["status"] != "STOPPED" or keys_released is not True:
                raise CoordinatorError(
                    409, "NOT_QUIESCENT", "尚未停止或按键尚未释放", run
                )
            pending = [
                a["attempt_id"]
                for a in actions.inflight(j, run)
                if a["effect_class"] != "compute"
            ]
            return j.emit(
                run,
                "control.quiesced",
                inflight_external=pending,
                keys_released=True,
                t_quiesced=j.clock(),
            )

    def wait_for_user(
        self, snapshot: dict, reason: str, *, question: str | None = None
    ) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            run = j.run(snapshot["run_id"])
            request_id = snapshot.get("request_id")
            if not isinstance(request_id, str) or not plans.matches(j, run, snapshot):
                # Attribute stale clarifications only to a genuine frozen request.
                # A malformed snapshot cannot supply its own revision evidence.
                known = (
                    isinstance(request_id, str)
                    and j.db.execute(
                        """SELECT 1 FROM requests
                    WHERE run_id=? AND request_id=? AND snapshot_hash=?""",
                        (run["run_id"], request_id, digest(snapshot)),
                    ).fetchone()
                )
                return j.emit(
                    run,
                    "plan.rejected",
                    reason="STALE_PLAN",
                    request_id=request_id if known else None,
                    base_version=snapshot["plan_version"] if known else None,
                    through_rev=snapshot["accepted_rev"] if known else None,
                    request_epoch=snapshot["epoch"] if known else None,
                )
            return conflicts.block(
                j,
                run,
                reason,
                "goal",
                str(run["accepted_rev"]),
                before=snapshot["goal"],
                current=snapshot["revisions"],
                proposed=question,
            )

    def stage(
        self,
        permit: dict,
        content: bytes,
        provenance: dict,
        *,
        verify: Callable[[bytes], bool],
    ) -> dict:
        return publication.stage(self._j, permit, content, provenance, verify)

    def environment_change(self) -> AbstractContextManager:
        """Serialize a trusted source change and its observation with the final head CAS."""
        return self._environment

    def publish(self, permit: dict, draft: dict, *, final: bool = True) -> dict:
        return publication.publish(self._j, permit, draft, final, self._environment)

    def publications(self, run_id: str) -> list[dict]:
        with self._j.gate():
            return publication.history(self._j, run_id)

    def read_published(self, run_id: str, head_id: str) -> bytes:
        return publication.read(self._j, run_id, head_id)

    def artifact_root(self, run_id: str) -> Path:
        """For the local observer only. The user API accepts published head IDs."""
        with self._j.gate():
            self._j.run(run_id)
            return publication.root(self._j, run_id)

    def reconcile(self, run_id: str, operation_id: str, service: Readback) -> dict:
        return effects.reconcile(self._j, run_id, operation_id, service)

    def fail(self, snapshot: dict, reason: str) -> dict:
        j = self._j
        with j.gate(), j.transaction():
            return control.fail(j, snapshot, reason)

    def observe(self, snapshot: dict, observation: dict) -> dict:
        return control.observe(self._j, snapshot, observation)

    def record(self, run_id: str, event_type: str, **fields) -> dict:
        """Append sanitized metrics. No authority or business event is injectable."""
        allowed = {
            "request_id",
            "call_id",
            "attempt_id",
            "completion_id",
            "artifact_digest",
            "first_token_ns",
            "started_ns",
            "invoked_ns",
            "returned_ns",
            "deadline_ns",
            "deadline_error",
            "run_timeout_phase",
            "completed_ns",
            "delivered_ns",
            "structured_ns",
            "delivery_wait_ns",
            "base_version",
            "through_rev",
            "request_epoch",
            "model",
            "prompt_hash",
            "wire_hash",
            "wire_sends",
            "wire_body_sha256",
            "reservation_id",
            "reserved_usd",
            "strategy",
            "validation_errors",
            "fallback",
            "provider",
            "model_id",
            "revision",
            "token_usage",
            "price_version",
            "elapsed_ms",
            "queue_ms",
            "cached_tokens",
            "retry_index",
            "cost",
            "cost_usd",
            "error_code",
            "node_id",
            "generation",
            "input_hash",
            "reason_code",
            "count",
        }
        if (
            not event_type.startswith(("model.", "graph.", "budget.", "planner."))
            or fields.keys() - allowed
        ):
            raise CoordinatorError(
                422, "INVALID_METRIC", "无效的观测指标", {"run_id": run_id}
            )
        j = self._j
        with j.gate(), j.transaction():
            return j.emit(j.run(run_id), event_type, **fields)
