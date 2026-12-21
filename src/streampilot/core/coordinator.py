"""Synchronous serialization points for async workers and control callers."""

import sqlite3
import time
from collections.abc import Callable
from contextlib import AbstractContextManager, suppress
from pathlib import Path
from threading import Lock
from typing import Self

from streampilot.execution.operations import Readback

from . import actions, conflicts, control, effects, plans, publication, results
from .journal import CoordinatorError, Journal, digest, encode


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

    def prepare_serving(self) -> None:
        """Only the HTTP server uses these auxiliary records."""
        j = self._j
        with j.gate():
            j.db.executescript("""
                CREATE TABLE IF NOT EXISTS pending_attachments (
                    run_id TEXT PRIMARY KEY REFERENCES runs,
                    profile TEXT NOT NULL, replay_digest TEXT
                );
                CREATE TABLE IF NOT EXISTS control_times (
                    run_id TEXT, seq INTEGER, clock_id TEXT NOT NULL,
                    upper_ns INTEGER NOT NULL, PRIMARY KEY (run_id, seq),
                    FOREIGN KEY (run_id, seq) REFERENCES events
                );
            """)

    def pending_attachments(self) -> dict[str, control.Attachment]:
        """A trial may reopen an HTTP directory. Never add tables to trial stores."""
        j = self._j
        with j.gate():
            if not j.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pending_attachments'"
            ).fetchone():
                return {}
            return {
                run: control.Attachment(profile, replay)
                for run, profile, replay in j.db.execute(
                    "SELECT run_id,profile,replay_digest FROM pending_attachments"
                )
            }

    def finish_attachment(self, run_id: str, attachment: control.Attachment) -> bool:
        """Only an untouched creation can complete its first service binding."""
        j = self._j
        with j.gate(), j.transaction():
            if run_id in j.faults or j.run(run_id)["status"] != "REPLANNING":
                return False
            deleted = j.db.execute(
                """DELETE FROM pending_attachments
                   WHERE run_id=? AND profile=? AND replay_digest IS ?
                     AND NOT EXISTS (SELECT 1 FROM events WHERE run_id=?
                         AND seq>1 AND type!='run.recovered')""",
                (run_id, *attachment, run_id),
            )
            return deleted.rowcount == 1

    def record_accept_upper(self, receipt: dict, upper_ns: int) -> None:
        """A missing sample cannot undo a commit or prevent a confirmed stop."""
        j = self._j
        with j.gate(control=True), suppress(sqlite3.Error, OSError):
            j.db.execute(
                """INSERT OR IGNORE INTO control_times
                   SELECT run_id,seq,clock_id,? FROM events
                   WHERE run_id=? AND seq=? AND type='control.accepted'
                     AND clock_id=? AND mono_ns<=?""",
                (
                    upper_ns,
                    receipt["run_id"],
                    receipt["accepted_seq"],
                    j.clock_id,
                    upper_ns,
                ),
            )

    def accept_times(self, run_id: str, after_seq: int) -> dict[int, int]:
        j = self._j
        with j.gate():
            return dict(
                j.db.execute(
                    """SELECT seq,upper_ns FROM control_times JOIN events
                       USING(run_id,seq,clock_id) WHERE run_id=? AND seq>?""",
                    (run_id, after_seq),
                )
            )

    def receipt(self, run_id: str | None, command: dict) -> dict | None:
        return control.receipt(self._j, run_id, command)

    def create(
        self,
        request: dict,
        *,
        observation: dict | None = None,
        attachment: control.Attachment | None = None,
    ) -> dict:
        return self.prepare_create(request).register(
            observation=observation, attachment=attachment
        )

    def prepare_create(self, request: dict) -> control.Creation:
        return control.Creation(self._j, request)

    def initial_text(self, run_id: str) -> str:
        """The first instruction selects a continuation in a fixed replay."""
        with self._j.gate():
            self._j.run(run_id)
            return self._j.db.execute(
                "SELECT text FROM revisions WHERE run_id=? AND revision=1", (run_id,)
            ).fetchone()[0]

    def submit(
        self, run_id: str, command: dict, *, observation: dict | None = None
    ) -> dict:
        return self.submit_control(run_id, command, observation=observation).receipt

    def submit_control(
        self, run_id: str, command: dict, *, observation: dict | None = None
    ) -> control.Acceptance:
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

    def has_pending_writes(self) -> bool:
        """The final dispatch check also enforces this fence under the serial gate."""
        with self._j.gate():
            return effects.any_pending(self._j)

    def install_initial_write(self, run_id: str, goal: dict, node: dict) -> None:
        """Idempotently install the first write for the original control event."""
        j = self._j
        with j.gate(), j.transaction():
            run = j.run(run_id)
            if run["epoch"] != 1 or node.get("effect_class") != "write":
                raise CoordinatorError(409, "WRITE_UNAVAILABLE", "写入授权已变更", run)
            if run["plan_version"]:
                # A concurrent replay of the same event may have won the race.
                # It owns the original precondition and expiry. Never refresh them.
                if run["plan_version"] == 1 and plans.current(j, run)[
                    "goal_hash"
                ] == digest(goal):
                    return
                raise CoordinatorError(
                    409, "OPERATION_CONFLICT", "写入已绑定其他目标", run
                )
            snapshot = plans.request(j, run)
            if snapshot["revisions"][0]["text"] != encode(goal):
                raise CoordinatorError(409, "OPERATION_CONFLICT", "授权目标不一致", run)
            installed = plans.install(j, snapshot, goal, [node], {})
            if installed["type"] != "plan.installed":
                raise ValueError(installed["reason"])

    def claim_write(self, run_id: str, *, ttl_ns: int) -> dict:
        """Bind a fresh dedicated write run to a single session, with no retry."""
        j = self._j
        if type(ttl_ns) is not int or ttl_ns <= 0:
            raise ValueError("positive write lifetime required")
        deadline = j.clock() + ttl_ns
        with j.gate(), j.transaction():
            run = j.run(run_id)
            plan = plans.current(j, run)
            nodes = plan["nodes"]
            if (
                run["epoch"] != 1
                or run["plan_version"] != 1
                or len(nodes) != 1
                or plan["retained_reads"]
                or nodes[0]["effect_class"] != "write"
                or not effects.registered(nodes[0]["operation"])
                or j.db.execute(
                    "SELECT 1 FROM permits WHERE run_id=? LIMIT 1", (run_id,)
                ).fetchone()
            ):
                raise CoordinatorError(
                    409, "WRITE_UNAVAILABLE", "需要独立且未使用的已授权写入", run
                )
            return actions.issue(j, run, nodes[0]["node_id"], deadline, dedicated=True)

    def write_confirmed(self, permit: dict, attempt_id: str) -> bool:
        """Require an applied operation from this exact attempt and active epoch."""
        j = self._j
        with j.gate():
            run = j.run(permit["run_id"])
            return (
                actions.active(j, run)
                and run["epoch"] == permit["epoch"]
                and run["plan_version"] == permit["plan_version"]
                and j.db.execute(
                    """SELECT 1 FROM operations o JOIN attempts a USING(attempt_id,run_id)
                       WHERE o.run_id=? AND o.operation_id=? AND o.attempt_id=?
                       AND a.action_id=? AND o.state='APPLIED' AND o.confirmed_epoch=?
                       AND o.confirmed_commit IS NOT NULL""",
                    (
                        run["run_id"],
                        permit["operation_id"],
                        attempt_id,
                        permit["action_id"],
                        run["epoch"],
                    ),
                ).fetchone()
                is not None
            )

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

    def quiesce(
        self,
        run_id: str,
        *,
        keys_released: bool,
        inflight_models: tuple[tuple[str, str], ...] = (),
    ) -> dict:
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
            pending.extend(dict.fromkeys(request for request, _ in inflight_models))
            return j.emit(
                run,
                "control.quiesced",
                inflight_external=pending,
                inflight_models=[
                    {"request_id": request, "call_id": call}
                    for request, call in inflight_models
                ],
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
        return publication.verified(self._j, run_id, head_id)[0]

    def artifact_root(self, run_id: str) -> Path:
        """For the local observer only. The user API accepts published head IDs."""
        with self._j.gate():
            self._j.run(run_id)
            return publication.root(self._j, run_id)

    def reconcile(
        self,
        run_id: str,
        operation_id: str,
        service: Readback,
        *,
        signal_id: str | None = None,
    ) -> dict:
        return effects.reconcile(
            self._j, run_id, operation_id, service, signal_id=signal_id
        )

    async def reconcile_async(
        self,
        run_id: str,
        operation_id: str,
        service: Readback,
        *,
        signal_id: str | None = None,
    ) -> dict:
        return await effects.reconcile_async(
            self._j, run_id, operation_id, service, signal_id=signal_id
        )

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
            "route",
            "route_reason",
            "upgrade",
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
