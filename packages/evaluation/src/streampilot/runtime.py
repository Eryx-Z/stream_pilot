"""Async public control surface for the single-writer report coordinator."""

import asyncio
import math
import sqlite3
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from copy import deepcopy
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple, Self

from .core import Coordinator, CoordinatorError
from .core.control import Acceptance, Attachment, ControlReleaseError
from .core.journal import TERMINAL, digest
from .execution.limits import Budget, Limits
from .execution.scheduler import Session
from .execution.semantic import Planner
from .execution.service import SourceService, inspect_fixture
from .execution.signals import Checkpoint, immediate
from .providers.replay import ReplayPlanner

POLICIES = {"full_async", "full_batch", "patch_async", "patch_batch", "filter_only"}


class _ReportCoordinator(Coordinator):
    """HTTP records share the run journal and its single-writer gate."""

    def prepare_serving(self) -> None:
        """Only the HTTP server uses these auxiliary records."""
        with self._j.gate() as j:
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

    def pending_attachments(self) -> dict[str, Attachment]:
        """A trial may reopen an HTTP directory. Never add tables to trial stores."""
        with self._j.gate() as j:
            if not j.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pending_attachments'"
            ).fetchone():
                return {}
            return {
                run: Attachment(profile, replay)
                for run, profile, replay in j.db.execute(
                    "SELECT run_id,profile,replay_digest FROM pending_attachments"
                )
            }

    def finish_attachment(self, run_id: str, attachment: Attachment) -> bool:
        """Only an untouched creation can complete its first service binding."""
        with self._j.edit(run_id) as (j, run):
            if run_id in j.faults or run["status"] != "REPLANNING":
                return False
            deleted = j.db.execute(
                """DELETE FROM pending_attachments
                   WHERE run_id=?1 AND profile=?2 AND replay_digest IS ?3
                     AND NOT EXISTS (SELECT 1 FROM events WHERE run_id=?1
                         AND seq>1 AND type!='run.recovered')""",
                (run_id, *attachment),
            )
            return deleted.rowcount == 1

    def record_accept_upper(self, receipt: dict, upper_ns: int) -> None:
        """A missing sample cannot undo a commit or prevent a confirmed stop."""
        with self._j.gate(control=True) as j, suppress(sqlite3.Error, OSError):
            j.db.execute(
                """INSERT OR IGNORE INTO control_times
                   SELECT run_id,seq,clock_id,:upper FROM events
                   WHERE run_id=:run_id AND seq=:accepted_seq AND type='control.accepted'
                     AND clock_id=:clock AND mono_ns<=:upper""",
                {**receipt, "clock": j.clock_id, "upper": upper_ns},
            )

    def accept_times(self, run_id: str, after_seq: int) -> dict[int, int]:
        with self._j.gate() as j:
            return dict(
                j.db.execute(
                    """SELECT seq,upper_ns FROM control_times JOIN events
                       USING(run_id,seq,clock_id) WHERE run_id=? AND seq>?""",
                    (run_id, after_seq),
                )
            )


class _Unattached(NamedTuple):
    initial: Attachment | None
    recovery: bool


class Runtime:
    def __init__(
        self,
        root: Path,
        fixture: dict,
        *,
        planner: Planner | None = None,
        clock: Callable[[], int] = time.monotonic_ns,
        checkpoint: Checkpoint = immediate,
        model_timeout_s: float = Limits.model_timeout_s,
        read_timeout_s: float = Limits.read_timeout_s,
        max_requests: int = Limits.max_requests,
        max_tools: int = Limits.max_tools,
        deadline_ns: int | None = None,
        max_wall_s: float | None = None,
        neutral: Planner | None = None,
    ):
        self.root, self.clock = Path(root), clock
        self.neutral = neutral
        self.checkpoint, self.deadline_ns = checkpoint, deadline_ns
        self.limits = Limits(max_requests, max_tools, model_timeout_s, read_timeout_s)
        budget = asdict(self.limits)
        self.max_wall_s = max_wall_s
        if max_wall_s is not None:
            if (
                deadline_ns is not None
                or type(max_wall_s) not in (int, float)
                or not math.isfinite(max_wall_s)
                or not 0 < max_wall_s < (2**63 - self.clock()) / 1e9
            ):
                raise ValueError("每次运行的总时限须为正数，不能与绝对截止时间同时指定")
            budget["max_wall_s"] = float(max_wall_s)
        self.fixture = deepcopy(fixture)
        self.planner = planner if planner is not None else ReplayPlanner()
        # Only the default script digest is replaced by per-revision bindings.
        # An adapter's own profile must also match on recovery.
        dynamic_script = (
            isinstance(self.planner, ReplayPlanner)
            and type(self.planner).profile_id is ReplayPlanner.profile_id
        )
        self.profile = digest(
            {
                "adapter": f"{type(self.planner).__module__}.{type(self.planner).__qualname__}",
                "profile_id": None
                if dynamic_script
                else getattr(self.planner, "profile_id", None),
                "provider": getattr(self.planner, "provider", None),
                "model": getattr(self.planner, "model", None),
                "limits": budget,
                "origin": self.fixture,
            }
        )
        self.core = _ReportCoordinator(self.root, clock=clock)
        self.sessions: dict[str, Session] = {}
        self._pending = self.core.run_ids()
        self._pending_http = self.core.pending_attachments() if self._pending else {}
        self._serving = False
        self._retiring: dict[str, asyncio.Task] = {}
        self._unattached: dict[str, _Unattached] = {}

    async def __aenter__(self) -> Self:
        self._startup()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    @asynccontextmanager
    async def serving(self) -> AsyncIterator[Self]:
        """A long-lived API needs only live sessions. Trials retain their observer state."""
        self._serving = True
        try:
            self.core.prepare_serving()
            self._startup()
            yield self
        finally:
            await self.close()

    def _http_run(self, run: str) -> bool:
        return self._serving or run in self._pending_http

    def _startup(self) -> None:
        while self._pending:
            run = self._pending.pop()
            if self._http_run(run):
                status = self.core.snapshot(run)["status"]
                if status in TERMINAL:
                    if status == "STOPPED":
                        self._confirm_stop(run)
                    continue
                if initial := self._pending_http.get(run):
                    # Only an exact HTTP retry of the committed creation can bind it.
                    self._unattached[run] = _Unattached(initial, recovery=True)
                    continue
            try:
                session = self._attach(run, recovery=True)
            except (OSError, sqlite3.Error):
                if not self._serving or run in self.sessions:
                    raise
                self._unattached[run] = _Unattached(None, recovery=True)
            else:
                self._watch(session)

    def _confirm_stop(self, run: str) -> None:
        if any(e["type"] == "control.quiesced" for e in self.core.events(run)):
            return
        if session := self.sessions.get(run):
            # The stop was committed before queue cleanup or its receipt failed.
            # Repeat the cleanup with the live workers' current handoffs.
            session.start()
            self._watch(session)
        else:
            self.core.quiesce(run, keys_released=True)

    def _watch(self, session: Session) -> None:
        if not self._serving or session.run in self._retiring:
            return
        self._retiring[session.run] = asyncio.create_task(self._release_idle(session))

    async def _release_idle(self, session: Session) -> None:
        """Retire terminal services only after all actual work and callbacks finish."""
        try:
            while tasks := session.tasks | session.files | session.planning.transports:
                await asyncio.wait(tasks)
            if self.core.snapshot(session.run)["status"] in TERMINAL:
                session.service.close()
                del self.sessions[session.run]
        finally:
            self._retiring.pop(session.run, None)

    def _deadline(self, events: list[dict], recovery: bool) -> int | None:
        if self.max_wall_s is None:
            return self.deadline_ns
        created = events[0]
        if not recovery:
            return created["mono_ns"] + int(self.max_wall_s * 1e9)
        # Different process clocks cannot be subtracted. Charge pauses and
        # downtime from the durable UTC receipt, then use a local monotonic cut.
        now = self.clock()
        utc = datetime.now(UTC)
        elapsed = (utc - datetime.fromisoformat(created["ts_utc"])).total_seconds()
        if elapsed >= self.max_wall_s or any(
            datetime.fromisoformat(e["ts_utc"]) > utc for e in events
        ):
            return now
        return now + int((self.max_wall_s - elapsed) * 1e9)

    def _attach(
        self,
        run: str,
        *,
        recovery: bool,
        initial: Attachment | None = None,
    ) -> Session:
        fixture = self.fixture
        if initial is not None or not recovery:
            state = self.core.snapshot(run)
            if "source" in state:
                observed = state["observation"]
                fixture = {
                    **fixture,
                    "notes_etag": observed["notes_etag"],
                    "user_notes": observed["user_notes"],
                }
        service = SourceService(self.root / "services" / run, fixture, self.clock)
        try:
            return self._load(run, service, recovery=recovery, initial=initial)
        except BaseException:
            if run not in self.sessions:
                service.close()
            raise

    def _load(
        self,
        run: str,
        service: SourceService,
        *,
        recovery: bool,
        initial: Attachment | None,
    ) -> Session:
        if initial is not None:
            compatible = service.attach_initial(*initial)
            if not compatible:
                raise self._unavailable(run)
        else:
            compatible = service.attach(self.profile, recovery=recovery)
        events = self.core.events(run)
        controls = [event for event in events if event["type"] == "control.accepted"]
        planner = self.planner
        if type(planner) is ReplayPlanner and "source" in events[0]:
            planner = planner.from_publication(
                self.fixture,
                events[0]["source"]["goal_hash"],
                self.core.initial_text(run),
            )
        if (
            recovery
            and initial is None
            and compatible
            and isinstance(planner, ReplayPlanner)
        ):
            expected = {
                e["accepted_rev"]: planner.revision_digest(e["accepted_rev"])
                for e in controls
                if e["kind"] in ("create", "revise")
            }
            try:
                compatible = service.replay_bindings() == expected
            except (sqlite3.Error, OSError):
                compatible = False
        actual = sum(r["type"] == "tool.sent" for r in service.history()) + len(
            service.writes.deliveries()
        )
        session = Session(
            run,
            self.core,
            service,
            planner,
            self.clock,
            self.checkpoint,
            Budget(self.limits, events, actual),
            self._deadline(events, recovery),
            compatible,
            self.neutral,
        )
        if initial is not None and not self.core.finish_attachment(run, initial):
            raise self._unavailable(run)
        self.sessions[run] = session
        if recovery or initial is not None:
            session.command_ids.update(e["client_event_id"] for e in controls)
            session.last_accepted = max((e["seq"] for e in controls), default=0)
            state = self.core.snapshot(run)
            if state["status"] == "STOPPED" and not any(
                e["type"] == "control.quiesced" for e in events
            ):
                self.core.quiesce(run, keys_released=True)
            self._restore(session, state)
        return session

    @staticmethod
    def _restore(session: Session, state: dict) -> None:
        if state["status"] in TERMINAL or state["freeze_reason"] == "CONTROL_FAILED":
            return
        if session.compatible and state["observation"] != session.service.observe():
            session.observe(state)
        else:
            session.start()

    async def close(self) -> None:
        if self._retiring:
            for task in self._retiring.values():
                task.cancel()
            await asyncio.gather(*self._retiring.values(), return_exceptions=True)
        await asyncio.gather(*(session.close() for session in self.sessions.values()))
        self.core.close()

    def _unavailable(self, run: str) -> CoordinatorError:
        return CoordinatorError(
            503,
            "SERVICE_UNAVAILABLE",
            "运行环境不可用，请用原创建事件重试或停止",
            self.core.snapshot(run),
        )

    def _initial_attachment(
        self, text: str, source_goal_hash: str | None
    ) -> Attachment:
        planner = self.planner
        if type(planner) is ReplayPlanner and source_goal_hash:
            planner = planner.from_publication(self.fixture, source_goal_hash, text)
        replay = (
            planner.revision_digest(1) if isinstance(planner, ReplayPlanner) else None
        )
        return Attachment(self.profile, replay)

    def _attach_registered(self, run: str) -> None:
        initial, recovery = self._unattached[run]
        try:
            session = self._attach(run, recovery=recovery, initial=initial)
        except (OSError, sqlite3.Error) as exc:
            if run in self.sessions:
                raise
            raise self._unavailable(run) from exc
        del self._unattached[run]
        self._watch(session)

    async def create(self, request: dict) -> dict:
        self._startup()
        if (
            not isinstance(request, dict)
            or not isinstance(request.get("policy"), str)
            or request["policy"] not in POLICIES
            or (
                "fixture" in self.fixture
                and request.get("fixture_id") != self.fixture["fixture"]
            )
        ):
            raise CoordinatorError(422, "INVALID_INPUT", "运行策略或来源目录无效")
        if "head_id" in request:
            request = dict(request)
            creation = await asyncio.to_thread(self.core.prepare_create, request)
        else:
            creation = self.core.prepare_create(request)
        initial = None
        if self._serving:
            if prior := self.core.receipt(None, request):
                run = prior["run_id"]
                if pending := self._unattached.get(run):
                    initial = pending.initial
                    if initial is not None:
                        source = self.core.snapshot(run).get("source", {})
                        if initial != self._initial_attachment(
                            request["goal_text"], source.get("goal_hash")
                        ):
                            raise self._unavailable(run)
                    self._attach_registered(run)
                return prior
            initial = self._initial_attachment(
                request["goal_text"], creation.source_goal_hash
            )
            try:
                (self.root / "services").mkdir(exist_ok=True)
            except OSError:
                raise CoordinatorError(
                    503, "SERVICE_UNAVAILABLE", "运行目录不可用"
                ) from None
        receipt = creation.register(
            observation=inspect_fixture(self.fixture), attachment=initial
        )
        upper = self.clock()
        run = receipt["run_id"]
        if self._serving:
            self.core.record_accept_upper(receipt, upper)
            self._unattached[run] = _Unattached(initial, recovery=False)
            self._attach_registered(run)
        elif run not in self.sessions and run not in self._pending_http:
            session = self._attach(run, recovery=False)
            session.accepted(receipt, upper, revision=True)
        return receipt

    async def submit(self, run_id: str, command: dict) -> dict:
        self._startup()
        return self._submit(run_id, command)

    def _submit(self, run_id: str, command: dict) -> dict:
        session = self.sessions.get(run_id)
        # Only an unavailable service may reject a new command before ingress.
        # A surviving control interlock still requires a transaction on retry.
        if run_id in self._unattached and not (
            isinstance(command, dict) and command.get("kind") == "stop"
        ):
            prior = self.core.receipt(run_id, command)
            if prior is None:
                raise self._unavailable(run_id)
            if self.core.snapshot(run_id)["freeze_reason"] != "CONTROL_FAILED":
                return prior
        fresh = isinstance(command, dict) and command.get("kind") in (
            "revise",
            "resume",
            "resolve",
        )
        observed = session.service.observe() if session and fresh else None
        try:
            accepted = self.core.submit_control(run_id, command, observation=observed)
        except ControlReleaseError as error:
            if error.committed is not None:
                # The receipt, replay binding and stop still take effect exactly once.
                self._apply_control(session, command, error.committed)
                error.current_seq = self.core.snapshot(run_id)["seq"]
            raise
        self._apply_control(session, command, accepted)
        return accepted.receipt

    def _apply_control(
        self, session: Session | None, command: dict, accepted: Acceptance
    ) -> None:
        receipt, upper, released = accepted
        run_id = receipt["run_id"]
        if upper is not None and self._http_run(run_id):
            self.core.record_accept_upper(receipt, upper)
        if session is None:
            if receipt["status"] == "STOPPED":
                self._confirm_stop(run_id)
                self._unattached.pop(run_id, None)
            return
        if upper is None:
            # Recovery deferred the session while the marker was present.
            # Use current authority. The receipt can predate later controls.
            if receipt["status"] == "STOPPED":
                self._confirm_stop(run_id)
            elif released and (session.replan_deferred or not session.tasks):
                self._restore(session, self.core.snapshot(run_id))
                self._watch(session)
            return
        session.accepted(receipt, upper, revision=command.get("kind") == "revise")
        self._watch(session)

    async def edit(
        self, run_id: str, update: dict, *, command: dict | None = None
    ) -> dict:
        """Trusted simulator only. An edit can coincide with an amendment, with no yield."""
        self._startup()
        with self.core.environment_change():
            return self._edit(run_id, update, command)

    def _edit(self, run_id: str, update: dict, command: dict | None) -> dict:
        state = self.core.snapshot(run_id)
        if state["status"] in TERMINAL:
            raise CoordinatorError(409, "TERMINAL", "任务已终结", state)
        session = self.sessions[run_id]
        if command is not None and command.get("kind") != "revise":
            raise CoordinatorError(
                422, "INVALID_INPUT", "环境变更只能与文字修订同时送达"
            )
        if (
            command is not None
            and command.get("client_event_id") in session.command_ids
        ):
            return self._submit(run_id, command)
        session.service.edit(update)
        if command is not None:
            try:
                receipt = self._submit(run_id, command)
                if receipt["accepted_seq"] > state["seq"]:
                    return receipt
            except CoordinatorError as exc:
                if exc.status_code != 503:
                    session.observe(state)
                raise
            session.observe(state)
            return receipt
        return session.observe(state)

    async def refresh(self, run_id: str) -> dict:
        """Re-observe the trusted environment. The caller cannot supply a grant table."""
        self._startup()
        state = self.core.snapshot(run_id)
        return self.sessions[run_id].observe(state)

    async def snapshot(self, run_id: str) -> dict:
        self._startup()
        state = self.core.snapshot(run_id)
        if run_id in self._unattached:
            state.update(dispatch_frozen=True, freeze_reason="SERVICE_UNAVAILABLE")
        return state

    async def events(self, run_id: str, after_seq: int = 0) -> list[dict]:
        self._startup()
        events = self.core.events(run_id, after_seq)
        if session := self.sessions.get(run_id):
            times = session.times
        else:
            try:
                times = SourceService.saved_times(self.root / "services" / run_id)
            except (OSError, sqlite3.Error):
                # Missing ancillary timestamps never hide the durable event log.
                times = {}
        if self._http_run(run_id):
            times = {**times, **self.core.accept_times(run_id, after_seq)}
        for event in events:
            if event["seq"] in times:
                event["t_accept_upper"] = times[event["seq"]]
        return events

    async def wait(self, run_id: str) -> dict:
        self._startup()
        if self._http_run(run_id) and run_id not in self.sessions:
            return await self.snapshot(run_id)
        return await self.sessions[run_id].wait()

    async def drain(self, run_id: str) -> None:
        self._startup()
        if self._http_run(run_id) and run_id not in self.sessions:
            return
        tasks = self.sessions[run_id].tasks
        while tasks:
            await asyncio.wait(tasks)

    def requests(self, run_id: str) -> list[dict]:
        return deepcopy(self.sessions[run_id].planning.requests)

    async def redeliver(self, run_id: str, attempt_id: str) -> dict:
        """The trusted service can replay a previous delivery, never supply a new value."""
        service = self.sessions[run_id].service
        envelope, result = service.delivered[attempt_id]
        service.deliver(envelope, result)
        decision = self.core.complete(run_id, attempt_id, result)
        self.core.record(
            run_id,
            "graph.callback_repeated",
            attempt_id=attempt_id,
            completion_id=decision["completion_id"],
            artifact_digest=decision["artifact_digest"],
        )
        return decision

    async def read_published(self, run_id: str, head_id: str) -> bytes:
        return await asyncio.to_thread(self.core.read_published, run_id, head_id)

    async def publication(self, run_id: str, head_id: str) -> tuple[dict, bytes]:
        """Return a verified published object and its public, immutable manifest."""
        content = await self.read_published(run_id, head_id)
        history = self.core.publications(run_id)
        record = next(row for row in history if row["head_id"] == head_id)
        fields = (
            "run_id",
            "head_id",
            "previous_head",
            "plan_version",
            "through_rev",
            "permit_epoch",
            "seq",
            "sha256",
            "goal_hash",
            "notes_etag",
            "read_versions",
            "provenance",
        )
        return {key: record[key] for key in fields}, content

    def artifact_root(self, run_id: str) -> Path:
        return self.core.artifact_root(run_id)
