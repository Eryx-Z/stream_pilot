"""Async public control surface for the single-writer report coordinator."""

import asyncio
import sqlite3
import time
from collections.abc import Callable
from copy import deepcopy
from dataclasses import asdict
from pathlib import Path
from typing import Self

from .core import Coordinator, CoordinatorError
from .core.journal import TERMINAL, digest
from .execution.limits import Budget, Limits
from .execution.scheduler import Session
from .execution.semantic import Planner
from .execution.service import SourceService, inspect_fixture
from .execution.signals import Checkpoint, immediate
from .providers.replay import ReplayPlanner

POLICIES = {"full_async", "full_batch", "patch_async", "patch_batch", "filter_only"}


class Runtime:
    def __init__(
        self,
        root: Path,
        fixture: dict,
        *,
        planner: Planner | None = None,
        clock: Callable[[], int] = time.monotonic_ns,
        checkpoint: Checkpoint = immediate,
        model_timeout_s: float = 30,
        read_timeout_s: float = 15,
        max_requests: int = 12,
        max_tools: int = 40,
        deadline_ns: int | None = None,
        neutral: Planner | None = None,
    ):
        self.root, self.clock = Path(root), clock
        self.neutral = neutral
        self.checkpoint, self.deadline_ns = checkpoint, deadline_ns
        self.limits = Limits(max_requests, max_tools, model_timeout_s, read_timeout_s)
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
                "limits": asdict(self.limits),
                "origin": self.fixture,
            }
        )
        self.core = Coordinator(self.root, clock=clock)
        self.sessions: dict[str, Session] = {}
        self._pending = self.core.run_ids()

    async def __aenter__(self) -> Self:
        self._startup()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    def _startup(self) -> None:
        while self._pending:
            self._attach(self._pending.pop(), recovery=True)

    def _attach(self, run: str, *, recovery: bool) -> Session:
        service = SourceService(self.root / "services" / run, self.fixture, self.clock)
        compatible = service.attach(self.profile, recovery=recovery)
        events = self.core.events(run)
        if recovery and compatible and isinstance(self.planner, ReplayPlanner):
            expected = {
                e["accepted_rev"]: self.planner.revision_digest(e["accepted_rev"])
                for e in events
                if e["type"] == "control.accepted" and e["kind"] in ("create", "revise")
            }
            try:
                compatible = service.replay_bindings() == expected
            except (sqlite3.Error, OSError):
                compatible = False
        actual = sum(r["type"] == "tool.sent" for r in service.history()) + len(
            service.writes.deliveries()
        )
        session = self.sessions[run] = Session(
            run,
            self.core,
            service,
            self.planner,
            self.clock,
            self.checkpoint,
            Budget(self.limits, events, actual),
            self.deadline_ns,
            compatible,
            self.neutral,
        )
        if recovery:
            session.command_ids.update(
                e["client_event_id"] for e in events if e["type"] == "control.accepted"
            )
            session.last_accepted = max(
                (e["seq"] for e in events if e["type"] == "control.accepted"), default=0
            )
            state = self.core.snapshot(run)
            if state["status"] == "STOPPED" and not any(
                e["type"] == "control.quiesced" for e in events
            ):
                self.core.quiesce(run, keys_released=True)
            if (
                state["status"] not in TERMINAL
                and state["freeze_reason"] != "CONTROL_FAILED"
            ):
                if compatible and state["observation"] != service.observe():
                    session.observe(state)
                else:
                    session.start()
        return session

    async def close(self) -> None:
        await asyncio.gather(*(session.close() for session in self.sessions.values()))
        self.core.close()

    def _accepted(
        self, session: Session, receipt: dict, upper: int, *, revision: bool
    ) -> None:
        if (
            revision
            and session.compatible
            and isinstance(self.planner, ReplayPlanner)
            and receipt["accepted_seq"] > session.last_accepted
        ):
            # A crash after acceptance but before the binding leaves a missing
            # revision. Recovery cannot safely substitute another replay then.
            rev = receipt["accepted_rev"]
            try:
                session.service.bind_replay(rev, self.planner.revision_digest(rev))
            except (sqlite3.Error, OSError):
                session.compatible = False
        session.accepted(receipt, upper)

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
        receipt = self.core.create(request, observation=inspect_fixture(self.fixture))
        upper = self.clock()
        run = receipt["run_id"]
        if run not in self.sessions:
            session = self._attach(run, recovery=False)
            self._accepted(session, receipt, upper, revision=True)
        return receipt

    async def submit(self, run_id: str, command: dict) -> dict:
        self._startup()
        return self._submit(run_id, command)

    def _submit(self, run_id: str, command: dict) -> dict:
        session = self.sessions.get(run_id)
        fresh = isinstance(command, dict) and command.get("kind") in (
            "revise",
            "resume",
            "resolve",
        )
        observed = session.service.observe() if session and fresh else None
        receipt = self.core.submit(run_id, command, observation=observed)
        upper = self.clock()
        self._accepted(
            self.sessions[run_id],
            receipt,
            upper,
            revision=command.get("kind") == "revise",
        )
        return receipt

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
        return self.core.snapshot(run_id)

    async def events(self, run_id: str, after_seq: int = 0) -> list[dict]:
        self._startup()
        events = self.core.events(run_id, after_seq)
        times = self.sessions[run_id].times
        for event in events:
            if event["seq"] in times:
                event["t_accept_upper"] = times[event["seq"]]
        return events

    async def wait(self, run_id: str) -> dict:
        self._startup()
        return await self.sessions[run_id].wait()

    async def drain(self, run_id: str) -> None:
        self._startup()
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

    def artifact_root(self, run_id: str) -> Path:
        return self.core.artifact_root(run_id)
