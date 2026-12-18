"""Synthetic source service with an independent, per-run delivery journal."""

import asyncio
import json
import sqlite3
from collections.abc import Awaitable, Callable
from contextlib import closing
from copy import deepcopy
from pathlib import Path

from streampilot.core.actions import ReadExpired
from streampilot.core.journal import CoordinatorError, digest, encode
from streampilot.planning import observation

from .operations import LocalService
from .tools import execute_node


def inspect_fixture(fixture: dict) -> dict:
    return observation(
        fixture, grants=fixture.get("grants"), focus=fixture.get("focus", "report")
    )


class SourceService:
    def __init__(self, root: Path, fixture: dict, clock: Callable[[], int]):
        root.mkdir(parents=True, exist_ok=True)
        self.clock = clock
        self.fixture = deepcopy(fixture)
        self.pending: dict[str, dict] = {}
        self.delivered: dict[str, tuple[dict, dict]] = {}
        self.loop_starts: dict[str, int] = {}
        self.verified: dict[str, Callable[[dict], None]] = {}
        self.before_receipt: Callable[[str, str], Awaitable[None]] | None = None
        self.holds: dict[str, Callable[[], Awaitable[None]]] = {}
        self.writes = LocalService(root / "writes.sqlite3")
        self._db = sqlite3.connect(
            root / "reads.sqlite3", isolation_level=None, timeout=0
        )
        self._db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS control_times (
                seq INTEGER PRIMARY KEY, upper_ns INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS replay_bindings (
                revision INTEGER PRIMARY KEY, step_digest TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS environment (
                profile TEXT NOT NULL, version INTEGER PRIMARY KEY,
                document TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS activity (
                event_type TEXT NOT NULL, attempt_id TEXT NOT NULL,
                mono_ns INTEGER NOT NULL, data TEXT NOT NULL
            );
        """)

    def attach(self, profile: str, *, recovery: bool) -> bool:
        self.profile = profile
        previous = self._db.execute(
            "SELECT profile,document FROM environment ORDER BY version DESC LIMIT 1"
        ).fetchone()
        if previous:
            self.profile = previous[0]
            self.fixture = json.loads(previous[1])
            return recovery and self.profile == profile
        if recovery:
            # Crashed before the environment was stored. No safe route is known.
            return False
        self._save(self.fixture)
        return True

    def attach_initial(self, profile: str, replay_digest: str | None) -> bool:
        """Complete only the matching, unused service of a pending HTTP create."""
        expected = [(profile, 1, encode(self.fixture))]
        bindings = {} if replay_digest is None else {1: replay_digest}

        def environment() -> list[tuple]:
            return self._db.execute(
                "SELECT profile,version,document FROM environment"
            ).fetchall()

        previous = environment()
        if (
            previous not in ([], expected)
            or self.replay_bindings() not in ({}, bindings)
            or self.times()
            or self.history()
            or self.writes.deliveries()
            or self.writes.commits()
        ):
            return False
        if not self.attach(profile, recovery=bool(previous)):
            return False
        if replay_digest is not None and not self.replay_bindings():
            self.bind_replay(1, replay_digest)
        return environment() == expected and self.replay_bindings() == bindings

    def bind_replay(self, revision: int, step_digest: str) -> None:
        self._db.execute(
            "INSERT INTO replay_bindings VALUES(?,?)", (revision, step_digest)
        )

    def replay_bindings(self) -> dict[int, str]:
        return dict(
            self._db.execute("SELECT revision,step_digest FROM replay_bindings")
        )

    @staticmethod
    def _times(db: sqlite3.Connection) -> dict[int, int]:
        return dict(db.execute("SELECT seq,upper_ns FROM control_times"))

    def times(self) -> dict[int, int]:
        return self._times(self._db)

    @classmethod
    def saved_times(cls, root: Path) -> dict[int, int]:
        """Query closed history without creating a service or a missing journal."""
        uri = (root / "reads.sqlite3").absolute().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
            return cls._times(db)

    def accepted(self, sequence: int, upper: int) -> None:
        self._db.execute("INSERT INTO control_times VALUES(?,?)", (sequence, upper))

    def _save(self, fixture: dict) -> None:
        self._db.execute(
            "INSERT INTO environment(profile,document) VALUES(?,?)",
            (self.profile, encode(fixture)),
        )
        self.fixture = fixture

    def edit(self, update: dict) -> None:
        """Only trusted user and source simulators may advance the environment."""
        if not isinstance(update, dict) or set(update) - {
            "user_notes",
            "notes_etag",
            "reports",
            "grants",
            "focus",
        }:
            raise CoordinatorError(422, "INVALID_OBSERVATION", "环境编辑字段无效")
        if ("user_notes" in update and "notes_etag" not in update) or (
            "grants" in update and not isinstance(update["grants"], dict)
        ):
            raise CoordinatorError(
                422, "INVALID_OBSERVATION", "须提供完整的备注版本或授权表"
            )
        before = self.observe()
        document = {**self.fixture, "grants": before["grants"], **deepcopy(update)}
        observed = inspect_fixture(document)
        if (
            not isinstance(observed["notes_etag"], str)
            or not observed["notes_etag"].strip()
            or any(not isinstance(v, str) for v in observed["user_notes"].values())
            or document["grants"] != observed["grants"]
        ):
            raise CoordinatorError(422, "INVALID_OBSERVATION", "备注或授权表不完整")
        # Preserve immutable identities even for two consecutive edits while paused.
        for (old,) in self._db.execute("SELECT document FROM environment"):
            previous = inspect_fixture(json.loads(old))
            if (
                previous["notes_etag"] == observed["notes_etag"]
                and previous["user_notes"] != observed["user_notes"]
            ):
                raise CoordinatorError(
                    409, "MUTABLE_NOTES", "备注内容已变更，须提供新的版本"
                )
            for source, seal in observed["source_digests"].items():
                if source in previous["source_digests"] and (
                    previous["resource_versions"][source]
                    == observed["resource_versions"][source]
                    and previous["source_digests"][source] != seal
                ):
                    raise CoordinatorError(
                        409, "MUTABLE_SOURCE", "同一报告版本不允许更改内容"
                    )
                prior = previous["grants"].get(source)
                if (
                    prior
                    and prior == observed["grants"][source]
                    and before["grants"].get(source) != prior
                ):
                    raise CoordinatorError(409, "STALE_GRANT", "重新授权需要新版本")
        self._save(document)

    def close(self) -> None:
        self._db.close()
        self.writes.close()

    def observe(self) -> dict:
        return inspect_fixture(self.fixture)

    def catalog(self) -> dict:
        reports = self.fixture["reports"]
        if isinstance(reports, dict):
            reports = reports.values()
        return {
            "as_of": self.fixture["as_of"],
            "unit": self.fixture["unit"],
            "reports": [
                {
                    "id": r["id"],
                    "version": r.get("version", "1"),
                    "company": r["company"],
                    "fy": r["fy"],
                }
                for r in reports
            ],
        }

    def history(self) -> list[dict]:
        rows = self._db.execute(
            "SELECT event_type,attempt_id,mono_ns,data FROM activity ORDER BY rowid"
        )
        return [
            {**json.loads(data), "type": kind, "attempt_id": attempt, "mono_ns": at}
            for kind, attempt, at, data in rows
        ]

    def timestamp(self, attempt: str, event: str) -> int:
        """Use the same physical boundary as the independent service observer."""
        (row,) = self._db.execute(
            "SELECT mono_ns FROM activity WHERE attempt_id=? AND event_type=?",
            (attempt, event),
        )
        return row[0]

    def _record(self, kind: str, envelope: dict, **fields) -> None:
        payload = {
            k: envelope[k]
            for k in (
                "resource",
                "version",
                "generation",
                "action_id",
                "node_id",
                "dispatch_seq",
                "input_hash",
            )
        }
        if envelope.get("background"):
            payload["background"] = True
        payload.update(
            permit_epoch=envelope["epoch"],
            permit_plan_version=envelope["plan_version"],
            **fields,
        )
        at = self.clock()
        if (
            kind == "tool.sent"
            and envelope["deadline_ns"] is not None
            and at >= envelope["deadline_ns"]
        ):
            raise ReadExpired
        if kind == "tool.sent":
            started = round(asyncio.get_running_loop().time() * 1e9)
            payload["timer_started_ns"] = started
            self.loop_starts[envelope["attempt_id"]] = started
        self._db.execute(
            "INSERT INTO activity VALUES(?,?,?,?)",
            (kind, envelope["attempt_id"], at, encode(payload)),
        )

    def accept(self, envelope: dict) -> None:
        # This is the transport itself. The coordinator holds its serial gate but
        # has closed its transaction. Never call it back from here.
        self._record("tool.sent", envelope)

    async def execute(self, envelope: dict, node: dict, fixture: dict) -> dict:
        if hold := self.holds.pop(envelope["attempt_id"], None):
            await hold()
        await asyncio.sleep(0)
        if self.before_receipt:
            await self.before_receipt(envelope["attempt_id"], "tool.verified")
        result = execute_node(node, {}, fixture, permit=envelope)
        self._record("tool.verified", envelope, artifact_digest=digest(result))
        attempt = envelope["attempt_id"]
        self.pending[attempt] = result
        # The independent journal is durable and its transaction is closed.
        # A worker notification may be delayed or overtaken by a peer.
        if notify := self.verified.pop(attempt, None):
            notify(result)
        if self.before_receipt:
            await self.before_receipt(attempt, "notification")
        return result

    def deliver(self, envelope: dict, result: dict) -> None:
        self._record("callback.delivered", envelope, artifact_digest=digest(result))
        attempt = envelope["attempt_id"]
        self.delivered[attempt] = (envelope, result)
        self.pending.pop(attempt, None)
