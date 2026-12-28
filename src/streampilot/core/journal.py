"""A single host, one writer and short, explicit SQLite transactions."""

import fcntl
import json
import sqlite3
import threading
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Self
from uuid import uuid4

from streampilot._json import digest, encode  # noqa: F401 - public journal helpers
from streampilot.execution.contracts import Contract

TERMINAL = {"SUCCEEDED", "STOPPED", "FAILED"}


def uid() -> str:
    return uuid4().hex


class CoordinatorError(Exception):
    def __init__(
        self, status_code: int, code: str, message: str, run: dict | None = None
    ):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.run_id = (run or {}).get("run_id")
        self.current_seq = (run or {}).get("seq", 0)


# Preserve the existing runs/events/commands and write ledger on disk. Old
# journals can impose extra NOT NULL columns and foreign keys on attempts.
_SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
PRAGMA synchronous=FULL;

CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY, status TEXT NOT NULL, epoch INTEGER NOT NULL,
  accepted_rev INTEGER NOT NULL,
  plan_version INTEGER NOT NULL DEFAULT 0, seq INTEGER NOT NULL DEFAULT 0,
  observation TEXT NOT NULL, policy TEXT NOT NULL, fixture_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
  run_id TEXT REFERENCES runs, seq INTEGER, type TEXT NOT NULL, epoch INTEGER NOT NULL,
  plan_version INTEGER NOT NULL, ts_utc TEXT NOT NULL, mono_ns INTEGER NOT NULL,
  clock_id TEXT NOT NULL, trace_id TEXT NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY (run_id, seq)
);
CREATE TABLE IF NOT EXISTS commands (
  run_id TEXT REFERENCES runs, client_event_id TEXT, kind TEXT NOT NULL,
  payload_hash TEXT NOT NULL, accepted_seq INTEGER NOT NULL, revision INTEGER,
  payload TEXT NOT NULL, receipt TEXT NOT NULL,
  PRIMARY KEY (run_id, client_event_id),
  FOREIGN KEY (run_id, accepted_seq) REFERENCES events
);
CREATE UNIQUE INDEX IF NOT EXISTS creation_key
ON commands(client_event_id) WHERE kind='create';
CREATE TABLE IF NOT EXISTS write_authorizations (
  run_id TEXT PRIMARY KEY REFERENCES runs, operation TEXT NOT NULL, permit TEXT
);
CREATE TABLE IF NOT EXISTS attempts (
  attempt_id TEXT PRIMARY KEY, run_id TEXT REFERENCES runs, generation INTEGER NOT NULL,
  epoch INTEGER NOT NULL, status TEXT NOT NULL, effect_class TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS conflicts (
  run_id TEXT REFERENCES runs, conflict_id TEXT, resource TEXT NOT NULL,
  resource_version TEXT NOT NULL, reason TEXT NOT NULL, detail TEXT NOT NULL,
  resolution TEXT, PRIMARY KEY(run_id, conflict_id)
);
CREATE TABLE IF NOT EXISTS operations (
  run_id TEXT REFERENCES runs, operation_id TEXT, target TEXT NOT NULL,
  body_hash TEXT NOT NULL, expected_etag TEXT NOT NULL, state TEXT NOT NULL, receipt TEXT,
  spec TEXT NOT NULL, attempt_id TEXT REFERENCES attempts, send_count INTEGER NOT NULL,
  token TEXT, confirmed_epoch INTEGER, confirmed_commit TEXT, PRIMARY KEY (run_id,operation_id)
);
CREATE INDEX IF NOT EXISTS operation_states ON operations(state);
CREATE TABLE IF NOT EXISTS residuals (
  run_id TEXT, operation_id TEXT, server_commit_id TEXT, seq INTEGER NOT NULL,
  PRIMARY KEY (run_id, operation_id, server_commit_id),
  FOREIGN KEY (run_id, operation_id) REFERENCES operations,
  FOREIGN KEY (run_id, seq) REFERENCES events
);
"""


class Journal:
    def __init__(
        self,
        root: Path,
        clock: Callable[[], int],
        clock_id: str | None,
        checkpoint: Callable[[str], None] | None,
        recover: Callable[[Self], None],
        contracts: dict[str, Contract],
    ):
        self.root = root
        self.contracts = contracts
        self.clock = clock
        self.clock_id = clock_id or uid()
        self.checkpoint = checkpoint or (lambda _point: None)
        self._condition = threading.Condition()
        self._owner: int | None = None
        self._controls: list[object] = []
        self.faults: set[str] = set()
        self.root.mkdir(parents=True, exist_ok=True)
        with ExitStack() as resources:
            lock = resources.enter_context((self.root / ".writer").open("a"))
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.db = sqlite3.connect(
                self.root / "state.sqlite3",
                isolation_level=None,
                check_same_thread=False,
            )
            resources.callback(self.db.close)
            self.db.row_factory = sqlite3.Row
            self.db.executescript(_SCHEMA)
            recover(self)
            self._resources = resources.pop_all()

    def close(self) -> None:
        with self.gate():
            self._resources.close()

    @contextmanager
    def gate(self, *, control: bool = False) -> Iterator[Self]:
        """Prioritize waiting controls and forbid re-entry during a handoff."""
        ticket = object()
        with self._condition:
            if self._owner == threading.get_ident():
                raise RuntimeError("串行交付期间禁止重入协调器")
            if control:
                self._controls.append(ticket)
            try:
                self._condition.wait_for(
                    lambda: (
                        self._owner is None
                        and (not self._controls or self._controls[0] is ticket)
                    )
                )
                self._owner = threading.get_ident()
            finally:
                if control:
                    self._controls.remove(ticket)
                    self._condition.notify_all()
        try:
            yield self
        finally:
            with self._condition:
                self._owner = None
                self._condition.notify_all()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.db.execute("BEGIN IMMEDIATE")
        with self.db:  # Commit on success, roll back on body or commit failure.
            yield

    @contextmanager
    def edit(self, run_id: str) -> Iterator[tuple[Self, dict]]:
        with self.gate(), self.transaction():
            yield self, self.run(run_id)

    def run(self, run_id: str) -> dict:
        row = self.db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if not row:
            raise CoordinatorError(404, "NOT_FOUND", "运行不存在", {"run_id": run_id})
        return dict(row)

    def update(self, run: dict, **fields) -> None:
        # Only internal column names enter the SQL. All business values are bound.
        columns = ", ".join(f"{k}=?" for k in fields)
        self.db.execute(
            f"UPDATE runs SET {columns} WHERE run_id=?",
            list(fields.values()) + [run["run_id"]],
        )
        run.update(fields)

    def emit(self, run: dict, event_type: str, **payload) -> dict:
        self.update(run, seq=run["seq"] + 1)
        header = {
            "run_id": run["run_id"],
            "seq": run["seq"],
            "type": event_type,
            "epoch": run["epoch"],
            "plan_version": run["plan_version"],
            "ts_utc": datetime.now(UTC).isoformat(),
            "mono_ns": self.clock(),
            "clock_id": self.clock_id,
            "trace_id": run["run_id"],
        }
        self.db.execute(
            "INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?)",
            (*header.values(), encode(payload)),
        )
        return {**payload, **header, "schema_version": 1}

    def events(self, run_id: str, after_seq: int = 0) -> list[dict]:
        with self.gate():
            self.run(run_id)
            if type(after_seq) is not int or not 0 <= after_seq < 2**63:
                raise CoordinatorError(422, "INVALID_INPUT", "after_seq 应为非负整数")
            rows = self.db.execute(
                "SELECT * FROM events WHERE run_id=? AND seq>? ORDER BY seq",
                (run_id, after_seq),
            )
            result = []
            for row in rows:
                header = dict(row)
                result.append(
                    {**json.loads(header.pop("payload")), **header, "schema_version": 1}
                )
            return result
