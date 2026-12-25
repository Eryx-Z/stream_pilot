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

    def as_dict(self) -> dict:
        return {
            "code": self.code,
            "message": str(self),
            "retryable": self.status_code == 503,
            "run_id": self.run_id,
            "current_seq": self.current_seq,
        }


_SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
PRAGMA synchronous=FULL;

CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY, status TEXT NOT NULL, epoch INTEGER NOT NULL,
  accepted_rev INTEGER NOT NULL, applied_rev INTEGER NOT NULL DEFAULT 0,
  plan_version INTEGER NOT NULL DEFAULT 0, head_id TEXT, seq INTEGER NOT NULL DEFAULT 0,
  observation TEXT NOT NULL, freeze_reason TEXT, policy TEXT NOT NULL, fixture_id TEXT NOT NULL,
  CHECK (applied_rev <= accepted_rev)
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
CREATE TABLE IF NOT EXISTS revisions (
  run_id TEXT REFERENCES runs, revision INTEGER, client_event_id TEXT NOT NULL, text TEXT NOT NULL,
  PRIMARY KEY (run_id, revision),
  FOREIGN KEY (run_id, client_event_id) REFERENCES commands
);
CREATE TABLE IF NOT EXISTS requests (
  run_id TEXT REFERENCES runs, request_id TEXT, snapshot_hash TEXT NOT NULL,
  PRIMARY KEY (run_id, request_id)
);
CREATE TABLE IF NOT EXISTS plans (
  run_id TEXT REFERENCES runs, plan_version INTEGER, parent_version INTEGER NOT NULL,
  through_rev INTEGER NOT NULL, goal TEXT NOT NULL, goal_hash TEXT NOT NULL,
  graph_hash TEXT NOT NULL, metadata TEXT NOT NULL, request_id TEXT NOT NULL,
  PRIMARY KEY (run_id, plan_version),
  FOREIGN KEY (run_id, request_id) REFERENCES requests
);
CREATE TABLE IF NOT EXISTS nodes (
  run_id TEXT, plan_version INTEGER, node_id TEXT, generation INTEGER NOT NULL,
  input_hash TEXT NOT NULL, read_set TEXT NOT NULL, write_set TEXT NOT NULL, deps TEXT NOT NULL,
  effect_class TEXT NOT NULL, spec TEXT NOT NULL,
  PRIMARY KEY (run_id, plan_version, node_id),
  FOREIGN KEY (run_id, plan_version) REFERENCES plans
);
CREATE TABLE IF NOT EXISTS permits (
  action_id TEXT PRIMARY KEY, run_id TEXT, plan_version INTEGER, node_id TEXT,
  envelope TEXT NOT NULL, consumed INTEGER NOT NULL DEFAULT 0,
  FOREIGN KEY (run_id, plan_version, node_id) REFERENCES nodes
);
CREATE TABLE IF NOT EXISTS attempts (
  attempt_id TEXT PRIMARY KEY, action_id TEXT UNIQUE REFERENCES permits,
  run_id TEXT, plan_version INTEGER, node_id TEXT, generation INTEGER NOT NULL,
  epoch INTEGER NOT NULL, status TEXT NOT NULL, deadline INTEGER, effect_class TEXT NOT NULL,
  verified_digest TEXT, verification TEXT, completion_id TEXT, result_digest TEXT,
  FOREIGN KEY (run_id, plan_version, node_id) REFERENCES nodes
);
CREATE INDEX IF NOT EXISTS pending_attempts ON attempts(run_id, status);
CREATE TABLE IF NOT EXISTS artifacts (
  artifact_id TEXT PRIMARY KEY, run_id TEXT REFERENCES runs, digest TEXT NOT NULL,
  source_ids TEXT NOT NULL, producer TEXT REFERENCES attempts, inputs TEXT NOT NULL,
  schema_version INTEGER NOT NULL, disposition TEXT NOT NULL, value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bindings (
  run_id TEXT, plan_version INTEGER, node_id TEXT, artifact_id TEXT REFERENCES artifacts,
  PRIMARY KEY (run_id, plan_version, node_id),
  FOREIGN KEY (run_id, plan_version, node_id) REFERENCES nodes
);
CREATE INDEX IF NOT EXISTS attempts_per_node ON attempts(run_id,node_id,status);
CREATE INDEX IF NOT EXISTS artifact_producers ON artifacts(producer);
CREATE INDEX IF NOT EXISTS bound_artifacts ON bindings(artifact_id);
CREATE TABLE IF NOT EXISTS conflicts (
  run_id TEXT REFERENCES runs, conflict_id TEXT, resource TEXT NOT NULL,
  resource_version TEXT NOT NULL, reason TEXT NOT NULL, detail TEXT NOT NULL,
  resolution TEXT, PRIMARY KEY(run_id, conflict_id)
);
CREATE TABLE IF NOT EXISTS completions (
  attempt_id TEXT REFERENCES attempts, result_digest TEXT, decision TEXT NOT NULL,
  PRIMARY KEY(attempt_id, result_digest)
);
CREATE TABLE IF NOT EXISTS publications (
  run_id TEXT, head_id TEXT, previous_head TEXT, plan_version INTEGER NOT NULL,
  artifact_id TEXT UNIQUE REFERENCES artifacts, seq INTEGER NOT NULL,
  through_rev INTEGER NOT NULL, permit_epoch INTEGER NOT NULL,
  PRIMARY KEY (run_id, head_id),
  FOREIGN KEY (run_id, previous_head) REFERENCES publications,
  FOREIGN KEY (run_id, plan_version) REFERENCES plans,
  FOREIGN KEY (run_id, seq) REFERENCES events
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
    ):
        self.root = root
        self.clock = clock
        self.clock_id = clock_id or uid()
        self.checkpoint = checkpoint or (lambda _point: None)
        self._condition = threading.Condition()
        self._owner: int | None = None
        self._controls: list[object] = []
        self.faults: dict[str, str] = {}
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

    def apply(self, run_id: str, operation: Callable[..., dict], *args) -> dict:
        """Give one synchronous operation the current run in a single transaction."""
        with self.edit(run_id) as (_, run):
            return operation(self, run, *args)

    def run(self, run_id: str) -> dict:
        row = self.db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if not row:
            raise CoordinatorError(404, "NOT_FOUND", "运行不存在", {"run_id": run_id})
        return {**row, "observation": json.loads(row["observation"])}

    def update(self, run: dict, **fields) -> None:
        # Only internal column names enter the SQL. All business values are bound.
        columns = ", ".join(f"{k}=?" for k in fields)
        self.db.execute(
            f"UPDATE runs SET {columns} WHERE run_id=?",
            [encode(v) if isinstance(v, dict) else v for v in fields.values()]
            + [run["run_id"]],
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
