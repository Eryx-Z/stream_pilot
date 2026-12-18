"""Independent synthetic service. Its database survives loss of a client receipt."""

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import Protocol, Self
from uuid import uuid4


class Readback(Protocol):
    def lookup(self, operation_id: str) -> dict: ...
    def read(self, target: str) -> dict: ...


def _json(value: object) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    )


def _digest(value: object) -> str:
    return sha256(_json(value).encode()).hexdigest()


class LocalService:
    """One independent operation namespace per synthetic service instance."""

    def __init__(self, path: Path):
        self._lock = Lock()
        self._db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.executescript("""
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS resources (
              target TEXT PRIMARY KEY, etag INTEGER NOT NULL, value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS deliveries (
              attempt_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL, state TEXT NOT NULL,
              envelope TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS commits (
              server_commit_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL, target TEXT NOT NULL,
              before_hash TEXT NOT NULL, after_hash TEXT NOT NULL, before_etag TEXT NOT NULL,
              etag TEXT NOT NULL, attempt_id TEXT NOT NULL
            );
        """)

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @contextmanager
    def _write(self) -> Iterator[None]:
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                yield
                self._db.commit()
            except BaseException:
                self._db.rollback()
                raise

    def seed(self, target: str, value: object) -> None:
        with self._write():
            self._db.execute(
                "INSERT INTO resources VALUES(?,1,?)", (target, _json(value))
            )

    def edit(self, target: str, value: object) -> None:
        with self._write():
            if not self._db.execute(
                "UPDATE resources SET value=?,etag=etag+1 WHERE target=?",
                (_json(value), target),
            ).rowcount:
                raise KeyError(target)

    def _read(self, target: str) -> dict:
        row = self._db.execute(
            "SELECT * FROM resources WHERE target=?", (target,)
        ).fetchone()
        if not row:
            raise KeyError(target)
        return {
            "target": target,
            "etag": str(row["etag"]),
            "value": json.loads(row["value"]),
        }

    def read(self, target: str) -> dict:
        with self._lock:
            return self._read(target)

    def handoff(self, envelope: dict) -> None:
        with self._write():
            self._db.execute(
                "INSERT INTO deliveries VALUES(?,?,'PENDING',?)",
                (envelope["attempt_id"], envelope["operation_id"], _json(envelope)),
            )

    def send(self, envelope: dict) -> None:
        self.handoff(envelope)
        self.apply(envelope["attempt_id"])

    def reject(self, attempt_id: str) -> None:
        """Authoritative rejection. A pending request can never land after this."""
        with self._write():
            updated = self._db.execute(
                """UPDATE deliveries SET state='REJECTED'
                WHERE attempt_id=? AND state='PENDING'""",
                (attempt_id,),
            )
            if not updated.rowcount:
                raise ValueError("没有在途交付")

    def apply(self, attempt_id: str) -> None:
        with self._write():
            item = self._db.execute(
                "SELECT * FROM deliveries WHERE attempt_id=?", (attempt_id,)
            ).fetchone()
            if not item or item["state"] != "PENDING":
                raise ValueError("没有在途交付")
            op = json.loads(item["envelope"])["operation"]
            old = self._read(op["target"])
            prior = self._db.execute(
                "SELECT * FROM commits WHERE operation_id=?", (op["operation_id"],)
            ).fetchone()
            if prior and op["idempotent"]:
                state = "DUPLICATE"
            elif old["etag"] != op["expected_etag"] or _digest(old["value"]) != _digest(
                op["before"]
            ):
                state = "CONFLICT"
            else:
                self._db.execute(
                    "UPDATE resources SET etag=etag+1,value=? WHERE target=?",
                    (_json(op["body"]), op["target"]),
                )
                now = self._read(op["target"])
                self._db.execute(
                    "INSERT INTO commits VALUES(?,?,?,?,?,?,?,?)",
                    (
                        uuid4().hex,
                        op["operation_id"],
                        op["target"],
                        _digest(old["value"]),
                        _digest(now["value"]),
                        old["etag"],
                        now["etag"],
                        attempt_id,
                    ),
                )
                state = "APPLIED"
            self._db.execute(
                "UPDATE deliveries SET state=? WHERE attempt_id=?", (state, attempt_id)
            )

    def lookup(self, operation_id: str) -> dict:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM commits WHERE operation_id=?", (operation_id,)
            ).fetchone()
            if row:
                return {"state": "APPLIED", **row}
            records = self._db.execute(
                """SELECT state, attempt_id FROM deliveries
                WHERE operation_id=? ORDER BY rowid""",
                (operation_id,),
            ).fetchall()
            # Missing log entries or requests still in flight cannot prove absence.
            if records and all(r["state"] in ("REJECTED", "CONFLICT") for r in records):
                return {
                    "state": "ABSENT",
                    "operation_id": operation_id,
                    "attempt_id": records[-1]["attempt_id"],
                }
            return {"state": "UNKNOWN", "operation_id": operation_id}

    def deliveries(self) -> list[dict]:
        with self._lock:
            rows = self._db.execute("SELECT * FROM deliveries ORDER BY rowid")
            return [{**json.loads(r["envelope"]), "state": r["state"]} for r in rows]

    def commits(self) -> list[dict]:
        with self._lock:
            return [
                dict(r)
                for r in self._db.execute("SELECT * FROM commits ORDER BY rowid")
            ]
