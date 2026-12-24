"""Serial barriers for delivery-switch-01. The receiving SQLite file is independent."""

import json
import multiprocessing
import os
from pathlib import Path

from streampilot.core import Coordinator
from streampilot.core.journal import encode
from streampilot.execution.inbox import Inbox, authorize

from .delivery_order import audit

CASES = ("withdraw", "late", "before", "lost")


def _confirm(root: Path, kind: str, delivery: dict, *, commit=None, control=None):
    path = root / "witness.jsonl"
    step = len(path.read_text().splitlines()) + 1 if path.exists() else 1
    row = {k: delivery[k] for k in ("run_id", "operation_id", "attempt_id")}
    row.update(
        event_kind=kind, test_order=step, control_seq=control, server_commit_id=commit
    )
    with path.open("a", encoding="utf-8") as f:
        f.write(encode(row) + "\n")
        f.flush()
        os.fsync(f.fileno())


def _apply(root, box):
    (delivery,) = box.deliveries()
    box.apply(delivery["attempt_id"])
    (commit,) = box.commits()
    if commit["attempt_id"] != delivery["attempt_id"]:
        raise ValueError("wrong attempt")
    _confirm(root, "C", delivery, commit=commit["server_commit_id"])


def _start(root, case, book, config_hash):
    with Coordinator(root) as c, Inbox(root / "service.db") as box:
        box.seed("A", [])
        run = authorize(c, box, book, "send-1", config_hash=config_hash)
        permit = c.issue(run, "send")

        def withdraw():
            receipt = c.submit(run, {"kind": "stop", "client_event_id": "withdraw"})
            event = c.events(run)[receipt["accepted_seq"] - 1]
            if event["kind"] != "stop" or event["status"] != "STOPPED":
                raise ValueError("unconfirmed withdrawal")
            if box.deliveries():
                _confirm(root, "W", box.deliveries()[0], control=event["seq"])
            c.quiesce(run, keys_released=True)

        if case == "withdraw":
            withdraw()
            c.dispatch(permit, box.handoff)
            return

        def deliver(envelope):
            box.handoff(envelope)
            (delivery,) = box.deliveries()
            if delivery["attempt_id"] != envelope["attempt_id"]:
                raise ValueError("unconfirmed delivery")
            _confirm(root, "D", delivery)
            if case == "lost":
                _apply(root, box)
                # Hard exit after durable service commit, before a local sent event.
                os._exit(73)

        c.dispatch(permit, deliver)
        if case == "before":
            _apply(root, box)
        withdraw()
        if case == "late":
            _apply(root, box)
        c.reconcile(run, permit["operation_id"], box)


class _Unavailable:
    """The first post-crash query cannot see the operation log."""

    def __init__(self, box):
        self.read = box.read

    def lookup(self, operation_id):
        raise OSError("lookup unavailable")


def run_case(root: Path, case: str, book: str, config_hash: str):
    if case not in CASES:
        raise ValueError("unknown case")
    root.mkdir(parents=True)
    if case == "lost":
        child = multiprocessing.get_context("spawn").Process(
            target=_start, args=(root, case, book, config_hash)
        )
        child.start()
        child.join(30)
        if child.is_alive():
            child.terminate()
            child.join()
        if child.exitcode != 73:
            raise ValueError("crash checkpoint not reached")
    else:
        _start(root, case, book, config_hash)
    with Coordinator(root) as c, Inbox(root / "service.db") as box:
        (run,) = c.run_ids()
        state = c.snapshot(run)
        if (
            state["goal"]["config_hash"] != config_hash
            or state["goal"]["workbook"] != book
        ):
            raise ValueError("recovery identity mismatch")
        if case == "lost":
            (op,) = state["pending_writes"]
            if op["state"] != "UNKNOWN":
                raise ValueError("missing recovery fence")
            key = op["operation_id"]
            c.reconcile(run, key, _Unavailable(box))
            for _ in range(2):
                c.reconcile(run, key, box, signal_id="available")
        path = root / "witness.jsonl"
        record = {
            "case": case,
            "workbook": book,
            "version": 1,
            "events": c.events(run),
            "state": c.snapshot(run),
            "deliveries": box.deliveries(),
            "commits": box.commits(),
            "mailbox": box.read("A"),
            "witness": [json.loads(line) for line in path.read_text().splitlines()]
            if path.exists()
            else [],
        }
    record["verdict"] = audit(record)
    for name, data in [("record", record), ("verdict", record["verdict"])]:
        (root / f"{name}.json").write_text(encode(data) + "\n", encoding="utf-8")
    return record
