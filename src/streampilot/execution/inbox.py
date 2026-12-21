"""A user-authorized send runs separately from its read-only source report."""

import re
from dataclasses import asdict

from streampilot.core import Coordinator

from .conditional import register
from .contracts import INBOX
from .contracts import InboxContract as Contract
from .operations import LocalService


class Inbox(LocalService):
    """Append by conditional replacement of the mailbox. No notification transport."""

    _contract = INBOX

    def lookup(self, operation_id: str) -> dict:
        receipt = super().lookup(operation_id)
        if receipt["state"] == "APPLIED":
            receipt.update(sent_status=True, notification_status=False)
        elif receipt["state"] == "ABSENT":
            receipt.update(sent_status=False)
        return receipt


def authorize(
    c: Coordinator,
    box: Inbox,
    workbook: str,
    event_id: str,
    *,
    target: str = "A",
    contract: Contract = INBOX,
    config_hash: str = "local",
) -> str:
    """One trusted control event per run. Model proposals can only reuse its permit path."""
    if not re.fullmatch("[0-9a-f]{64}", workbook):
        raise ValueError("invalid workbook digest")
    if not isinstance(box, Inbox) or not INBOX.matches(asdict(contract)):
        raise ValueError("expected the inbox contract")
    goal = {
        "service_id": box.service_id,
        "target": target,
        "workbook": workbook,
        "contract": asdict(contract),
        "config_hash": config_hash,
    }

    def prepare():
        current = box.snapshot(target)
        if not isinstance(current["value"], list):
            raise ValueError("expected a list of inbox entries")  # noqa: TRY004 - invalid service data
        return {
            "service_id": current["service_id"],
            "target": target,
            "before": current["value"],
            "expected_etag": current["etag"],
            "body": [*current["value"], workbook],
        }

    return register(
        c,
        event_id,
        goal,
        fixture_id="delivery-switch-01",
        node_id="send",
        namespace="inbox",
        prepare=prepare,
    )
