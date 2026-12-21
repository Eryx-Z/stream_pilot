"""Closed set of ledger contracts. Only a sealed operation selects a validator."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Contract:
    completion_validator: str
    effect_class: str = "write"
    target_resolver: str = "resource"
    receipt_mode: str = "service_ledger"
    supports_lookup: bool = False
    supports_conditional_write: bool = False
    supports_idempotency: bool = False

    def matches(self, declaration: object) -> bool:
        """Bind the kind of service independently of its capability flags."""
        return (
            isinstance(declaration, dict)
            and declaration.get("completion_validator") == self.completion_validator
            and declaration.get("target_resolver") == self.target_resolver
            and declaration.get("effect_class") == self.effect_class
            and declaration.get("receipt_mode") == self.receipt_mode
        )


@dataclass(frozen=True)
class InboxContract(Contract):
    completion_validator: str = "inbox.sent.v1"
    target_resolver: str = "mailbox"


INBOX = InboxContract(
    supports_lookup=True, supports_conditional_write=True, supports_idempotency=True
)
REPLACE = Contract(
    "resource.replaced.v1",
    supports_lookup=True,
    supports_conditional_write=True,
    supports_idempotency=True,
)


@dataclass(frozen=True)
class ReceiptCheck:
    """Additional constraints only. The kernel always verifies the ledger proof."""

    error: Literal["UNKNOWN_EFFECT", "RECEIPT_CONFLICT"] | None = None
    secondary_failures: tuple[str, ...] = ()


def _inbox(receipt: dict) -> ReceiptCheck:
    if type(receipt.get("sent_status")) is not bool:
        return ReceiptCheck("UNKNOWN_EFFECT")
    if receipt["sent_status"] != (receipt["state"] == "APPLIED"):
        return ReceiptCheck("RECEIPT_CONFLICT")
    if receipt.get("notification_status") is False:
        return ReceiptCheck(secondary_failures=("notification_status",))
    return ReceiptCheck()


def _replace(receipt: dict) -> ReceiptCheck:
    # A conditional resource replacement has no additional business flags.
    return ReceiptCheck()


def validator_for(contract: dict) -> Callable[[dict], ReceiptCheck] | None:
    if INBOX.matches(contract):
        return _inbox
    if REPLACE.matches(contract):
        return _replace
    return None
