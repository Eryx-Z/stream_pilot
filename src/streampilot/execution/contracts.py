"""Closed set of ledger contracts. Only a sealed operation selects a validator."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class ReceiptCheck:
    """Additional constraints only. The kernel always verifies the ledger proof."""

    error: Literal["UNKNOWN_EFFECT", "RECEIPT_CONFLICT"] | None = None
    secondary_failures: tuple[str, ...] = ()


type Validator = Callable[[dict], ReceiptCheck]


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

    def validate(self, receipt: dict) -> ReceiptCheck:
        return ReceiptCheck()


@dataclass(frozen=True)
class InboxContract(Contract):
    completion_validator: str = "inbox.sent.v1"
    target_resolver: str = "mailbox"

    def validate(self, receipt: dict) -> ReceiptCheck:
        if type(receipt.get("sent_status")) is not bool:
            return ReceiptCheck("UNKNOWN_EFFECT")
        if receipt["sent_status"] != (receipt["state"] == "APPLIED"):
            return ReceiptCheck("RECEIPT_CONFLICT")
        if receipt.get("notification_status") is False:
            return ReceiptCheck(secondary_failures=("notification_status",))
        return ReceiptCheck()


_CAPABILITIES = {
    "supports_lookup": True,
    "supports_conditional_write": True,
    "supports_idempotency": True,
}
INBOX = InboxContract(**_CAPABILITIES)
REPLACE = Contract("resource.replaced.v1", **_CAPABILITIES)


def validator_for(contract: dict) -> Validator | None:
    return next((c.validate for c in (INBOX, REPLACE) if c.matches(contract)), None)
