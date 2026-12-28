"""An application supplies its trusted ledger contracts when opening a coordinator."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from inspect import isasyncgenfunction, iscoroutinefunction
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


REPLACE = Contract(
    "resource.replaced.v1",
    supports_lookup=True,
    supports_conditional_write=True,
    supports_idempotency=True,
)


def trusted_contracts(extra: Iterable[Contract]) -> dict[str, Contract]:
    """Bind versioned validators locally. Journal data cannot load or override code."""
    trusted = {REPLACE.completion_validator: REPLACE}
    for contract in extra:
        if not isinstance(contract, Contract):
            raise TypeError("expected a write contract")
        name = contract.completion_validator
        if not isinstance(name, str) or not name.strip():
            raise ValueError("expected a nonempty contract name")
        if name in trusted:
            raise ValueError(f"duplicate contract: {name}")
        if (
            contract.supports_lookup is not True
            or contract.supports_conditional_write is not True
            or type(contract.supports_idempotency) is not bool
        ):
            raise ValueError("expected a conditional write contract with lookup")
        validate = contract.validate
        if (
            not callable(validate)
            or iscoroutinefunction(validate)
            or isasyncgenfunction(validate)
        ):
            raise TypeError("expected a synchronous receipt validator")
        trusted[name] = contract
    return trusted
