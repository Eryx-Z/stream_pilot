"""Provider error codes and bounded metadata shared by inference clients."""

import re
from collections.abc import Callable
from decimal import Decimal, InvalidOperation


class ProviderError(Exception):
    """Typed, public failure. Never serialize vendor exception text."""

    def __init__(self, code: str):
        self.code = (
            code
            if code
            in {
                "MODEL_TIMEOUT",
                "RUN_TIMEOUT",
                "BUDGET_EXHAUSTED",
                "PROVIDER_ERROR",
                "PROFILE_MISMATCH",
                "REPLAY_MISMATCH",
                "RATE_LIMIT",
                "REQUEST_DENIED",
                "MODEL_MISMATCH",
                "MODEL_REFUSAL",
                "INCOMPLETE_RESPONSE",
                "OUTPUT_LIMIT",
                "PRICE_UNKNOWN",
                "USAGE_MISSING",
                "MODEL_UNAVAILABLE",
                "MODEL_CANCELLED",
            }
            else "PROVIDER_ERROR"
        )
        super().__init__(self.code)


def identifier(value: object) -> str:
    if (
        isinstance(value, str)
        and re.fullmatch(r"[A-Za-z0-9._/@:+-]{1,160}", value)
        and not value.startswith("sk-")
    ):
        return value
    return "unknown"


class Telemetry:
    """Optional streaming adapter. Partial output is never collected here."""

    def __init__(self, clock: Callable[[], int]):
        self.clock = clock
        self.billing_scope: str | None = None
        self.queued_ns: int | None = None
        self.check_send: Callable[[], None] | None = None
        self.inflight = False
        # A stream can finish generating before its usage and [DONE] frames.
        # This is a local observation, not an engine cancellation receipt.
        self.stream_finished_ns: int | None = None
        self.fields: dict = {}
        self.on_token: Callable[[int], None] | None = None
        self._closed = False

    def close(self) -> None:
        self.on_token = None
        self.check_send = None
        self._closed = True

    def authorize_send(self) -> None:
        if self._closed:
            raise ProviderError("REQUEST_DENIED")
        if self.check_send:
            self.check_send()

    def first_token(self) -> None:
        if not self._closed and "first_token_ns" not in self.fields:
            self.fields["first_token_ns"] = at = self.clock()
            if self.on_token:
                self.on_token(at)

    def usage(self, **fields) -> None:
        if self._closed:
            return
        sent = fields.get("wire_sends")
        if type(sent) is int and sent in (0, 1):
            self.fields["wire_sends"] = sent
        for key in ("wire_hash", "wire_body_sha256"):
            wire = fields.get(key)
            if isinstance(wire, str) and re.fullmatch("[0-9a-f]{64}", wire):
                self.fields[key] = wire
        reservation = fields.get("reservation_id")
        if isinstance(reservation, str) and re.fullmatch("[0-9a-f]{32}", reservation):
            self.fields["reservation_id"] = reservation
        for name in (
            "model",
            "provider",
            "model_id",
            "revision",
            "price_version",
            "prompt_hash",
        ):
            if name in fields:
                self.fields[name] = identifier(fields[name])
        if "token_usage" in fields and isinstance(fields["token_usage"], dict):
            allowed = {
                "input_tokens",
                "output_tokens",
                "prompt_tokens",
                "completion_tokens",
                "total_tokens",
                "cached_tokens",
                "reasoning_tokens",
            }
            self.fields["token_usage"] = {
                k: v
                for k, v in fields["token_usage"].items()
                if k in allowed and type(v) is int and v >= 0
            }
        for name in ("cost_usd", "cost", "cached_tokens", "queue_ms", "reserved_usd"):
            value = fields.get(name)
            if value is None:
                continue
            try:
                if Decimal(str(value)).is_finite() and 0 <= Decimal(str(value)):
                    self.fields[name] = (
                        str(value) if isinstance(value, Decimal) else value
                    )
            except (InvalidOperation, ValueError):
                continue
