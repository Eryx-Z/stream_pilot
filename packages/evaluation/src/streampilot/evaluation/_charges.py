"""One measured receipt per durable call, independent of its eventual outcome."""

from decimal import Decimal, InvalidOperation, localcontext

_TOKENS = (
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "cached_tokens",
    "reasoning_tokens",
)
_TIMES = (
    "started_ns",
    "invoked_ns",
    "returned_ns",
    "first_token_ns",
    "structured_ns",
    "completed_ns",
    "delivered_ns",
    "validated_ns",
    "delivery_wait_ns",
    "deadline_ns",
)
_IDENTIFIERS = (
    "request_id",
    "call_id",
    "through_rev",
    "strategy",
    "retry_index",
    "fallback",
    "model",
    "provider",
    "model_id",
    "wire_hash",
    "wire_body_sha256",
    "reservation_id",
    "reserved_usd",
    "revision",
    "error_code",
    "deadline_error",
    "run_timeout_phase",
    "price_version",
    "errors",
    "validation_errors",
    "queue_ms",
)


def _cost(request: dict) -> tuple[str | None, str | None]:
    """Bound offline arithmetic before selecting precision or expanding powers."""
    raw = request.get("cost_usd")
    if raw is None:
        return None, "missing"
    try:
        price = Decimal(str(raw))
    except InvalidOperation:
        return None, "invalid_amount"
    if not price.is_finite() or price < 0:
        return None, "invalid_amount"
    if price.is_zero():
        return "0", None
    if (
        not Decimal("1e-128") <= price <= Decimal("1e128")
        or len(price.as_tuple().digits) > 128
    ):
        return None, "out_of_range"
    return str(price), None


def _count(raw: object) -> int | None:
    # Decimal strings are valid telemetry. Never expand an unbounded exponent,
    # round a fraction or assume a large binary float preserved all its digits.
    if type(raw) not in (int, str, Decimal, float):
        return None
    if type(raw) is float:
        return int(raw) if raw.is_integer() and 0 <= raw < 2**53 else None
    try:
        value = Decimal(raw)
    except InvalidOperation:
        return None
    if not value.is_finite() or not 0 <= value < 2**63:
        return None
    return int(value) if value == value.to_integral_value() else None


def _tokens(request: dict) -> dict:
    errors = {}
    raw = request.get("token_usage", {})
    if not isinstance(raw, dict):
        errors["token_usage"] = "invalid_record"
        raw = {}

    def field(key: str, alias: object = None) -> int | None:
        values = [_count(x) for x in (raw.get(key), alias) if x is not None]
        if not values:
            return None
        if None in values:
            errors[key] = "invalid_count"
        elif len(set(values)) > 1:
            errors[key] = "conflicting_aliases"
        else:
            return values[0]
        return None

    inputs = field("input_tokens", raw.get("prompt_tokens"))
    outputs = field("output_tokens", raw.get("completion_tokens"))
    cached = field("cached_tokens", request.get("cached_tokens"))
    reasoning = field("reasoning_tokens")
    total = field("total_tokens")
    if cached is not None and inputs is not None and cached > inputs:
        errors["cached_tokens"] = "exceeds_input"
        cached = None
    if reasoning is not None and outputs is not None and reasoning > outputs:
        errors["reasoning_tokens"] = "exceeds_output"
        reasoning = None
    # When only one side is reported, its count is a lower bound on the total.
    minimum = (inputs or cached or 0) + (outputs or reasoning or 0)
    complete = inputs is not None and outputs is not None
    if total is None and complete and "total_tokens" not in errors:
        total = minimum
    elif total is not None and (total < minimum or (complete and total != minimum)):
        errors["total_tokens"] = "inconsistent_total"
        total = None
    return {
        "input_tokens": inputs,
        "output_tokens": outputs,
        "total_tokens": total,
        "cached_tokens": cached,
        "reasoning_tokens": reasoning,
        "token_errors": errors,
    }


def calls(run: dict, profile: dict) -> list[dict]:
    items = []
    for index, r in enumerate(run["requests"]):
        prefix = index < run["prefix_requests"]
        invoked = r["invoked_ns"] is not None
        offline = prefix or profile["provider"] == "fixture-replay"
        sends = r.get("wire_sends") if "transport" in profile else None
        free = offline or not invoked or sends == 0
        price, error = ("0", None) if free else _cost(r)
        items.append(
            {
                **{k: r.get(k) for k in (*_IDENTIFIERS, *_TIMES)},
                **{k: r[k] for k in ("route", "route_reason", "upgrade") if k in r},
                "prefix": prefix,
                "wire_sends": 0 if free else sends,
                "cost_usd": price,
                "cost_error": error,
                **(
                    {"token_errors": {}, **dict.fromkeys(_TOKENS, 0)}
                    if free
                    else _tokens(r)
                ),
            }
        )
    return items


def usage(items: list[dict], successes: int, unknown_runs: int) -> dict:
    measured = [r for r in items if not r["prefix"]]
    unknown = sum(r["cost_usd"] is None for r in measured)
    charges = [Decimal(r["cost_usd"]) for r in measured if r["cost_usd"] is not None]
    with localcontext() as ctx:
        # Preserve tiny individual charges even next to large dollar amounts.
        ctx.prec = max(
            40,
            max((v.adjusted() for v in charges), default=0)
            - min((v.as_tuple().exponent for v in charges), default=0)
            + len(str(len(charges)))
            + 2,
        )
        known = sum(charges, Decimal(0))
        complete = not (unknown_runs or unknown)
        totals = {
            "known_usd": str(known),
            "unknown_attempts": unknown,
            "unknown_runs": unknown_runs,
            "total_usd": str(known) if complete else None,
            "per_success_usd": str(known / successes)
            if complete and successes
            else None,
        }
    for key in (*_TOKENS, "wire_sends"):
        values = [r[key] for r in measured]
        subtotal = sum(v for v in values if v is not None)
        totals[f"known_{key}"] = subtotal
        totals[key] = subtotal if None not in values and not unknown_runs else None
    proposals = sum(r["retry_index"] == 0 for r in measured)
    fallbacks = sum(bool(r["fallback"]) for r in measured)
    if any("upgrade" in r for r in measured):
        totals["upgrades"] = sum(bool(r.get("upgrade")) for r in measured)
    return {
        "attempts": len(items),
        "prefix_attempts": len(items) - len(measured),
        "measured_attempts": len(measured),
        "invocations": sum(r["invoked_ns"] is not None for r in measured),
        "returns": sum(r["returned_ns"] is not None for r in measured),
        "failed_attempts": sum(r["error_code"] is not None for r in measured),
        "repairs": sum(
            r["retry_index"] == 1 and not r["fallback"] and not r.get("upgrade")
            for r in measured
        ),
        "fallbacks": fallbacks,
        "fallback_rate": fallbacks / proposals if proposals else None,
        "retries": sum(r["retry_index"] > 0 for r in measured),
        "proposals": proposals,
        "unmetered_tokens": sum(r["total_tokens"] is None for r in measured),
        "invalid_token_receipts": sum(bool(r["token_errors"]) for r in measured),
        **totals,
    }
