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
    "revision",
    "error_code",
    "deadline_error",
    "run_timeout_phase",
    "price_version",
    "errors",
    "validation_errors",
    "queue_ms",
)


def _cost(request: dict) -> str | None:
    raw = request.get("cost_usd")
    if raw is None:
        return None
    try:
        price = Decimal(str(raw))
    except InvalidOperation:
        return None
    if not price.is_finite() or price < 0:
        return None
    return str(price)


def _tokens(request: dict) -> dict:
    raw = request.get("token_usage", {})
    inputs = raw.get("input_tokens", raw.get("prompt_tokens"))
    outputs = raw.get("output_tokens", raw.get("completion_tokens"))
    total = raw.get("total_tokens")
    if total is None and inputs is not None and outputs is not None:
        total = inputs + outputs
    return {
        "input_tokens": inputs,
        "output_tokens": outputs,
        "total_tokens": total,
        "cached_tokens": raw.get("cached_tokens", request.get("cached_tokens")),
        "reasoning_tokens": raw.get("reasoning_tokens"),
    }


def calls(run: dict, profile: dict) -> list[dict]:
    items = []
    for index, r in enumerate(run["requests"]):
        prefix = index < run["prefix_requests"]
        invoked = r["invoked_ns"] is not None
        offline = prefix or profile["provider"] == "fixture-replay"
        free = offline or not invoked
        # Entry does not establish a physical send. A future transport can
        # supply its own independently verified wire receipt here.
        items.append(
            {
                **{k: r.get(k) for k in (*_IDENTIFIERS, *_TIMES)},
                "prefix": prefix,
                "wire_sends": 0 if free else None,
                "cost_usd": "0" if free else _cost(r),
                **(dict.fromkeys(_TOKENS, 0) if free else _tokens(r)),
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
    return {
        "attempts": len(items),
        "prefix_attempts": len(items) - len(measured),
        "measured_attempts": len(measured),
        "invocations": sum(r["invoked_ns"] is not None for r in measured),
        "returns": sum(r["returned_ns"] is not None for r in measured),
        "failed_attempts": sum(r["error_code"] is not None for r in measured),
        "repairs": sum(r["retry_index"] == 1 and not r["fallback"] for r in measured),
        "fallbacks": fallbacks,
        "fallback_rate": fallbacks / proposals if proposals else None,
        "retries": sum(r["retry_index"] > 0 for r in measured),
        "proposals": proposals,
        "unmetered_tokens": sum(r["total_tokens"] is None for r in measured),
        **totals,
    }
