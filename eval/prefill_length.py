"""Fit as many stable blocks as the remaining wait permits."""

from prefill_policy import select
from prefill_probe import BLOCK


def choose(arm, history, reads, encode, *, budget_ms):
    if arm != "E":
        return select(arm, history, reads, encode, budget_ms=budget_ms)
    if budget_ms < 450 or not reads:
        return None, "time" if reads else "empty"

    # Reuse D's checks on the full candidate, including its simulated
    # extension. Every shorter prefix of this candidate is also stable.
    full, reason = select("D", history, reads, encode, budget_ms=float("inf"))
    if full is None:
        return None, reason
    available = (len(full) - 1) // BLOCK
    if budget_ms >= 450 + 350 * (available - 1):
        return full, reason
    fit = 1 + int((budget_ms - 450) // 350)
    end = fit * BLOCK
    for prior in reversed(history):
        if encode(prior)[:end] == full[:end]:
            return None, "cached"
    return full[: end + 1], "reduced"
