"""Prepare an optional prefill from accepted reads only, never the next turn."""

import json

from prefill_probe import BLOCK


def preview(previous, receipts):
    system, user = previous
    if receipts is None:
        # B: the historical prompt with the expected opening, no tool result.
        suffix = '{"append": {"receipts": ['
    else:
        delta = {"append": {"receipts": receipts}}
        suffix = json.dumps(delta, ensure_ascii=False, sort_keys=True)
    return [system, dict(user, content=user["content"] + "\n" + suffix)]


def select(arm, history, receipts, encode, *, budget_ms):
    """Return the provisional prompt and reason, using no future inputs."""
    if arm == "A":
        return None, "baseline"
    if arm == "B":
        return preview(history[-1], None), "history"
    if not receipts:
        return None, "empty"
    prompt = preview(history[-1], receipts)
    if arm == "C":
        return prompt, "receipt"
    if arm != "D":
        raise ValueError(arm)
    if budget_ms < 450:
        return None, "time"
    tokens = encode(prompt)
    end = (len(tokens) - 1) // BLOCK * BLOCK
    if end < BLOCK:
        return None, "short"
    # A previous input may already provide this checkpoint.
    for old in reversed(history):
        ids = encode(old)
        if (len(ids) - 1) // BLOCK * BLOCK == end and ids[:end] == tokens[:end]:
            return None, "cached"
    if budget_ms < 450 + 350 * (end // BLOCK - 1):
        return None, "time"
    extension = encode(preview(history[-1], [*receipts, {}]))
    if tokens[: end + 1] != extension[: end + 1]:
        return None, "tail"
    return tokens[: end + 1], "clipped"
