"""Strict JSON objects shared by the wire protocols. No application schema."""

import json


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate field")
    return result


def load_object(raw: str | bytes) -> dict:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    value = json.loads(raw, object_pairs_hook=_unique)
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")  # noqa: TRY004 - invalid wire value
    # Reject unpaired surrogates, NaN, infinity and floating point overflow.
    json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    return value
