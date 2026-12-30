"""Canonical JSON encoding for experiment manifests and result fingerprints."""

import json
from hashlib import sha256


def encode(value: object) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )


def digest(value: object) -> str:
    return sha256(encode(value).encode()).hexdigest()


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
