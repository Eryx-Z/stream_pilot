"""Comparisons of immutable JSON evidence, independent of the participant."""

import json
from hashlib import sha256


def digest(report: object) -> str:
    content = json.dumps(
        report, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )
    return sha256(content.encode()).hexdigest()


def same(left: dict, right: dict, keys: tuple[str, ...]) -> bool:
    return all(
        k in left
        and k in right
        and type(left[k]) is type(right[k])
        and left[k] == right[k]
        for k in keys
    )
