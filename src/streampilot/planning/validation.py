"""Small, deterministic validators for the untrusted proposal boundary."""

from streampilot._json import load_object
from streampilot.core.journal import encode


class ProposalError(ValueError):
    def __init__(self, code: str, path: str, message: str):
        super().__init__(message)
        self.path, self.code = path, code

    def as_dict(self) -> dict:
        return {"code": self.code, "path": self.path, "message": str(self)}


def parse_proposal(raw: str | bytes | dict) -> dict:
    """Decode a single complete UTF-8 object. No fragments, NaN or duplicate keys."""
    try:
        if isinstance(raw, dict):
            raw = encode(raw)
        return load_object(raw)
    except (ValueError, TypeError, RecursionError, OverflowError) as error:
        raise ProposalError(
            "INVALID_JSON", "$", "需要完整且无重复键的 JSON 对象"
        ) from error


def fields(
    value: object, path: str, required: set[str], optional: tuple[str, ...] = ()
) -> dict:
    if not isinstance(value, dict):
        raise ProposalError("TYPE", path, "需要对象")
    if missing := required - value.keys():
        raise ProposalError("MISSING_FIELD", f"{path}.{min(missing)}", "缺少必填字段")
    if value.keys() - required - set(optional):
        raise ProposalError("UNKNOWN_FIELD", path, "含有未注册的字段")
    return value


def array(value: object, path: str, *, empty: bool = False) -> list:
    if not isinstance(value, list) or (not value and not empty):
        raise ProposalError("INVALID_ARRAY", path, "需要有效的数组")
    return value


def unique(values: list, path: str) -> list:
    if len(values) != len(set(values)):
        raise ProposalError("DUPLICATE", path, "集合成员不能重复")
    return sorted(values)
