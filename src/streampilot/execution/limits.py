"""Request, tool and time limits for one Agent run."""

from dataclasses import dataclass
from sys import float_info


def valid_timeout(seconds: object) -> bool:
    """The event loop needs a positive duration representable as a float."""
    return type(seconds) in (int, float) and 0 < seconds <= float_info.max


@dataclass(frozen=True)
class Limits:
    max_requests: int = 12
    max_tools: int = 40
    model_timeout_s: float = 30
    read_timeout_s: float = 15
    # Per revision, count follow-ups for each distinct set of Incomplete labels.
    max_retries_per_missing_set: int = 1

    def __post_init__(self):
        counts = self.max_requests, self.max_tools, self.max_retries_per_missing_set
        if any(type(v) is not int or v < 0 for v in counts):
            raise ValueError("模型请求、工具调用和补充重试次数须为非负整数")
        if not valid_timeout(self.model_timeout_s) or not valid_timeout(
            self.read_timeout_s
        ):
            raise ValueError("模型和读取超时须为正数")
