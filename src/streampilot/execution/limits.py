"""Request, tool and time limits for one Agent run."""

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class Limits:
    max_requests: int = 12
    max_tools: int = 40
    model_timeout_s: float = 30
    read_timeout_s: float = 15

    def __post_init__(self):
        if any(
            type(v) is not int or v < 0 for v in (self.max_requests, self.max_tools)
        ):
            raise ValueError("模型请求或工具次数须为非负整数")
        if any(
            not math.isfinite(v) or v <= 0
            for v in (self.model_timeout_s, self.read_timeout_s)
        ):
            raise ValueError("模型和读取超时须为正数")
