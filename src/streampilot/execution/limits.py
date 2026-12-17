"""A run shares quotas across revisions, fallback calls, and process restarts."""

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


class Budget:
    def __init__(self, limits: Limits, events: list[dict], delivered: int):
        self.limits = limits
        self.requests = sum(e["type"] == "model.started" for e in events)
        self.tools = max(
            delivered, sum(e["type"] in {"tool.sent", "write.sent"} for e in events)
        )

    def remaining(self) -> dict:
        return {
            "max_requests": self.limits.max_requests,
            "max_tools": self.limits.max_tools,
            "remaining_requests": max(0, self.limits.max_requests - self.requests),
            "remaining_tools": max(0, self.limits.max_tools - self.tools),
        }
