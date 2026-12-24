"""Shared local model identifiers and loopback endpoints."""

from .streaming import QWEN4, loopback

__all__ = ["LEGACY_9B", "QWEN4", "SMALL", "default_endpoint", "loopback"]

LEGACY_9B = "Qwen/Qwen3.5-9B"
SMALL = "Qwen/Qwen3.5-2B"
_PORTS = {LEGACY_9B: 18082, SMALL: 18083, QWEN4: 18084}


def default_endpoint(model: str) -> str:
    if model not in _PORTS:
        raise ValueError("本地模型未登记")
    return f"http://127.0.0.1:{_PORTS[model]}/v1"
