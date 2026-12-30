"""The application sees a class name and task, never the scheduling mode."""

from typing import NamedTuple


class Case(NamedTuple):
    scenario: str
    branch: str
    check_ms: int
    line_ms: int
    extra_ms: int = 0


CASES = (
    Case("burst", "A", 8, 8),
    Case("fast-slow", "A", 8, 1000),
    Case("slow-fast", "A", 900, 8),
    Case("edge", "A", 360, 1000),
    Case("slow-slow", "A", 900, 1000),
    Case("fork-long", "B", 8, 900, 900),
    Case("fork-short", "B", 8, 8, 650),
    Case("chain-early", "C", 1400, 8, 650),
    Case("chain-late", "C", 8, 800, 40),
    Case("no-next", "none", 8, 0),
)
SYMBOLS = (
    "Agent",
    "Session",
    "NativeProtocol",
    "Limits",
    "ReadTool",
    "JsonlProtocol",
    "VllmChat",
    "ToolCall",
)
MODES = ("batch", "immediate", "fixed", "adaptive")


def plan():
    for i, symbol in enumerate(SYMBOLS):
        for j in range(len(CASES)):
            k = (j + 3 * i) % len(CASES)
            # Williams order: each position and each ordered transition twice
            # per case. Keep all four sessions with the same input adjacent.
            for offset in (0, 1, 3, 2):
                yield symbol, CASES[k], MODES[(i + k + offset) % 4]
