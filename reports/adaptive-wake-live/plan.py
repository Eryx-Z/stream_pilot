"""Prespecified cases, subsets and paired order. Times in ms, invisible to the model."""

from itertools import permutations
from typing import NamedTuple


class Scenario(NamedTuple):
    scenario: str
    group: str
    branch: str
    locate_ms: int
    check_ms: int
    line_ms: int
    extra_ms: int = 0


CASES = (
    Scenario("pytest-line", "pytest", "A", 0, 0, 0),
    Scenario("pytest-chain", "pytest", "C", 0, 0, 0),
    Scenario("slow-fast", "wide", "A", 20, 1200, 8),
    Scenario("slow-slow", "wide", "A", 20, 1800, 950),
    Scenario("slow-first", "wide", "A", 600, 2400, 850),
    Scenario("chain-early", "wide", "C", 20, 1400, 8, 650),
    Scenario("chain-wide", "wide", "C", 20, 2600, 180, 850),
    Scenario("edge", "edge", "A", 20, 360, 1000),
    Scenario("edge-slow-first", "edge", "A", 800, 1100, 500),
    Scenario("chain-edge", "edge", "C", 20, 950, 80, 400),
    Scenario("burst", "short", "A", 20, 8, 8),
    Scenario("fork-long", "short", "B", 20, 8, 900, 900),
    Scenario("fork-short", "short", "B", 20, 8, 8, 650),
    Scenario("chain-late", "short", "C", 20, 8, 800, 40),
    Scenario("no-next", "none", "none", 20, 8, 0),
    Scenario("no-next-slow", "none", "none", 20, 1200, 0),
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
    "Event",
    "Wait",
    "Finish",
    "Text",
)
MODES = ("batch", "immediate", "adaptive")
ORDERS = tuple(permutations(MODES))
TESTS = (
    "test_agent_runtime",
    "test_agent_session",
    "test_agent_write",
    "test_agent_adapters",
    "test_partial_reads",
    "test_write_core",
    "test_read_contracts",
)


def schedule(mode):
    assert mode in MODES
    return {
        "partial_reads": mode != "batch",
        "adaptive_wake": mode == "adaptive",
        "coalesce_ms": 0,
    }


def plan():
    for i, symbol in enumerate(SYMBOLS):
        for j in range(len(CASES)):
            k = (j + 5 * i) % len(CASES)
            # Every case gets each of the six orders twice. Keep triplets together.
            for mode in ORDERS[(i + k) % len(ORDERS)]:
                yield symbol, CASES[k], mode
