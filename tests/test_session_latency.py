"""Check the workload and its accounting independently of host speed."""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture
def bench(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import session_latency

    return session_latency


@pytest.mark.parametrize("protocol", ["proposal", "jsonl"])
async def test_edit_due_during_follow_up_reads(
    bench, monkeypatch, advance_loop, protocol
):
    tool = bench.ReadTool
    calls = []

    def with_stall(read, authorize):
        async def execute(call):
            calls.append((call.name, call.arguments["i"]))
            if call.name == "use" and call.arguments["i"] == 0:
                advance_loop(1.5)
            return await read(call)

        return tool(execute, authorize)

    monkeypatch.setattr(bench, "ReadTool", with_stall)
    monkeypatch.setattr(bench, "DELAY_MS", 1000)
    lag, elapsed = await bench.trial(list(range(1000)), protocol)
    assert calls == [("seed", i) for i in range(20)] + [("use", i) for i in range(4)]
    # The virtual stall passes the edit deadline by at least half a second.
    assert lag >= 500 and elapsed >= 1500


async def test_pairs_use_equal_json_bytes_and_exclude_memory_runs(bench, monkeypatch):
    timed = iter([(1, 20), (3, 40), (4, 30), (2, 10), (100, 200), (200, 300)])
    seen = []
    tracing = False

    def trace(enabled):
        nonlocal tracing
        tracing = enabled

    async def sample(value, protocol):
        assert protocol == "jsonl"
        seen.append((type(value), len(json.dumps(value).encode()), tracing))
        return (999, 999) if tracing else next(timed)

    monkeypatch.setattr(bench, "trial", sample)
    monkeypatch.setattr(
        bench,
        "tracemalloc",
        SimpleNamespace(
            start=lambda: trace(True),
            stop=lambda: trace(False),
            get_traced_memory=lambda: (100, 200),
        ),
    )
    string, array = await bench.measure(10000, runs=3, protocol="jsonl")
    assert not tracing
    assert [kind for kind, _, _ in seen] == [str, list, list, str, str, list, str, list]
    assert (
        {size for _, size, _ in seen} == {string["json_bytes"]} == {array["json_bytes"]}
    )
    assert [flag for _, _, flag in seen] == [False] * 6 + [True] * 2
    assert (string["amend_lag_ms"], array["amend_lag_ms"]) == (2, 4)
    assert (string["session_ms"], array["session_ms"]) == (20, 40)
    assert (string["reads_per_s"], array["reads_per_s"]) == (1200, 600)
    assert array["peak_bytes"] == string["peak_bytes"] == 200
