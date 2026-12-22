"""Local filtering must never control formal chat or supply speculative IDs."""

import asyncio
from collections import Counter
from itertools import batched, permutations
from pathlib import Path
from threading import get_ident

import pytest

from streampilot import VllmChat
from streampilot.agent import vllm

URL = "http://127.0.0.1:18086/v1"


@pytest.mark.parametrize("bad", [False, 0, "model", asyncio.sleep])
def test_local_counter_is_synchronous(bad):
    with pytest.raises(ValueError, match="local_token_count"):
        VllmChat(URL, local_token_count=bad)


@pytest.mark.parametrize("count", [0, "3", True, -1])
async def test_invalid_count_is_rejected(count):
    model = VllmChat(URL, local_token_count=lambda _: count)
    with pytest.raises(ValueError, match="local token count"):
        await model.prefill([], [])


@pytest.mark.parametrize("count,expected", [(5, 0), (6, 6), (100, 6)])
async def test_prefill_filter_uses_next_block_and_preserves_remote_ids(
    monkeypatch, count, expected
):
    thread = get_ident()
    requests = []
    messages = [{"role": "user", "content": "full preview"}]
    extension = [{"role": "user", "content": "longer"}]

    def local(batch):
        assert get_ident() != thread
        batch[0]["content"] = "changed"
        return count

    async def post(url, body):
        requests.append(url)
        if url.endswith("/tokenize"):
            suffix = 7 if body["messages"] == messages else 8
            return {"tokens": [11, 12, 13, 14, 15, 16, suffix], "count": 7}
        assert body["prompt"] == [11, 12, 13, 14, 15, 16]
        return {"usage": {"prompt_tokens": 6, "completion_tokens": 1}}

    monkeypatch.setattr(vllm, "_post", post)
    model = VllmChat(URL, block_tokens=3, local_token_count=local)
    model._counts["input_tokens"] = 5
    assert await model.prefill(messages, extension) == expected
    assert messages[0]["content"] == "full preview"
    assert len(requests) == (3 if expected else 0)


def test_balanced_concurrency_schedule(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    from sdk_concurrency import CASES, jobs

    plan = list(jobs())
    assert len(plan) == 72
    for clients in (1, 2, 4):
        subset = [j for j in plan if len(j["indices"]) == clients]
        orders = Counter()
        for triple in batched(subset, 3):
            assert len({tuple(j["indices"]) for j in triple}) == 1
            orders[tuple(j["arm"] for j in triple)] += 1
        assert orders == {order: len(subset) // 18 for order in permutations("APF")}
        for arm in "APF":
            assert Counter(
                i for j in subset if j["arm"] == arm for i in j["indices"]
            ) == {i: 2 if clients == 4 else 1 for i in range(len(CASES))}
