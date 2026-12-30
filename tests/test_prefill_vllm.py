"""Exercise speculative vLLM requests over a loopback mock transport."""

import json

import pytest
from support.model_service import service

from streampilot.agent import VllmChat
from streampilot.agent.local import options
from streampilot.optimizations._vllm import warm
from streampilot.providers.telemetry import ProviderError

MESSAGES = [{"role": "user", "content": "first"}]
EXTENDED = [{"role": "user", "content": "first\nnext"}]


def tokens(*ids):
    return {"tokens": ids, "count": len(ids)}


def completion(n, output=1):
    return {
        "model": "test",
        "choices": [{"text": '{"type":"FINISH"}'}],
        "usage": {
            "prompt_tokens": n,
            "completion_tokens": output,
            "total_tokens": n + output,
        },
    }


def server(*responses):
    replies = iter(responses)

    async def respond(writer, body):
        reply = next(replies)
        writer.write(reply if isinstance(reply, bytes) else json.dumps(reply).encode())
        await writer.drain()

    return service(respond, kind="application/json")


@pytest.mark.parametrize(
    "preview,extension,floor,end",
    [
        # Exact boundary, unaligned previous request.
        (tokens(0, 1, 2, 3, 4, 5), tokens(0, 1, 2, 3, 4, 5, 6), 5, 6),
        # The changing suffix invalidates the last block.
        (tokens(0, 1, 2, 3, 4, 5), tokens(0, 1, 2, 3, 7, 8), 2, 3),
    ],
)
async def test_warm_only_stable_blocks_in_chat_namespace(
    preview, extension, floor, end
):
    async with server(preview, extension, completion(end)) as (url, requests):
        model = VllmChat(url, model="test")
        assert await warm(model, MESSAGES, EXTENDED, block_tokens=3, floor=floor) == end

    for (method, _, body), messages in zip(
        requests[:2], (MESSAGES, EXTENDED), strict=True
    ):
        assert method == "POST /tokenize HTTP/1.1"
        assert body == {
            "model": "test",
            "messages": messages,
            "add_generation_prompt": True,
            "chat_template_kwargs": options()["chat_template_kwargs"],
        }
    method, _, body = requests[2]
    assert method == "POST /v1/completions HTTP/1.1"
    assert body == {
        "model": "test",
        "prompt": list(range(end)),
        "add_special_tokens": False,
        "max_tokens": 1,
        "seed": options()["seed"],
        "temperature": options()["temperature"],
        "cache_salt": model.cache_options()["cache_salt"],
    }


@pytest.mark.parametrize(
    "replies,floor",
    [
        ([tokens(1, 2)], 0),
        ([tokens(1, 2, 3, 4, 5)], 4),
        ([tokens(1, 2, 3, 4, 5, 6), tokens(1, 2, 3, 9, 8, 7)], 3),
        ([tokens(*range(1025))], 0),  # No room for the discarded sample.
    ],
)
async def test_skip_when_no_new_block_fits(replies, floor):
    async with server(*replies) as (url, requests):
        model = VllmChat(url, context_tokens=1025)
        assert await warm(model, MESSAGES, EXTENDED, block_tokens=3, floor=floor) == 0
    assert len(requests) == len(replies)


@pytest.mark.parametrize(
    "reply",
    [
        tokens(-1),
        tokens(True),
        tokens(1.0),
        tokens(),
        {"tokens": [1], "count": True},
        {"tokens": [1], "count": 2},
        b'{"count":1,"tokens":[0],"tokens":[1]}',
    ],
)
async def test_both_tokenizations_must_be_valid(reply):
    async with server(tokens(1, 2, 3), reply) as (url, requests):
        with pytest.raises(ProviderError):
            await warm(VllmChat(url), MESSAGES, EXTENDED, block_tokens=3, floor=0)
    assert len(requests) == 2


async def test_tokenizer_response_size_is_bounded():
    oversized = b" " * (4 * 1024 * 1024) + b'{"count":1,"tokens":[1]}'
    async with server(oversized) as (url, _):
        with pytest.raises(ProviderError):
            await warm(VllmChat(url), MESSAGES, EXTENDED, block_tokens=3, floor=0)


@pytest.mark.parametrize(
    "reply",
    [
        completion(2),
        completion(3, 2),
        completion(3, True),
        {**completion(3), "model": "wrong"},
        {**completion(3), "error": "failed"},
    ],
)
async def test_bad_completion_never_counts_as_warmed(reply):
    async with server(tokens(1, 2, 3), tokens(1, 2, 3, 4), reply) as (url, _):
        with pytest.raises(ProviderError):
            await warm(
                VllmChat(url, model="test"), MESSAGES, EXTENDED, block_tokens=3, floor=0
            )
