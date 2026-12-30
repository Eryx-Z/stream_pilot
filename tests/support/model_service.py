"""Exercise model providers from the same public boundaries as an experiment."""

import asyncio
import json
from contextlib import asynccontextmanager
from functools import partial

encode = partial(
    json.dumps,
    sort_keys=True,
    ensure_ascii=False,
    allow_nan=False,
    separators=(",", ":"),
)

SECRET = "PRIVATE-SYNTHETIC-NEVER-STORED"
USAGE = {
    "prompt_tokens": 120,
    "completion_tokens": 48,
    "prompt_tokens_details": {"cached_tokens": 2},
    "total_tokens": 168,
}


def chat(body, answer):
    envelope = {
        "id": "chatcmpl-1",
        "model": body["model"],
        "object": "chat.completion.chunk",
    }

    def choice(delta, finish=None):
        return {
            **envelope,
            "choices": [{"index": 0, "finish_reason": finish, "delta": delta}],
        }

    text = answer if isinstance(answer, str) else encode(answer)
    return [
        choice({"role": "assistant", "content": ""}),
        choice({"reasoning_content": SECRET}),
        choice({"content": text[:21]}),
        choice({"content": text[21:]}),
        choice({}, "stop"),
        {**envelope, "choices": [], "usage": USAGE.copy()},
        "[DONE]",
    ]


async def packet(writer, frame):
    text = encode(frame) if isinstance(frame, dict) else frame
    data = ("data: " + text + "\r\n\r\n").encode()
    # Deliberately unrelated SSE and TCP boundaries.
    for i in range(0, len(data), 11):
        writer.write(data[i : i + 11])
        await writer.drain()


@asynccontextmanager
async def service(responder, *, kind="text/event-stream", status=200):
    requests = []
    tasks = set()
    errors = []

    async def handle(reader, writer):
        task = asyncio.current_task()
        tasks.add(task)
        try:
            block = (await reader.readuntil(b"\r\n\r\n")).decode().split("\r\n")
            headers = dict(line.lower().split(": ", 1) for line in block[1:] if line)
            body = json.loads(await reader.readexactly(int(headers["content-length"])))
            requests.append((block[0], headers, body))
            writer.write(
                (
                    f"HTTP/1.1 {status} test\r\nContent-Type: {kind}; charset=utf-8\r\n"
                    "Location: /forbidden\r\nConnection: close\r\n\r\n"
                ).encode()
            )
            await writer.drain()
            await responder(writer, body)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except (
            ValueError,
            KeyError,
            RuntimeError,
            AssertionError,
            TypeError,
            IndexError,
        ) as exc:
            errors.append(exc)
        finally:
            writer.close()
            tasks.discard(task)

    async with await asyncio.start_server(handle, "127.0.0.1", 0) as http:
        try:
            yield f"http://127.0.0.1:{http.sockets[0].getsockname()[1]}/v1", requests
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    if errors:
        raise errors[0]
