"""HTTP requests and bounded response bodies for local model providers."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Protocol
from urllib.parse import urlsplit

from streampilot._json import load_object

from .telemetry import ProviderError


class Response(Protocol):
    headers: list[tuple[bytes, bytes]]

    def aiter_stream(self) -> AsyncIterator[bytes]: ...


@asynccontextmanager
async def post_stream(url: str, body: dict) -> AsyncIterator[Response]:
    # Offline sessions and trace replay need no HTTP client.
    import httpcore

    async with (
        httpcore.AsyncConnectionPool(retries=0) as pool,
        pool.stream(
            "POST",
            url,
            # Keep the required brackets around IPv6 loopback addresses.
            headers={"Content-Type": "application/json", "Host": urlsplit(url).netloc},
            content=json.dumps(body, allow_nan=False).encode(),
        ) as response,
    ):
        if response.status != 200:
            raise ProviderError("PROVIDER_ERROR")
        yield response


async def content(response: Response) -> AsyncIterator[bytes]:
    size = 0
    async for chunk in response.aiter_stream():
        size += len(chunk)
        if size > 4 * 1024 * 1024:
            raise ProviderError("PROVIDER_ERROR")
        yield chunk
        # A perpetually readable socket must not defeat task deadlines or user control.
        await asyncio.sleep(0)


def provider_json(data: bytes) -> dict:
    try:
        return load_object(data)
    except (ValueError, TypeError, RecursionError, OverflowError):
        raise ProviderError("PROVIDER_ERROR") from None


async def post_json(url: str, **body) -> dict:
    async with post_stream(url, body) as response:
        data = provider_json(b"".join([part async for part in content(response)]))
    if data.get("error") is not None:
        raise ProviderError("PROVIDER_ERROR")
    return data
