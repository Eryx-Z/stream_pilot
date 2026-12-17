"""Passive integration points. No control, permit or result can originate here."""

from collections.abc import Awaitable, Callable

type Checkpoint = Callable[[str, dict], Awaitable[None]]


async def immediate(_name: str, _fields: dict) -> None:
    pass
