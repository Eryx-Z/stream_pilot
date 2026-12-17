"""Advance real asyncio timers at a known handoff, independently of disk speed."""

import asyncio

import pytest


@pytest.fixture
async def advance_loop(monkeypatch):
    loop = asyncio.get_running_loop()
    real_time = loop.time
    offset = 0

    def advance(seconds):
        nonlocal offset
        offset += seconds

    monkeypatch.setattr(loop, "time", lambda: real_time() + offset)
    return advance
