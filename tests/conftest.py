"""Event loop controls for deterministic timing and task scheduling tests."""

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


@pytest.fixture(params=[None, asyncio.eager_task_factory], ids=["default", "eager"])
async def task_factory(request):
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    loop.set_task_factory(request.param)
    try:
        yield
    finally:
        loop.set_task_factory(previous)
