"""Event loop controls for deterministic timing and task scheduling tests."""

import asyncio

import pytest
from support.clock import advance_loop

__all__ = ["advance_loop", "task_factory"]


@pytest.fixture(params=[None, asyncio.eager_task_factory], ids=["default", "eager"])
async def task_factory(request):
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    loop.set_task_factory(request.param)
    try:
        yield
    finally:
        loop.set_task_factory(previous)
