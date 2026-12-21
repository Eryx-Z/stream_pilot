"""Exercise the actual sidecar through its public JSONL pipes."""

import asyncio
import json
import sys
from contextlib import asynccontextmanager

import pytest

from streampilot import pi_bridge


@asynccontextmanager
async def bridge():
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-u",
        "-m",
        "streampilot.pi_bridge",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    def send(kind, turn=1, **kwargs):
        record = json.dumps({"type": kind, "turn": turn, **kwargs})
        proc.stdin.write((record + "\n").encode())

    async def receive():
        line = await asyncio.wait_for(proc.stdout.readline(), 3)
        assert line, "unexpected EOF from Pi bridge"
        return json.loads(line)

    try:
        assert await receive() == {
            "type": "ready",
            "version": 1,
            "slots": 4,
            "limit": 32,
        }
        yield send, receive, proc
    finally:
        proc.stdin.close()
        try:
            await asyncio.wait_for(proc.wait(), 3)
        except TimeoutError:
            proc.kill()
            await proc.wait()
            raise


async def test_bridge_dispatches_before_seal_and_reuses_the_same_process():
    async with bridge() as (send, receive, proc):
        send("begin")
        assert await receive() == {"type": "inference.dispatch", "turn": 1}
        for i in range(1, 6):
            send("tool.proposed", id=i)
        for i in range(1, 5):
            assert await receive() == {"type": "tool.dispatch", "turn": 1, "id": i}
        # The fifth slot needs a receipt. Sealing the stream alone cannot release it.
        send("seal")
        send("tool.completed", id=2)
        assert await receive() == {"type": "tool.dispatch", "turn": 1, "id": 5}
        for i in (5, 4, 3, 1):
            send("tool.completed", id=i)
        assert await receive() == {"type": "settled", "turn": 1, "count": 5}
        send("begin", 2)
        assert await receive() == {"type": "inference.dispatch", "turn": 2}
        send("seal", 2)
        assert await receive() == {"type": "settled", "turn": 2, "count": 0}
    assert proc.returncode == 0


async def test_cancel_drops_unfinished_tickets_and_resets_the_turn():
    async with bridge() as (send, receive, proc):
        for turn in (1, 2):
            send("begin", turn)
            assert await receive() == {"type": "inference.dispatch", "turn": turn}
            send("tool.proposed", turn, id=1)
            assert await receive() == {"type": "tool.dispatch", "turn": turn, "id": 1}
            if turn == 1:
                send("cancel", turn)
                assert await receive() == {"type": "cancelled", "turn": turn}
            else:
                send("tool.completed", turn, id=1)
                send("seal", turn)
                assert await receive() == {"type": "settled", "turn": turn, "count": 1}
    assert proc.returncode == 0


@pytest.mark.parametrize(
    "line",
    [
        b'{"type":"tool.completed","turn":1,"id":2}\n',
        b'{"type":"tool.completed","turn":2,"id":1}\n',
        b'{"type":"tool.completed","turn":1,"id":true}\n',
        b'{"type":"tool.proposed","turn":1,"id":1}\n',
        b'{"type":"tool.proposed","turn":1,"id":2,"args":"sensitive"}\n',
        b'{"type":"seal","turn":true}\n',
        b'{"type":"seal","turn":2,"turn":1}\n',
        b'{"type":"seal","turn":1}',
        b"x" * 1025 + b"\n",
        b"",
    ],
)
async def test_bad_control_or_eof_never_releases_an_unfinished_batch(line):
    async with bridge() as (send, receive, proc):
        send("begin")
        assert (await receive())["type"] == "inference.dispatch"
        send("tool.proposed", id=1)
        assert (await receive())["type"] == "tool.dispatch"
        proc.stdin.write(line)
    assert proc.returncode != 0
    assert not await proc.stdout.read()
    error = await proc.stderr.read()
    assert b"sensitive" not in error and b"Traceback" not in error


async def test_invalid_input_device_is_rejected_instead_of_waiting_forever():
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "streampilot.pi_bridge",
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        output, error = await asyncio.wait_for(proc.communicate(), 2)
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    assert proc.returncode != 0
    assert not output and b"Traceback" not in error


async def test_expired_read_cannot_release_its_slot_without_a_remote_ack(capsys):
    reader = asyncio.StreamReader()
    for ticket in range(1, 6):
        message = {"type": "tool.proposed", "turn": 1, "id": ticket}
        reader.feed_data((json.dumps(message) + "\n").encode())
    # Leave the provider open. The expired read must force termination on its own.
    with pytest.raises(ValueError, match="batch failed"):
        await asyncio.wait_for(
            pi_bridge.batch(reader, 1, read_timeout_s=0.05), timeout=2
        )
    replies = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [r["id"] for r in replies if r["type"] == "tool.dispatch"] == [1, 2, 3, 4]
