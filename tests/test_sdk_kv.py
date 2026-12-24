"""Append is presentation only. Background work cannot authorize or publish."""

import asyncio
import json
from dataclasses import replace

import pytest

from streampilot import (
    Agent,
    Incomplete,
    NativeProtocol,
    ReadTool,
    Receipt,
    ToolCall,
    Turn,
    VllmChat,
)
from streampilot.agent import Pending, vllm

URL = "http://127.0.0.1:18086/v1"
DONE = '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'
READ = '{"type":"TOOL_CALL","name":"fast","arguments":{}}\n{"type":"TOOL_CALL","name":"slow","arguments":{}}\n'


def test_options_are_explicit():
    def make(**kw):
        return Agent(None, {}, verify=lambda *_: True, **kw)

    with pytest.raises(ValueError, match="context_mode"):
        make(context_mode="invalid")
    with pytest.raises(ValueError, match="JSONL"):
        make(context_mode="append", protocol=NativeProtocol())
    for mode in ("append", "snapshot"):
        with pytest.raises(ValueError, match="VllmChat"):
            make(context_mode=mode, async_prefill=True)
    with pytest.raises(ValueError):
        VllmChat(URL, block_tokens=0)
    with pytest.raises(ValueError):
        VllmChat("http://example.com/v1")


async def test_append_preserves_history_across_coalesced_edits_and_resets_on_replacement():
    seen = []

    async def chat(messages):
        seen.append(messages[1]["content"])
        yield DONE

    model = Agent(chat, {}, verify=lambda *_: True, context_mode="append").adapter()
    pending = Pending("m1.t1", ToolCall("lookup"))
    receipt = Receipt(pending.call_id, pending.call, "AMD")
    first = Turn(
        1,
        "m2",
        2,
        ("lookup",),
        (),
        (pending,),
        (),
        progress={"price": "pending"},
        incomplete=Incomplete(("price",)),
    )
    next_turn = replace(
        first,
        inference_id="m3",
        pending=(),
        receipts=(receipt,),
        progress={"price": "done"},
        incomplete=None,
    )
    amended = replace(
        next_turn,
        revision=3,
        receipts=(),
        previous_receipts=(receipt,),
        amendments=("Intel", "latest price"),
    )
    # Same goal text, immediately followed by another amendment.
    revised = replace(
        first,
        revision=5,
        amendments=("today",),
        pending=(),
        progress=None,
        incomplete=None,
    )
    for turn in (first, next_turn, amended, revised):
        assert len([frame async for frame in model(turn)]) == 2
    assert seen[1].startswith(seen[0] + "\n")
    change = json.loads(seen[1].splitlines()[-1])
    assert change["append"]["receipts"][0]["value"] == "AMD"
    assert change["remove"] == {"pending": ["m1.t1"]}
    assert change["set"]["progress"]["tasks"] == {"price": "done"}
    assert change["clear"] == ["finish_feedback"]
    assert seen[2].startswith(seen[1] + "\n") and seen[2].count("AMD") == 1
    assert json.loads(seen[2].split("\n")[-1])["append"] == {
        "amendments": ["Intel", "latest price"],
        "previous_call_ids": ["m1.t1"],
    }
    assert "AMD" not in seen[3] and json.loads(seen[3])["amendments"] == ["today"]


@pytest.mark.parametrize(
    "outcome", ["completed", "failed", "skipped", "cancelled", "revise", "cancel"]
)
async def test_while_waiting_for_another_read(monkeypatch, outcome):
    started, stop, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
    seen, previews, executed = [], [], []

    async def chat(self, messages):
        seen.append((self._salt, messages[1]["content"]))
        yield READ if len(seen) == 1 else DONE

    async def prefill(self, messages, extension):
        previews.append((self._salt, messages[1]["content"]))
        started.set()
        try:
            if outcome in ("cancelled", "revise", "cancel"):
                await asyncio.Future()
            if outcome == "failed":
                raise OSError
            return 0 if outcome == "skipped" else 2176
        finally:
            closed.set()

    async def read(call):
        executed.append(call.name)
        if call.name == "slow":
            await stop.wait()
        return call.name + " data"

    monkeypatch.setattr(VllmChat, "__call__", chat)
    monkeypatch.setattr(VllmChat, "prefill", prefill)
    tool = ReadTool(read, lambda *_: True)
    agent = Agent(
        VllmChat(URL),
        {"fast": tool, "slow": tool},
        verify=lambda *_: True,
        context_mode="append",
        async_prefill=True,
    )
    async with agent.start("get both", timeout=3) as session:
        await asyncio.wait_for(started.wait(), 1)
        if outcome == "revise":
            session.revise("get both")
        elif outcome == "cancel":
            session.cancel()
        else:
            stop.set()
        result = await session.result()
    assert sorted(executed) == ["fast", "slow"]
    assert closed.is_set() and len(previews) == 1
    assert previews[0][0] == seen[0][0]
    assert "fast data" in previews[0][1] and "slow data" not in previews[0][1]
    expected = "cancelled" if outcome in ("revise", "cancel") else outcome
    assert getattr(session.prefill_stats, expected) == 1
    assert session.prefill_stats.prompt_tokens == (
        2176 if outcome == "completed" else 0
    )
    if outcome == "cancel":
        assert len(seen) == 1 and result.status == "CANCELLED"
    else:
        assert result.status == "COMPLETED" and result.text == "ok"
        assert len(seen) == 2 and seen[0][0] == seen[1][0]
        if outcome == "revise":
            assert seen[1][1] == seen[0][1] and not result.receipts
        else:
            assert seen[1][1].count("fast data") == 1 and "slow data" in seen[1][1]
    assert (await agent.start("separate").result()).text == "ok"
    assert seen[-1][0] != seen[0][0] and json.loads(seen[-1][1])["goal"] == "separate"


async def test_server_template_alignment_and_session_salt(monkeypatch):
    requests = []

    async def post(url, body):
        requests.append((url, body))
        if url.endswith("/tokenize"):
            ids = body["messages"]
            return {"tokens": ids, "count": len(ids)}
        return {"usage": {"prompt_tokens": len(body["prompt"]), "completion_tokens": 1}}

    monkeypatch.setattr(vllm, "_post", post)
    chat = VllmChat(URL, block_tokens=3)
    assert await chat.prefill([1, 2], []) == 0 and len(requests) == 1
    assert await chat.prefill([1, 2, 3, 4, 5, 6], [1, 2, 3, 4, 7, 8]) == 3
    url, body = requests[-1]
    assert url == URL + "/completions" and body["prompt"] == [1, 2, 3]
    assert body["cache_salt"] == chat._salt and body["max_tokens"] == 1
    assert body["add_special_tokens"] is False
    chat._counts["input_tokens"] = 4
    assert await chat.prefill([1, 2, 3, 4, 5], []) == 0
    assert len(requests) == 5


@pytest.mark.parametrize("outcome", ["denied", "failed", "budget", "disabled"])
async def test_no_background_call_on_ineligible_receipts(monkeypatch, outcome):
    from streampilot import Limits
    from streampilot.reads import guarded_agent

    previews, history = [], []
    release = asyncio.Event()

    async def chat(self, messages):
        history.append(messages)
        yield READ if len(history) == 1 else DONE

    async def prefill(self, *args):
        previews.append(args)
        return 0

    async def read(call):
        if call.name == "slow":
            await release.wait()
        elif outcome == "failed":
            raise ValueError
        return "data"

    monkeypatch.setattr(VllmChat, "__call__", chat)
    monkeypatch.setattr(VllmChat, "prefill", prefill)
    tool = ReadTool(read, lambda _, c: c.name == "slow" or outcome != "denied")
    agent = guarded_agent(
        VllmChat(URL),
        {"fast": tool, "slow": tool},
        verify=lambda *_: True,
        context_mode="append",
        async_prefill=outcome != "disabled",
        limits=Limits(max_requests=1 if outcome == "budget" else 3),
    )
    async with agent.start("read", timeout=2) as session:
        async for event in session.events():
            if event.kind == "idle.start" and event.detail == "m1.t2":
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                release.set()
    result = await session.result()
    assert release.is_set() and not previews
    if outcome == "budget":
        assert result.reason == "INFERENCE_LIMIT"
    else:
        assert result.status == "COMPLETED"
        assert history[1][1]["content"].startswith(history[0][1]["content"] + "\n")


def test_append_reconstructs_archived_amendment_snapshots():
    """Independently fold the actual SDK encoding across historical revisions."""
    import gzip
    from pathlib import Path

    archive = (
        Path(__file__).resolve().parents[1]
        / "reports/append-ablation/sessions.jsonl.gz"
    )
    turns = appended = 0
    with gzip.open(archive) as data:
        for row in map(json.loads, data):
            adapter = Agent(
                lambda wire: wire, {}, verify=lambda *_: False, context_mode="append"
            ).adapter()
            prior = None
            for turn in row["turns"]:
                messages = turn["messages"]
                encoded = adapter._chat(messages)[1]["content"]
                if prior is not None:
                    assert encoded.startswith(prior + "\n")
                    appended += 1
                prior = encoded
                state, *updates = map(json.loads, encoded.split("\n"))
                for update in updates:
                    for key in update.get("clear", []):
                        del state[key]
                    for key, ids in update.get("remove", {}).items():
                        state[key] = [p for p in state[key] if p["call_id"] not in ids]
                    for key, values in update.get("append", {}).items():
                        state.setdefault(key, []).extend(values)
                    state.update(update.get("set", {}))
                target = json.loads(messages[1]["content"])
                assert json.dumps(state, sort_keys=True) == json.dumps(
                    target, sort_keys=True
                )
                turns += 1
    assert (turns, appended) == (446, 344)
