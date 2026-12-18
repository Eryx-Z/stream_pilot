"""H5 development checks. Only scripted content and loopback SSE are used here."""

import asyncio

import pytest
from test_providers import SECRET, chat, packet, service

from streampilot.core.journal import encode
from streampilot.evaluation import cases, duplex
from streampilot.evaluation._files import read
from streampilot.execution.semantic import ProviderError, Telemetry
from streampilot.providers import transport
from streampilot.providers.replay import ReplayPlanner


async def test_done_closes_window_even_without_finish_reason():
    telemetry = Telemetry(iter((5, 10)).__next__)
    profile = {"model": "sample"}
    frame = chat(profile, "test")[2]

    class Truncated:
        async def aiter_stream(self):
            yield b"data: " + encode(frame).encode() + b"\n\ndata: [DONE]\n\n"
            # The socket may stay open after [DONE].
            assert telemetry.stream_finished_ns == 10

    with pytest.raises(ProviderError):
        await transport._chat(Truncated(), profile, telemetry)


async def test_fixture_interrupts_u2_and_verifies_results(tmp_path, monkeypatch):
    def unexpected_network(**kwargs):
        pytest.fail("offline fixture requested a live provider")

    monkeypatch.setattr(duplex, "local_provider", unexpected_network)
    out = tmp_path / "offline"
    summary = await duplex.run(out)
    assert read(out / "summary.json") == summary
    manifest = read(out / "manifest.json")
    assert manifest["source"] == "fixture-stream"
    assert manifest["arm"] == "B" and manifest["native_duplex"] == "UNVERIFIED"
    assert summary["planned"] == summary["hits"] == 3
    assert summary["strict_revisions"] == 2 and summary["safe_stops"] == 1
    for name, delay in [("early", 0), ("late", 10**9), ("stop", 0)]:
        result = read(out / name / "evidence.json")
        window = result["window"]
        requests = result["requests"]
        assert requests[1]["first_token_ns"] + delay == window["due_ns"]
        assert window["due_ns"] <= window["t_in"] <= window["t_accept"]
        assert window["t_accept"] < requests[1]["returned_ns"]
        assert window["cancel_requested"] and window["stale"]
        assert "proposal" in requests[1]  # The fixture still returned a full reply.
        installed = [
            e["through_rev"] for e in result["events"] if e["type"] == "plan.installed"
        ]
        if name == "stop":
            assert len(requests) == 2 and installed == [1]
            assert result["state"]["status"] == "STOPPED"
            assert all(result["stop_checks"].values())
            assert not result["score"]["strict_success"]
            assert not any(e["type"] == "publication" for e in result["events"])
        else:
            assert installed == [1, 3]
            assert requests[2]["invoked_ns"] < requests[1]["returned_ns"]
            assert [r["revision"] for r in requests[2]["revisions"]] == [2, 3]
            assert result["score"]["strict_success"]
            assert result["recovery"]["status"] == "exact"
            assert result["recovery"]["action"]["type"] in {"tool.sent", "node.adopted"}
            assert result["recovery"]["publication_ns"] > 0
    with pytest.raises(FileExistsError):
        await duplex.run(out)


async def test_no_holding_completed_reply_to_force_a_hit(tmp_path, monkeypatch):
    monkeypatch.setattr(duplex, "_FIXTURE_TAIL_S", 0)
    out = tmp_path / "fast"
    summary = await duplex.run(out)
    assert summary["planned"] == len(summary["results"]) == 3
    assert summary["hits"] == summary["strict_revisions"] == summary["safe_stops"] == 0
    for name in ("early", "late", "stop"):
        result = read(out / name / "evidence.json")
        assert result["window"]["miss"] == "U2_ENDED"
        assert not result["window"]["cancel_requested"]


async def _replies():
    steps = cases.scenario("report-switch-01.B")["steps"]
    replay = ReplayPlanner(steps)
    replies = {}
    for rev in (1, 2, 3):
        replies[rev] = await replay.propose(
            {"accepted_rev": rev, "plan_version": int(rev > 1), "strategy": "patch"},
            [
                {"text": steps[i - 1]["text"], "revision": i}
                for i in range(1 if rev == 1 else 2, rev + 1)
            ],
            {},
        )
    return replies


async def test_local_sse_cancels_only_after_content_and_keeps_missing_trials(tmp_path):
    replies = await _replies()
    # The middle U2 closes after role and reasoning frames, without content.
    order = iter((1, 2, 3, 1, 0, 1, 2))

    async def respond(writer, body):
        rev = next(order)
        for index, frame in enumerate(chat(body, replies.get(rev, ""))):
            if index == 2 and rev == 0:
                return
            await packet(writer, frame)
            if index == 2 and rev == 2:
                await asyncio.sleep(0.5)

    out = tmp_path / "loopback"
    async with service(respond) as (url, sent):
        summary = await duplex.run(out, local_qwen4=url)
    assert len(sent) == 7
    assert summary["planned"] == 3 and summary["hits"] == 2
    assert summary["strict_revisions"] == summary["safe_stops"] == 1
    assert read(out / "manifest.json")["source"] == "local-qwen4-sse"
    late = read(out / "late" / "evidence.json")
    assert late["window"]["miss"] == "NO_U2_CONTENT"
    assert len(late["requests"]) == 2
    stop = read(out / "stop" / "evidence.json")
    assert SECRET not in str(stop)
    request = stop["requests"][1]
    assert request["error_code"] == "MODEL_CANCELLED"
    (receipt,) = [e for e in stop["events"] if e["type"] == "control.quiesced"]
    assert receipt["inflight_external"] == [request["request_id"]]
    assert stop["window"]["stale"] and all(stop["stop_checks"].values())


async def test_finish_reason_closes_window_before_delayed_usage(tmp_path):
    replies = await _replies()
    order = iter((1, 2, 3))

    async def respond(writer, body):
        rev = next(order)
        for index, frame in enumerate(chat(body, replies[rev])):
            if rev == 2 and index == 5:
                await asyncio.sleep(1.25)
            await packet(writer, frame)

    path = tmp_path / "late"
    data = cases.fixture("report-switch-01.B")
    async with service(respond) as (url, sent):
        provider = duplex.local_provider(qwen4=True, base_url=url)
        result = await duplex._drive(path, data, "late", provider)
    assert len(sent) == 3
    window = result["window"]
    assert window["stream_finished_ns"] < window["t_accept"] < window["returned_ns"]
    assert window["miss"] == "U2_ENDED" and not window["cancel_requested"]
    assert not duplex._score(path, data, "late", result)
    assert (
        result["score"]["final_success"] and result["recovery"]["status"] == "missing"
    )


async def test_local_mode_rejects_non_loopback_before_start(tmp_path):
    with pytest.raises(ValueError, match="回环"):
        await duplex.run(tmp_path / "outside", local_qwen4="https://example.org/v1")
    assert not (tmp_path / "outside").exists()
