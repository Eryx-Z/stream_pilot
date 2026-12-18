"""Routed attempts run on the same control, budget, transport and offline path."""

import asyncio
import json
from copy import deepcopy

import pytest
from test_providers import PATCH, chat, packet, service
from test_routing import CHANGE, DETAIL, EDIT, FIXTURE, patch

from streampilot.core.journal import encode
from streampilot.evaluation import archive, cases, experiments, manifest, report
from streampilot.evaluation.driver import Barriers
from streampilot.execution.semantic import ProviderError
from streampilot.providers import profiles, receipts, transport
from streampilot.providers.live import local_provider
from streampilot.providers.routing import routed_provider
from streampilot.runtime import Runtime

START = {
    "client_event_id": "begin",
    "goal_text": "QUILL 展示 2031 年、2032 年的营收和毛利率。",
    "policy": "patch_async",
    "fixture_id": FIXTURE["fixture"],
}
FIRST = patch(
    {
        "op": "add_entity",
        "entity": "QUILL",
        "years": DETAIL["display_years"],
        "metrics": DETAIL["metrics"],
    },
    base=0,
    through=1,
)
OK = patch(CHANGE, base=1, through=2)
BAD = patch({**CHANGE, "years": [2032]}, base=1, through=2)
CLARIFY = {
    "proposals": [
        {
            "strategy": "clarify",
            "question": "请确认 redacted_question",
            "schema_version": 1,
            "base_plan_version": 1,
            "through_rev": 2,
        }
    ]
}


def pair(url="http://127.0.0.1:40110/v1", slots=1):
    return routed_provider(
        local_provider(small=True, parallel=slots, base_url=url),
        local_provider(qwen4=True, parallel=slots, base_url=url),
    )


async def revise(rt, installed, text=EDIT):
    run = (await rt.create(START))["run_id"]
    await asyncio.wait_for(installed.wait(), 3)
    changed = await rt.submit(
        run, {"kind": "revise", "text": text, "client_event_id": "change"}
    )
    assert changed["dispatch_frozen"]
    installed.release()
    return run


@pytest.mark.parametrize(
    "reply, code",
    [
        (OK, None),
        (BAD, "SMALL_MISMATCH"),
        (CLARIFY, "SMALL_CLARIFY"),
        ('{"fragment":', "INVALID_JSON"),
        ("MODEL_REFUSAL", "MODEL_REFUSAL"),
        ("MODEL_UNAVAILABLE", "MODEL_UNAVAILABLE"),
        ("MODEL_TIMEOUT", "MODEL_TIMEOUT"),
    ],
)
async def test_runtime_upgrade_uses_only_the_repair_slot(
    tmp_path, monkeypatch, reply, code
):
    sent = []

    async def post(base, profile, body, telemetry):
        telemetry.authorize_send()
        public = json.loads(body["messages"][1]["content"])
        sent.append((profile["model"], public))
        if public["accepted_rev"] == 1:
            return encode(FIRST)
        if profile["model"] == profiles.SMALL:
            if isinstance(reply, str):
                if reply.startswith("MODEL_"):
                    raise ProviderError(reply)
                return reply
            return encode(reply)
        return encode(OK)

    monkeypatch.setattr(transport, "post", post)
    b = Barriers()
    installed = b.hold("plan.installed", through_rev=1)
    async with Runtime(tmp_path, FIXTURE, planner=pair().factory(), checkpoint=b) as rt:
        run = await revise(rt, installed)
        state = await asyncio.wait_for(rt.wait(run), 3)
        calls, events = rt.requests(run), await rt.events(run)
    assert state["status"] == "SUCCEEDED"
    assert state["goal"]["entities"]["QUILL"]["display_years"] == [2031]
    expected = [profiles.QWEN4, profiles.SMALL] + ([profiles.QWEN4] if code else [])
    assert [m for m, _ in sent] == [c["model"] for c in calls] == expected
    assert [c["model_id"] for c in calls] == expected
    assert [e["model"] for e in events if e["type"] == "model.started"] == expected
    assert [c["route"] for c in calls[:2]] == ["main", "small"]
    assert not any(c["fallback"] for c in calls)
    assert "redacted_question" not in encode([sent, calls, events])
    assert calls[1].get("error_code") == code
    if code:
        assert "proposal" not in calls[1]
        assert calls[2]["upgrade"] and calls[2]["retry_index"] == 1
        assert calls[2]["budget"]["remaining_requests"] == 10
        assert sent[2][1]["validation_errors"][0]["code"] == code
    assert calls[-1]["proposal"] == OK


@pytest.mark.parametrize("cutoff", ["budget", "stop", "identity", "fallback"])
async def test_superseded_or_denied_small_call_never_regains_authority(
    tmp_path, monkeypatch, cutoff
):
    entered, release = asyncio.Event(), asyncio.Event()
    models = []

    async def post(base, profile, body, telemetry):
        telemetry.authorize_send()
        models.append(profile["model"])
        if len(models) == 1:
            return encode(FIRST)
        if cutoff == "stop":
            entered.set()
            await release.wait()
        if cutoff == "identity":
            raise ProviderError("MODEL_MISMATCH")
        return encode(BAD) if profile["model"] == profiles.SMALL else "{"

    monkeypatch.setattr(transport, "post", post)
    b = Barriers()
    installed = b.hold("plan.installed", through_rev=1)
    async with Runtime(
        tmp_path,
        FIXTURE,
        planner=pair().factory(),
        checkpoint=b,
        max_requests=2 if cutoff == "budget" else 12,
    ) as rt:
        run = await revise(rt, installed)
        if cutoff == "stop":
            await asyncio.wait_for(entered.wait(), 3)
            await rt.submit(run, {"kind": "stop", "client_event_id": "cancel"})
            release.set()
        state = await asyncio.wait_for(rt.wait(run), 3)
        calls = rt.requests(run)
    assert (
        state["status"]
        == {
            "budget": "FAILED",
            "stop": "STOPPED",
            "identity": "WAITING_USER",
            "fallback": "WAITING_USER",
        }[cutoff]
    )
    assert not state["head_id"] and state["applied_rev"] == 1
    assert models == [profiles.QWEN4, profiles.SMALL] + (
        [profiles.QWEN4] * 2 if cutoff == "fallback" else []
    )
    if cutoff == "budget":
        assert state["freeze_reason"] == "REQUEST_BUDGET"
    if cutoff == "fallback":
        assert [(r["retry_index"], r["upgrade"], r["fallback"]) for r in calls[1:]] == [
            (0, False, False),
            (1, True, False),
            (2, False, True),
        ]


@pytest.mark.parametrize("mode", ["end_to_end", "same_state"])
@pytest.mark.parametrize("result_code", [None, "SMALL_MISMATCH", "MODEL_UNAVAILABLE"])
async def test_real_loopback_archive_and_offline_replay(
    tmp_path, monkeypatch, mode, result_code
):
    # Exercise an independently worded edit on a development-only intervention.
    key = "edit-01.A"
    script = cases.scenario(key)
    public = cases.deliveries(key)
    target = PATCH["proposals"][0]["changes"][0]
    change = {
        "op": "set_years",
        "entity": target["entity"],
        "years": target["years"][:1],
    }
    text = f"麻烦把 {change['entity']} 的展示年份设置为 {change['years'][0]} 财年。"
    for data in (script, public):
        data["steps"][1]["text"] = text
    monkeypatch.setattr(cases, "deliveries", lambda *_a, **_kw: deepcopy(public))
    monkeypatch.setattr(cases, "scenario", lambda *_a, **_kw: deepcopy(script))

    async def answer(writer, body):
        data = json.loads(body["messages"][1]["content"])
        if data["accepted_rev"] == 1:
            reply = PATCH
        elif body["model"] == profiles.SMALL and result_code == "SMALL_MISMATCH":
            reply = patch(base=1, through=2)
        else:
            reply = patch(change, base=1, through=2)
        for frame in chat(body, reply):
            await packet(writer, frame)

    root = tmp_path / "runs"
    status = 503 if result_code == "MODEL_UNAVAILABLE" else 200
    async with (
        service(answer) as (url, main),
        service(answer, status=status) as (small_url, small),
    ):
        provider = routed_provider(
            local_provider(small=True, parallel=6, base_url=small_url),
            local_provider(qwen4=True, parallel=6, base_url=url),
        )
        m = manifest.build(
            case_ids=[key],
            profile=provider.profile,
            policies=["patch_async"],
            mode=mode,
        )
        (entry,) = m["runs"]
        assert (await experiments.evaluate(root, m, provider=provider))[
            "completed"
        ] == 1
        assert len(small) == 1 and small[0][2]["model"] == profiles.SMALL
        assert len(main) == int(mode == "end_to_end") + int(bool(result_code))
        assert all(body["model"] == profiles.QWEN4 for _, _, body in main)
        seen = small + main
        assert all("authorization" not in headers for _, headers, _ in seen)

    async def forbidden(*args, **kwargs):
        pytest.fail("offline inspection connected to a provider")

    monkeypatch.setattr(transport, "post", forbidden)
    run = archive.read_run(root, m, entry)
    assert not any(
        v["code"] in {"request_prefix", "request_log"}
        for v in run["score"]["violations"]
    )
    assert (await experiments.replay(root, entry))["digests"] == run["digests"]
    result = report.generate(root, tmp_path / "out")
    (row,) = result["runs"]
    assert row["evidence"] == "verified" and not result["live"]
    attempt = next(r for r in row["calls"] if r.get("route") == "small")
    assert attempt["error_code"] == result_code
    assert row["calls"][-1]["upgrade"] is bool(result_code)
    assert (
        row["usage"]["upgrades"] == int(bool(result_code))
        and row["usage"]["repairs"] == row["usage"]["fallbacks"] == 0
    )
    assert row["usage"]["measured_attempts"] == row["usage"]["wire_sends"] == len(seen)
    if result_code == "MODEL_UNAVAILABLE":
        assert row["usage"]["unmetered_tokens"] == 1
        assert row["usage"]["total_tokens"] is None
        assert row["usage"]["known_total_tokens"] == 168 * len(main)
    else:
        assert row["usage"]["total_tokens"] == 168 * len(seen)
    assert row["usage"]["total_usd"] == "0"
    if not result_code:
        next(r for r in run["requests"] if r.get("route") == "small")["proposal"] = (
            patch(base=1, through=2)
        )
        with pytest.raises(ValueError):
            receipts.check(m["profile"], run)
        return
    _check_upgrade_corruption(m["profile"], run)
    for section, field, bad in [
        ("requests", "route", "small"),
        ("requests", "upgrade", False),
        ("requests", "wire_hash", "0" * 64),
        ("events", "route_reason", "REPAIR"),
        ("observations", "model", profiles.SMALL),
    ]:
        altered = deepcopy(run)
        record = next(r for r in altered[section] if r.get("upgrade"))
        record[field] = bad
        with pytest.raises(ValueError):
            receipts.check(m["profile"], altered)


def _check_upgrade_corruption(profile, run):
    small, upgrade = run["requests"][-2:]
    assert small["route"] == "small" and upgrade["upgrade"]
    kind = "planner.invalid" if "errors" in small else "model.failed"
    for stream in ("observations", "events"):
        rows = run[stream]
        [failure] = [
            i
            for i, row in enumerate(rows)
            if row.get("call_id") == small["call_id"] and row["type"] == kind
        ]
        [start, retry] = [
            i
            for i, row in enumerate(rows)
            if row["type"] == "model.started"
            and row["call_id"] in (small["call_id"], upgrade["call_id"])
        ]
        assert start < failure < retry
        for fault in ("missing", "duplicate", "early", "late", "code", "type", "call"):
            changed = rows.copy()
            proof = changed.pop(failure)
            if fault == "duplicate":
                changed[failure:failure] = [proof, proof]
            elif fault == "early":
                changed.insert(start, proof)
            elif fault == "late":
                changed.insert(retry, proof)
            elif fault == "code":
                changed.insert(failure, {**proof, "error_code": "MODEL_TIMEOUT"})
            elif fault == "type":
                changed.insert(failure, {**proof, "type": "planner.clarify"})
            elif fault == "call":
                changed.insert(failure, {**proof, "call_id": "unrelated"})
            with pytest.raises(ValueError, match="用量凭据"):
                receipts.check(profile, {**run, stream: changed})


@pytest.mark.parametrize("late", ["approved", "wrong", "error"])
async def test_superseding_revision_includes_pending_edits_and_blocks_late_upgrade(
    tmp_path, monkeypatch, late
):
    entered, release = asyncio.Event(), asyncio.Event()
    additional = {"op": "remove_metric", "entity": "QUILL", "metric": "gross_margin"}

    async def post(base, profile, body, telemetry):
        telemetry.authorize_send()
        data = json.loads(body["messages"][1]["content"])
        if data["accepted_rev"] == 1:
            return encode(FIRST)
        if data["accepted_rev"] == 2:
            entered.set()
            await release.wait()
            if late == "error":
                raise ProviderError("MODEL_UNAVAILABLE")
            return encode(OK if late == "approved" else BAD)
        return encode(
            {
                "proposals": [
                    *OK["proposals"],
                    *patch(additional, base=1, through=3)["proposals"],
                ]
            }
        )

    monkeypatch.setattr(transport, "post", post)
    barriers = Barriers()
    initial = barriers.hold("plan.installed", through_rev=1)
    latest = barriers.watch("plan.installed", through_rev=3)
    async with Runtime(
        tmp_path, FIXTURE, planner=pair().factory(), checkpoint=barriers
    ) as rt:
        run = await revise(rt, initial)
        await asyncio.wait_for(entered.wait(), 3)
        receipt = await rt.submit(
            run,
            {"kind": "revise", "text": "QUILL 去掉毛利率", "client_event_id": "amend"},
        )
        assert receipt["dispatch_frozen"] and receipt["accepted_rev"] == 3
        await asyncio.wait_for(latest.wait(), 3)
        release.set()
        await asyncio.wait_for(rt.drain(run), 3)
        state = await rt.snapshot(run)
        calls = rt.requests(run)
    assert state["status"] == "SUCCEEDED" and state["applied_rev"] == 3
    assert state["goal"]["entities"] == {
        "QUILL": {"display_years": [2031], "metrics": ["revenue"]}
    }
    assert [r["route"] for r in calls] == ["main", "small", "main"]
    assert [r["revision"] for r in calls[-1]["revisions"]] == [2, 3]
    assert not any(r["upgrade"] for r in calls)


async def test_authoritative_compiler_adds_the_previous_year_for_a_new_metric(
    tmp_path, monkeypatch
):
    text = "给 QUILL 加上营收同比"
    change = {"op": "add_metric", "entity": "QUILL", "metric": "revenue_yoy"}

    async def post(base, profile, body, telemetry):
        telemetry.authorize_send()
        if profile["model"] == profiles.SMALL:
            return encode(patch(change, base=1, through=2))
        return encode(FIRST)

    monkeypatch.setattr(transport, "post", post)
    barriers = Barriers()
    installed = barriers.hold("plan.installed", through_rev=1)
    async with Runtime(
        tmp_path, FIXTURE, planner=pair().factory(), checkpoint=barriers
    ) as rt:
        run = await revise(rt, installed, text)
        state = await asyncio.wait_for(rt.wait(run), 3)
        calls = rt.requests(run)
    assert state["status"] == "SUCCEEDED"
    assert [r["route"] for r in calls] == ["main", "small"]
    assert state["goal"]["entities"]["QUILL"]["display_years"] == [2031, 2032]
    assert any(n.get("resource") == "QUILL-2030" for n in state["nodes"])


async def test_pending_model_deadline_preserves_the_expired_attempt(
    tmp_path, monkeypatch, advance_loop
):
    entered = asyncio.Event()

    async def post(base, profile, body, telemetry):
        telemetry.authorize_send()
        if profile["model"] == profiles.SMALL:
            entered.set()
            await asyncio.Future()
        if json.loads(body["messages"][1]["content"])["accepted_rev"] == 1:
            return encode(FIRST)
        return encode(OK)

    monkeypatch.setattr(transport, "post", post)
    barriers = Barriers()
    installed = barriers.hold("plan.installed", through_rev=1)
    async with Runtime(
        tmp_path, FIXTURE, planner=pair().factory(), checkpoint=barriers
    ) as rt:
        run = await revise(rt, installed)
        await asyncio.wait_for(entered.wait(), 3)
        advance_loop(31)
        state = await asyncio.wait_for(rt.wait(run), 3)
        calls = rt.requests(run)
    assert state["status"] == "SUCCEEDED"
    assert len(calls) == 3
    assert calls[1]["deadline_error"] == calls[1]["error_code"] == "MODEL_TIMEOUT"
    assert calls[1]["returned_ns"] is None and "proposal" not in calls[1]
    assert calls[2]["upgrade"] and calls[2]["budget"]["remaining_requests"] == 10
