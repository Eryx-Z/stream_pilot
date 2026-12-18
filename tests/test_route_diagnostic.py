"""Single-shot H3 diagnostics with local SSE stubs and dev inputs only."""

import asyncio
import json
from copy import deepcopy

import pytest
from test_providers import SECRET, USAGE, chat, packet, service

from streampilot.core.journal import digest, encode
from streampilot.evaluation import _route_diag_call, cases
from streampilot.evaluation import route_diagnostic as diag
from streampilot.providers import profiles, prompts, transport
from streampilot.providers.live import local_provider
from streampilot.providers.spec import Provider


def pair(url, slots=1):
    return (
        local_provider(small=True, base_url=url, parallel=slots),
        local_provider(qwen4=True, base_url=url, parallel=slots),
    )


def reply(body, key):
    data = json.loads(body["messages"][1]["content"])
    steps = cases.scenario(key)["steps"]
    return {
        "proposals": [
            {
                "schema_version": 1,
                "strategy": "patch",
                "base_plan_version": data["base_plan_version"],
                "through_rev": row["revision"],
                "changes": steps[row["revision"] - 1]["changes"],
            }
            for row in data["revisions"]
        ]
    }


def score(root, *, choose="small", approve=True):
    return diag.rescore(
        root,
        choose=lambda snapshot, revisions: (choose, "INITIAL"),
        approve=lambda snapshot, revisions, proposal: (approve, "REVIEW"),
        recoverable=lambda code, *, transport: True,
    )


async def test_identical_inputs_joint_budget_intermediate_truth_and_missed_upgrade(
    tmp_path, monkeypatch
):
    joint = "race-01.A"
    warm = "report-switch-01.B"
    truth = cases.expected

    def forbidden(*args, **kwargs):
        pytest.fail("premature scoring or transport during offline verification")

    async def answer(writer, body):
        data = json.loads(body["messages"][1]["content"])
        both = len(data["revisions"]) == 2
        output = reply(body, joint if both else warm)
        if both and body["model"] == profiles.SMALL:
            # Apply the requested year one revision early. The final state is right.
            early, late = output["proposals"]
            early["changes"][0]["years"] = late["changes"][0]["years"]
        for frame in chat(body, output):
            await packet(writer, frame)

    monkeypatch.setattr(cases, "expected", forbidden)
    async with service(answer) as (url, seen):
        small, main = pair(url)
        frozen = await diag.prepare(
            tmp_path, small, main, split="dev", case_ids=[joint, warm]
        )
        assert not seen
        assert frozen["planned"] == 2
        with pytest.raises(ValueError):
            await diag.measure(tmp_path, "main", main)
        assert not seen
        await diag.measure(tmp_path, "small", small)
        with pytest.raises(ValueError):
            score(tmp_path)
        assert len(seen) == 2
        await diag.measure(tmp_path, "main", main)
        assert len(seen) == 4

    monkeypatch.setattr(cases, "expected", truth)
    monkeypatch.setattr(transport, "post", forbidden)
    assert all("authorization" not in headers for _, headers, _ in seen)
    for (_, _, a), (_, _, b) in zip(seen[:2], seen[2:], strict=True):
        assert prompts.serialize({**a, "model": profiles.QWEN4}) == prompts.serialize(b)
    inputs = json.loads((tmp_path / "inputs.json").read_text())["rows"]
    for row, (_, _, wire) in zip(inputs, seen[:2], strict=True):
        public = row["request"]
        both = row["case_id"] == joint
        assert set(public) == {"snapshot", "revisions", "budget"}
        assert [r["revision"] for r in public["revisions"]] == ([2, 3] if both else [3])
        assert public["snapshot"]["applied_rev"] == (1 if both else 2)
        assert public["snapshot"]["strategy"] == "patch"
        assert public["budget"]["remaining_requests"] == 10
        assert public["budget"]["remaining_tools"] == (40 if both else 36)
        assert public["budget"]["retry_index"] == 0
        assert wire == prompts.body(small.profile, **public)
        assert row["case_id"] not in encode(public) + encode(wire)
        assert all(
            set(r) == {"id", "company", "fy", "version"}
            for r in public["snapshot"]["catalog"]
        )
        assert all(set(r) == {"text", "revision"} for r in public["revisions"])
        assert not any(
            key in encode(public) + encode(wire)
            for key in ("user_notes", "case_id", "holdout", "advance", "coalesced")
        )
    assert not any(SECRET in p.read_text() for p in tmp_path.rglob("*.json"))

    report = score(tmp_path)
    assert score(tmp_path) == report
    sample = next(p for p in report["pairs"] if p["case_id"] == joint)
    assert sample["small"]["semantic_by_revision"] == [
        {"revision": 2, "correct": False},
        {"revision": 3, "correct": True},
    ]
    assert sample["small"]["valid_ms"] > 0
    assert sample["small"]["final_correct"] and not sample["small"]["semantic_ok"]
    assert sample["main"]["semantic_ok"]
    assert sample["decision"] == "small" and sample["reason"] == "REVIEW"
    assert report["opportunities"] == report["missed_upgrades"] == 1
    assert report["missed_upgrade_rate"] == 1
    assert score(tmp_path, approve=False)["missed_upgrade_rate"] == 0
    assert score(tmp_path, choose="main")["missed_upgrade_rate"] == 0
    assert report["arms"]["main"]["revisions_correct"] == 3
    assert report["arms"]["small"]["revisions_correct"] == 2
    assert report["arms"]["small"]["total_tokens"] == 2 * USAGE["total_tokens"]


async def test_schema_compilation_failures_and_incomplete_usage_not_discarded(tmp_path):
    variants = iter(("invalid", "domain", "lost") * 2)

    async def answer(writer, body):
        which = next(variants)
        if which == "invalid":
            output = {"wrong": SECRET}
        else:
            output = reply(body, "add-01.A")
            output["proposals"][0]["changes"][0]["entity"] = SECRET
        frames = chat(body, output)
        for frame in frames[:-2] if which == "lost" else frames:
            await packet(writer, frame)

    async with service(answer) as (url, seen):
        small, main = pair(url)
        keys = [f"add-01.{pos}" for pos in "ABC"]
        await diag.prepare(tmp_path, small, main, split="dev", case_ids=keys)
        await diag.measure(tmp_path, "small", small)
        await diag.measure(tmp_path, "main", main)
        assert len(seen) == 6

    assert not any(SECRET in p.read_text() for p in tmp_path.rglob("*.json"))
    result = score(tmp_path)
    assert result["opportunities"] == 0 and result["missed_upgrade_rate"] is None
    assert result["planned"] == 3
    for arm in ("small", "main"):
        stats = result["arms"][arm]
        assert stats["schema_ok"] == 1
        assert stats["valid"] == stats["semantic_ok"] == stats["revisions_correct"] == 0
        assert stats["valid_ms_p50"] is None
        assert stats["usage_missing"] == 1 and stats["wire_sends"] == 3
        assert stats["total_tokens"] == 2 * USAGE["total_tokens"]
        assert [p[arm]["error_code"] for p in result["pairs"]] == [
            "MISSING_FIELD",
            "UNKNOWN_ENTITY",
            "PROVIDER_ERROR",
        ]
        assert all(p[arm]["valid_ms"] is None for p in result["pairs"])


async def test_profile_and_frozen_evidence_fail_closed_without_retries(tmp_path):
    def forbidden():
        pytest.fail("refused enrollment or already attempted input touched a factory")

    async def answer(writer, body):
        for frame in chat(body, reply(body, "edit-01.B")):
            await packet(writer, frame)

    async with service(answer) as (url, seen):
        small, main = pair(url)
        opts = {"split": "dev", "case_ids": ["edit-01.B"]}
        for left, right in (
            (main, small),
            (Provider(small.profile, main.factory), main),
            (small, pair(url, 6)[1]),
            (small, local_provider(qwen4=True, max_output_tokens=20, parallel=1)),
        ):
            with pytest.raises(ValueError):
                await diag.prepare(tmp_path, left, right, **opts)
        with pytest.raises(ValueError):
            await diag.prepare(tmp_path, small, main, case_ids=opts["case_ids"])
        assert not list(tmp_path.iterdir())
        await diag.prepare(tmp_path, small, main, **opts)
        with pytest.raises(ValueError):
            await diag.measure(tmp_path, "small", Provider(main.profile, forbidden))
        inputs = tmp_path / "inputs.json"
        raw = inputs.read_bytes()
        tampered = json.loads(raw)
        tampered["rows"][0]["request"]["budget"]["remaining_requests"] -= 1
        inputs.write_text(encode(tampered))
        with pytest.raises(ValueError):
            await diag.measure(tmp_path, "small", Provider(small.profile, forbidden))
        inputs.write_bytes(raw)
        assert not seen
        await diag.measure(tmp_path, "small", small)
        await diag.measure(tmp_path, "small", Provider(small.profile, forbidden))
        await diag.measure(tmp_path, "main", main)
        assert len(seen) == 2
    assert score(tmp_path)["missed_upgrade_rate"] is None
    seal = tmp_path / "small" / "seal.json"
    seal.write_text("{}")
    with pytest.raises(ValueError):
        score(tmp_path)


async def test_six_total_fifo_refill_with_a_single_writer(tmp_path):
    gates = asyncio.Queue()

    async def answer(writer, body):
        gate = asyncio.Event()
        gates.put_nowait(gate)
        await gate.wait()
        for frame in chat(body, {"proposals": []}):
            await packet(writer, frame)

    keys = [r["case_id"] for r in cases.cases("dev")][:7]
    async with service(answer) as (url, seen):
        small, main = pair(url, 6)
        await diag.prepare(tmp_path, small, main, split="dev", case_ids=keys)
        for arm, provider in (("small", small), ("main", main)):
            job = asyncio.create_task(diag.measure(tmp_path, arm, provider))
            try:
                async with asyncio.timeout(8):
                    first = [await gates.get() for _ in range(6)]
                    assert len(list((tmp_path / arm).glob("*.start.json"))) == 6
                    with pytest.raises(ValueError, match="已有写入者"):
                        await diag.measure(tmp_path, "main", main)
                    first[-1].set()
                    seventh = await gates.get()
                    assert len(list((tmp_path / arm).glob("*.start.json"))) == 7
                    seventh.set()
                    for gate in first:
                        gate.set()
                    await job
            finally:
                job.cancel()
                await asyncio.gather(job, return_exceptions=True)
            rows = [
                json.loads((tmp_path / arm / f"{i}.json").read_text()) for i in range(7)
            ]
            times = [r["invoked_ns"] for r in rows]
            assert times == sorted(times)
            assert rows[0]["completed_ns"] > times[6]
        assert len(seen) == 14
    assert score(tmp_path)["paired"] == 7


async def test_main_evidence_prevents_recreating_missing_small_arm(tmp_path):
    def forbidden():
        pytest.fail("the downstream arm already binds the original small seal")

    async def answer(writer, body):
        for frame in chat(body, reply(body, "edit-01.B")):
            await packet(writer, frame)

    async with service(answer) as (url, seen):
        small, main = pair(url)
        await diag.prepare(tmp_path, small, main, split="dev", case_ids=["edit-01.B"])
        original = await diag.measure(tmp_path, "small", small)
        await diag.measure(tmp_path, "main", main)
        guard = Provider(small.profile, forbidden)
        assert await diag.measure(tmp_path, "small", guard) == original
        start = tmp_path / "main" / "0.start.json"
        content = start.read_bytes()
        start.write_text(encode({**json.loads(content), "small_seal": "0" * 64}))
        with pytest.raises(ValueError, match="小模型封签"):
            await diag.measure(tmp_path, "small", guard)
        start.write_bytes(content)

        folder = tmp_path / "small"
        folder.rename(tmp_path / "omitted")
        for evidence in ("seal.json", "0.start.json"):
            with pytest.raises(ValueError):
                await diag.measure(tmp_path, "small", guard)
            assert not folder.exists()
            (tmp_path / "main" / evidence).rename(tmp_path / evidence)
        with pytest.raises(ValueError):
            await diag.measure(tmp_path, "small", guard)
        assert not folder.exists() and len(seen) == 2


async def test_interruption_and_factory_failure_lose_no_denominator(
    tmp_path, monkeypatch
):
    second = asyncio.Event()

    async def answer(writer, body):
        if len(seen) == 2:
            second.set()
            await asyncio.Future()
        for frame in chat(body, reply(body, "add-01.A")):
            await packet(writer, frame)

    def unavailable():
        raise OSError(SECRET)

    async with service(answer) as (url, seen):
        small, main = pair(url)
        keys = [f"add-01.{pos}" for pos in "ABC"]
        await diag.prepare(tmp_path, small, main, split="dev", case_ids=keys)
        # Simulate a machine restart after one result, during the next call.
        clock = _route_diag_call.monotonic_ns
        with monkeypatch.context() as patch:
            patch.setattr(_route_diag_call, "monotonic_ns", lambda: clock() + 10**15)
            job = asyncio.create_task(diag.measure(tmp_path, "small", small))
            await asyncio.wait_for(second.wait(), 5)
            job.cancel()
            with pytest.raises(asyncio.CancelledError):
                await job
        saved = tmp_path / "small" / "0.json"
        original = saved.read_bytes()
        await diag.measure(tmp_path, "small", small)
        assert len(seen) == 3 and saved.read_bytes() == original
        fresh = json.loads((tmp_path / "small" / "2.json").read_text())
        assert fresh["invoked_ns"] < json.loads(original)["invoked_ns"]
        assert not (tmp_path / "main").exists()
        await diag.measure(tmp_path, "main", Provider(main.profile, unavailable))

    result = score(tmp_path)
    assert result["planned"] == 3 and result["paired"] == 0
    assert result["missed_upgrade_rate"] is None
    assert result["arms"]["small"]["semantic_ok"] == 2
    assert result["arms"]["small"]["failures"] == {"INTERRUPTED": 1}
    assert result["arms"]["main"]["failures"] == {"STARTUP_UNAVAILABLE": 3}
    assert not any(SECRET in p.read_text() for p in tmp_path.rglob("*.json"))

    # Folding the new clock into the old batch or inventing a gap is invalid.
    start = tmp_path / "small" / "2.start.json"
    marker = json.loads(start.read_text())
    assert marker["batch_start"] == 2
    for first, reason in ((0, "冻结顺序"), (1, "批次不连续")):
        marker["batch_start"] = first
        start.write_text(encode(marker))
        fresh["start_id"] = digest(marker)
        (tmp_path / "small" / "2.json").write_text(encode(fresh))
        with pytest.raises(ValueError, match=reason):
            score(tmp_path)


async def test_corrupt_public_input_and_rehashed_transport_are_not_accepted(tmp_path):
    async def answer(writer, body):
        for frame in chat(body, reply(body, "add-01.A")):
            await packet(writer, frame)

    async with service(answer) as (url, seen):
        small, main = pair(url)
        meta = await diag.prepare(
            tmp_path, small, main, split="dev", case_ids=["add-01.A"]
        )
        path = tmp_path / "inputs.json"
        original = json.loads(path.read_text())
        tampered = deepcopy(original)
        tampered["rows"][0]["request"]["snapshot"]["future"] = SECRET
        tampered["inputs_id"] = digest([meta["manifest_id"], tampered["rows"]])
        path.write_text(encode(tampered))
        with pytest.raises(ValueError, match="公开请求"):
            await diag.measure(tmp_path, "small", small)
        assert not seen
        path.write_text(encode(original))
        await diag.measure(tmp_path, "small", small)
        path = tmp_path / "small" / "0.json"
        record = json.loads(path.read_text())
        record["wire_body_sha256"] = "0" * 64
        path.write_text(encode(record))
        seal = tmp_path / "small" / "seal.json"
        data = json.loads(seal.read_text())
        data["records"] = [digest(record)]
        seal.write_text(encode(data))
        with pytest.raises(ValueError, match="传输"):
            await diag.measure(tmp_path, "main", main)
        assert len(seen) == 1
