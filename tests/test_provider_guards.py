"""Provider isolation and evidence checks using only local synthetic services."""

import asyncio
import sqlite3
import subprocess
import sys
from contextlib import closing
from hashlib import sha256
from time import monotonic_ns
from types import SimpleNamespace

import pytest
from test_providers import PATCH, direct_args, mock_api, responses, service

from streampilot.core.journal import digest, encode
from streampilot.execution.semantic import ProviderError, Telemetry
from streampilot.providers import billing, prompts, transport


def test_participant_import_has_no_evaluator_dependency():
    probe = """
import sys
from streampilot.providers import live
p=live.local_provider().factory()
assert not [k for k in sys.modules if k.startswith("streampilot.evaluation")]
from streampilot.evaluation.experiments import Provider
assert isinstance(live.local_provider(), Provider)
"""
    subprocess.run([sys.executable, "-I", "-c", probe], check=True, timeout=10)


async def respond(writer, body):
    writer.write(encode(responses()).encode())


async def test_receipts_cannot_authorize_a_second_or_zero_budget_send(tmp_path):
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, tmp_path / "book")
        t = Telemetry(monotonic_ns)
        await p.factory().propose_with_telemetry(*direct_args(), telemetry=t)
        fake = Telemetry(monotonic_ns)
        fake.usage(reservation_id="0" * 32, reserved_usd=t.fields["reserved_usd"])
        disabled = mock_api(url, tmp_path / "disabled", suite_max_paid_usd="0")
        for cfg, receipt in [(p, t), (p, fake), (disabled, t), (disabled, fake)]:
            with pytest.raises(ProviderError, match="REQUEST_DENIED"):
                await transport.post(
                    url, cfg.profile, prompts.body(cfg.profile, *direct_args()), receipt
                )
        assert len(seen) == 1 and not (tmp_path / "disabled").exists()


async def test_consumption_binds_ledger_body_profile_scope_and_allows_only_one_winner(
    tmp_path,
):
    from dataclasses import replace

    async with service(respond, kind="application/json") as (url, seen):
        path = tmp_path / "book"
        p = mock_api(url, path)
        ledger = billing.Ledger(path, p.profile)
        body = prompts.body(p.profile, *direct_args())
        scope = "trial"
        permit = ledger.reserve(
            scope, digest(body), sha256(prompts.serialize(body)).hexdigest()
        )

        async def send(token=permit, request=body, profile=p.profile, task=scope):
            t = Telemetry(monotonic_ns)
            t.billing_scope = task
            return await transport.post(url, profile, request, t, permit=token)

        forged = SimpleNamespace(
            claim=lambda *a: None, dispatch=lambda *a: None, settle=lambda *a: None
        )
        for change in [
            {"token": replace(permit, ledger=forged)},
            {"token": replace(permit, id="0" * 32)},
            {"token": replace(permit, secret="0" * 32)},
            {
                "token": replace(
                    permit, ledger=billing.Ledger(tmp_path / "fake", p.profile)
                )
            },
            {"profile": {**p.profile, "max_paid_usd": "0"}},
            {"request": dict(reversed(list(body.items())))},
            {"request": {**body, "input": []}},
            {"task": "different"},
        ]:
            with pytest.raises(ProviderError):
                await send(**change)
        assert not seen
        outcomes = await asyncio.gather(send(), send(), return_exceptions=True)
        assert (
            outcomes.count(encode(PATCH)) == 1
            and sum(isinstance(x, ProviderError) for x in outcomes) == 1
        )
        with pytest.raises(ProviderError):
            await send()
        assert len(seen) == 1


async def test_rate_limit_counts_handoff_after_slow_reservation(tmp_path, monkeypatch):
    clock = [100_000_000_000]
    monkeypatch.setattr(billing, "time", SimpleNamespace(time_ns=lambda: clock[0]))
    original = transport.post

    async def delay(*args, **kw):
        if clock[0] == 100_000_000_000:
            clock[0] += 10_000_000_000
        return await original(*args, **kw)

    monkeypatch.setattr(transport, "post", delay)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, tmp_path / "clock", requests_per_minute=1)
        assert await p.factory().propose(*direct_args()) == PATCH
        clock[0] = 161_000_000_000
        with pytest.raises(ProviderError, match="RATE_LIMIT"):
            await p.factory().propose(*direct_args())
        clock[0] = 170_000_000_000
        assert await p.factory().propose(*direct_args()) == PATCH
        assert len(seen) == 2


@pytest.mark.parametrize("inputs,outputs", [(0, 0), (0, 1), (101, 0)])
async def test_contradictory_meter_retains_entire_hold(tmp_path, inputs, outputs):
    path = tmp_path / "zero"

    async def invalid(writer, body):
        answer = responses()
        answer["usage"].update(
            input_tokens=inputs,
            output_tokens=outputs,
            total_tokens=inputs + outputs,
            input_tokens_details={"cached_tokens": 0},
            output_tokens_details={"reasoning_tokens": 0},
        )
        writer.write(encode(answer).encode())

    async with service(invalid, kind="application/json") as (url, seen):
        p = mock_api(url, path, suite_max_paid_usd="6.846504")
        t = Telemetry(monotonic_ns)
        with pytest.raises(ProviderError, match="USAGE_MISSING"):
            await p.factory().propose_with_telemetry(*direct_args(), telemetry=t)
        assert not t.fields.keys() & {"cost_usd", "token_usage"}
        with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
            await p.factory().propose(*direct_args())
        with closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT actual_usd,state FROM reservations"
            ).fetchall() == [(None, "unknown")]
        assert len(seen) == 1


async def test_refusal_without_generated_text_can_still_have_input_cost(tmp_path):
    async def refuse(writer, body):
        answer = responses()
        answer["usage"].update(
            output_tokens=0,
            total_tokens=864,
            output_tokens_details={"reasoning_tokens": 0},
        )
        answer["output"] = [
            {
                **answer["output"][-1],
                "content": [{"type": "refusal", "refusal": "blocked"}],
            }
        ]
        writer.write(encode(answer).encode())

    async with service(refuse, kind="application/json") as (url, seen):
        p = mock_api(url, tmp_path / "book")
        t = Telemetry(monotonic_ns)
        with pytest.raises(ProviderError, match="MODEL_REFUSAL"):
            await p.factory().propose_with_telemetry(*direct_args(), telemetry=t)
        assert (
            t.fields["cost_usd"] == "0.00260375"
            and t.fields["token_usage"]["output_tokens"] == 0
        )
        assert len(seen) == 1


def test_utc_crossing_between_claim_and_handoff_blocks_send(monkeypatch, tmp_path):
    from datetime import UTC, datetime

    from test_providers import pricing

    from streampilot.providers.live import responses_provider

    edge = int(datetime(2026, 12, 19, tzinfo=UTC).timestamp()) * 1_000_000_000
    clock = [edge - 1]
    monkeypatch.setattr(billing, "time", SimpleNamespace(time_ns=lambda: clock[0]))
    path = tmp_path / "real-declaration-only"
    p = responses_provider(
        ledger=path, rates=pricing(), max_paid_usd="20", suite_max_paid_usd="20"
    )
    ledger = billing.Ledger(path, p.profile)
    permit = ledger.reserve("scope", digest("wire"), digest("body"))
    owner = ledger.claim(permit, p.profile, "scope", digest("wire"), digest("body"))
    clock[0] = edge
    with pytest.raises(ProviderError, match="PRICE_UNKNOWN"):
        ledger.dispatch(owner)
    ledger.settle(owner, None, handed_off=False)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute(
            "SELECT state,actual_usd,sent_ns FROM reservations"
        ).fetchone() == ("unsent", "0", None)


def test_rpm_rechecks_after_clock_rollback_between_claim_and_dispatch(
    tmp_path, monkeypatch
):
    clock = [100_000_000_000]
    monkeypatch.setattr(billing, "time", SimpleNamespace(time_ns=lambda: clock[0]))
    path = tmp_path / "simultaneous"
    p = mock_api("http://127.0.0.1:18999/v1", path, requests_per_minute=1)
    ledger = billing.Ledger(path, p.profile)

    def reserve():
        permit = ledger.reserve("scope", digest("wire"), digest("body"))
        return ledger.claim(permit, p.profile, "scope", digest("wire"), digest("body"))

    a = reserve()
    ledger.dispatch(a)
    ledger.sent(a)
    with pytest.raises(ProviderError, match="REQUEST_DENIED"):
        ledger.dispatch(a)
    clock[0] += 70_000_000_000
    b = reserve()
    clock[0] -= 20_000_000_000
    with pytest.raises(ProviderError, match="RATE_LIMIT"):
        ledger.dispatch(b)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT COUNT(sent_ns) FROM reservations").fetchone() == (1,)


async def test_one_rpm_blocks_http_headers_while_the_winner_is_awaiting_send(
    tmp_path, monkeypatch
):
    entered = asyncio.Event()
    release = asyncio.Event()
    post = transport.post

    async def wait(*args, **kwargs):
        if not entered.is_set():
            entered.set()
            await release.wait()
        return await post(*args, **kwargs)

    monkeypatch.setattr(transport, "post", wait)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, tmp_path / "held", requests_per_minute=1)
        first = asyncio.create_task(p.factory().propose(*direct_args()))
        await asyncio.wait_for(entered.wait(), 2)
        try:
            outcomes = await asyncio.gather(
                *(p.factory().propose(*direct_args()) for _ in range(7)),
                return_exceptions=True,
            )
            assert not seen
            assert all(
                isinstance(o, ProviderError) and o.code == "RATE_LIMIT"
                for o in outcomes
            )
        finally:
            release.set()
            await asyncio.gather(first, return_exceptions=True)
        assert first.result() == PATCH and len(seen) == 1


async def test_cancellation_before_connection_releases_the_hold(tmp_path, monkeypatch):
    entered = asyncio.Event()
    post = transport.post

    async def pause(*args, **kwargs):
        entered.set()
        await asyncio.Future()

    monkeypatch.setattr(transport, "post", pause)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(
            url, tmp_path / "held", requests_per_minute=1, suite_max_paid_usd="6.846504"
        )
        first = asyncio.create_task(p.factory().propose(*direct_args()))
        await asyncio.wait_for(entered.wait(), 2)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        monkeypatch.setattr(transport, "post", post)
        assert await p.factory().propose(*direct_args()) == PATCH and len(seen) == 1


@pytest.mark.parametrize("quality", ["empty", "mixed", "valid", "truncated"])
async def test_measured_profiles_require_positive_trusted_receipts_per_arm(
    quality, tmp_path, monkeypatch
):
    from test_providers import DEV, chat, dev_answer, packet

    from streampilot.evaluation import archive, experiments, manifest, report
    from streampilot.providers import profiles, receipts
    from streampilot.providers.live import local_provider

    async def serve(writer, body):
        frames = chat(body, dev_answer(body))
        patch = "strategy=patch" in body["messages"][0]["content"]
        if quality == "empty" or (quality == "mixed" and patch):
            frames[-2]["usage"] = {
                "prompt_tokens": 0,
                "completion_tokens": 0,
                "total_tokens": 0,
            }
        if quality == "truncated":
            frames.pop()
        for frame in frames:
            await packet(writer, frame)

    async with service(serve) as (url, _):
        monkeypatch.setattr(profiles, "default_endpoint", lambda model: url)
        monkeypatch.setattr(profiles.platform, "machine", lambda: "x86_64")
        monkeypatch.setattr(profiles.platform, "system", lambda: "Linux")
        p = local_provider(legacy_9b=True)
        m = manifest.build(case_ids=[DEV], profile=p.profile)
        await experiments.evaluate(tmp_path, m, provider=p)
    analysis = report.analyze(tmp_path)
    assert analysis["live"] is (quality == "valid")
    expected = {"valid": ["full_async", "patch_async"], "mixed": ["full_async"]}.get(
        quality, []
    )
    assert sorted(analysis["measured_policies"]) == expected
    for e in m["runs"]:
        row = archive.read_run(tmp_path, m, e)
        if quality == "empty":
            (r,) = row["requests"]
            assert "token_usage" not in r
            r["token_usage"] = {
                "input_tokens": 0,
                "output_tokens": 0,
                "total_tokens": 0,
            }
            with pytest.raises(ValueError, match="传输"):
                receipts.check(p.profile, row)


async def test_queue_duration_cannot_cross_the_first_known_response_timestamp(tmp_path):
    from copy import deepcopy

    from test_providers import DEV, chat, dev_answer, packet

    from streampilot.evaluation import _timing, archive, experiments, manifest
    from streampilot.providers import receipts
    from streampilot.providers.live import local_provider

    async def reply(writer, body):
        for frame in chat(body, dev_answer(body)):
            await packet(writer, frame)

    async with service(reply) as (url, _):
        p = local_provider(base_url=url)
        m = manifest.build(case_ids=[DEV], policies=["patch_async"], profile=p.profile)
        await experiments.evaluate(tmp_path, m, provider=p)
    e = m["runs"][0]
    original = archive.read_run(tmp_path, m, e)
    row = deepcopy(original)
    r = row["requests"][0]
    cutoff = (r["first_token_ns"] - r["invoked_ns"]) / 1e6
    assert r["queue_ms"] <= cutoff
    r["queue_ms"] = cutoff + 0.000001
    for key in ("observations", "events"):
        ev = next(event for event in row[key] if event["type"] == "model.completed")
        ev["queue_ms"] = r["queue_ms"]
    with pytest.raises(ValueError, match="传输"):
        receipts.check(p.profile, row)
    with pytest.raises(ValueError, match="排队"):
        _timing.check(row)

    # Replay retains original queue latency but samples its own, shorter clock.
    simulation = deepcopy(original)
    synthetic = simulation["requests"][0]
    synthetic["first_token_ns"] = synthetic["invoked_ns"] + 1
    assert synthetic["queue_ms"] > 0.000001
    receipts.check(p.profile, simulation, replay_of=original)
    synthetic["queue_ms"] = 0
    with pytest.raises(ValueError, match="传输"):
        receipts.check(p.profile, simulation, replay_of=original)
    assert (await experiments.replay(tmp_path, e))["strict_success"]


def test_missing_evidence_cannot_support_a_comparison_or_its_full_control():
    from test_paired_statistics import sample

    from streampilot.evaluation import _statistics

    rows = sample("synthetic", "A", 2, 5)
    rows += [
        {**rows[0], "policy": "patch_batch", "interventions": rows[1]["interventions"]},
        {
            **rows[1],
            "policy": "full_batch",
            "interventions": [{**rows[1]["interventions"][0], "recovery_ns": 10}],
        },
    ]
    policies = {r["policy"] for r in rows}
    m = {
        "policies": sorted(policies),
        "split": "holdout",
        "diagnostic": False,
        "timeout_s": 1,
        "mode": "end_to_end",
    }

    def gates(trusted):
        result = _statistics.comparisons(m, rows, live=True, measured_policies=trusted)
        return {r["hypothesis"] for r in result if r["latency_supported"]}

    assert gates(policies) == {"H1", "H2"}
    assert gates(policies - {"full_batch"}) == {"H1"}
    assert not gates(policies - {"full_async"})
    assert not gates({"patch_async"})


@pytest.mark.parametrize("refusal", [False, True])
async def test_input_only_charge_and_unknown_meter_survive_offline_verification(
    tmp_path, refusal
):
    from test_providers import DEV

    from streampilot.evaluation import experiments, manifest, report

    async def answer(writer, body):
        reply = responses()
        reply["usage"].update(
            output_tokens=0,
            total_tokens=864,
            output_tokens_details={"reasoning_tokens": 0},
        )
        if refusal:
            reply["output"] = [
                {
                    **reply["output"][-1],
                    "content": [{"type": "refusal", "refusal": "declined"}],
                }
            ]
        writer.write(encode(reply).encode())

    root = tmp_path / "experiment"
    path = tmp_path / "book"
    async with service(answer, kind="application/json") as (url, seen):
        p = mock_api(url, path)
        m = manifest.build(case_ids=[DEV], policies=["patch_async"], profile=p.profile)
        await experiments.evaluate(root, m, provider=p)
        assert len(seen) == 1
    before = path.read_bytes()
    (r,) = report.analyze(root)["runs"]
    assert r["evidence"] == "verified"
    assert r["usage"]["unknown_attempts"] == int(not refusal)
    assert r["usage"]["total_tokens"] == (864 if refusal else None)
    assert r["usage"]["total_usd"] == ("0.00260375" if refusal else None)
    assert not (await experiments.replay(root, m["runs"][0]))["strict_success"]
    assert before == path.read_bytes()


async def test_revocation_between_sql_commit_and_http_body_releases_an_unsent_permit(
    tmp_path, monkeypatch
):
    path = tmp_path / "handoff"
    t = Telemetry(monotonic_ns)
    original = billing.Ledger.dispatch

    def revoke():
        raise ProviderError("REQUEST_DENIED")

    def interrupt(self, permit):
        original(self, permit)
        t.check_send = revoke

    monkeypatch.setattr(billing.Ledger, "dispatch", interrupt)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, path, suite_max_paid_usd="6.846504", requests_per_minute=1)
        with pytest.raises(ProviderError, match="REQUEST_DENIED"):
            await p.factory().propose_with_telemetry(*direct_args(), telemetry=t)
        assert t.fields["wire_sends"] == 0 and not seen
        with closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT state,actual_usd FROM reservations"
            ).fetchone() == ("unsent", "0")
        monkeypatch.setattr(billing.Ledger, "dispatch", original)
        assert await p.factory().propose(*direct_args()) == PATCH and len(seen) == 1


async def test_cancellation_as_reservation_thread_returns_cannot_strand_a_hold(
    tmp_path, monkeypatch
):
    from threading import Event

    path = tmp_path / "return"
    ready = asyncio.Event()
    release = Event()
    original = billing.Ledger.reserve
    loop = asyncio.get_running_loop()

    def pause(self, *args, **kwargs):
        permit = original(self, *args, **kwargs)
        loop.call_soon_threadsafe(ready.set)
        release.wait(timeout=4)
        return permit

    monkeypatch.setattr(billing.Ledger, "reserve", pause)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, path, suite_max_paid_usd="6.846504", requests_per_minute=1)
        first = asyncio.create_task(p.factory().propose(*direct_args()))
        try:
            await asyncio.wait_for(ready.wait(), 2)
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(first, 1)
        finally:
            release.set()
        monkeypatch.setattr(billing.Ledger, "reserve", original)
        with closing(sqlite3.connect(path)) as db:
            async with asyncio.timeout(1):
                while db.execute("SELECT state FROM reservations").fetchone() != (
                    "unsent",
                ):
                    await asyncio.sleep(0.01)
        assert await p.factory().propose(*direct_args()) == PATCH and len(seen) == 1


@pytest.mark.parametrize(
    "item",
    [
        {
            "type": "reasoning",
            "content": [{"type": "reasoning_text", "text": "untrusted"}],
        },
        {
            "type": "reasoning",
            "summary": [{"type": "summary_text", "text": "untrusted"}],
        },
        {"type": "reasoning", "encrypted_content": "opaque"},
        {"type": "reasoning", "text": "untrusted"},
    ],
)
async def test_zero_output_refusal_must_account_for_every_reasoning_item(
    tmp_path, item
):
    async def hidden(writer, body):
        r = responses()
        r["usage"].update(
            output_tokens=0,
            total_tokens=864,
            output_tokens_details={"reasoning_tokens": 0},
        )
        r["output"] = [
            item,
            {**r["output"][-1], "content": [{"type": "refusal", "refusal": "blocked"}]},
        ]
        writer.write(encode(r).encode())

    path = tmp_path / "book"
    async with service(hidden, kind="application/json") as (url, seen):
        p = mock_api(url, path, suite_max_paid_usd="7")
        t = Telemetry(monotonic_ns)
        with pytest.raises(ProviderError, match="USAGE_MISSING"):
            await p.factory().propose_with_telemetry(*direct_args(), telemetry=t)
        assert not t.fields.keys() & {"cost_usd", "token_usage"}
        with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
            await p.factory().propose(*direct_args())
        with closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT state,actual_usd FROM reservations"
            ).fetchall() == [("unknown", None)]
        assert len(seen) == 1


async def test_rate_window_starts_after_dispatch_worker_has_returned(
    tmp_path, monkeypatch
):
    now = [100_000_000_000]
    monkeypatch.setattr(billing, "time", SimpleNamespace(time_ns=lambda: now[0]))
    old = billing.Ledger.dispatch

    def delay(self, authorization):
        result = old(self, authorization)
        if now[0] == 100_000_000_000:
            now[0] += 10_000_000_000
        return result

    monkeypatch.setattr(billing.Ledger, "dispatch", delay)
    path = tmp_path / "clock"
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, path, requests_per_minute=1)
        assert await p.factory().propose(*direct_args()) == PATCH
        now[0] = 161_000_000_000
        with pytest.raises(ProviderError, match="RATE_LIMIT"):
            await p.factory().propose(*direct_args())
        now[0] = 170_000_000_000
        assert await p.factory().propose(*direct_args()) == PATCH
        assert len(seen) == 2
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("SELECT MIN(sent_ns) FROM reservations").fetchone() == (
                110_000_000_000,
            )


def own_permit(url, path, **settings):
    p = mock_api(url, path, **settings)
    ledger = billing.Ledger(path, p.profile)
    body = prompts.body(p.profile, *direct_args())
    t = Telemetry(monotonic_ns)
    t.billing_scope = "synthetic"
    permit = ledger.reserve(
        t.billing_scope, digest(body), sha256(prompts.serialize(body)).hexdigest()
    )
    return p, ledger, permit, body, t


@pytest.mark.parametrize(
    "cost,handed_off", [(None, False), ("0.00001", True), (None, True)]
)
async def test_original_permit_cannot_rewrite_inflight_settlement(
    tmp_path, cost, handed_off
):
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocked(writer, body):
        entered.set()
        await release.wait()
        await respond(writer, body)

    path = tmp_path / "book"
    async with service(blocked, kind="application/json") as (url, seen):
        p, ledger, permit, body, t = own_permit(
            url, path, requests_per_minute=1, suite_max_paid_usd="6.846504"
        )
        first = asyncio.create_task(
            transport.post(url, p.profile, body, t, permit=permit)
        )
        try:
            await asyncio.wait_for(entered.wait(), 2)
            with pytest.raises(ProviderError, match="REQUEST_DENIED"):
                ledger.settle(permit, cost, handed_off=handed_off)
            ledger.cancel(permit)
            with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED|RATE_LIMIT"):
                await p.factory().propose(*direct_args())
        finally:
            release.set()
            await asyncio.gather(first, return_exceptions=True)
        assert first.result() == encode(PATCH) and len(seen) == 1
        with closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT state,actual_usd,sent_ns IS NOT NULL FROM reservations"
            ).fetchall() == [("billed", "0.00370975", 1)]


@pytest.mark.parametrize("target", ["model", "rates", "ledger"])
async def test_mutating_a_supplied_profile_cannot_change_the_active_response(
    tmp_path, target
):
    from copy import deepcopy

    path = tmp_path / "book"

    async def mutate(writer, body):
        response = responses()
        if target == "model":
            profile["model"] = response["model"] = "wrong-model"
        if target == "rates":
            profile["rates"]["input_usd"] = "0.00001"
        if target == "ledger":
            p.profile["rates"]["input_usd"] = "0.00001"
            ledger.profile["model"] = "wrong-model"
        writer.write(encode(response).encode())

    async with service(mutate, kind="application/json") as (url, seen):
        p, ledger, permit, body, t = own_permit(url, path)
        profile = deepcopy(p.profile)
        call = transport.post(url, profile, body, t, permit=permit)
        if target == "model":
            with pytest.raises(ProviderError, match="MODEL_MISMATCH"):
                await call
            assert "cost_usd" not in t.fields
        else:
            assert await call == encode(PATCH)
            assert t.fields["cost_usd"] == "0.00370975"
        with closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT state,actual_usd FROM reservations"
            ).fetchone() == (
                ("unknown", None) if target == "model" else ("billed", "0.00370975")
            )
        assert len(seen) == 1


@pytest.mark.parametrize(
    "failure", [ProviderError("REQUEST_DENIED"), ValueError("caller failure")]
)
async def test_owner_withdraws_unclaimed_reservation_on_all_preflight_errors(
    tmp_path, monkeypatch, failure
):
    path = tmp_path / "book"
    original = billing.Ledger.claim

    def fail(*args, **kwargs):
        raise failure

    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, path, suite_max_paid_usd="6.846504", requests_per_minute=1)
        monkeypatch.setattr(billing.Ledger, "claim", fail)
        with pytest.raises(type(failure)):
            await p.factory().propose(*direct_args())
        monkeypatch.setattr(billing.Ledger, "claim", original)
        with closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT state,actual_usd FROM reservations"
            ).fetchone() == ("unsent", "0")
        assert await p.factory().propose(*direct_args()) == PATCH
        assert len(seen) == 1


async def test_blocked_claim_withdraws_eventually_without_waiting_for_unlock(
    tmp_path, monkeypatch
):
    path = tmp_path / "locked"
    original = transport.post
    owner = sqlite3.connect(path)

    async def occupy(*args, **kwargs):
        owner.execute("BEGIN IMMEDIATE")
        return await original(*args, **kwargs)

    def short_wait(path, **kw):
        return sqlite3.connect(path, **{**kw, "timeout": 0.05})

    monkeypatch.setattr(
        billing, "sqlite3", SimpleNamespace(connect=short_wait, Error=sqlite3.Error)
    )
    monkeypatch.setattr(transport, "post", occupy)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, path, suite_max_paid_usd="6.846504", requests_per_minute=1)
        try:
            with pytest.raises(ProviderError, match="REQUEST_DENIED"):
                await asyncio.wait_for(p.factory().propose(*direct_args()), 0.7)
        finally:
            owner.rollback()
            owner.close()
        assert not seen
        monkeypatch.setattr(transport, "post", original)
        with closing(sqlite3.connect(path)) as db:
            async with asyncio.timeout(1):
                while db.execute("SELECT state FROM reservations").fetchone() != (
                    "unsent",
                ):
                    await asyncio.sleep(0.01)
        assert await p.factory().propose(*direct_args()) == PATCH and len(seen) == 1


async def test_original_permit_cannot_preempt_the_claimed_transport(
    tmp_path, monkeypatch
):
    from threading import Event

    path = tmp_path / "held"
    active = asyncio.Event()
    release = Event()
    loop = asyncio.get_running_loop()
    old = billing.Ledger.dispatch

    def pause(self, owner):
        loop.call_soon_threadsafe(active.set)
        release.wait(timeout=3)
        return old(self, owner)

    monkeypatch.setattr(billing.Ledger, "dispatch", pause)
    async with service(respond, kind="application/json") as (url, seen):
        p, ledger, permit, body, t = own_permit(url, path, requests_per_minute=1)
        first = asyncio.create_task(
            transport.post(url, p.profile, body, t, permit=permit)
        )
        try:
            await asyncio.wait_for(active.wait(), 1)
            ledger.cancel(permit)
            with closing(sqlite3.connect(path)) as db:
                assert db.execute("SELECT state FROM reservations").fetchone() == (
                    "pending",
                )
        finally:
            release.set()
            await asyncio.gather(first, return_exceptions=True)
        assert first.result() == encode(PATCH) and len(seen) == 1


async def test_cancel_as_claim_worker_returns_does_not_strand_ownership(
    tmp_path, monkeypatch
):
    from threading import Event

    path = tmp_path / "held"
    active = asyncio.Event()
    release = Event()
    loop = asyncio.get_running_loop()
    old = billing.Ledger.claim

    def pause(self, *args, **kw):
        ticket = old(self, *args, **kw)
        loop.call_soon_threadsafe(active.set)
        release.wait(timeout=3)
        return ticket

    monkeypatch.setattr(billing.Ledger, "claim", pause)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, path, suite_max_paid_usd="6.846504", requests_per_minute=1)
        first = asyncio.create_task(p.factory().propose(*direct_args()))
        try:
            await asyncio.wait_for(active.wait(), 1)
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(first, 1)
        finally:
            release.set()
        monkeypatch.setattr(billing.Ledger, "claim", old)
        with closing(sqlite3.connect(path)) as db:
            async with asyncio.timeout(1):
                while db.execute("SELECT state FROM reservations").fetchone() != (
                    "unsent",
                ):
                    await asyncio.sleep(0.01)
        assert await p.factory().propose(*direct_args()) == PATCH and len(seen) == 1


async def test_claimed_but_unsent_withdrawal_survives_a_second_writer(
    tmp_path, monkeypatch
):
    path = tmp_path / "locked"
    lock = sqlite3.connect(path)
    t = Telemetry(monotonic_ns)
    original = billing.Ledger.claim
    loop = asyncio.get_running_loop()

    def refuse():
        lock.execute("BEGIN IMMEDIATE")
        raise ProviderError("REQUEST_DENIED")

    def claimed(*args, **kwargs):
        owner = original(*args, **kwargs)
        loop.call_soon_threadsafe(setattr, t, "check_send", refuse)
        return owner

    def short_wait(path, **kw):
        return sqlite3.connect(path, **{**kw, "timeout": 0.05})

    monkeypatch.setattr(
        billing, "sqlite3", SimpleNamespace(connect=short_wait, Error=sqlite3.Error)
    )
    monkeypatch.setattr(billing.Ledger, "claim", claimed)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, path, suite_max_paid_usd="6.846504", requests_per_minute=1)
        try:
            with pytest.raises(ProviderError, match="REQUEST_DENIED"):
                await asyncio.wait_for(
                    p.factory().propose_with_telemetry(*direct_args(), telemetry=t), 0.7
                )
        finally:
            lock.rollback()
            lock.close()
        monkeypatch.setattr(billing.Ledger, "claim", original)
        assert not seen
        with closing(sqlite3.connect(path)) as db:
            async with asyncio.timeout(1):
                while db.execute("SELECT state FROM reservations").fetchone() != (
                    "unsent",
                ):
                    await asyncio.sleep(0.01)
        assert await p.factory().propose(*direct_args()) == PATCH and len(seen) == 1


async def test_expired_planner_does_not_wait_for_cleanup_workers(tmp_path, monkeypatch):
    path = tmp_path / "expired"
    original = asyncio.wait
    waits = []

    async def record(*args, **kwargs):
        if asyncio.current_task().cancelling():
            waits.append(True)
        return await original(*args, **kwargs)

    async def blocked(*args, **kwargs):
        await asyncio.Future()

    monkeypatch.setattr(billing.asyncio, "wait", record)
    monkeypatch.setattr(transport, "post", blocked)
    p = mock_api("http://127.0.0.1:18999/v1", path)
    s, r, b = direct_args()
    with pytest.raises(ProviderError, match="MODEL_TIMEOUT"):
        await p.factory().propose(s, r, {**b, "timeout_s": 0.15})
    assert not waits
    with closing(sqlite3.connect(path)) as db:
        async with asyncio.timeout(1):
            while db.execute("SELECT state FROM reservations").fetchone() != (
                "unsent",
            ):
                await asyncio.sleep(0.01)


@pytest.mark.parametrize("action", ["timeout", "cancel"])
async def test_busy_settlement_after_send_cannot_delay_cancellation(tmp_path, action):
    path = tmp_path / "sent"
    locked = asyncio.Event()
    with closing(sqlite3.connect(path)) as lock:

        async def occupy(writer, body):
            lock.execute("BEGIN IMMEDIATE")
            locked.set()
            await asyncio.Future()

        async with service(occupy, kind="application/json") as (url, seen):
            p = mock_api(
                url, path, suite_max_paid_usd="6.846504", requests_per_minute=1
            )
            s, r, b = direct_args()
            if action == "timeout":
                b["timeout_s"] = 0.2
            first = asyncio.create_task(p.factory().propose(s, r, b))
            try:
                await asyncio.wait_for(locked.wait(), 1)
                if action == "cancel":
                    first.cancel()
                done, _ = await asyncio.wait([first], timeout=0.65)
                assert first in done
                if action == "cancel":
                    assert first.cancelled()
                else:
                    with pytest.raises(ProviderError, match="MODEL_TIMEOUT"):
                        first.result()
            finally:
                lock.rollback()
                await asyncio.gather(first, return_exceptions=True)
            async with asyncio.timeout(1):
                while lock.execute(
                    "SELECT state,actual_usd,sent_ns IS NOT NULL FROM reservations"
                ).fetchone() != ("unknown", None, 1):
                    await asyncio.sleep(0.01)
            with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
                await p.factory().propose(*direct_args())
            assert len(seen) == 1
