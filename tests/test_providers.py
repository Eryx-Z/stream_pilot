"""Exercise model providers from the same public boundaries as an experiment."""

import asyncio
import json
from contextlib import asynccontextmanager
from time import monotonic_ns

import pytest

from streampilot.core.journal import digest, encode
from streampilot.evaluation import archive, cases, experiments, manifest
from streampilot.planning import proposal_schema
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

DEV = "report-switch-01.B"


async def test_preserve_interrupted_checks_old_starts_and_only_runs_untouched(tmp_path):
    calls = []

    def factory():
        calls.append(True)
        return ReplayPlanner(cases.scenario(DEV)["steps"])

    p = experiments.Provider(manifest.fixture_profile(), factory)
    m = manifest.build(case_ids=[DEV])
    first, second = m["runs"]
    with archive.writer(tmp_path, m):
        abandoned = archive.begin(tmp_path, m, first)
        (abandoned / "receipt").write_bytes(b"started")
        latest = archive.begin(tmp_path, m, first)
        with pytest.raises(ValueError, match="已有写入者"):
            await experiments.evaluate(
                tmp_path, m, provider=p, preserve_interrupted=True
            )
    old = abandoned.parent / "start.json"
    records = [
        old,
        latest.parent / "start.json",
        abandoned / "receipt",
        tmp_path / "manifest.json",
    ]
    before = [f.read_bytes() for f in records]
    old.write_text("{}")
    with pytest.raises(ValueError, match="启动"):
        await experiments.evaluate(tmp_path, m, provider=p, preserve_interrupted=True)
    assert not calls
    old.write_bytes(before[0])
    for n in (0, 1):
        total = await experiments.evaluate(
            tmp_path, m, provider=p, preserve_interrupted=True
        )
        assert (
            total["interrupted"] == total["completed"] == total["strict_success"] == 1
        )
        assert total["skipped"] == n
        assert len(calls) == 1
    assert [f.read_bytes() for f in records] == before
    assert not archive.run_path(tmp_path, first).exists()
    assert archive.read_run(tmp_path, m, second)["attempt"] == 1
    assert len(list(tmp_path.rglob("start.json"))) == 3


FIXTURE = cases.fixture(DEV)
START = {
    "client_event_id": "private-receipt",
    "fixture_id": FIXTURE["fixture"],
    "goal_text": cases.deliveries(DEV)["steps"][0]["text"],
    "policy": "patch_async",
}
SECRET = "PRIVATE-SYNTHETIC-NEVER-STORED"
ITEM = {
    "op": "add_entity",
    "entity": "NVDA",
    "years": [2024, 2025],
    "metrics": ["revenue", "gross_margin"],
}
PATCH = {
    "proposals": [
        {
            "schema_version": 1,
            "base_plan_version": 0,
            "through_rev": 1,
            "strategy": "patch",
            "changes": [ITEM],
        }
    ]
}
USAGE = {
    "prompt_tokens": 120,
    "completion_tokens": 48,
    "prompt_tokens_details": {"cached_tokens": 2},
    "total_tokens": 168,
}


def chat(body, answer=PATCH):
    envelope = {
        "id": "chatcmpl-1",
        "model": body["model"],
        "object": "chat.completion.chunk",
    }

    def choice(delta, finish=None):
        return {
            **envelope,
            "choices": [{"index": 0, "finish_reason": finish, "delta": delta}],
        }

    text = answer if isinstance(answer, str) else encode(answer)
    return [
        choice({"role": "assistant", "content": ""}),
        choice({"reasoning_content": SECRET}),
        choice({"content": text[:21]}),
        choice({"content": text[21:]}),
        choice({}, "stop"),
        {**envelope, "choices": [], "usage": USAGE.copy()},
        "[DONE]",
    ]


async def packet(writer, frame):
    text = encode(frame) if isinstance(frame, dict) else frame
    data = ("data: " + text + "\r\n\r\n").encode()
    # Deliberately unrelated SSE and TCP boundaries.
    for i in range(0, len(data), 11):
        writer.write(data[i : i + 11])
        await writer.drain()


@asynccontextmanager
async def service(responder, *, kind="text/event-stream", status=200):
    requests = []
    tasks = set()
    errors = []

    async def handle(reader, writer):
        task = asyncio.current_task()
        tasks.add(task)
        try:
            block = (await reader.readuntil(b"\r\n\r\n")).decode().split("\r\n")
            headers = dict(line.lower().split(": ", 1) for line in block[1:] if line)
            body = json.loads(await reader.readexactly(int(headers["content-length"])))
            requests.append((block[0], headers, body))
            writer.write(
                (
                    f"HTTP/1.1 {status} test\r\nContent-Type: {kind}; charset=utf-8\r\n"
                    "Location: /forbidden\r\nConnection: close\r\n\r\n"
                ).encode()
            )
            await writer.drain()
            await responder(writer, body)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except (
            ValueError,
            KeyError,
            RuntimeError,
            AssertionError,
            TypeError,
            IndexError,
        ) as exc:
            errors.append(exc)
        finally:
            writer.close()
            tasks.discard(task)

    async with await asyncio.start_server(handle, "127.0.0.1", 0) as http:
        try:
            yield f"http://127.0.0.1:{http.sockets[0].getsockname()[1]}/v1", requests
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    if errors:
        raise errors[0]


async def test_local_stream_wires_only_accepted_facts_and_waits_for_done(
    tmp_path, monkeypatch
):
    from streampilot.providers.live import local_provider

    before_text, pending, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
    ticks = {}

    async def respond(writer, body):
        writer.write(b": heartbeat\n\n")
        for i, frame in enumerate(chat(body)):
            if i == 2:
                await before_text.wait()
                ticks["text"] = monotonic_ns()
            if frame == "[DONE]":
                pending.set()
                await finish.wait()
                ticks["terminal"] = monotonic_ns()
            await packet(writer, frame)

    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("OPENAI_API_KEY", SECRET)
    async with service(respond) as (url, requests):
        p = local_provider(base_url=url)
        async with Runtime(tmp_path, FIXTURE, planner=p.factory()) as rt:
            run = (await rt.create(START))["run_id"]
            before_text.set()
            await asyncio.wait_for(pending.wait(), 2)
            async with asyncio.timeout(2):
                while not any(
                    e["type"] == "model.first_token" for e in await rt.events(run)
                ):
                    await asyncio.sleep(0)
            trace = await rt.events(run)
            assert any(e["type"] == "model.first_token" for e in trace)
            assert not any(
                e["type"] in {"plan.installed", "tool.sent", "model.completed"}
                for e in trace
            )
            finish.set()
            assert (await asyncio.wait_for(rt.wait(run), 3))["status"] == "SUCCEEDED"
            (call,) = rt.requests(run)
            trace = await rt.events(run)
    ((path, headers, body),) = requests
    assert (
        path == "POST /v1/chat/completions HTTP/1.1" and "authorization" not in headers
    )
    assert body["model"] == "Qwen/Qwen3.5-9B" and body["seed"] == 20261218
    assert body["temperature"] == 0 and body["max_tokens"] == 1024
    assert body["stream"] and body["stream_options"] == {"include_usage": True}
    assert body["chat_template_kwargs"] == {"enable_thinking": False}
    assert body["cache_prompt"] is False
    fmt = body["response_format"]
    assert fmt["type"] == "json_schema" and fmt["json_schema"]["strict"] is True
    assert fmt["json_schema"]["schema"] == proposal_schema("patch")
    system, user = body["messages"]
    assert system["role"] == "system" and user["role"] == "user"
    data = json.loads(user["content"])
    assert data["revisions"] == [{"revision": 1, "text": START["goal_text"]}]
    assert data["base_plan_version"] == 0 and data["goal"] is None
    assert data["catalog"] == call["snapshot"]["catalog"]
    assert data["aliases"]["英伟达"] == "NVDA"
    assert all(
        x not in encode(body)
        for x in (
            "gross_profit",
            "private-receipt",
            "保留我的备注",
            "report-switch-01",
            "加上 AMD",
            "换成 Intel",
            SECRET,
        )
    )
    assert call["wire_hash"] == digest(body) and call["wire_sends"] == 1
    assert call["prompt_hash"] == digest(
        {k: call[k] for k in ("snapshot", "revisions", "budget")}
    )
    assert (
        call["revision"] == p.profile["revision"]
        and call["price_version"] == "local-zero"
    )
    assert call["cost_usd"] == "0" and call["token_usage"] == {
        "input_tokens": 120,
        "cached_tokens": 2,
        "output_tokens": 48,
        "total_tokens": 168,
    }
    assert (
        call["invoked_ns"]
        <= ticks["text"]
        <= call["first_token_ns"]
        < ticks["terminal"]
        <= call["returned_ns"]
        <= call["validated_ns"]
    )
    assert SECRET not in encode([trace, call])
    assert not any(
        SECRET.encode() in f.read_bytes() for f in tmp_path.rglob("*") if f.is_file()
    )


@pytest.mark.parametrize(
    "mutation",
    [
        "model",
        "choice",
        "index",
        "role",
        "id",
        "tool",
        "large_usage",
        "bool_usage",
        "missing_usage",
        "missing_stop",
        "missing_done",
        "duplicate_usage",
        "duplicate_stop",
        "after_stop",
        "after_done",
        "invalid_sse",
        "length",
        "refusal",
        "sum",
        "reasoning",
        "cache",
        "redirect",
        "rate",
        "server",
    ],
)
async def test_incomplete_or_invalid_wire_cannot_act(mutation, tmp_path):
    from streampilot.providers.live import local_provider

    async def respond(writer, body):
        frames = chat(body)
        choice = frames[2]["choices"][0]
        delta = choice["delta"]
        used = frames[5]["usage"]
        match mutation:
            case "model":
                frames[2]["model"] = "other"
            case "choice":
                frames[2]["choices"].append(choice)
            case "index":
                choice["index"] = True
            case "role":
                delta["role"] = "user"
            case "id":
                frames[2]["id"] = "another"
            case "tool":
                delta["tool_calls"] = [{"arguments": SECRET}]
            case "large_usage":
                used.update(completion_tokens=1100, total_tokens=1220)
            case "bool_usage":
                used["prompt_tokens"] = True
            case "missing_usage":
                del frames[5]
            case "missing_stop":
                del frames[4]
            case "missing_done":
                frames.pop()
            case "duplicate_usage":
                frames.insert(5, frames[5])
            case "duplicate_stop":
                frames.insert(4, frames[4])
            case "after_stop":
                frames.insert(5, frames[3])
            case "after_done":
                frames.append("[DONE]")
            case "invalid_sse":
                frames.insert(1, "{invalid:" + SECRET)
            case "length":
                frames[4]["choices"][0]["finish_reason"] = "length"
            case "refusal":
                delta["refusal"] = SECRET
            case "sum":
                used["total_tokens"] = 121
            case "reasoning":
                used["completion_tokens_details"] = {"reasoning_tokens": 50}
            case "cache":
                used["prompt_tokens_details"] = {"cached_tokens": 121}
        for frame in frames:
            await packet(writer, frame)

    status = {"redirect": 307, "rate": 429, "server": 503}.get(mutation, 200)
    async with (
        service(respond, status=status) as (url, requests),
        Runtime(
            tmp_path, FIXTURE, planner=local_provider(base_url=url).factory()
        ) as rt,
    ):
        run = (await rt.create(START))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert state["status"] == "WAITING_USER" and state["plan_version"] == 0
        (call,) = rt.requests(run)
        assert (
            "proposal" not in call
            and call["cost_usd"] == "0"
            and call["wire_sends"] == 1
        )
        if mutation in {"refusal", "length"}:
            assert call["token_usage"]["output_tokens"] == 48
            assert call["error_code"] == (
                "MODEL_REFUSAL" if mutation == "refusal" else "OUTPUT_LIMIT"
            )
        assert SECRET not in encode([call, await rt.events(run), state])
    assert len(requests) == 1


async def test_strict_wire_even_for_valid_internal_shape_then_public_clarification(
    tmp_path,
):
    from streampilot.providers.live import local_provider

    replies = iter(
        [
            PATCH["proposals"][0],
            {**PATCH, SECRET: "outside the wire schema"},
            {
                "proposals": [
                    {
                        "schema_version": 1,
                        "base_plan_version": 0,
                        "through_rev": 1,
                        "strategy": "clarify",
                        "question": "请确认年份 " + SECRET + "？",
                    }
                ]
            },
        ]
    )

    async def respond(writer, body):
        for event in chat(body, next(replies)):
            await packet(writer, event)

    async with (
        service(respond) as (url, requests),
        Runtime(
            tmp_path, FIXTURE, planner=local_provider(base_url=url).factory()
        ) as rt,
    ):
        run = (await rt.create(START))["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert state["status"] == "WAITING_USER" and state["plan_version"] == 0
        records = rt.requests(run)
        assert [r["error_code"] for r in records] == [
            "MISSING_FIELD",
            "UNKNOWN_FIELD",
            "CLARIFY",
        ]
        assert "年份" in records[-1]["proposal"]["proposals"][0]["question"]
        assert SECRET not in encode([records, await rt.events(run), state, requests])
    assert len(requests) == 3
    assert all(r["wire_sends"] == 1 for r in records)
    assert records[2]["fallback"] and records[2]["strategy"] == "replace"
    for i, r in enumerate(records[1:], 1):
        assert (
            r["validation_errors"]
            == records[i - 1]["errors"]
            == json.loads(requests[i][2]["messages"][1]["content"])["validation_errors"]
        )


@pytest.mark.parametrize("action", ["stop", "revise", "timeout"])
async def test_blocked_stream_yields_control_and_enforces_absolute_deadline(
    action, tmp_path
):
    from streampilot.providers.live import local_provider

    started = asyncio.Event()
    release = asyncio.Event()

    async def respond(writer, body):
        revision = json.loads(body["messages"][1]["content"])["accepted_rev"]
        if revision == 1:
            started.set()
            while not release.is_set():
                writer.write(b": still alive\n\n")
                await writer.drain()
                await asyncio.sleep(0.003)
        result = PATCH
        if revision == 2:
            result = {
                "proposals": [
                    *PATCH["proposals"],
                    {
                        **PATCH["proposals"][0],
                        "through_rev": 2,
                        "changes": [
                            {"op": "set_years", "entity": "NVDA", "years": [2025]}
                        ],
                    },
                ]
            }
        for event in chat(body, result):
            await packet(writer, event)

    async with (
        service(respond) as (url, requests),
        Runtime(
            tmp_path,
            FIXTURE,
            planner=local_provider(base_url=url).factory(),
            model_timeout_s=0.2 if action == "timeout" else 5,
        ) as rt,
    ):
        run = (await rt.create(START))["run_id"]
        await asyncio.wait_for(started.wait(), 2)
        if action != "timeout":
            cmd = {"kind": action, "client_event_id": "interrupt"}
            if action == "revise":
                cmd["text"] = "只展示 2025 年。"
            receipt = await asyncio.wait_for(rt.submit(run, cmd), 0.5)
            assert receipt["dispatch_frozen"] and not release.is_set()
            release.set()
        state = await asyncio.wait_for(rt.wait(run), 2)
        assert (
            state["status"]
            == {
                "timeout": "WAITING_USER",
                "revise": "SUCCEEDED",
                "stop": "STOPPED",
            }[action]
        )
        if action == "revise":
            assert state["goal"]["entities"]["NVDA"]["display_years"] == [2025]
            assert len(requests) == 2
        if action == "timeout":
            (record,) = rt.requests(run)
            assert (
                record["error_code"] == "MODEL_TIMEOUT"
                and "first_token_ns" not in record
            )
            assert record["wire_sends"] == 1 and record["cost_usd"] == "0"
        assert not any(
            e["type"] == "plan.installed" and e["through_rev"] == 1
            for e in await rt.events(run)
        )


@pytest.mark.parametrize(
    "url",
    [
        "https://api.openai.com/v1",
        "http://user@127.0.0.1:8080/v1",
        "http://127.0.0.1:8080/v1?api_key=PRIVATE",
        "http://localhost:8080/v1",
        "http://127.0.0.1.example.org:8080/v1",
        "http://[::]:8000/v1",
        "http://127.0.0.1:8080/v1#x",
        "http://127.0.0.1:8080/v1\r\nAuthorization: x",
        "http://127.0.0.1:65536/v1",
        "",
    ],
)
def test_reject_unpinned_or_credentialed_loopback_addresses(url):
    from streampilot.providers.live import local_provider

    with pytest.raises(ValueError, match="回环") as exc:
        local_provider(base_url=url)
    assert url not in str(exc.value) or not url


def test_cli_freezes_safe_profiles_and_distinguishes_diagnostics(tmp_path):
    from streampilot import cli
    from streampilot.evaluation import report

    mp = tmp_path / "m.json"
    assert cli.main(["manifest", "--provider", "qwen-2b", "--out", str(mp)]) == 0
    profile = manifest.load(mp)["profile"]
    assert profile == cli.provider("qwen-2b").profile
    assert profile["model"] == "Qwen/Qwen3.5-2B" and profile["declared_lab"][
        "weights_sha256"
    ].startswith("aaf42c8b")
    assert profile["sampling"] == {"temperature": 0, "seed": 20261218}
    assert report.is_live_profile(profile)
    main = cli.provider("qwen-9b").profile
    assert (
        profile["prompt_hash"] == main["prompt_hash"]
        and profile["schema_hash"] == main["schema_hash"]
    )
    assert not report.is_live_profile(
        {k: main[k] for k in ("provider", "model", "revision", "prompt_hash")}
    )
    assert not report.is_live_profile(
        cli.provider("qwen-9b", base_url="http://127.0.0.1:4444/v1").profile
    )
    explicit = cli.provider("qwen-9b", base_url="http://127.0.0.1:18082/v1").profile
    assert not report.is_live_profile(explicit)
    assert explicit["declared_lab"]["arch"] == "unspecified"
    assert (
        explicit["declared_lab"]["weights_sha256"]
        == main["declared_lab"]["weights_sha256"]
    )
    for change in (
        {"headers": {"key": SECRET}},
        {"sampling": {"seed": 1}},
        {"model": "other"},
        {"revision": SECRET},
        {"max_output_tokens": False},
    ):
        with pytest.raises(ValueError):
            manifest.build(profile={**main, **change})


def dev_answer(body):
    data = json.loads((body.get("messages") or body["input"])[1]["content"])
    patch = "strategy=patch" in (body.get("messages") or body["input"])[0]["content"]
    props = []
    for r in data["revisions"]:
        idx = r["revision"]
        step = cases.scenario(DEV)["steps"][idx - 1]
        goal = {
            "entities": [
                {"entity": symbol, **fields}
                for symbol, fields in step["goal"]["entities"].items()
            ],
            "summary": {"metric": "mean_revenue", "fy": None, "members": None},
            "unit": "U",
        }
        props.append(
            {
                "schema_version": 1,
                "base_plan_version": data["base_plan_version"],
                "through_rev": idx,
                **(
                    {"strategy": "patch", "changes": step["changes"]}
                    if patch
                    else {"strategy": "replace", "goal": goal}
                ),
            }
        )
    return {"proposals": props}


@pytest.mark.parametrize("mode", ["end_to_end", "same_state"])
async def test_paired_loopback_manifest_report_and_replay_with_server_offline(
    tmp_path, mode
):
    from streampilot.evaluation import report
    from streampilot.providers.live import local_provider

    async def respond(writer, body):
        for frame in chat(body, dev_answer(body)):
            await packet(writer, frame)

    async with service(respond) as (url, requests):
        p = local_provider(base_url=url)
        m = manifest.build(case_ids=[DEV], mode=mode, profile=p.profile)
        result = await experiments.evaluate(tmp_path, m, provider=p)
        assert result["strict_success"] == 2 and len(requests) == (
            6 if mode == "end_to_end" else 2
        )
        assert url not in encode(m)
        assert (
            await experiments.evaluate(
                tmp_path, m, provider=p, preserve_interrupted=True
            )
        )["skipped"] == 2
        if mode == "end_to_end":
            assert requests[0][2]["messages"][1] == requests[3][2]["messages"][1]
            assert requests[0][2]["messages"][0] != requests[3][2]["messages"][0]
            assert "换成 Intel" not in encode([requests[0], requests[1]])
    result = report.analyze(tmp_path)
    assert not result["live"]
    for e in m["runs"]:
        row = archive.read_run(tmp_path, m, e)
        assert row["score"]["strict_success"]
        assert (await experiments.replay(tmp_path, e))["strict_success"]
        used = result["summary"][e["policy"]]["usage"]
        assert (
            used["wire_sends"]
            == used["measured_attempts"]
            == 3 - row["prefix_requests"]
        )
        assert (
            used["total_tokens"] == 168 * used["wire_sends"]
            and used["total_usd"] == "0"
        )
        # Change both public copies. Auditing must recompute the actual wire digest.
        row["requests"][-1]["wire_hash"] = "a" * 64
        for collection in ("events", "observations"):
            [x for x in row[collection] if x["type"] == "model.completed"][-1][
                "wire_hash"
            ] = "a" * 64
        with pytest.raises(ValueError, match="传输"):
            archive.verify_execution(archive.run_path(tmp_path, e), m, e, row)


def pricing():
    from streampilot.providers.live import Rates

    return Rates(
        version="2026-12-18", input_usd="3.25", cached_usd="0.875", output_usd="14.00"
    )


def mock_api(url, ledger, **kwargs):
    from streampilot.providers.live import responses_provider

    return responses_provider(
        **{
            "base_url": url,
            "ledger": ledger,
            "rates": pricing(),
            "max_paid_usd": "20",
            "suite_max_paid_usd": "100",
            **kwargs,
        }
    )


def responses(answer=PATCH):
    return {
        "id": "resp_one",
        "object": "response",
        "model": "gpt-6.1-terra",
        "status": "completed",
        "error": None,
        "store": False,
        "metadata": {"private": SECRET},
        "output": [
            {"type": "reasoning", "summary": [{"text": SECRET}]},
            {
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": answer if isinstance(answer, str) else encode(answer),
                    }
                ],
            },
        ],
        "usage": {
            "input_tokens": 864,
            "input_tokens_details": {"cached_tokens": 86},
            "output_tokens": 79,
            "output_tokens_details": {"reasoning_tokens": 49},
            "total_tokens": 943,
        },
    }


@pytest.mark.parametrize(
    "kw,code",
    [
        ({"max_paid_usd": "0"}, "BUDGET_EXHAUSTED"),
        ({"suite_max_paid_usd": "0"}, "BUDGET_EXHAUSTED"),
        ({"max_paid_usd": "6.846503"}, "BUDGET_EXHAUSTED"),
        ({"suite_max_paid_usd": "6.846503"}, "BUDGET_EXHAUSTED"),
        ({"rates": None}, "PRICE_UNKNOWN"),
    ],
)
async def test_responses_never_opens_socket_until_cost_is_bounded(tmp_path, kw, code):
    async def unexpected(*args):
        pytest.fail("not authorized")

    async with service(unexpected, kind="application/json") as (url, seen):
        p = mock_api(url, tmp_path / "cost.sqlite3", **kw)
        assert not (tmp_path / "cost.sqlite3").exists()
        m = manifest.build(profile=p.profile, policies=["patch_async"], case_ids=[DEV])
        root = tmp_path / "denied"
        await experiments.evaluate(root, m, provider=p)
        (record,) = archive.read_run(root, m, m["runs"][0])["requests"]
        assert (
            record["error_code"] == code
            and record["wire_sends"] == 0
            and record["cost_usd"] == "0"
        )
        assert "wire_hash" not in record and "token_usage" not in record
        assert not seen
        await experiments.replay(root, m["runs"][0])
        assert not seen


async def test_mock_responses_strict_body_and_paid_attempts_replayed_offline(
    tmp_path, monkeypatch
):
    from decimal import Decimal

    from streampilot.evaluation import report

    monkeypatch.setenv("STREAMPILOT_OPENAI_API_KEY", SECRET)
    ledger = tmp_path / "ledger.sqlite3"
    root = tmp_path / "study"
    turns = 0

    async def respond(writer, body):
        nonlocal turns
        turns += 1
        answer = dev_answer(body) if turns != 1 else "{malformed:" + SECRET
        writer.write(encode(responses(answer)).encode())

    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, ledger)
        assert not report.is_live_profile(p.profile)
        assert str(ledger) not in encode(p.profile)
        m = manifest.build(case_ids=[DEV], policies=["patch_async"], profile=p.profile)
        assert not ledger.exists()
        total = await experiments.evaluate(root, m, provider=p)
        assert total["strict_success"] == 1 and turns == 4
    records = archive.read_run(root, m, m["runs"][0])["requests"]
    for (path, headers, body), record in zip(seen, records, strict=True):
        assert path == "POST /v1/responses HTTP/1.1" and "authorization" not in headers
        assert body["store"] is False and body["stream"] is False
        assert body["max_output_tokens"] == 1024
        assert body["prompt_cache_options"] == {"mode": "explicit"}
        assert body["reasoning"] == {"effort": "low"}
        assert (
            not {"temperature", "seed", "include", "tools", "previous_response_id"}
            & body.keys()
        )
        assert record["wire_hash"] == digest(body) and record["wire_sends"] == 1
        assert body["text"]["format"]["schema"] == proposal_schema("patch")
        assert body["text"]["format"]["strict"] is True
        assert record["price_version"] == "2026-12-18"
        assert (
            "first_token_ns" not in record
            and record["returned_ns"] < record["completed_ns"]
        )
        assert Decimal(record["cost_usd"]) == Decimal("0.00370975")
        assert record["token_usage"] == {
            "input_tokens": 864,
            "output_tokens": 79,
            "cached_tokens": 86,
            "reasoning_tokens": 49,
            "total_tokens": 943,
        }
    assert records[0]["error_code"] == "INVALID_JSON" and records[1]["retry_index"] == 1
    assert SECRET not in encode([seen, records])
    assert all(
        SECRET.encode() not in f.read_bytes()
        for f in tmp_path.rglob("*")
        if f.is_file()
    )
    previous = ledger.read_bytes()
    assert (await experiments.replay(root, m["runs"][0]))["strict_success"]
    analysis = report.analyze(root)
    assert not analysis["live"]
    used = analysis["summary"]["patch_async"]["usage"]
    assert used["repairs"] == 1 and used["wire_sends"] == 4
    assert Decimal(used["total_usd"]) == Decimal("0.014839")
    assert ledger.read_bytes() == previous
    from streampilot.evaluation import _report_output

    md = _report_output.markdown(analysis)
    assert "首字" in md and "模拟金额" in md and "发送" in md
    from streampilot.providers import receipts

    row = archive.read_run(root, m, m["runs"][0])
    first, second, *_ = row["requests"]
    for change in (
        {"queue_ms": -1},
        {"reservation_id": second["reservation_id"]},
        {"wire_body_sha256": "0" * 64},
        {"cost_usd": "0"},
    ):
        with pytest.raises(ValueError, match="传输"):
            receipts.check(
                p.profile,
                {**row, "requests": [{**first, **change}, *row["requests"][1:]]},
            )


async def test_schema_declaration_order_is_bound_to_exact_physical_request(tmp_path):
    from hashlib import sha256

    from streampilot.providers.live import local_provider

    async def respond(writer, body):
        for frame in chat(body):
            await packet(writer, frame)

    async with service(respond) as (url, seen):
        p = local_provider(base_url=url)
        async with Runtime(tmp_path, FIXTURE, planner=p.factory()) as rt:
            run = (await rt.create(START))["run_id"]
            await rt.wait(run)
            (record,) = rt.requests(run)
    body = seen[0][2]
    schema = body["response_format"]["json_schema"]["schema"]
    patch = schema["properties"]["proposals"]["items"]["anyOf"][0]["properties"]
    assert list(patch) == [
        "schema_version",
        "base_plan_version",
        "through_rev",
        "strategy",
        "changes",
    ]
    assert next(iter(patch["changes"]["items"]["anyOf"][0]["properties"])) == "op"
    exact = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode()
    assert record["wire_body_sha256"] == sha256(exact).hexdigest()
    assert record["wire_hash"] == digest(body)
    assert p.profile["serialization"] == "ordered-utf8-v1"


async def test_t18_equal_computations_rebuilt_and_all_failed_repairs_billed(tmp_path):
    """Replace every version after the first draft. The ratios and mean stay equal."""
    from decimal import Decimal
    from io import BytesIO

    from openpyxl import load_workbook

    from streampilot.evaluation.driver import Barriers, observe

    def sources(version, amounts):
        return [
            {
                "id": f"{name}-{year}",
                "company": name,
                "fy": year,
                "version": version,
                "revenue": value,
                "gross_profit": value // 2,
            }
            for name, amount in zip(["ORIOLE", "LARCH"], amounts, strict=True)
            for year, value in ((2017, amount // 2), (2018, amount))
        ]

    fixture = {
        "fixture": "forest",
        "unit": "U",
        "as_of": "2019-06-30",
        "reports": sources("1", [80, 120]),
    }
    metrics = ["revenue", "gross_margin", "revenue_yoy"]
    companies = ["ORIOLE", "LARCH"]
    start = {
        **START,
        "goal_text": "列两家公司的 2018 年营收、毛利率、同比及平均营收。",
        "fixture_id": "forest",
    }
    added = [
        {"op": "add_entity", "entity": name, "years": [2018], "metrics": metrics}
        for name in companies
    ]
    original = {"proposals": [{**PATCH["proposals"][0], "changes": added}]}
    replaced = {
        "proposals": [
            {
                "schema_version": 1,
                "base_plan_version": 1,
                "through_rev": 2,
                "strategy": "replace",
                "goal": {
                    "entities": [
                        {"entity": name, "display_years": [2018], "metrics": metrics}
                        for name in companies
                    ],
                    "unit": "U",
                    "summary": {"metric": "mean_revenue", "members": None, "fy": None},
                },
            }
        ]
    }
    answers = iter([original, "{broken", {"proposals": []}, replaced])

    async def respond(writer, body):
        writer.write(encode(responses(next(answers))).encode())

    barriers = Barriers()
    staged = barriers.hold("publication.staged", through_rev=1)
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, tmp_path / "fees.sqlite3")
        async with Runtime(
            tmp_path / "run", fixture, planner=p.factory(), checkpoint=barriers
        ) as rt:
            run = (await rt.create(start))["run_id"]
            await asyncio.wait_for(staged.wait(), 3)
            before = (await rt.snapshot(run))["verified_bindings"]
            await rt.edit(
                run,
                {"reports": sources("2", [100, 100])},
                command={
                    "kind": "revise",
                    "client_event_id": "rev2",
                    "text": "改用所有新报告，重做整份报表。",
                },
            )
            staged.release()
            state = await asyncio.wait_for(rt.wait(run), 3)
            assert state["status"] == "SUCCEEDED"
            after = state["verified_bindings"]
            assert (
                before["render"]["value"]["summary"]["mean_revenue"]
                == after["render"]["value"]["summary"]["mean_revenue"]
                == "100"
            )
            assert all(
                after[key]["attempt_id"] != v["attempt_id"] for key, v in before.items()
            )
            for key in (
                "mean_latest",
                "margin/ORIOLE/2018",
                "margin/LARCH/2018",
                "yoy/ORIOLE/2018",
                "yoy/LARCH/2018",
            ):
                assert {
                    k: v for k, v in before[key]["value"].items() if k != "sources"
                } == {k: v for k, v in after[key]["value"].items() if k != "sources"}
            timeline = await observe(rt, run)
            (installed,) = [
                e
                for e in timeline
                if e["type"] == "plan.installed" and e["through_rev"] == 2
            ]
            assert not installed["bindings"]
            (published,) = [e for e in timeline if e["type"] == "publication"]
            assert published["through_rev"] == 2
            provenance = published["provenance"]["sources"]
            assert provenance["summary/mean_revenue"] == {
                "ORIOLE-2018": "2",
                "LARCH-2018": "2",
            }
            for name in companies:
                assert provenance[name + "/2018/revenue_yoy"] == {
                    name + "-2017": "2",
                    name + "-2018": "2",
                }
            assert all(set(row.values()) == {"2"} for row in provenance.values())
            book = load_workbook(
                BytesIO(await rt.read_published(run, state["head_id"]))
            )
            assert book["summary"]["C2"].value == 100
            assert [book["detail"][cell].value for cell in ("D2", "D3")] == [100, 100]
            book.close()
            records = rt.requests(run)
    assert len(seen) == len(records) == 4
    assert [c["retry_index"] for c in records] == [0, 0, 1, 2]
    assert [c["fallback"] for c in records] == [False, False, False, True]
    assert [c["strategy"] for c in records] == ["patch", "patch", "patch", "replace"]
    assert [c.get("error_code") for c in records] == [
        None,
        "INVALID_JSON",
        "INVALID_ARRAY",
        None,
    ]
    assert all(
        c["wire_sends"] == 1 and c["token_usage"]["total_tokens"] == 943
        for c in records
    )
    assert all(
        c["elapsed_ms"] >= c["queue_ms"] >= 0 and c["invoked_ns"] < c["returned_ns"]
        for c in records
    )
    assert len({c["reservation_id"] for c in records}) == 4
    assert sum(Decimal(c["cost_usd"]) for c in records) == Decimal("0.014839")


def direct_args():
    return (
        {
            "schema_version": 1,
            "accepted_rev": 1,
            "applied_rev": 0,
            "plan_version": 0,
            "goal": None,
            "strategy": "patch",
            "as_of": "2014-12-31",
            "unit": "U",
            "validation_errors": [],
            "aliases": {},
            "catalog": [
                {"id": "VERDANT-2014", "fy": 2014, "company": "VERDANT", "version": "1"}
            ],
        },
        [{"revision": 1, "text": "列本期营收。"}],
        {"retry_index": 0, "max_requests": 1, "remaining_requests": 1, "timeout_s": 5},
    )


async def test_separate_processes_cannot_spend_an_open_reservation_twice(tmp_path):
    import sys

    from streampilot.execution.semantic import ProviderError

    ledger = tmp_path / "shared.sqlite3"
    entered = asyncio.Event()
    release = asyncio.Event()

    async def respond(writer, body):
        entered.set()
        await release.wait()
        writer.write(encode(responses()).encode())

    child = """
import asyncio,json,sys
from pathlib import Path
from streampilot.execution.semantic import ProviderError
from streampilot.providers.live import responses_provider,Rates
p=responses_provider(base_url=sys.argv[1],rates=Rates("2026-12-18","3.25","0.875","14"),
    max_paid_usd="20",suite_max_paid_usd="6.846504",ledger=Path(sys.argv[2]))
try:
    asyncio.run(p.factory().propose(*json.loads(sys.argv[3])))
except ProviderError as exc:
    print(exc.code)
"""
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, ledger, suite_max_paid_usd="6.846504")
        first = asyncio.create_task(p.factory().propose(*direct_args()))
        await asyncio.wait_for(entered.wait(), 3)
        try:
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-I",
                "-c",
                child,
                url,
                str(ledger),
                encode(direct_args()),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, err = await asyncio.wait_for(proc.communicate(), 10)
            assert (
                proc.returncode == 0 and out.strip() == b"BUDGET_EXHAUSTED" and not err
            )
        finally:
            release.set()
        assert await first == PATCH
        # A confirmed small fee still makes the next maximum unaffordable.
        with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
            await p.factory().propose(*direct_args())
        assert len(seen) == 1


@pytest.mark.parametrize(
    "field",
    [
        "missing",
        "cache",
        "write",
        "negative",
        "overflow",
        "model",
        "bad_sum",
        "wrong_type",
        "bool",
        "refusal",
        "multiple",
        "tool",
        "incomplete",
        "error",
        "two_messages",
        "role",
        "malformed",
        "redirect",
        "zero_output",
    ],
)
async def test_unusable_responses_keep_valid_fees_or_uncertain_reservation(
    field, tmp_path
):
    import sqlite3
    from decimal import Decimal

    from streampilot.execution.semantic import ProviderError

    ledger = tmp_path / "shared.sqlite3"
    charged = field in {
        "refusal",
        "multiple",
        "tool",
        "incomplete",
        "error",
        "two_messages",
        "role",
        "zero_output",
    }

    async def respond(writer, body):
        answer = responses()
        used = answer["usage"]
        item = answer["output"][1]
        match field:
            case "missing":
                del answer["usage"]
            case "cache":
                del used["input_tokens_details"]
            case "write":
                used["input_tokens_details"]["cache_write_tokens"] = 14
            case "negative":
                used["input_tokens"] = -1
            case "overflow":
                used["output_tokens_details"] = {"reasoning_tokens": 80}
            case "model":
                answer["model"] = "other-model"
            case "bad_sum":
                used["total_tokens"] = 944
            case "wrong_type":
                used["output_tokens_details"] = []
            case "bool":
                used["input_tokens_details"]["cached_tokens"] = True
            case "refusal":
                item["content"] = [{"type": "refusal", "refusal": SECRET}]
            case "multiple":
                item["content"] *= 2
            case "tool":
                answer["output"].append({"type": "function_call", "arguments": SECRET})
            case "incomplete":
                answer["status"] = "incomplete"
            case "error":
                answer["error"] = {"message": SECRET}
            case "two_messages":
                answer["output"].append(item)
            case "role":
                item["role"] = "user"
            case "zero_output":
                used.update(
                    output_tokens=0,
                    output_tokens_details={"reasoning_tokens": 0},
                    total_tokens=864,
                )
        writer.write(
            encode(answer).encode() if field != "malformed" else SECRET.encode()
        )

    async with service(
        respond, kind="application/json", status=307 if field == "redirect" else 200
    ) as (url, seen):
        p = mock_api(url, ledger, suite_max_paid_usd="6.846504")
        async with Runtime(tmp_path / "r", FIXTURE, planner=p.factory()) as rt:
            run = (await rt.create(START))["run_id"]
            state = await asyncio.wait_for(rt.wait(run), 2)
            assert state["status"] == "WAITING_USER" and state["plan_version"] == 0
            (record,) = rt.requests(run)
            assert record["wire_sends"] == 1 and record["reserved_usd"] == "6.846504"
            if charged:
                assert Decimal(record["cost_usd"]) == Decimal(
                    "0.00370975" if field != "zero_output" else "0.00260375"
                )
            else:
                assert "cost_usd" not in record
            assert SECRET not in encode([seen, record, state, await rt.events(run)])
        with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
            await p.factory().propose(*direct_args())
        assert len(seen) == 1
    db = sqlite3.connect(ledger)
    try:
        (row,) = db.execute("SELECT state,actual_usd,wire_hash,id FROM reservations")
        assert row == (
            "billed" if charged else "unknown",
            record.get("cost_usd"),
            record["wire_hash"],
            record["reservation_id"],
        )
    finally:
        db.close()


async def test_task_budget_and_rate_limit_cover_retry_and_restart(tmp_path):
    from streampilot.execution.semantic import ProviderError

    async def respond(writer, body):
        writer.write(encode(responses()).encode())

    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, tmp_path / "rate.sqlite3", requests_per_minute=1)
        await p.factory().propose(*direct_args())
        with pytest.raises(ProviderError, match="RATE_LIMIT"):
            await p.factory().propose(*direct_args())
        p = mock_api(url, tmp_path / "task.sqlite3", max_paid_usd="6.846504")
        planner = p.factory()
        await planner.propose(*direct_args())
        with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
            await planner.propose(*direct_args())
        await p.factory().propose(*direct_args())
        assert len(seen) == 3


def test_cli_responses_config_is_closed_default_offline_and_redacted(
    tmp_path, capsys, monkeypatch
):
    from streampilot import cli
    from streampilot.evaluation import report

    monkeypatch.setenv("STREAMPILOT_OPENAI_API_KEY", SECRET)
    config = tmp_path / "off.toml"
    config.write_text(
        'max_paid_usd="0"\nsuite_max_paid_usd="0"\nrequests_per_minute=1\n'
    )
    ledger = tmp_path / "fees.sqlite3"
    out = tmp_path / "report.json"
    root = tmp_path / "run"
    options = [
        "--provider",
        "responses",
        "--responses-config",
        str(config),
        "--ledger",
        str(ledger),
    ]
    assert (
        cli.main(
            [
                "manifest",
                "--out",
                str(out),
                "--policies",
                "patch_async",
                "--cases",
                DEV,
                *options,
            ]
        )
        == 0
    )
    m = manifest.load(out)
    assert m["profile"][
        "provider"
    ] == "openai-responses" and not report.is_live_profile(m["profile"])
    assert (
        cli.main(
            [
                "evaluate",
                "--manifest",
                str(out),
                "--preserve-interrupted",
                "--out",
                str(root),
                *options,
            ]
        )
        == 0
    )
    assert not ledger.exists()
    assert "保留中断回合 0" in capsys.readouterr().out
    assert cli.main(["demo", "--out", str(tmp_path / "demo"), *options]) == 0
    text = capsys.readouterr().out
    assert "费用上限" in text and "发送 0" in text
    config.write_text('api_key="' + SECRET + '"')
    assert cli.main(["manifest", "--out", str(tmp_path / "bad.json"), *options]) == 2
    assert SECRET not in capsys.readouterr().err
    assert SECRET not in encode(m)
    assert all(
        SECRET.encode() not in f.read_bytes() for f in root.rglob("*") if f.is_file()
    )


def test_cli_refuses_keys_on_local_profiles_and_unpriced_config(tmp_path):
    from streampilot import cli
    from streampilot.providers.live import responses_provider

    for name in ("qwen-2b", "qwen-9b", "responses"):
        with pytest.raises(ValueError):
            cli.provider(name, base_url="http://127.0.0.1:8090/v1", allow_paid=True)
    with pytest.raises(ValueError):
        responses_provider(
            base_url="http://127.0.0.1:8090/v1", key_loader=lambda: SECRET
        )
    with pytest.raises(ValueError):
        responses_provider(base_url="https://api.openai.com/v1")


def test_lab_setup_refuses_existing_caches_and_unsafe_paths(tmp_path):
    import subprocess
    from pathlib import Path

    lab = tmp_path / "cache"
    lab.mkdir()
    existing = lab / "important"
    existing.write_text("keep")
    alias = tmp_path / "alias"
    alias.symlink_to(lab, target_is_directory=True)
    script = Path(__file__).resolve().parents[1] / "scripts" / "llama-lab.sh"
    for folder in (lab, alias, alias / "subdir", "relative", "/"):
        result = subprocess.run(
            ["bash", script, "prepare"],
            cwd=tmp_path,
            env={
                "STREAMPILOT_LAB": str(folder),
                "HOME": str(tmp_path),
                "PATH": "/usr/bin:/bin",
            },
            capture_output=True,
            timeout=3,
            check=False,
        )
        assert result.returncode == 2 and "缓存" in result.stderr.decode()
    assert existing.read_text() == "keep" and list(lab.iterdir()) == [existing]


@pytest.mark.parametrize(
    ("kind", "code", "category"),
    [
        ("length", "OUTPUT_LIMIT", "budget"),
        ("max_output_tokens", "OUTPUT_LIMIT", "budget"),
        ("refuse", "MODEL_REFUSAL", "intent"),
        ("missing_end", "PROVIDER_ERROR", "infrastructure"),
    ],
)
async def test_known_refusal_and_length_failures_remain_in_denominator(
    tmp_path, kind, code, category
):
    from streampilot.evaluation import report
    from streampilot.providers.live import local_provider

    async def respond(writer, body):
        if kind == "max_output_tokens":
            writer.write(
                encode(
                    {
                        **responses(),
                        "status": "incomplete",
                        "incomplete_details": {"reason": "max_output_tokens"},
                    }
                ).encode()
            )
            return
        frames = chat(body)
        if kind == "length":
            frames[4]["choices"][0]["finish_reason"] = "length"
        if kind == "refuse":
            frames[2]["choices"][0]["delta"]["refusal"] = SECRET
        if kind == "missing_end":
            frames.pop()
        for f in frames:
            await packet(writer, f)

    root = tmp_path / "experiment"
    cloud = kind == "max_output_tokens"
    async with service(
        respond, kind="application/json" if cloud else "text/event-stream"
    ) as (url, seen):
        p = mock_api(url, tmp_path / "book") if cloud else local_provider(base_url=url)
        m = manifest.build(case_ids=[DEV], policies=["patch_async"], profile=p.profile)
        await experiments.evaluate(root, m, provider=p)
        assert len(seen) == 1
    data = report.analyze(root)
    (row,) = data["runs"]
    assert row["first_issue"]["code"] == code
    assert row["first_issue"]["category"] == category
    assert data["summary"]["patch_async"]["eligible"] == int(
        category != "infrastructure"
    )
    assert not (await experiments.replay(root, m["runs"][0]))["strict_success"]


async def test_zero_request_quota_or_real_zero_fee_never_touches_credentials_or_network():
    from streampilot.execution.semantic import ProviderError
    from streampilot.providers.live import local_provider, responses_provider

    def never():
        pytest.fail("credentials are unavailable before budget approval")

    with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
        await responses_provider(key_loader=never).factory().propose(*direct_args())

    async def unexpected(writer, body):
        writer.write(b"unexpected")

    async with service(unexpected) as (url, seen):
        s, r, b = direct_args()
        with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
            await (
                local_provider(base_url=url)
                .factory()
                .propose(s, r, {**b, "remaining_requests": 0})
            )
        assert not seen


async def test_local_connection_refused_records_no_transmission_and_replays(tmp_path):
    import socket

    from streampilot.evaluation import report
    from streampilot.providers.live import local_provider

    with socket.socket() as bound:
        bound.bind(("127.0.0.1", 0))
        p = local_provider(base_url=f"http://127.0.0.1:{bound.getsockname()[1]}/v1")
        m = manifest.build(case_ids=[DEV], policies=["full_async"], profile=p.profile)
        await experiments.evaluate(tmp_path, m, provider=p)
    result = report.analyze(tmp_path)
    (rec,) = result["runs"][0]["calls"]
    assert rec["error_code"] == "MODEL_UNAVAILABLE" and rec["wire_sends"] == 0
    assert rec["total_tokens"] == 0 and rec["cost_usd"] == "0" and not result["live"]
    assert not (await experiments.replay(tmp_path, m["runs"][0]))["strict_success"]


async def test_paid_ledger_wait_after_control_cannot_transmit_or_charge(tmp_path):
    import sqlite3

    from streampilot.evaluation.driver import Barriers

    ledger = tmp_path / "busy.sqlite3"
    points = Barriers()
    entered = points.watch("planner.started")

    async def unexpected(writer, body):
        writer.write(encode(responses()).encode())

    async with service(unexpected, kind="application/json") as (url, seen):
        p = mock_api(url, ledger)
        async with Runtime(
            tmp_path / "trial", FIXTURE, planner=p.factory(), checkpoint=points
        ) as rt:
            db = sqlite3.connect(ledger)
            db.execute("BEGIN EXCLUSIVE")
            try:
                run = (await rt.create(START))["run_id"]
                await asyncio.wait_for(entered.wait(), 2)
                await asyncio.wait_for(
                    rt.submit(run, {"kind": "stop", "client_event_id": "stop"}), 1
                )
            finally:
                db.rollback()
                db.close()
            await asyncio.wait_for(rt.drain(run), 2)
            (call,) = rt.requests(run)
            assert call["wire_sends"] == 0 and call["cost_usd"] == "0" and not seen
            assert (await rt.snapshot(run))["status"] == "STOPPED"


async def test_domain_guard_shared_without_resource_or_metric_defaults():
    from streampilot.providers.live import local_provider

    async def respond(writer, body):
        reply = {
            "proposals": [
                {
                    "schema_version": 1,
                    "base_plan_version": 0,
                    "through_rev": 1,
                    "strategy": "clarify",
                    "question": "请确认展示范围？",
                }
            ]
        }
        for event in chat(body, reply):
            await packet(writer, event)

    async with service(respond) as (url, seen):
        s, r, b = direct_args()
        for method in ("patch", "replace"):
            await (
                local_provider(base_url=url)
                .factory()
                .propose({**s, "strategy": method}, r, b)
            )
    first, second = [wire["messages"] for _, _, wire in seen]
    assert first[1] == second[1]
    instructions = [m[0]["content"].split("当前 strategy=")[0] for m in (first, second)]
    assert instructions[0] == instructions[1]
    assert all(
        text in instructions[0] for text in ("可选资源", "明确要求", "不增加展示公司")
    )


@pytest.mark.parametrize("damage", ["drop", "delete", "actual", "unrelated"])
async def test_reject_inconsistent_or_unrelated_billing_database(tmp_path, damage):
    import sqlite3

    from streampilot.execution.semantic import ProviderError

    async def respond(writer, body):
        writer.write(encode(responses()).encode())

    ledger = tmp_path / "book"
    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, ledger)
        if damage != "unrelated":
            await p.factory().propose(*direct_args())
        db = sqlite3.connect(ledger)
        try:
            db.execute(
                {
                    "drop": "DROP TABLE reservations",
                    "delete": "DELETE FROM settings",
                    "actual": "UPDATE reservations SET state='pending'",
                    "unrelated": "CREATE TABLE other (x TEXT)",
                }[damage]
            )
            db.commit()
        finally:
            db.close()
        before = ledger.read_bytes()
        with pytest.raises(ProviderError, match="REQUEST_DENIED|PROFILE_MISMATCH"):
            await p.factory().propose(*direct_args())
        assert len(seen) == int(damage != "unrelated") and ledger.read_bytes() == before


async def test_stale_price_or_insufficient_ceiling_does_not_enable_live_measurement(
    tmp_path,
):
    from streampilot.evaluation import report
    from streampilot.execution.semantic import ProviderError
    from streampilot.providers.live import Rates, responses_provider

    def never():
        pytest.fail("no credential access before price check")

    r = Rates("2000-01-01", "3.25", "0.875", "14")
    settings = {
        "rates": r,
        "suite_max_paid_usd": "20",
        "ledger": tmp_path / "ledger",
        "key_loader": never,
    }
    for amt, code in (("20", "PRICE_UNKNOWN"), ("0.1", "BUDGET_EXHAUSTED")):
        p = responses_provider(max_paid_usd=amt, **settings)
        if amt == "0.1":
            assert not report.is_live_profile(p.profile)
        with pytest.raises(ProviderError, match=code):
            await p.factory().propose(*direct_args())
    assert not settings["ledger"].exists()


async def test_ipv6_loopback_authority_includes_required_brackets():
    import socket

    from streampilot.providers.live import local_provider

    received = []

    async def handle(reader, writer):
        block = await reader.readuntil(b"\r\n\r\n")
        headers = dict(x.lower().split(b": ", 1) for x in block.split(b"\r\n")[1:] if x)
        body = json.loads(await reader.readexactly(int(headers[b"content-length"])))
        received.append(headers[b"host"])
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
        )
        for f in chat(body):
            await packet(writer, f)
        writer.close()

    try:
        server = await asyncio.start_server(handle, "::1", 0, family=socket.AF_INET6)
    except OSError:
        pytest.skip("IPv6 loopback unavailable on this host")
    async with server:
        port = server.sockets[0].getsockname()[1]
        p = local_provider(base_url=f"http://[::1]:{port}/v1")
        await p.factory().propose(*direct_args())
        assert received == [f"[::1]:{port}".encode()]


async def test_final_content_on_length_is_measured_but_never_delivered():
    from streampilot.execution.semantic import ProviderError, Telemetry
    from streampilot.providers.live import local_provider

    async def respond(writer, body):
        first, _, _, _, last, meter, done = chat(body)
        last["choices"][0].update(delta={"content": "{"}, finish_reason="length")
        for f in (first, last, meter, done):
            await packet(writer, f)

    async with service(respond) as (url, _):
        t = Telemetry(monotonic_ns)
        planner = local_provider(base_url=url).factory()
        with pytest.raises(ProviderError, match="OUTPUT_LIMIT"):
            await planner.propose_with_telemetry(*direct_args(), telemetry=t)
        assert (
            "first_token_ns" in t.fields
            and t.fields["token_usage"]["output_tokens"] == 48
        )


async def test_no_direct_unreserved_responses_dispatch(tmp_path):
    from streampilot.execution.semantic import ProviderError, Telemetry
    from streampilot.providers import prompts, transport

    async def respond(writer, body):
        writer.write(encode(responses()).encode())

    async with service(respond, kind="application/json") as (url, seen):
        p = mock_api(url, tmp_path / "book")
        t = Telemetry(monotonic_ns)
        with pytest.raises(ProviderError, match="REQUEST_DENIED"):
            await transport.post(
                url, p.profile, prompts.body(p.profile, *direct_args()), t
            )
        assert not seen
