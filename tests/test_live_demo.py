"""Exercise the playground through ASGI with real sessions and no external I/O."""

import asyncio
from contextlib import asynccontextmanager

import httpx
import pytest

from streampilot import demo
from streampilot.demo import scenario


@asynccontextmanager
async def _serve():
    app = demo.create_app()
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, client=("127.0.0.1", 123)),
            base_url="http://127.0.0.1:8765",
            trust_env=False,
        ) as http,
    ):
        yield http


@pytest.fixture
async def client(monkeypatch):
    monkeypatch.setattr(scenario, "READ_DELAY_S", 0.02)
    async with _serve() as http:
        yield http


async def _start(client):
    response = await client.post("/api/runs")
    assert response.status_code == 201
    return "/api/runs/" + response.json()["run_id"]


async def _wait(client, path, phase):
    async with asyncio.timeout(3):
        while True:
            response = await client.get(path)
            assert response.status_code == 200
            state = response.json()
            if state["phase"] == phase:
                return state
            assert state["result"] is None, state
            await asyncio.sleep(0.005)


async def test_offline_ui_and_local_request_guard(client):
    page = await client.get("/")
    assert page.status_code == 200
    assert "合成财报" in page.text and "模型桩" in page.text
    assert "default-src 'self'" in page.headers["content-security-policy"]
    for asset in ("/mark.svg", "/playground.css", "/playground.js"):
        assert asset in page.text
        assert (await client.get(asset)).status_code == 200
    navigation = {
        "sec-fetch-site": "cross-site",
        "sec-fetch-mode": "navigate",
        "sec-fetch-dest": "document",
    }
    assert (await client.get("/", headers=navigation)).status_code == 200
    assert (await client.get("/playground.js", headers=navigation)).status_code == 403
    assert (
        await client.get("/", headers={"sec-fetch-site": "cross-site"})
    ).status_code == 403
    for header in (
        navigation,
        {"origin": "https://example.org"},
        {"sec-fetch-site": "cross-site"},
        {"host": "example.org:8765"},
    ):
        assert (await client.post("/api/runs", headers=header)).status_code == 403


async def test_amend_while_reads_overlap_only_requests_missing_report(client):
    path = await _start(client)
    waiting = await _wait(client, path, "waiting")
    assert waiting["result"] is None
    calls = [
        (e["kind"], e["source"], e["detail"])
        for e in waiting["events"]
        if e["kind"] in ("tool.started", "tool.completed")
    ]
    assert calls == [
        ("tool.started", "m1.t1", "NVDA"),
        ("tool.started", "m1.t2", "AMD"),
        ("tool.completed", "m1.t1", ""),
    ]
    assert (await client.get(path)).json() == waiting
    changed = await client.post(path + "/amend")
    assert changed.status_code == 200
    # The POST itself must not show a stale R1 goal to the browser.
    events = changed.json()["events"]
    assert events[: len(waiting["events"])] == waiting["events"]
    assert ("tool.started", 2, "Intel") in [
        (e["kind"], e["revision"], e["detail"]) for e in events
    ]
    assert (await client.post(path + "/continue")).status_code == 409

    final = await _wait(client, path, "completed")
    events = final["events"]
    outcomes = [(e["kind"], e["source"], e["revision"]) for e in events]
    assert ("user.amendment", "user", 2) in outcomes
    assert ("tool.discarded", "m1.t2", 1) in outcomes
    assert ("tool.retired", "m1.t2", 1) in outcomes
    assert ("tool.completed", "m1.t2", 1) not in outcomes
    assert not any(kind.startswith("evidence.") for kind, *_ in outcomes)
    assert [e["detail"] for e in events if e["kind"] == "tool.started"] == [
        "NVDA",
        "AMD",
        "Intel",
    ]
    result = final["result"]
    assert result["revision"] == 2 and result["reason"] == "VERIFIED"
    assert "105 U" in result["text"] and "AMD" not in result["text"]
    assert [r["call"]["name"] for r in result["receipts"]] == ["Intel"]
    assert all(r["call_id"] != "m1.t1" for r in result["receipts"])
    assert "retained" not in result


async def test_user_selected_companies_drive_reads_and_answer(client, monkeypatch):
    from uuid import uuid4

    a, b, c = (uuid4().hex for _ in range(3))
    for company, value in zip((a, b, c), (53, 76, 8), strict=True):
        monkeypatch.setitem(scenario.REPORTS, company, {"revenue": value})
    assert {a, b, c} <= set((await client.get("/api/companies")).json())
    for invalid in ("", a):
        response = await client.post(
            "/api/runs", params={"first": a, "second": invalid}
        )
        assert response.status_code == 422
    started = await client.post("/api/runs", params={"first": a, "second": b})
    path = "/api/runs/" + started.json()["run_id"]
    await _wait(client, path, "waiting")
    for invalid in (a, b, ""):
        response = await client.post(path + "/amend", params={"replacement": invalid})
        assert response.status_code == 422
    response = await client.post(path + "/amend", params={"replacement": c})
    assert response.status_code == 200
    final = await _wait(client, path, "completed")
    assert [e["detail"] for e in final["events"] if e["kind"] == "tool.started"] == [
        a,
        b,
        c,
    ]
    assert "30.5 U" in final["result"]["text"]
    assert b not in final["result"]["text"]


async def test_unmodified_goal_and_concurrent_tabs_remain_independent(client):
    first, second = await asyncio.gather(_start(client), _start(client))
    assert first != second
    await asyncio.gather(*(_wait(client, p, "waiting") for p in (first, second)))
    assert (await client.post(second + "/invalid")).status_code == 422
    original = (await client.post(first + "/continue")).json()
    assert original["phase"] == "completed"
    result = original["result"]
    assert result["revision"] == 1 and "retained" not in result
    assert "100 U" in result["text"] and "Intel" not in result["text"]
    assert [r["call"]["name"] for r in result["receipts"]] == ["NVDA", "AMD"]
    assert (await client.get(second)).json()["phase"] == "waiting"
    assert (await client.post(second + "/amend")).status_code == 200
    edited = await _wait(client, second, "completed")
    assert "105 U" in edited["result"]["text"]
    assert (await client.get(first)).json() == original


async def test_a_different_data_version_requires_a_new_read(client, monkeypatch):
    path = await _start(client)
    await _wait(client, path, "waiting")
    monkeypatch.setitem(scenario.REPORTS, "NVDA", {"revenue": 130, "version": "2"})
    await client.post(path + "/amend")
    final = await _wait(client, path, "completed")
    assert "110 U" in final["result"]["text"]
    assert {r["call"]["name"] for r in final["result"]["receipts"]} == {
        "NVDA",
        "Intel",
    }


async def test_early_choice_restart_and_shutdown_join_workers(monkeypatch):
    sessions = []
    monkeypatch.setattr(scenario, "READ_DELAY_S", 100)
    monkeypatch.setattr(demo, "_MAX_RUNS", 1)

    def track(pair):
        run = scenario.Comparison(pair)
        sessions.append(run.session)
        return run

    monkeypatch.setattr(demo, "Comparison", track)
    async with _serve() as client:
        path = await _start(client)
        assert (await client.post(path + "/amend")).status_code == 409
        assert (await client.post("/api/runs")).status_code == 429
        assert (await client.delete(path)).status_code == 204
        assert (await client.get(path)).status_code == 404
        assert (await _start(client)) != path
    async with asyncio.timeout(1):
        for session in sessions:
            assert (await session.result()).status == "CANCELLED"


async def test_abandoned_choice_expires_without_publishing(client, monkeypatch):
    monkeypatch.setattr(scenario, "SESSION_TIMEOUT_S", 0.1)
    path = await _start(client)
    expired = await _wait(client, path, "blocked")
    assert expired["result"]["reason"] == "DEADLINE"
    assert expired["result"]["text"] is None
    assert (await client.post(path + "/amend")).status_code == 409
