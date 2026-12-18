"""Public HTTP contracts against the real coordinator and its durable history."""

import asyncio
import json
import os
import resource
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from contextlib import asynccontextmanager, closing, contextmanager
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from io import BytesIO
from pathlib import Path

import httpx
import pytest
from openpyxl import load_workbook

import streampilot
from streampilot.api import create_app
from streampilot.evaluation import cases
from streampilot.evaluation.driver import Barriers, report_switch
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

FIXTURE = cases.fixture("report-switch-01.B")
STEPS = report_switch()["steps"]
START = {
    "client_event_id": "start",
    "goal_text": STEPS[0]["text"],
    "fixture_id": "report-switch-01",
    "policy": "patch_async",
}
BASE = "/v1/runs"
ORIGIN = "http://127.0.0.1:18081"
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


@asynccontextmanager
async def api(runtime, peer="127.0.0.1"):
    app = create_app(runtime)
    transport = httpx.ASGITransport(app=app, client=(peer, 1234))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=transport, base_url=ORIGIN, trust_env=False
        ) as http,
    ):
        yield http


def error(response, status, code=None, *, run=None, seq=None):
    assert response.status_code == status, response.text
    body = response.json()
    assert {"code", "message", "retryable", "run_id", "current_seq"} <= body.keys()
    assert body["code"] and body["message"]
    assert body["retryable"] is (status == 503)
    assert type(body["current_seq"]) is int
    if code:
        assert body["code"] == code
    if run:
        assert body["run_id"] == run
    if seq is not None:
        assert body["current_seq"] == seq
    return body


def posted(response, status=202):
    assert response.status_code == status, response.text
    body = response.json()
    assert set(body) == {
        "run_id",
        "client_event_id",
        "accepted_seq",
        "accepted_rev",
        "applied_rev",
        "epoch",
        "plan_version",
        "status",
        "dispatch_frozen",
    }
    assert body["dispatch_frozen"] is True
    return body


async def test_create_snapshot_cursor_and_published_head(tmp_path):
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(rt) as http:
        receipt = posted(await http.post(BASE, json=START), 201)
        run = receipt["run_id"]
        path = f"{BASE}/{run}"
        assert receipt["status"] == "REPLANNING" and receipt["accepted_rev"] == 1
        state = await asyncio.wait_for(rt.wait(run), 10)
        view = (await http.get(path)).json()
        assert view["status"] == "SUCCEEDED"
        assert view["goal"] == state["goal"] and view["goal"]["entities"].keys() == {
            "NVDA"
        }
        assert view["nodes"] and all(n["status"] for n in view["nodes"])
        assert view["pending_writes"] == view["conflicts"] == []
        assert (
            not {"metadata", "observation", "bindings", "verified_bindings"}
            & view.keys()
        )
        assert view["head_id"] == state["head_id"]
        assert view["accepted_rev"] == view["applied_rev"] == view["plan_version"] == 1
        assert posted(await http.post(BASE, json=START), 201) == receipt
        error(
            await http.post(BASE, json={**START, "goal_text": "改口"}),
            409,
            "IDEMPOTENCY_CONFLICT",
            run=run,
            seq=view["seq"],
        )
        revised = {"kind": "revise", "client_event_id": "new", "text": "改口"}
        terminal = error(
            await http.post(path + "/commands", json=revised),
            409,
            "TERMINAL",
            run=run,
            seq=view["seq"],
        )
        assert (
            terminal["new_run"]["path"] == BASE
            and terminal["new_run"]["method"] == "POST"
        )
        assert terminal["new_run"]["head_id"] == view["head_id"]
        stream = (await http.get(path + "/events")).json()
        assert [e["seq"] for e in stream] == list(range(1, view["seq"] + 1))
        assert stream[0]["t_in"] <= stream[0]["t_accept"] <= stream[0]["t_accept_upper"]
        assert all(e["clock_id"] and e["mono_ns"] and e["ts_utc"] for e in stream)
        assert (await http.get(path + "/events?after_seq=1")).json() == stream[1:]
        assert (await http.get(path + f"/events?after_seq={view['seq']}")).json() == []

        artifact = path + "/artifacts/" + view["head_id"]
        meta = (await http.get(artifact)).json()
        assert meta["filename"] == "report.xlsx" and meta["run_id"] == run
        assert meta["through_rev"] == meta["plan_version"] == 1
        assert meta["read_versions"] == {"NVDA-24": "1", "NVDA-25": "1"}
        assert meta["provenance"]["sources"]["NVDA/2025/revenue"] == {"NVDA-25": "1"}
        assert meta["head_id"] == view["head_id"]
        for secret in (str(tmp_path), "objects/", '"path":', STEPS[1]["text"]):
            assert secret not in json.dumps([view, stream, meta], ensure_ascii=False)
        result = await http.get(artifact, headers={"accept": XLSX})
        assert result.headers["content-type"] == XLSX
        assert (
            result.headers["content-disposition"]
            == 'attachment; filename="report.xlsx"'
        )
        assert sha256(result.content).hexdigest() == meta["sha256"]
        book = load_workbook(BytesIO(result.content))
        assert book["summary"]["C2"].value == 120
        book.close()

        other = posted(
            await http.post(BASE, json={**START, "client_event_id": "Start"}), 201
        )
        assert other["run_id"] != run
        await asyncio.wait_for(rt.wait(other["run_id"]), 10)
        for invalid in (
            artifact.replace(run, other["run_id"]),
            artifact.replace(run, run.upper()),
            artifact.replace(view["head_id"], view["head_id"].upper()),
            path + "/artifacts/" + meta["sha256"],
            path + "/artifacts/%2E%2E%2Fstate.sqlite3",
            path + "/artifacts/%252e%252e%252fstate.sqlite3",
            path + "/artifacts/objects/" + meta["sha256"] + "/report.xlsx",
        ):
            error(await http.get(invalid, headers={"accept": XLSX}), 404)
        published = rt.core.publications(run)[0]
        (rt.artifact_root(run) / published["path"]).unlink()
        for accept in ("application/json", XLSX):
            error(
                await http.get(artifact, headers={"accept": accept}),
                503,
                "DAMAGED_ARTIFACT",
                run=run,
            )


async def test_pause_revision_resume_and_no_access_to_private_drafts(tmp_path):
    barriers = Barriers()
    staged = barriers.hold("publication.staged")
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}"
        proof = await asyncio.wait_for(staged.wait(), 10)
        view = (await http.get(path)).json()
        assert view["status"] == "RUNNING" and view["head_id"] is None
        assert not view["dispatch_frozen"]
        for key in ("artifact_id", "sha256", "action_id"):
            error(await http.get(path + "/artifacts/" + proof[key]), 404, run=run)
        for kind in ("pause", "takeover"):
            command = {"client_event_id": kind, "kind": kind}
            response = posted(await http.post(path + "/commands", json=command))
            assert response["status"] == "PAUSED"
        await rt.edit(run, {"user_notes": {"NVDA/2025": "手改"}, "notes_etag": "2"})
        revise = {
            "kind": "revise",
            "text": STEPS[1]["text"],
            "client_event_id": "add",
            "observed_seq": 1,
        }
        receipt = posted(await http.post(path + "/commands", json=revise))
        assert receipt["status"] == "PAUSED" and receipt["accepted_rev"] == 2
        assert receipt["applied_rev"] == 1
        staged.release()
        await asyncio.wait_for(rt.drain(run), 10)
        after = (
            await http.get(path + f"/events?after_seq={receipt['accepted_seq']}")
        ).json()
        assert [e["type"] for e in after] == ["publication.denied"]
        assert (await http.get(path)).json()["head_id"] is None
        resume = {"kind": "resume", "client_event_id": "resume"}
        assert (
            posted(await http.post(path + "/commands", json=resume))["status"]
            == "REPLANNING"
        )
        state = await asyncio.wait_for(rt.wait(run), 10)
        assert state["status"] == "SUCCEEDED" and state["applied_rev"] == 2
        assert posted(await http.post(path + "/commands", json=revise)) == receipt
        meta = (await http.get(path + "/artifacts/" + state["head_id"])).json()
        assert meta["notes_etag"] == "2" and set(meta["provenance"]["members"]) == {
            "NVDA",
            "AMD",
        }
        error(await http.get(path + "/artifacts/" + proof["artifact_id"]), 404)


async def test_hung_model_stop_duplicate_and_late_result(tmp_path):
    started, release = asyncio.Event(), asyncio.Event()

    class Held(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            started.set()
            await release.wait()
            return await super().propose(snapshot, revisions, budget)

    rt = Runtime(tmp_path, FIXTURE, planner=Held(STEPS))
    async with api(rt) as http:
        first = posted(await http.post(BASE, json=START), 201)
        run = first["run_id"]
        path = f"{BASE}/{run}"
        await asyncio.wait_for(started.wait(), 5)
        stop = {"client_event_id": "s", "kind": "stop"}
        result = await asyncio.wait_for(http.post(path + "/commands", json=stop), 2)
        receipt = posted(result)
        assert receipt["status"] == "STOPPED" and not release.is_set()
        assert posted(await http.post(path + "/commands", json=stop)) == receipt
        assert posted(await http.post(BASE, json=START), 201) == first
        error(
            await http.post(path + "/commands", json={**stop, "kind": "pause"}),
            409,
            "IDEMPOTENCY_CONFLICT",
            run=run,
        )
        error(
            await http.post(path + "/commands", json={**stop, "client_event_id": "S"}),
            409,
            "TERMINAL",
            run=run,
        )
        events = (await http.get(path + "/events")).json()
        assert [e["type"] for e in events[-2:]] == [
            "control.accepted",
            "control.quiesced",
        ]
        assert events[-1]["inflight_external"] == []
        release.set()
        await asyncio.wait_for(rt.drain(run), 5)
        stream = (await http.get(path + "/events")).json()
        assert sum(e["type"] == "control.quiesced" for e in stream) == 1
        assert not {"tool.sent", "plan.installed", "publication"} & {
            e["type"] for e in stream
        }
        assert (await http.get(path)).json()["status"] == "STOPPED"


async def test_resolve_observes_conflict_version_without_automatic_resume(tmp_path):
    rt = Runtime(tmp_path, FIXTURE)
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        await asyncio.wait_for(rt.wait(run), 5)
        path = f"{BASE}/{run}"
        view = (await http.get(path)).json()
        assert view["status"] == "WAITING_USER" and view["freeze_reason"]
        conflict = view["conflicts"][0]
        assert conflict["proposed"] and "replan" in conflict["choices"]
        resolve = {
            "kind": "resolve",
            "client_event_id": "solve",
            "decision": "replan",
            "conflict_id": conflict["conflict_id"],
            "resource_version": conflict["resource_version"],
        }
        for key in ("resource_version", "conflict_id"):
            error(
                await http.post(path + "/commands", json={**resolve, key: "stale"}),
                409,
                "STALE_CONFLICT",
                run=run,
            )
        resume = {"kind": "resume", "client_event_id": "go"}
        error(await http.post(path + "/commands", json=resume), 409, "UNRESOLVED")
        error(
            await http.post(path + "/commands", json={**resolve, "decision": "grant"}),
            422,
            "INVALID_DECISION",
        )
        assert (
            posted(await http.post(path + "/commands", json=resolve))["status"]
            == "WAITING_USER"
        )
        assert (await http.get(path)).json()["conflicts"] == []
        assert (
            posted(await http.post(path + "/commands", json=resume))["status"]
            == "REPLANNING"
        )


async def test_interlock_survives_restart_and_recovers_only_by_exact_retry(tmp_path):
    barriers = Barriers()
    sent = barriers.hold("tool.sent")
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)
    pause = {"client_event_id": "pause", "kind": "pause"}
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}"
        await asyncio.wait_for(sent.wait(), 5)
        state = (await http.get(path)).json()
        assert state["inflight"] and any(n["status"] == "SENT" for n in state["nodes"])
        assert "inputs" not in state["inflight"][0]

        def fail(point):
            if point == "control.before_commit":
                raise sqlite3.OperationalError("sensitive disk path")

        rt.core._j.checkpoint = fail
        failure = await http.post(path + "/commands", json=pause)
        error(failure, 503, "CONTROL_FAILED", run=run)
        assert "sensitive" not in failure.text
        assert (await http.get(path)).json()["dispatch_frozen"]
    restarted = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(restarted) as http:
        view = (await http.get(path)).json()
        assert view["freeze_reason"] == "CONTROL_FAILED" and view["dispatch_frozen"]
        error(
            await http.post(
                path + "/commands", json={**pause, "client_event_id": "other"}
            ),
            503,
            "CONTROL_FAILED",
            run=run,
        )
        assert (
            posted(await http.post(path + "/commands", json=pause))["status"]
            == "PAUSED"
        )
        assert (await http.get(path)).json()["freeze_reason"] == "pause"


async def test_bad_json_unknown_fields_cursor_and_resources(tmp_path):
    rt = Runtime(tmp_path, FIXTURE)
    async with api(rt) as http:
        for change in (
            {"extra": 1},
            {"goal_text": ""},
            {"client_event_id": 1},
            {"fixture_id": "REPORT-SWITCH-01"},
            {"policy": "other"},
        ):
            error(await http.post(BASE, json={**START, **change}), 422)
        for invalid in (
            b"{",
            b"null",
            b"[]",
            b'{"a":1,"a":2}',
            rb'{"x":"\udc00"}',
            b"\xff",
            b" " * 65537,
        ):
            error(
                await http.post(
                    BASE, content=invalid, headers={"content-type": "application/json"}
                ),
                422,
            )
        error(
            await http.post(
                BASE, content=json.dumps(START), headers={"content-type": "text/plain"}
            ),
            422,
        )
        assert rt.core.run_ids() == []
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 5)
        path = f"{BASE}/{run}"
        command = {"kind": "stop", "client_event_id": "stop"}
        for change in (
            {"kind": "STOP"},
            {"kind": "resolve"},
            {"kind": "revise"},
            {"text": "extra"},
            {"observed_seq": True},
            {"observed_seq": "1"},
            {"observed_seq": -1},
            {"kind": []},
        ):
            error(
                await http.post(path + "/commands", json={**command, **change}),
                422,
                run=run,
                seq=state["seq"],
            )
        duplicate = b'{"kind":"pause","kind":"stop","client_event_id":"stop"}'
        error(
            await http.post(
                path + "/commands",
                content=duplicate,
                headers={"content-type": "application/json"},
            ),
            422,
            run=run,
            seq=state["seq"],
        )
        for args in (
            "after_seq=-1",
            "after_seq=1.0",
            "after_seq=1&after_seq=2",
            "after_seq=9223372036854775808",
            "after_seq=",
            "id=1",
        ):
            error(
                await http.get(path + "/events?" + args), 422, run=run, seq=state["seq"]
            )
        error(await http.get(path + "?grant=1"), 422, run=run)
        error(await http.post(path + "/commands?test=1", json=command), 422, run=run)
        assert (await http.get(path)).json()["seq"] == state["seq"]
        missing = BASE + "/" + "0" * 32
        for url in (missing, missing + "/events", missing + "/artifacts/no-such-head"):
            error(await http.get(url), 404, run="0" * 32)
        error(await http.post(missing + "/commands", json=command), 404)
        error(await http.get(path + "/commands"), 405)
        error(await http.get(path + "/"), 404)
        error(await http.get("/openapi.json"), 404)


async def test_untrusted_host_origin_and_peer_never_reach_runtime(tmp_path):
    rt = Runtime(tmp_path, FIXTURE)
    async with api(rt) as http:
        for headers in (
            {"host": "unrelated.test"},
            {"host": "localhost.example.org:18081"},
            {"host": "127.0.0.1:18081@evil.test"},
            {"host": "[::]"},
            {"origin": "null"},
            {"origin": "http://127.0.0.1:18082"},
            {"origin": "http://localhost:18081"},
            {"origin": "https://unrelated.test"},
            {"sec-fetch-site": "cross-site"},
            [("origin", ORIGIN), ("origin", "null")],
            {"authorization": "Bearer unused"},
            {"cookie": "private=value"},
        ):
            error(await http.post(BASE, json=START, headers=headers), 403)
        assert rt.core.run_ids() == []
        receipt = posted(
            await http.post(BASE, json=START, headers={"origin": ORIGIN}), 201
        )
        path = f"{BASE}/{receipt['run_id']}"
        error(await http.get(path, headers={"host": "unrelated.test"}), 403)
        assert (
            await http.get(path, headers={"host": "localhost:18081"})
        ).status_code == 200
    async with api(Runtime(tmp_path, FIXTURE), peer="192.0.2.66") as http:
        error(
            await http.post(BASE, json=START, headers={"x-forwarded-for": "127.0.0.1"}),
            403,
        )


async def test_older_heads_and_pending_writes_survive_restart(tmp_path):
    from test_coordinator import begin, command
    from test_recovery import PUBLISH, stage, write

    from streampilot.core import Coordinator

    with Coordinator(tmp_path) as c:
        run = begin(c, PUBLISH)
        old = c.publish(*stage(c, run, b"first"), final=False)
        new = c.publish(*stage(c, run, b"second"))
        pending = c.create(
            {**START, "client_event_id": "pending"},
            observation={"resource_versions": {"field": "1"}},
        )["run_id"]
        c.install(c.planning_snapshot(pending), {}, [write()])
        sent = c.dispatch(c.issue(pending, "save"), lambda _: None)
        c.submit(pending, command("stop", "stop"))
    async with api(Runtime(tmp_path, FIXTURE)) as http:
        for publication, content in ((old, b"first"), (new, b"second")):
            path = f"{BASE}/{run}/artifacts/{publication['head_id']}"
            assert (await http.get(path, headers={"accept": XLSX})).content == content
            assert (await http.get(path)).json()["sha256"] == sha256(
                content
            ).hexdigest()
        view = (await http.get(f"{BASE}/{pending}")).json()
        assert view["status"] == "STOPPED"
        assert view["pending_writes"][0]["attempt_id"] == sent["attempt_id"]
        events = (await http.get(f"{BASE}/{pending}/events")).json()
        assert events[-1]["inflight_external"] == [sent["attempt_id"]]


@pytest.mark.parametrize("expired", [False, True])
async def test_lifespan_recovers_active_only_and_charges_downtime(
    tmp_path, monkeypatch, expired
):
    barriers = Barriers()
    installed = barriers.hold("plan.installed")
    rt = Runtime(
        tmp_path,
        FIXTURE,
        planner=ReplayPlanner(STEPS),
        max_wall_s=180,
        checkpoint=barriers,
    )
    async with api(rt) as http:
        first = posted(await http.post(BASE, json=START), 201)
        await asyncio.wait_for(installed.wait(), 5)
        for kind in ("pause", "stop"):
            run = (await rt.create({**START, "client_event_id": kind}))["run_id"]
            await rt.submit(run, {"kind": kind, "client_event_id": "control"})
            if kind == "pause":
                paused = run
            else:
                stopped = run

    class Later(datetime):
        @classmethod
        def now(cls, tz=UTC):
            return super().now(tz) + timedelta(minutes=4)

    if expired:
        monkeypatch.setattr("streampilot.runtime.datetime", Later)
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), max_wall_s=180)
    async with api(rt) as http:
        # No HTTP commands are needed to wake the interrupted run.
        state = await asyncio.wait_for(rt.wait(first["run_id"]), 10)
        assert state["epoch"] > first["epoch"]
        assert state["status"] == ("FAILED" if expired else "SUCCEEDED")
        if expired:
            assert state["freeze_reason"] == "RUN_TIMEOUT" and state["head_id"] is None
        assert (await http.get(f"{BASE}/{paused}")).json()["status"] == "PAUSED"
        assert (await http.get(f"{BASE}/{stopped}")).json()["status"] == "STOPPED"
        trace = (await http.get(f"{BASE}/{stopped}/events")).json()
        assert not {"run.recovered", "model.started", "publication"} & {
            e["type"] for e in trace
        }
        assert posted(await http.post(BASE, json=START), 201) == first
        other = posted(
            await http.post(BASE, json={**START, "client_event_id": "next"}), 201
        )
        assert (await asyncio.wait_for(rt.wait(other["run_id"]), 10))[
            "status"
        ] == "SUCCEEDED"


def _server_command(*args):
    # -I ignores PYTHONPATH. Select the exact package under test, even in an
    # uninstalled source checkout with another version in site-packages.
    package_root = Path(streampilot.__file__).resolve().parent.parent
    return [
        sys.executable,
        "-IB",
        "-c",
        (
            "import runpy, sys\n"
            "sys.path.insert(0, sys.argv.pop(1))\n"
            "runpy.run_module('streampilot', run_name='__main__', alter_sys=True)"
        ),
        str(package_root),
        "serve",
        *args,
    ]


@contextmanager
def server(root, *args, max_files=None, shutdown=signal.SIGTERM):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    program = _server_command("--port", str(port), "--root", str(root), *args)
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        process = subprocess.Popen(
            program,
            cwd=Path(__file__).resolve().parents[1],
            start_new_session=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env={
                **os.environ,
                "PATH": os.defpath,
                "STREAMPILOT_OPENAI_API_KEY": "unused-sentinel",
                "FASTAPI_OTEL_AUTO_CONFIGURE": "true",
                "OTEL_EXPORTER_OTLP_ENDPOINT": "bad",
            },
        )
    finally:
        signal.signal(signal.SIGINT, previous)
    try:
        if max_files is not None:
            resource.prlimit(
                process.pid, resource.RLIMIT_NOFILE, (max_files, max_files)
            )
        with httpx.Client(
            base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=5
        ) as client:
            until = time.monotonic() + 20
            while process.poll() is None and time.monotonic() < until:
                try:
                    if client.get(BASE + "/unknown").status_code == 404:
                        break
                except httpx.ConnectError:
                    time.sleep(0.03)
            else:
                pytest.fail("服务未能启动")
            yield client
    finally:
        if process.poll() is None:
            os.killpg(process.pid, shutdown)
        try:
            output = process.communicate(timeout=10)[0]
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            pytest.fail("服务未能释放资源")
        assert "Traceback" not in output and "unused-sentinel" not in output, output
        assert "Application shutdown complete" in output, output
        if shutdown == signal.SIGINT:
            assert process.returncode == 130


def test_cli_server_and_offline_restart(tmp_path):
    with server(tmp_path) as http:
        error(
            http.post(BASE, json=START, headers={"origin": "https://unrelated.test"}),
            403,
        )
        receipt = posted(http.post(BASE, json=START), 201)
        path = f"{BASE}/{receipt['run_id']}"
        until = time.monotonic() + 10
        while time.monotonic() < until:
            view = http.get(path).json()
            if view["status"] == "SUCCEEDED":
                break
        assert view["status"] == "SUCCEEDED"
        events = http.get(path + "/events").json()
    with server(tmp_path, shutdown=signal.SIGINT) as http:
        assert posted(http.post(BASE, json=START), 201) == receipt
        assert http.get(path + "/events").json() == events
        assert http.get(path + "/artifacts/" + view["head_id"]).json()["sha256"]


def test_cli_live_request_and_shutdown_while_model_stalls(tmp_path):
    with socket.socket() as model:
        model.bind(("127.0.0.1", 0))
        model.settimeout(10)
        model.listen()
        url = f"http://127.0.0.1:{model.getsockname()[1]}/v1"
        with server(tmp_path, "--provider", "qwen-9b", "--base-url", url) as http:
            receipt = posted(http.post(BASE, json=START), 201)
            peer, _ = model.accept()
            peer.settimeout(5)
            request = peer.makefile("rb")
            assert request.readline().startswith(b"POST /v1/chat/completions ")
            headers = b""
            while (line := request.readline()) and line != b"\r\n":
                headers += line.lower()
            assert b"authorization" not in headers and b"unused-sentinel" not in headers
            size = int(headers.split(b"content-length:")[1].splitlines()[0])
            assert json.loads(request.read(size))["model"] == "Qwen/Qwen3.5-9B"
            path = f"{BASE}/{receipt['run_id']}"
            command = {"kind": "stop", "client_event_id": "halt"}
            assert (
                posted(http.post(path + "/commands", json=command))["status"]
                == "STOPPED"
            )
            assert http.get(path + "/events").json()[-1]["type"] == "control.quiesced"
        with peer, request:
            assert request.read() == b""


@pytest.mark.parametrize(
    "args",
    [
        ["--host", "0.0.0.0"],
        ["--provider", "responses"],
        ["--port", "65536"],
        ["--provider", "qwen-9b", "--base-url", "http://example.org/v1"],
        ["--provider", "qwen-9b", "--base-url", "http://localhost:18082/v1"],
        ["--timeout-s", "nan"],
    ],
)
def test_cli_invalid_configuration_fails_before_serving(tmp_path, args):
    response = subprocess.run(
        _server_command(*args),
        check=False,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert response.returncode == 2 and "Traceback" not in response.stderr
    assert not (tmp_path / "runs").exists()


async def test_deadline_rollback_after_a_later_event_cannot_regain_time(tmp_path):
    hold = Barriers()
    blocked = hold.hold("plan.installed")
    async with api(
        Runtime(
            tmp_path,
            FIXTURE,
            planner=ReplayPlanner(STEPS),
            checkpoint=hold,
            max_wall_s=180,
        )
    ) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        await asyncio.wait_for(blocked.wait(), 5)
    with closing(
        sqlite3.connect(tmp_path / "state.sqlite3", isolation_level=None)
    ) as db:
        db.execute(
            "UPDATE events SET ts_utc=? WHERE type='plan.installed'",
            ((datetime.now(UTC) + timedelta(seconds=120)).isoformat(),),
        )
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), max_wall_s=180)
    async with api(rt):
        state = await asyncio.wait_for(rt.wait(run), 10)
        assert state["status"] == "FAILED" and state["freeze_reason"] == "RUN_TIMEOUT"
        assert not state["head_id"]


async def test_failed_directory_check_leaves_no_registered_run(tmp_path):
    rt = Runtime(tmp_path, FIXTURE)
    async with api(rt) as http:
        (tmp_path / "services").touch()
        failure = error(await http.post(BASE, json=START), 503)
        assert failure["run_id"] is None and rt.core.run_ids() == []
        (tmp_path / "services").unlink()
        posted(await http.post(BASE, json=START), 201)


@pytest.mark.parametrize("retry", [False, True])
async def test_attachment_failure_keeps_receipt_events_and_stop(
    tmp_path, monkeypatch, retry
):
    def broken(self, *args, **kwargs):
        raise OSError("private storage issue")

    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(rt) as http:
        with monkeypatch.context() as patch:
            patch.setattr("streampilot.runtime.SourceService.__init__", broken)
            failure = error(await http.post(BASE, json=START), 503)
            run = failure["run_id"]
            assert run and failure["current_seq"] == 1
            path = f"{BASE}/{run}"
            assert (await http.get(path)).json()["dispatch_frozen"]
            assert (await http.get(path + "/events")).json()[0]["kind"] == "create"
            error(
                await http.post(BASE, json={**START, "goal_text": "new"}), 409, run=run
            )
            error(await http.post(BASE, json=START), 503, run=run)
            if not retry:
                stop = {"client_event_id": "stop", "kind": "stop"}
                receipt = posted(await http.post(path + "/commands", json=stop))
                assert posted(await http.post(path + "/commands", json=stop)) == receipt
                assert (await http.get(path)).json()["status"] == "STOPPED"
        first = posted(await http.post(BASE, json=START), 201)
        assert first["run_id"] == run
        state = await asyncio.wait_for(rt.wait(run), 5)
        assert state["status"] == ("SUCCEEDED" if retry else "STOPPED")
        stream = (await http.get(path + "/events")).json()
        assert sum(e["type"] == "control.quiesced" for e in stream) == int(not retry)
        assert sum(e["type"] == "model.started" for e in stream) == int(retry)
        assert all(
            e["t_accept_upper"] >= e["t_accept"]
            for e in stream
            if e["type"] == "control.accepted"
        )


async def test_busy_port_does_not_change_recovery_or_attempts(tmp_path):
    hold = Barriers()
    blocked = hold.hold("plan.installed")
    rt = Runtime(
        tmp_path,
        FIXTURE,
        planner=ReplayPlanner(STEPS),
        checkpoint=hold,
        max_wall_s=180,
        model_timeout_s=30.0,
        read_timeout_s=15.0,
    )
    async with api(rt) as http:
        posted(await http.post(BASE, json=START), 201)
        await asyncio.wait_for(blocked.wait(), 5)

    def history():
        with closing(sqlite3.connect(tmp_path / "state.sqlite3")) as db:
            return db.execute(
                "SELECT seq,type,epoch FROM events ORDER BY seq"
            ).fetchall()

    before = history()
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        result = await asyncio.to_thread(
            subprocess.run,
            _server_command(
                "--root", str(tmp_path), "--port", str(busy.getsockname()[1])
            ),
            capture_output=True,
            timeout=10,
            check=False,
        )
    assert result.returncode != 0 and b"Traceback" not in result.stderr
    assert history() == before


def test_incomplete_request_times_out_and_shutdown_releases_directory(tmp_path):
    with socket.socket() as pending:
        pending.settimeout(6)
        with server(tmp_path) as client:
            port = client.base_url.port
            pending.connect(("127.0.0.1", port))
            pending.sendall(
                f"POST /v1/runs HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
                "Content-Type: application/json\r\nContent-Length: 64\r\n"
                "Expect: 100-continue\r\n\r\n".encode()
            )
            assert b"100 Continue" in pending.recv(1024)
            pending.sendall(b"{")
        assert b"408" in pending.recv(1024)
    with server(tmp_path) as client:
        posted(client.post(BASE, json=START), 201)


def test_history_uses_bounded_open_files_and_preserves_receipt_times(tmp_path):
    with server(tmp_path, max_files=48) as client:
        for i in range(20):
            receipt = posted(
                client.post(BASE, json={**START, "client_event_id": str(i)}), 201
            )
            path = f"{BASE}/{receipt['run_id']}"
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                view = client.get(path).json()
                if view.get("status") == "SUCCEEDED":
                    break
            assert view.get("status") == "SUCCEEDED", view
            if i == 0:
                first = receipt
                url = path + "/events"
                events = client.get(url).json()
                assert "t_accept_upper" in events[0]
        assert client.get(url).json() == events
    with server(tmp_path, max_files=48) as client:
        assert (
            posted(client.post(BASE, json={**START, "client_event_id": "0"}), 201)
            == first
        )
        assert client.get(url).json() == events


@pytest.mark.parametrize("failure", ["__init__", "bind_replay"])
async def test_pending_initial_attachment_requires_matching_retry_after_restart(
    tmp_path, monkeypatch, failure
):
    def broken(*args, **kwargs):
        raise OSError("storage unavailable")

    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(rt) as http:
        with monkeypatch.context() as patch:
            patch.setattr("streampilot.runtime.SourceService." + failure, broken)
            problem = error(await http.post(BASE, json=START), 503)
            run = problem["run_id"]
            original = (await rt.events(run))[0]
            assert original["t_accept_upper"] >= original["t_accept"]
            assert (await rt.snapshot(run))["dispatch_frozen"]

    for kwargs in (
        {"planner": ReplayPlanner(STEPS), "max_requests": 1},
        {"planner": ReplayPlanner([{**STEPS[0], "changes": []}])},
    ):
        incompatible = Runtime(tmp_path, FIXTURE, **kwargs)
        async with api(incompatible) as http:
            error(await http.post(BASE, json=START), 503, run=run)
            assert (await incompatible.snapshot(run))["dispatch_frozen"]
            assert (await incompatible.events(run))[0] == original
            assert run not in incompatible.sessions

    repaired = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(repaired) as http:
        assert run not in repaired.sessions
        error(await http.post(BASE, json={**START, "goal_text": "other"}), 409, run=run)
        assert run not in repaired.sessions
        receipt = posted(await http.post(BASE, json=START), 201)
        assert receipt["run_id"] == run
        assert (await asyncio.wait_for(repaired.wait(run), 5))["status"] == "SUCCEEDED"
        events = await repaired.events(run)
        assert events[0] == original
        assert sum(e["type"] == "model.started" for e in events) == 1


async def test_reattach_cannot_overwrite_incompatible_service_state(
    tmp_path, monkeypatch
):
    def broken(*args, **kwargs):
        raise OSError("storage unavailable")

    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(rt) as http:
        with monkeypatch.context() as patch:
            patch.setattr("streampilot.runtime.SourceService.bind_replay", broken)
            run = error(await http.post(BASE, json=START), 503)["run_id"]
    dbfile = tmp_path / "services" / run / "reads.sqlite3"
    with closing(sqlite3.connect(dbfile, isolation_level=None)) as db:
        db.execute("INSERT INTO replay_bindings VALUES(1,'other')")
    repaired = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(repaired) as http:
        error(await http.post(BASE, json=START), 503, run=run)
        with closing(sqlite3.connect(dbfile)) as db:
            assert db.execute("SELECT step_digest FROM replay_bindings").fetchall() == [
                ("other",)
            ]
        stop = {"kind": "stop", "client_event_id": "stop"}
        assert (
            posted(await http.post(f"{BASE}/{run}/commands", json=stop))["status"]
            == "STOPPED"
        )
        events = await repaired.events(run)
        assert not any(e["type"] == "model.started" for e in events)
        assert all(
            "t_accept_upper" in e for e in events if e["type"] == "control.accepted"
        )


async def test_unavailable_services_preserve_previous_receipts_and_clock_domains(
    tmp_path,
):
    barriers = Barriers()
    ready = barriers.hold("plan.installed")
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)
    pause = {"kind": "pause", "client_event_id": "p"}
    async with api(rt) as http:
        first = posted(await http.post(BASE, json=START), 201)
        run = first["run_id"]
        path = f"{BASE}/{run}/commands"
        await asyncio.wait_for(ready.wait(), 5)
        prior = posted(await http.post(path, json=pause))
        before = [e for e in await rt.events(run) if e["type"] == "control.accepted"]
    (tmp_path / "services").rename(tmp_path / "preserved")
    (tmp_path / "services").touch()
    broken = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(broken) as http:
        seq = (await broken.snapshot(run))["seq"]
        assert posted(await http.post(path, json=pause)) == prior
        error(
            await http.post(path, json={**pause, "kind": "takeover"}),
            409,
            "IDEMPOTENCY_CONFLICT",
            run=run,
        )
        error(
            await http.post(path, json={"kind": "resume", "client_event_id": "new"}),
            503,
            run=run,
        )
        error(
            await http.post(path, json={"kind": "bad", "client_event_id": "new"}),
            422,
            run=run,
        )
        assert (await broken.snapshot(run))["seq"] == seq
        stop = {"kind": "stop", "client_event_id": "stop"}
        stopped = posted(await http.post(path, json=stop))
        assert stopped["status"] == "STOPPED"
        full = await broken.events(run)
        accepted = [e for e in full if e["type"] == "control.accepted"]
        assert accepted[:-1] == before
        assert accepted[-1]["clock_id"] != before[0]["clock_id"]
        assert all(e["t_accept_upper"] >= e["t_accept"] for e in accepted)
        assert sum(e["type"] == "control.quiesced" for e in full) == 1
    restarted = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(restarted) as http:
        assert posted(await http.post(BASE, json=START), 201) == first
        assert posted(await http.post(path, json=pause)) == prior
        assert posted(await http.post(path, json=stop)) == stopped
        assert await restarted.events(run) == full


async def test_interrupted_initial_binding_cannot_replenish_time_or_invent_sample(
    tmp_path,
):
    now = 10
    rt = Runtime(
        tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), clock=lambda: now, max_wall_s=1
    )
    async with api(rt) as http:
        with closing(
            sqlite3.connect(tmp_path / "state.sqlite3", isolation_level=None)
        ) as db:
            db.executescript("""
                CREATE TRIGGER no_sample BEFORE INSERT ON control_times
                BEGIN SELECT RAISE(ABORT,'lost sample'); END;
                CREATE TRIGGER no_activation BEFORE DELETE ON pending_attachments
                BEGIN SELECT RAISE(ABORT,'activation failed'); END;
            """)
            run = error(await http.post(BASE, json=START), 503)["run_id"]
            assert run not in rt.sessions
            (original,) = await rt.events(run)
            assert "t_accept_upper" not in original
            db.executescript("DROP TRIGGER no_activation; DROP TRIGGER no_sample;")
        now += 2_000_000_000
        assert posted(await http.post(BASE, json=START), 201)["run_id"] == run
        assert (await asyncio.wait_for(rt.wait(run), 5))[
            "freeze_reason"
        ] == "RUN_TIMEOUT"
        assert (await rt.events(run))[0] == original
        assert not any(e["type"] == "model.started" for e in await rt.events(run))

    async with api(Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))) as http:
        assert posted(await http.post(BASE, json=START), 201)["run_id"] == run
        assert (await http.get(f"{BASE}/{run}/events")).json()[0] == original


async def test_creation_and_first_binding_marker_commit_together(tmp_path):
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(rt) as http:
        with closing(
            sqlite3.connect(tmp_path / "state.sqlite3", isolation_level=None)
        ) as db:
            db.execute("""CREATE TRIGGER no_marker BEFORE INSERT ON pending_attachments
                          BEGIN SELECT RAISE(ABORT,'marker unavailable'); END""")
            assert (
                error(await http.post(BASE, json=START), 503, "CONTROL_FAILED")[
                    "run_id"
                ]
                is None
            )
            assert rt.core.run_ids() == []
            db.execute("DROP TRIGGER no_marker")
        posted(await http.post(BASE, json=START), 201)


@pytest.mark.parametrize("kind", ["pause", "stop"])
async def test_live_receipt_read_failure_freezes_dispatch(tmp_path, kind):
    barriers = Barriers()
    sent = barriers.hold("tool.sent")
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}/commands"
        await asyncio.wait_for(sent.wait(), 5)
        command = {"client_event_id": "control", "kind": kind}

        def deny(action, table, *_):
            if action == sqlite3.SQLITE_READ and table == "commands":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        rt.core._j.db.set_authorizer(deny)
        try:
            failure = await http.post(path, json=command)
        finally:
            rt.core._j.db.set_authorizer(None)
        error(failure, 503, "CONTROL_FAILED", run=run)
        state = await rt.snapshot(run)
        assert state["dispatch_frozen"] and state["freeze_reason"] == "CONTROL_FAILED"
        assert state["bindings"] == {}
        retry = posted(await http.post(path, json=command))
        assert retry["status"] == ("PAUSED" if kind == "pause" else "STOPPED")
        assert not list(tmp_path.glob(".frozen-*"))


def _fail_control_commit(point):
    if point == "control.before_commit":
        raise sqlite3.OperationalError("disk unavailable")


@pytest.mark.parametrize("kind", ["pause", "resume"])
async def test_committed_retry_clears_recovered_interlock_once(
    tmp_path, monkeypatch, kind
):
    barriers = Barriers()
    ready = barriers.hold("plan.installed")
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}/commands"
        await asyncio.wait_for(ready.wait(), 5)
        if kind == "resume":
            barriers.hold("plan.installed")
            posted(
                await http.post(
                    path, json={"kind": "pause", "client_event_id": "first"}
                )
            )
        command = {"kind": kind, "client_event_id": "interrupted"}

        with monkeypatch.context() as patch:
            patch.setattr(rt.core._j, "checkpoint", _fail_control_commit)
            error(await http.post(path, json=command), 503, "CONTROL_FAILED", run=run)
        (marker,) = tmp_path.glob(".frozen-*")
        # Preserve the exact disk state after commit but before unlink.
        with monkeypatch.context() as patch:
            patch.setattr(
                "streampilot.core.control._fault_marker", lambda *args, **kwargs: None
            )
            original = posted(await http.post(path, json=command))
        accepted = [e for e in await rt.events(run) if e["type"] == "control.accepted"]
        assert marker.exists()
    restored = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(restored) as http:
        assert (await restored.snapshot(run))["freeze_reason"] == "CONTROL_FAILED"
        other = {"client_event_id": "other", "kind": "takeover"}
        error(await http.post(path, json=other), 503, "CONTROL_FAILED", run=run)

        def deny_clear(*args, clear=False):
            if clear:
                raise PermissionError("private marker path")

        with monkeypatch.context() as patch:
            patch.setattr("streampilot.core.control._fault_marker", deny_clear)
            failure = await http.post(path, json=command)
            error(failure, 503, "CONTROL_FAILED", run=run)
            assert "private marker" not in failure.text
        assert marker.exists()
        assert (await restored.snapshot(run))["freeze_reason"] == "CONTROL_FAILED"
        assert not restored.sessions[run].tasks
        error(await http.post(path, json=other), 503, "CONTROL_FAILED", run=run)
        assert posted(await http.post(path, json=command)) == original
        assert not marker.exists()
        assert (await restored.snapshot(run))["freeze_reason"] != "CONTROL_FAILED"
        assert posted(await http.post(path, json=command)) == original
        state = await asyncio.wait_for(restored.wait(run), 5)
        assert state["status"] == ("PAUSED" if kind == "pause" else "SUCCEEDED")
        history = await restored.events(run)
        assert [e for e in history if e["type"] == "control.accepted"] == accepted
        recovered = max(e["seq"] for e in history if e["type"] == "run.recovered")
        # Resume reuses the applied revision. Only a plan request is needed.
        after = [e["type"] for e in history if e["seq"] > recovered]
        assert after.count("plan.requested") == int(kind == "resume")
        assert "model.started" not in after


@pytest.mark.parametrize("kind", ["resume", "revise", "stop"])
async def test_new_commit_survives_failed_marker_sync(tmp_path, monkeypatch, kind):
    barriers = Barriers()
    ready = barriers.hold("read.ready" if kind == "stop" else "plan.installed")
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)
    command = {"kind": kind, "client_event_id": "interrupted"}
    if kind == "revise":
        command["text"] = STEPS[1]["text"]
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}/commands"
        await asyncio.wait_for(ready.wait(), 5)
        if kind == "resume":
            posted(
                await http.post(path, json={"kind": "pause", "client_event_id": "p"})
            )
        with monkeypatch.context() as patch:
            patch.setattr(rt.core._j, "checkpoint", _fail_control_commit)
            error(await http.post(path, json=command), 503, "CONTROL_FAILED", run=run)
        (marker,) = tmp_path.glob(".frozen-*")
        fsync = os.fsync
        clear_time = None

        def fail_marker_sync(fd):
            nonlocal clear_time
            if not marker.exists():
                clear_time = time.monotonic_ns()
                raise OSError("failed directory sync")
            fsync(fd)

        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", fail_marker_sync)
            failure = await http.post(path, json=command)
        state = await rt.snapshot(run)
        error(failure, 503, "CONTROL_FAILED", run=run, seq=state["seq"])
        assert state["dispatch_frozen"] and state["freeze_reason"] == "CONTROL_FAILED"
        assert marker.exists()
        original = rt.core.receipt(run, command)
        events = await rt.events(run, original["accepted_seq"] - 1)
        accepted = events[0]
        assert accepted["t_accept"] <= accepted["t_accept_upper"] <= clear_time
        assert not any(e["type"] in {"plan.requested", "tool.sent"} for e in events)
        if kind == "stop":
            assert state["status"] == "STOPPED" and not rt.sessions[run].queue
            assert events[-1]["type"] == "control.quiesced"

        async def retry(client, runtime):
            assert (await runtime.snapshot(run))["freeze_reason"] == "CONTROL_FAILED"
            assert posted(await client.post(path, json=command)) == original
            assert not marker.exists()
            assert posted(await client.post(path, json=command)) == original
            final = await asyncio.wait_for(runtime.wait(run), 5)
            assert final["status"] == ("STOPPED" if kind == "stop" else "SUCCEEDED")
            history = await runtime.events(run, original["accepted_seq"] - 1)
            assert [e for e in history if e["type"] == "control.accepted"] == [accepted]
            assert sum(e["type"] == "control.quiesced" for e in history) == int(
                kind == "stop"
            )
            assert sum(e["type"] == "plan.requested" for e in history) == int(
                kind != "stop"
            )

        if kind == "resume":
            # The old epoch's worker is still blocked and cannot resume this epoch.
            await retry(http, rt)
            return

    restored = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(restored) as http:
        await retry(http, restored)


async def test_pending_http_attachment_stays_frozen_in_plain_runtime(tmp_path):
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(rt) as http:
        with closing(
            sqlite3.connect(tmp_path / "state.sqlite3", isolation_level=None)
        ) as db:
            db.execute("""CREATE TRIGGER no_activation BEFORE DELETE ON pending_attachments
                          BEGIN SELECT RAISE(ABORT,'activation failed'); END""")
            run = error(await http.post(BASE, json=START), 503)["run_id"]
            db.execute("DROP TRIGGER no_activation")
        (original,) = await rt.events(run)
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS)) as plain:
        assert run not in plain.sessions
        assert (await plain.wait(run))["freeze_reason"] == "SERVICE_UNAVAILABLE"
        assert (await plain.create(START))["run_id"] == run
        assert run not in plain.sessions
        await plain.drain(run)
        assert (await plain.events(run))[0] == original
        assert not any(e["type"] == "model.started" for e in await plain.events(run))
    repaired = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(repaired) as http:
        assert run not in repaired.sessions
        assert posted(await http.post(BASE, json=START), 201)["run_id"] == run
        assert (await asyncio.wait_for(repaired.wait(run), 5))["status"] == "SUCCEEDED"


async def test_repeated_command_cannot_replace_lost_upper_sample(tmp_path, monkeypatch):
    barriers = Barriers()
    ready = barriers.hold("plan.installed")
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)

    def no_sample(*_):
        raise sqlite3.OperationalError("no timing sample")

    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}/commands"
        await asyncio.wait_for(ready.wait(), 5)
        command = {"kind": "pause", "client_event_id": "first"}
        with monkeypatch.context() as patch:
            patch.setattr(rt.sessions[run].service, "accepted", no_sample)
            with closing(
                sqlite3.connect(tmp_path / "state.sqlite3", isolation_level=None)
            ) as db:
                db.execute("""CREATE TRIGGER no_sample BEFORE INSERT ON control_times
                              BEGIN SELECT RAISE(ABORT,'no timing sample'); END""")
                receipt = posted(await http.post(path, json=command))
                db.execute("DROP TRIGGER no_sample")
        original = (await rt.events(run))[receipt["accepted_seq"] - 1]
        assert "t_accept_upper" not in original
        assert posted(await http.post(path, json=command)) == receipt
        assert (await rt.events(run))[receipt["accepted_seq"] - 1] == original


async def test_plain_runtime_recovery_does_not_create_http_tables(tmp_path):
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS)) as rt:
        run = (await rt.create(START))["run_id"]
        await rt.submit(run, {"client_event_id": "pause", "kind": "pause"})
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS)) as rt:
        assert (await rt.snapshot(run))["status"] == "PAUSED"
        with closing(sqlite3.connect(tmp_path / "state.sqlite3")) as db:
            assert not db.execute(
                "SELECT name FROM sqlite_master WHERE name IN ('pending_attachments','control_times')"
            ).fetchall()
