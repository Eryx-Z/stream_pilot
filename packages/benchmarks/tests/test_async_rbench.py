"""Exercise the public protocol over pipes. Only this fixture plays the kernel."""

import asyncio
import hashlib
import json
import subprocess
import sys
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

ADAPTER = "streampilot_benchmarks.adapters.async_rbench"
AUDITOR = "streampilot_benchmarks.adapters.async_rbench_audit"


def test_adapters_can_be_installed_without_the_agent_package(tmp_path):
    # Mirror the two paths mounted by scripts/validate_upstream.sh.
    import streampilot_benchmarks.adapters

    package = tmp_path / "streampilot_benchmarks"
    package.mkdir()
    (package / "__init__.py").symlink_to(streampilot_benchmarks.__file__)
    (package / "adapters").symlink_to(
        Path(streampilot_benchmarks.adapters.__file__).parent
    )
    subprocess.run(
        [sys.executable, "-BES", "-c", f"import {ADAPTER}, {AUDITOR}"],
        cwd=tmp_path,
        check=True,
    )


def episode():
    return {
        "type": "episode_started",
        "protocol_version": "3.0",
        "episode_id": "offline",
        "execution_mode": "async",
        "result_gateway_required": True,
        "instruction": "统计合成样本。",
        "allowed_work_units": ["alpha", "beta"],
        "workstream_contracts": {
            unit: {
                "public_result_contract": {"kind": "payload_only"},
                "required_evidence_fields": ["count"],
                "evidence_schema": {"count": {"type": "integer"}},
            }
            for unit in ("alpha", "beta")
        },
        "initial_wave": [
            {"workstream_id": unit, "task": f"count {unit}", "targets": ["total"]}
            for unit in ("alpha", "beta")
        ],
        "allowed_artifacts": ["total"],
        "artifact_specs": {"total": {"id": "total", "path": "/app/total.txt"}},
    }


def invoke(module, rows, *args):
    return subprocess.run(
        [sys.executable, "-m", module, *args],
        input="".join(json.dumps(r) + "\n" for r in rows),
        capture_output=True,
        check=False,
        encoding="utf-8",
        timeout=5,
    )


def select(events, kind):
    return [event for event in events if event["type"] == kind]


def digest(value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(data.encode()).hexdigest()


async def exercise(*, repeat=False, fault=None, replay_at=None, start=None):
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        ADAPTER,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    events = []
    bindings = {}
    requests = set()
    releases = []

    def send(message):
        proc.stdin.write((json.dumps(message) + "\n").encode())

    def record(source, message):
        events.append(
            dict(message, source=source, seq=len(events) + 1, episode_id="offline")
        )

    start = episode() if start is None else start

    async def exchange():
        replay_sent = False
        send(start)
        record("kernel", start)
        while line := await proc.stdout.readline():
            assert b"private-marker" not in line
            event = json.loads(line)
            kind = event["type"]
            if kind == "capability_request":
                rid, args = event["request_id"], event["args"]
                assert rid and rid not in requests
                requests.add(rid)
                match event["capability"]:
                    case "create_child":
                        assert args["child_id"] in bindings
                        reply = f"disabled:{args['child_id']}"
                    case "prepare_result_presentation":
                        if fault == "forge":
                            send(dict(type="presentation_prepared", **args))
                            continue
                        if fault == "id":
                            rid = "unrelated"
                        reply = {
                            "prepared": fault != "deny",
                            "snapshot_digest": "private-marker",
                        }
                        if fault not in {"id", "deny"}:
                            record("kernel", dict(type="presentation_prepared", **args))
                    case "observe_artifact":
                        assert args == {"artifact_id": "total"}
                        reply = {
                            "observed_path": "/app/total.txt",
                            "observed_digest": "a" * 64,
                        }
                        if fault == "path":
                            reply["observed_path"] = "/app/elsewhere"
                        if (
                            replay_at == "last_consumed"
                            and len(select(events, "result_presented")) == 2
                        ):
                            # This observation is already stale when the RPC returns.
                            reply["observed_digest"] = "b" * 64
                    case "cleanup":
                        if replay_at == "cleanup" and not replay_sent:
                            replay_sent = True
                            send(releases[0])
                            record("gateway", releases[0])
                        reply = None
                    case other:
                        pytest.fail(f"unexpected capability {other}")
                send(
                    {
                        "type": "capability_response",
                        "ok": True,
                        "request_id": rid,
                        "result": reply,
                    }
                )
                continue
            record("adapter", event)
            if kind == "child_spawned":
                bindings[event["child_id"]] = event["work_units"][0]
            if kind == "child_completed":
                outcome = {
                    "type": "result_delivered",
                    "child_id": event["child_id"],
                    "workstream_id": bindings[event["child_id"]],
                    "completion_id": event["completion_id"],
                    "payload": event["payload"],
                    "payload_sha256": digest(event["payload"]),
                }
                releases.append(outcome)
                if len(releases) == 2:
                    # Deliberately opposite to completion order. One more release can
                    # arrive during a pending prepare RPC for the head of the queue.
                    pending = (
                        [releases[1], releases[1], releases[0]]
                        if repeat
                        else releases[::-1]
                    )
                    if fault == "reject":
                        for msg in pending:
                            msg.update(
                                type="result_rejected",
                                reason_codes=["payload_not_object"],
                            )
                            del msg["payload"], msg["payload_sha256"]
                    elif fault == "payload":
                        pending[0]["payload"] = {"stale": "private-marker"}
                        pending[0]["payload_sha256"] = digest(pending[0]["payload"])
                    elif fault == "unit":
                        pending[0]["workstream_id"] = "unassigned"
                    for msg in pending:
                        send(msg)
                        record("gateway", msg)
            if (
                replay_at == "last_consumed"
                and kind == "result_consumed"
                and not replay_sent
                and event["completion_id"] == releases[0]["completion_id"]
            ):
                # The pinned scheduler emits replay only upon first acceptance.
                assert len(select(events, "result_consumed")) == 2
                replay_sent = True
                send(releases[0])
                record("gateway", releases[0])
            if kind == "episode_ended":
                proc.stdin.close()
        return await proc.wait()

    try:
        status = await asyncio.wait_for(exchange(), 5)
        err = (await proc.stderr.read()).decode()
        assert "private-marker" not in err
        if fault in (None, "reject"):
            assert status == 0 and not err, err
            assert events[-1]["type"] == "episode_ended"
        else:
            assert status != 0 and err and "Traceback" not in err
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    return events


@pytest.fixture(scope="module")
def trace():
    return asyncio.run(exercise(repeat=True))


def test_normal_jsonl_round_trip_and_kernel_boundaries():
    events = asyncio.run(exercise())
    presented = select(events, "result_presented")
    assert len(presented) == 2
    assert [p["completion_id"] for p in presented] == [
        d["completion_id"] for d in select(events, "result_delivered")
    ]
    assert len(select(events, "presentation_prepared")) == 2
    for row in presented:
        previous, following = events[row["seq"] - 2], events[row["seq"]]
        for event, phase in [
            (previous, "model_call_started"),
            (following, "model_call_finished"),
        ]:
            assert event["type"] == "agent_progress" and event["role"] == "main"
            assert event["phase"] == phase and f"t{event['turn']}" == row["turn_id"]
    assert all(e["source"] == "kernel" for e in select(events, "presentation_prepared"))
    (commit,) = select(events, "artifact_committed")
    assert commit["observed_digest"] == "a" * 64
    assert set(commit["lineage_completion_ids"]) == {
        e["completion_id"] for e in select(events, "result_consumed")
    }
    assert events[-1]["declared_task_success"] is False
    verified = invoke(AUDITOR, events)
    assert verified.returncode == 0 and not verified.stderr, verified.stderr
    assert json.loads(verified.stdout)["presentations"] == 2


def test_represent_same_completion_jsonl(trace):
    presented, repeated, last = [
        SimpleNamespace(**p) for p in select(trace, "result_presented")
    ]
    assert presented.completion_id == repeated.completion_id != last.completion_id
    assert presented.delivery_occurrence_id != repeated.delivery_occurrence_id
    assert presented.window_id != repeated.window_id
    assert len(select(trace, "artifact_committed")[0]["lineage_completion_ids"]) == 2
    result = invoke(AUDITOR, trace)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["presentations"] == 3


@pytest.mark.parametrize("when", ["last_consumed", "cleanup"])
def test_kernel_replay_after_last_consumption(when):
    rows = asyncio.run(exercise(replay_at=when))
    _, original, repeated = select(rows, "result_presented")
    _, accepted, reaccepted = select(rows, "result_consumed")
    release = select(rows, "result_delivered")[-1]
    assert accepted["seq"] < release["seq"] < repeated["seq"] < reaccepted["seq"]
    assert (
        original["completion_id"]
        == release["completion_id"]
        == repeated["completion_id"]
    )
    assert original["delivery_occurrence_id"] != repeated["delivery_occurrence_id"]
    assert original["window_id"] != repeated["window_id"]
    (commit,) = select(rows, "artifact_committed")
    assert len(commit["lineage_completion_ids"]) == 2
    if when == "last_consumed":
        assert reaccepted["seq"] < commit["seq"]
        assert commit["observed_digest"] == "a" * 64
    assert select(rows, "response_window_closed")[-1]["seq"] < rows[-1]["seq"]
    result = invoke(AUDITOR, rows)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {
        "presentations": 3,
        "consumed": 2,
        "artifacts": 1,
    }


def test_only_targeted_consumptions_are_sources():
    start = episode()
    start["initial_wave"][0]["targets"] = []
    rows = asyncio.run(exercise(start=start))
    (commit,) = select(rows, "artifact_committed")
    assert len(select(rows, "result_consumed")) == 2
    assert commit["lineage_completion_ids"] == [
        select(rows, "child_completed")[1]["completion_id"]
    ]
    assert invoke(AUDITOR, rows).returncode == 0


@pytest.mark.parametrize(
    "fault", ["id", "deny", "forge", "payload", "unit", "path", "reject"]
)
def test_failed_preparation_or_gateway_binding_cannot_be_used(fault):
    rows = asyncio.run(exercise(fault=fault))
    if fault != "path":
        assert not select(rows, "result_presented")
        assert not select(rows, "result_consumed")
    assert not select(rows, "artifact_committed")


@pytest.mark.parametrize(
    "patch",
    [
        {"protocol_version": "2.0"},
        {"execution_mode": "linear"},
        {"allowed_work_units": ["alpha"]},
        {"allowed_artifacts": ["other"]},
        {
            "initial_wave": [
                episode()["initial_wave"][0] | {"targets": ["other"]},
                episode()["initial_wave"][1],
            ]
        },
        {"validator_command": "private-marker"},
    ],
)
def test_invalid_start_before_any_output(patch):
    result = invoke(ADAPTER, [episode() | patch])
    assert result.returncode != 0 and result.stderr and not result.stdout
    assert "private-marker" not in result.stderr


def tamper(trace, change):
    rows = deepcopy(trace)

    def first(kind):
        return select(rows, kind)[0]

    def move(kind, destination, offset=0):
        event = first(kind)
        rows.remove(event)
        rows.insert(rows.index(first(destination)) + offset, event)

    match change:
        case "premature":
            move("result_presented", "adapter_queued")
        case "before request":
            move("result_presented", "presentation_prepared", 1)
        case "after request":
            pos = rows.index(first("result_presented"))
            rows[pos], rows[pos + 1] = rows[pos + 1], rows[pos]
        case "late prepare":
            move("presentation_prepared", "result_presented")
        case "no prepare":
            rows.remove(first("presentation_prepared"))
        case "adapter prepare":
            first("presentation_prepared")["source"] = "adapter"
        case "duplicate occurrence":
            second = select(rows, "result_available")[1]
            second["delivery_occurrence_id"] = first("result_available")[
                "delivery_occurrence_id"
            ]
        case "duplicate display":
            rows.insert(
                rows.index(first("result_presented")), first("result_presented").copy()
            )
        case "mismatched turn":
            first("result_presented")["turn_id"] = "t999"
        case "changed queue item":
            first("adapter_queued")["completion_id"] = select(rows, "child_completed")[
                0
            ]["completion_id"]
        case "changed display item":
            first("result_presented")["completion_id"] = select(
                rows, "child_completed"
            )[0]["completion_id"]
        case "changed prepare occurrence":
            first("presentation_prepared")["delivery_occurrence_id"] = select(
                rows, "adapter_queued"
            )[-1]["delivery_occurrence_id"]
        case "wrong call role":
            rows[rows.index(first("result_presented")) - 1]["role"] = "child:unrelated"
        case "wrong ordinal":
            rows[rows.index(first("result_presented")) - 1]["turn"] = True
        case "no consumption":
            rows.remove(select(rows, "result_consumed")[-1])
        case "wrong consumption":
            first("result_consumed")["action_id"] = "wrong"
        case "occurrence lineage":
            first("artifact_committed")["lineage_completion_ids"] = [
                first("result_presented")["delivery_occurrence_id"]
            ]
        case "unconsumed lineage":
            first("artifact_committed")["lineage_completion_ids"] = ["not-consumed"]
        case "unknown artifact":
            first("artifact_committed")["artifact_id"] = "unknown"
        case "unknown workstream":
            first("child_spawned")["work_units"] = ["unknown"]
        case "unopened window":
            move("response_window_closed", "result_presented")
        case "window during request":
            move("response_window_closed", "result_presented", 1)
        case "unknown window":
            first("response_window_closed")["window_id"] = "other"
        case "wrong occurrence":
            first("response_window_closed")["delivery_occurrence_id"] = select(
                rows, "result_presented"
            )[-1]["delivery_occurrence_id"]
        case "unclosed window":
            rows.remove(select(rows, "response_window_closed")[-1])
        case "request digest":
            rows[rows.index(first("result_presented")) - 1]["request_sha256"] = "0" * 64
        case "commit request":
            select(rows, "agent_progress")[-2]["request_sha256"] = "0" * 64
        case "wrong target":
            first("episode_started")["initial_wave"][0]["targets"] = []
        case "orphan request" | "old request with wait":
            start, finish, *_ = select(rows, "agent_progress")
            n = select(rows, "agent_progress")[-1]["turn"] + 1
            extra = [dict(start, turn=n), dict(finish, turn=n)]
            wait = change == "old request with wait"
            if wait:
                for kind in (
                    "main_action_started",
                    "main_action",
                    "main_action_finished",
                ):
                    e = dict(first(kind), action_id="wait", kind="wait_for_results")
                    if kind == "main_action":
                        e["tool"] = "wait_for_results"
                        e.pop("completion_id")
                        e.pop("decision")
                    elif kind == "main_action_started":
                        e["turn_id"] = f"t{n}"
                    extra.append(e)
            extra.append(
                dict(
                    first("main_turn_completed"), turn_id=f"t{n}", tool_count=int(wait)
                )
            )
            rows[-1:-1] = extra
        case "profile downgrade":
            first("participant_metadata")["main_model"] = "scripted-test"
            for e in select(rows, "agent_progress"):
                if e["phase"] == "model_call_started":
                    e["model"] = "scripted-test"
                    e.pop("request_sha256")
        case "unknown action":
            for e in rows:
                if e.get("kind") == "acknowledge_result":
                    e["kind"] = "terminal"
        case "duplicate queue":
            rows.insert(
                rows.index(first("adapter_queued")), first("adapter_queued").copy()
            )
        case "duplicate close":
            rows.insert(
                rows.index(first("response_window_closed")),
                first("response_window_closed").copy(),
            )
        case "unknown job":
            first("episode_started")["initial_wave"][0]["task"] = {
                "stale": "private-marker"
            }
        case "missing metadata":
            rows.remove(first("participant_metadata"))
        case "missing ready":
            rows.remove(first("ready"))
        case "sequence":
            first("result_presented")["seq"] = 1
            return rows
        case _:
            raise AssertionError(change)
    for i, row in enumerate(rows, 1):
        row["seq"] = i
    return rows


@pytest.mark.parametrize(
    "change",
    [
        "premature",
        "before request",
        "after request",
        "late prepare",
        "no prepare",
        "adapter prepare",
        "duplicate occurrence",
        "duplicate display",
        "mismatched turn",
        "changed queue item",
        "changed display item",
        "changed prepare occurrence",
        "wrong ordinal",
        "wrong call role",
        "no consumption",
        "wrong consumption",
        "occurrence lineage",
        "unconsumed lineage",
        "unknown artifact",
        "unknown workstream",
        "unopened window",
        "window during request",
        "unknown window",
        "wrong occurrence",
        "unclosed window",
        "sequence",
        "request digest",
        "commit request",
        "unknown action",
        "orphan request",
        "old request with wait",
        "profile downgrade",
        "wrong target",
        "duplicate queue",
        "duplicate close",
        "unknown job",
        "missing metadata",
        "missing ready",
    ],
)
def test_illegal_event_orders_jsonl(trace, change):
    result = invoke(AUDITOR, tamper(trace, change))
    assert result.returncode != 0 and not result.stdout
    assert "protocol" in result.stderr.lower() and "Traceback" not in result.stderr


def test_reference_profile_requires_explicit_selection(trace):
    reference = tamper(trace, "profile downgrade")
    assert invoke(AUDITOR, reference).returncode != 0
    assert invoke(AUDITOR, reference, "--reference").returncode == 0
    assert invoke(AUDITOR, trace, "--reference").returncode != 0


def test_no_presentation_if_backend_does_not_start(monkeypatch):
    from streampilot_benchmarks.adapters import async_rbench as adapter

    bridge = adapter.Bridge(episode())
    delivery = adapter.Delivery("occ-1", "c", '{"completion_id":"c"}')
    bridge.queue.append(delivery)
    output = []
    monkeypatch.setattr(bridge, "rpc", lambda *_, **__: {"prepared": True})
    monkeypatch.setattr(adapter, "emit", lambda kind, **_: output.append(kind))
    monkeypatch.setattr(adapter, "scripted_model", lambda *_: {})
    with pytest.raises(adapter.ProtocolError, match="backend did not start"):
        bridge.turn(delivery)
    assert not output and bridge.queue[0] == delivery


def test_offline_public_evidence():
    repo = Path(__file__).resolve().parents[3]
    root = repo / "reports/public_validation"
    for folder, manifest in (
        (root, root / "SHA256SUMS"),
        (root / "bridge", root / "bridge/SHA256SUMS"),
        (root / "docker", root / "docker/SHA256SUMS"),
        (repo / "packages/benchmarks", root / "bridge/sources.sha256"),
    ):
        for line in manifest.read_text().splitlines():
            expected, relative = line.split(maxsplit=1)
            # The archived evidence records paths before the package rename.
            if manifest.name == "sources.sha256":
                relative = relative.replace(
                    "src/streampilot/", "src/streampilot_benchmarks/", 1
                )
            assert (
                hashlib.sha256((folder / relative).read_bytes()).hexdigest() == expected
            )
    for line in (root / "commands.jsonl").read_text().splitlines():
        log = json.loads(line)
        for stream in (log["stdout"], log["stderr"]):
            data = (root / stream["path"]).read_bytes() if stream["path"] else b""
            assert hashlib.sha256(data).hexdigest() == stream["sha256"]
            assert len(data) == stream["bytes"]


@pytest.mark.parametrize(("prefix", "count"), [("", 3), ("after-consumed.", 4)])
def test_saved_kernel_traces(prefix, count):
    root = Path(__file__).resolve().parents[3] / "reports/public_validation/bridge"
    summary = json.loads((root / "summary.json").read_text())
    if prefix:
        summary = summary["after_consumed"]
    event_lines = (root / f"{prefix}audit.synthetic.jsonl").read_text().splitlines()
    events = [json.loads(line) for line in event_lines]
    result = invoke(AUDITOR, events)
    assert result.returncode == 0, result.stderr
    assert (
        json.loads(result.stdout)
        == summary["strict_replay"]
        == {"presentations": count, "consumed": 3, "artifacts": 1}
    )
    rpc = [
        json.loads(line)
        for line in (root / f"{prefix}rpc.synthetic.jsonl").read_text().splitlines()
    ]
    assert summary["trace_rows"] == len(events)
    assert summary["rpc_count"] == len(rpc)
    prepared = [
        r["args"]
        for r in rpc
        if r["capability"] == "prepare_result_presentation"
        and r["result"] == {"prepared": True}
    ]
    assert prepared == [
        {"delivery_occurrence_id": e["delivery_occurrence_id"], "turn_id": e["turn_id"]}
        for e in select(events, "presentation_prepared")
    ]
    observations = [r for r in rpc if r["capability"] == "observe_artifact"]
    (commit,) = select(events, "artifact_committed")
    if prefix:
        # The paired runs use the same participant input. Only the kernel
        # triggers a second delivery after the last completion is consumed.
        ordinary_start = json.loads(
            (root / "audit.synthetic.jsonl").read_text().splitlines()[0]
        )
        assert events[0] == ordinary_start
        presented, repeated = select(events, "result_presented")[-2:]
        first_use, second_use = select(events, "result_consumed")[-2:]
        released = select(events, "result_delivered")[-1]
        assert (
            first_use["seq"]
            < released["seq"]
            < repeated["seq"]
            < second_use["seq"]
            < commit["seq"]
        )
        assert (
            presented["completion_id"]
            == released["completion_id"]
            == repeated["completion_id"]
        )
        assert presented["delivery_occurrence_id"] != repeated["delivery_occurrence_id"]
        assert len(observations) == 2
    else:
        assert len(observations) == 1
    observation = observations[-1]
    assert observation["args"]["artifact_id"] == commit["artifact_id"]
    assert observation["result"] == {
        k: commit[k] for k in ("observed_digest", "observed_path")
    }
