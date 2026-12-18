"""Kernel-side probe. Only scripts/validate_upstream.sh uses upstream dependencies."""

import asyncio
import io
import json
import sys
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import async_rbench
from async_rbench.conformance.suite import run_checks
from async_rbench.evaluation.case_contract import public_delivery
from async_rbench.evaluation.event_store import replay_events
from async_rbench.evaluation.protocol import TraceRecorder
from async_rbench.evaluation.public_result_validation import validate_public_submission
from async_rbench.evaluation.runner import (
    RUNTIME_PHASE_EVENT_TYPES,
    EpisodeConfig,
    _dispatch_capability,
    _make_start,
    _send,
)
from async_rbench.evaluation.scheduler import DeliveryController
from async_rbench.evaluation.workspace_runtime import DisabledWorkspaceRuntime
from async_rbench.protocol_sdk import JsonlGateway
from async_rbench.release import build_public_release

from ._rbench_contract import Message, encode, require
from .async_rbench_audit import replay

OUT = Path("/out")
CMD = [sys.executable, "-BS", "-m", "streampilot.adapters.async_rbench"]


def check_public() -> Message:
    pinned = json.loads(Path("/validation.json").read_bytes())
    require(
        Path(async_rbench.__file__).resolve().parent == Path.cwd() / "src/async_rbench",
        "venv is not the editable checkout",
    )
    for name, expected in pinned["upstream_sha256"].items():
        require(
            sha256(Path(name).read_bytes()).hexdigest() == expected,
            f"changed input {name}",
        )
    cases = json.loads((OUT / "list.stdout").read_bytes())["cases"]
    summary = json.loads((OUT / "validate-public.stdout").read_bytes())
    require(
        cases == json.loads(Path("/expected-list.json").read_bytes())["cases"]
        and len(cases) == len(set(cases)) == 200,
        "case list mismatch",
    )
    require(
        summary == pinned["pinned"]["validate_public"], "public validation mismatch"
    )
    release = json.loads(Path("data/async-rbench/release.json").read_bytes())
    require(
        release == build_public_release(Path.cwd()).to_dict(),
        "different public release",
    )
    return {
        "commit": pinned["pinned"]["commit"],
        "release": release["release_id"],
        **summary,
    }


def fixture() -> tuple[Message, Message]:
    spec = {
        "delegation_workstreams": [
            {
                "id": f"w{i}",
                "public_result_contract": {"kind": "payload_only"},
                "required_evidence_fields": ["count"],
                "evidence_schema": {"count": {"type": "integer"}},
            }
            for i in range(3)
        ],
        "initial_wave": [
            {
                "workstream_id": f"w{i}",
                "task": "Count these synthetic words.",
                "targets": ["total"],
                "expected_output": "A count.",
                "priority": "normal",
            }
            for i in range(3)
        ],
        "artifacts": [{"id": "total", "path": "/app/total.txt"}],
    }
    config = EpisodeConfig(
        "bridge",
        "synthetic",
        "async",
        "none",
        1,
        CMD,
        OUT,
        use_container=False,
        build_image=False,
    )
    return spec, _make_start(
        config, spec, {"instruction": "Collect synthetic counts."}, None, "a1"
    )


async def drive(
    process: asyncio.subprocess.Process, *, replay_last: bool
) -> tuple[list[Message], list[Message]]:
    spec, start = fixture()
    # This schedule is kernel-only. The participant receives the same start
    # projection in both runs and cannot see which result will be replayed.
    schedule = (
        [
            {
                "id": "repeat-last",
                "stimulus_type": "completion_replay",
                "trigger": "after_consumed",
                "replay_of_result": "fixture-w2",
            }
        ]
        if replay_last
        else []
    )
    controller = DeliveryController(
        "async", {"scenarios": {"async": {"events": schedule}}}
    )
    recorder = TraceRecorder(start["episode_id"])
    workspace, lock = DisabledWorkspaceRuntime(), asyncio.Lock()
    sdk = JsonlGateway(stdout=io.StringIO())
    bindings, consumed, observed = {}, set(), {}
    rpc: list[Message] = []

    class Writer:
        def write(self, data: bytes) -> None:
            response = json.loads(data)
            require(
                response["ok"] is True
                and response["request_id"] == rpc[-1]["request_id"],
                "invalid kernel response",
            )
            result = response["result"]
            if rpc[-1]["capability"] == "prepare_result_presentation":
                require(result["prepared"] is True, "kernel preparation failed")
                result = {"prepared": True}
            if rpc[-1]["capability"] == "observe_artifact":
                observed[rpc[-1]["args"]["artifact_id"]] = result
            rpc[-1]["result"] = result
            process.stdin.write(data)

        async def drain(self) -> None:
            await process.stdin.drain()

    recorder.record(start, "kernel")
    await _send(process, start)
    while line := await process.stdout.readline():
        event = json.loads(line)
        kind = event["type"]
        if kind == "capability_request":
            require(
                event["capability"]
                in {
                    "create_child",
                    "prepare_result_presentation",
                    "observe_artifact",
                    "cleanup",
                },
                "unexpected capability",
            )
            rpc.append({k: event[k] for k in ("request_id", "capability", "args")})
            await _dispatch_capability(
                workspace,
                event,
                SimpleNamespace(stdin=Writer()),
                lock,
                recorder=recorder,
                child_workstreams=bindings,
                consumed_completions=consumed,
                case_spec=spec,
                private_artifacts={a["id"]: a for a in spec["artifacts"]},
                private_checks={},
            )
            continue
        if kind not in RUNTIME_PHASE_EVENT_TYPES:
            # JsonlGateway.emit invokes the same public validator as the pinned runner.
            sdk.emit(kind, **{k: v for k, v in event.items() if k != "type"})
        recorder.record(event, "adapter")
        deliveries = []
        if kind == "child_spawned":
            unit = event["work_units"][0]
            require(unit in start["allowed_work_units"], "unknown workstream")
            bindings[event["child_id"]] = unit
            deliveries = controller.on_spawn(event)
        elif kind == "child_started":
            deliveries = controller.on_child_started(event)
        elif kind == "child_completed":
            unit = bindings[event["child_id"]]
            check = await validate_public_submission(
                start["workstream_contracts"][unit], event, workspace
            )
            require(check.valid, "invalid child submission")
            deliveries = controller.on_complete(
                event | {"result_kind": f"fixture-{unit}"}, check
            )
        elif kind == "result_consumed":
            consumed.add(event["completion_id"])
            deliveries = controller.on_consumed(event)
            if deliveries:
                require(replay_last and len(consumed) == 3, "unexpected replay trigger")
        elif kind == "main_action":
            deliveries = controller.on_main_action(event)
        elif kind == "artifact_committed":
            require(
                set(event["lineage_completion_ids"]) == consumed,
                "incomplete synthetic lineage",
            )
            require(
                observed[event["artifact_id"]]
                == {k: event[k] for k in ("observed_digest", "observed_path")},
                "artifact observation mismatch",
            )
            deliveries = controller.on_observation(event)
        elif kind == "episode_ended":
            process.stdin.close()
        for outcome in deliveries:
            delivery = public_delivery(
                outcome, workstream_id=bindings[outcome["child_id"]]
            )
            recorder.record(delivery, "gateway")
            await _send(process, delivery, lock)
    require(await process.wait() == 0, "adapter failed")
    require(not controller.has_held_completion(), "undelivered completion")
    return recorder.events, rpc


async def run_case(*, replay_last: bool) -> Message:
    # -S keeps the upstream SDK and evaluator out of the participant interpreter.
    process = await asyncio.create_subprocess_exec(
        *CMD,
        cwd="/tmp",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(15):
            events, rpc = await drive(process, replay_last=replay_last)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    count = 4 if replay_last else 3
    state = replay_events(events)
    require(
        not state["violations"] and not state["open_windows"] and not state["held"],
        "unresolved upstream episode",
    )
    require(
        len(state["occurrences"]) == count
        and len(state["consumed"]) == 3
        and len(state["artifacts"]) == 1
        and all(
            o.available and o.queued and o.prepared and o.presented and o.window_closed
            for o in state["occurrences"].values()
        ),
        "incomplete upstream reconstruction",
    )
    selected = {
        "no_pre_delivery_leak",
        "gateway_delivery_enforced",
        "artifact_lineage_valid",
        "private_truth_projection",
    }
    checks = {c.test_id: c.passed for c in run_checks(events) if c.test_id in selected}
    require(
        checks.keys() == selected and all(checks.values()),
        "failed selected event checks",
    )
    audit = replay(events)
    require(
        audit == {"presentations": count, "consumed": 3, "artifacts": 1},
        "incorrect lifecycle counts",
    )
    # Retain the producer, occurrence and turn of each preparation, never S^-.
    clean = [
        {k: v for k, v in e.items() if k not in {"snapshot_digest", "elapsed_ms"}}
        for e in events
    ]
    require(replay(clean) == audit, "sanitized replay mismatch")
    prefix = "after-consumed." if replay_last else ""
    for name, rows in (("audit", clean), ("rpc", rpc)):
        (OUT / f"{prefix}{name}.synthetic.jsonl").write_text(
            "".join(encode(row) + "\n" for row in rows)
        )
    return {
        "selected_upstream_checks": checks,
        "event_store_open_windows": len(state["open_windows"]),
        "strict_replay": audit,
        "trace_rows": len(clean),
        "rpc_count": len(rpc),
    }


async def probe() -> None:
    require(sys.version_info[:2] == (3, 12), "use a CPython 3.12 virtualenv")
    public = check_public()
    ordinary = await run_case(replay_last=False)
    repeated = await run_case(replay_last=True)
    summary = {
        "validated_utc": datetime.now(UTC).isoformat(),
        "track": "public_validation",
        "public": public,
        "protocol": "3.0",
        "python": sys.version.split()[0],
        "workspace": "disabled",
        "agent": "scripted_test",
        "scheduler_sha256": sha256(
            Path("src/async_rbench/evaluation/scheduler.py").read_bytes()
        ).hexdigest(),
        **ordinary,
        "after_consumed": repeated,
        "formal_conformance": "not_run",
        "real_task_execution": "not_run",
        "judge": "judge_unavailable",
    }
    (OUT / "summary.json").write_text(
        json.dumps(summary, sort_keys=True, indent=2) + "\n"
    )
    print(encode(summary))


if __name__ == "__main__":
    asyncio.run(probe())
