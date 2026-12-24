"""Record two sealed B trials and one unscored, real local write conflict."""

import asyncio
from pathlib import Path

from streampilot.core.journal import digest, encode
from streampilot.evaluation import cases, driver, experiments, manifest
from streampilot.execution.tools import prepare_draft
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

from . import load_runs, project

_WORKED = "report-switch-01.B"


def _publish_intermediate(rt: Runtime, run_id: str) -> None:
    """The report worker is held after render. Verify and commit a non-terminal head."""
    permit = rt.core.issue(run_id, "publish")
    draft = prepare_draft(rt.core.snapshot(run_id), rt.fixture, permit=permit)
    proof = rt.core.stage(permit, draft.content, draft.provenance, verify=draft.verify)
    result = rt.core.publish(permit, proof, final=False)
    if (
        result["type"] != "publication"
        or rt.core.read_published(run_id, result["head_id"]) != draft.content
    ):
        raise ValueError("未能读取已提交的中间版本")


def _edit_after_send(rt: Runtime, run_id: str) -> None:
    """Separate business field, not a cell in either immutable XLSX (T11/T12)."""
    service = rt.sessions[run_id].service.writes
    core = rt.core
    target = "审批状态"
    service.seed(target, "待复核")
    field = service.read(target)
    op = {
        "target": target,
        "operation_id": "approve",
        "expected_etag": field["etag"],
        "before": field["value"],
        "body": "已复核",
        "idempotent": True,
    }
    node = {
        "node_id": "approve",
        "generation": 1,
        "effect_class": "write",
        "read_set": {target: field["etag"]},
        "write_set": [target],
        "deps": [],
        "input_hash": digest(op),
        "operation": op,
    }
    plan = core.install(core.planning_snapshot(run_id), {"target": target}, [node])
    rt.sessions[run_id].installations[plan["seq"]] = core.snapshot(run_id)
    # LocalService.send commits but returns no receipt. The coordinator has
    # only a possible send and must deny a second delivery before readback.
    core.dispatch(core.issue(run_id, "approve"), service.send)
    blocked = core.dispatch(core.issue(run_id, "approve"), service.send)
    service.edit(target, "暂缓，待补充附件")
    result = core.reconcile(run_id, "approve", service)
    if (
        blocked["type"] != "dispatch.denied"
        or len(service.deliveries()) != 1
        or len(service.commits()) != 1
        or result["reason"] != "USER_EDIT"
        or service.read(target)["value"] != "暂缓，待补充附件"
    ):
        raise ValueError("未能重现丢失写入回执后用户手改的冲突")


async def conflict_run(root: Path) -> dict:
    """Use real workers for both reports, then the coordinator for the local approval."""
    root.mkdir(parents=True, exist_ok=False)
    fixture = cases.fixture(_WORKED)
    plan = ReplayPlanner()
    first, second = driver.report_switch()["steps"][:2]
    request = "把本地审批状态从「待复核」改为「已复核」。"
    gates = driver.Barriers()
    ready = [
        gates.hold("node.adopted", node_id="render", through_rev=i) for i in (1, 2)
    ]
    async with Runtime(root, fixture, planner=plan, checkpoint=gates) as rt:
        plan.supply(first)
        initial = await rt.create(
            {
                "fixture_id": fixture["fixture"],
                "policy": "patch_async",
                "goal_text": first["text"],
                "client_event_id": "u1",
            }
        )
        run_id = initial["run_id"]
        try:
            async with asyncio.timeout(30):
                await ready[0].wait()
                _publish_intermediate(rt, run_id)
                plan.supply(second)
                added = await rt.submit(
                    run_id,
                    {
                        "kind": "revise",
                        "text": second["text"],
                        "client_event_id": "u2",
                    },
                )
                ready[0].release()
                await ready[1].wait()
                _publish_intermediate(rt, run_id)
                # This command is a coordinator-level write, outside report planning.
                approve = rt.core.submit(
                    run_id,
                    {
                        "kind": "revise",
                        "text": request,
                        "client_event_id": "u3",
                    },
                )
                _edit_after_send(rt, run_id)
        finally:
            for gate in ready:
                gate.release()
        await rt.drain(run_id)
        data = {
            "case_id": "approval-conflict",
            "policy": "patch_async",
            "repeat": 1,
            "observations": await driver.observe(rt, run_id),
            "events": await rt.events(run_id),
            "state": await rt.snapshot(run_id),
            "artifacts": rt.artifact_root(run_id),
            "schedule": [
                {"type": "accepted", "text": text, **receipt}
                for text, receipt in (
                    (first["text"], initial),
                    (second["text"], added),
                    (request, approve),
                )
            ],
        }
        for key in ("events", "observations", "schedule"):
            with (root / f"{key}.jsonl").open("x", encoding="utf-8") as log:
                for row in data[key]:
                    log.write(encode(row) + "\n")
        return data


async def sample_runs(root: Path) -> list[dict]:
    root.mkdir(exist_ok=False, parents=True)
    trials = [root / "forward", root / "reverse"]
    for reverse, trial in enumerate(trials):
        frozen = manifest.build(
            policies=["patch_async"], case_ids=[_WORKED], reverse=bool(reverse)
        )
        await experiments.evaluate(trial, frozen)
    runs = load_runs(trials)
    if not all(r["strict"] for r in runs):
        raise ValueError("贯穿案例未通过严格验收，请检查原始运行")
    return [*runs, project(await conflict_run(root / "conflict"))]
