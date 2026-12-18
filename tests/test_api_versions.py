"""HTTP status and new runs based on immutable published versions."""

import asyncio
from copy import deepcopy
from io import BytesIO

import pytest
from openpyxl import load_workbook
from test_api import BASE, FIXTURE, START, STEPS, api, error, posted
from test_coordinator import begin, command, node
from test_recovery import PUBLISH, stage

from streampilot.api import _summary
from streampilot.core import Coordinator, CoordinatorError
from streampilot.evaluation.driver import Barriers
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime


async def test_snapshot_reports_the_read_still_awaited_after_replanning(tmp_path):
    barriers = Barriers()
    held = barriers.hold("tool.sent", resource="NVDA-25")
    installed = barriers.hold("plan.installed", through_rev=2)
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}"
        original = await asyncio.wait_for(held.wait(), 5)
        revise = {"kind": "revise", "client_event_id": "add", "text": STEPS[1]["text"]}
        posted(await http.post(path + "/commands", json=revise))
        await asyncio.wait_for(installed.wait(), 5)
        view = (await http.get(path)).json()
        attempt = next(
            a for a in view["inflight"] if a["attempt_id"] == original["attempt_id"]
        )
        node = next(n for n in view["nodes"] if n["node_id"] == attempt["node_id"])
        assert attempt["plan_version"] < view["plan_version"]
        assert "input_hash" not in attempt and "inputs" not in attempt
        assert node["generation"] == attempt["generation"]
        assert node["status"] == attempt["status"] == "SENT"
        installed.release()
        held.release()
        assert (await asyncio.wait_for(rt.wait(run), 5))["status"] == "SUCCEEDED"


def test_earlier_read_with_different_inputs_does_not_mask_a_ready_node(tmp_path):
    with Coordinator(tmp_path) as core:
        run = begin(core, node())
        core.dispatch(core.issue(run, "a"), lambda _: None)
        core.submit(run, command("change", "revise", text="更新来源"))
        core.install(core.planning_snapshot(run), {}, [node(version="2")])
        state = _summary(core.snapshot(run))
        assert state["inflight"][0]["status"] == "SENT"
        assert state["nodes"][0]["status"] == "READY"


async def test_terminal_hint_starts_an_independent_revision_of_the_report(tmp_path):
    note = {"NVDA/2025": "保留手改内容"}
    fixture = {
        **FIXTURE,
        "user_notes": {**note, "AMD/2025": "未发布的私有备注"},
        "notes_etag": "edited",
    }
    parent = Runtime(tmp_path, fixture, planner=ReplayPlanner(STEPS))
    async with api(parent) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}"
        original = await asyncio.wait_for(parent.wait(run), 5)
        head = original["head_id"]
        history = await parent.events(run)
        content = await parent.read_published(run, head)

    barriers = Barriers()
    waiting = barriers.hold("planner.started")
    fresh = deepcopy(FIXTURE)
    nvda = next(r for r in fresh["reports"] if r["id"] == "NVDA-25")
    nvda.update(version="2", revenue=121)
    rt = Runtime(tmp_path, fresh, planner=ReplayPlanner(STEPS[1:]), checkpoint=barriers)
    async with api(rt) as http:
        revise = command("add", "revise", text=STEPS[1]["text"])
        response = await http.post(path + "/commands", json=revise)
        hint = error(response, 409, "TERMINAL", run=run)["new_run"]
        assert hint.pop("method") == "POST" and hint.pop("path") == BASE
        assert hint["source_run_id"] == run and hint["head_id"] == head
        fork = {**hint, "client_event_id": "new", "goal_text": revise["text"]}
        receipt = posted(await http.post(BASE, json=fork), 201)
        child = receipt["run_id"]
        assert child != run
        await asyncio.wait_for(waiting.wait(), 5)
        state = (await http.get(f"{BASE}/{child}")).json()
        assert state["source"]["run_id"] == run
        assert state["source"]["head_id"] == head
        assert state["source"]["goal_hash"] == original["goal_hash"]
        assert state["goal"] == original["goal"]
        assert state["plan_version"] == state["applied_rev"] == 0
        assert state["accepted_rev"] == 1 and state["head_id"] is None
        assert state["nodes"] == state["inflight"] == []
        assert (await rt.events(child))[0]["source"] == state["source"]
        waiting.release()
        final = await asyncio.wait_for(rt.wait(child), 5)
        assert final["status"] == "SUCCEEDED"
        assert set(final["goal"]["entities"]) == {"NVDA", "AMD"}
        assert final["observation"]["user_notes"] == note
        assert final["observation"]["notes_etag"] == "edited"
        assert final["head_id"] != head
        manifest, workbook = await rt.publication(child, final["head_id"])
        assert manifest["previous_head"] is None
        assert manifest["read_versions"]["NVDA-25"] == "2"
        book = load_workbook(BytesIO(workbook))
        assert book["detail"]["H4"].value == note["NVDA/2025"]
        assert book["detail"]["H2"].value is None
        assert book["detail"]["D4"].value == 121
        book.close()
        assert {
            e["resource"] for e in await rt.events(child) if e["type"] == "tool.sent"
        } == {"NVDA-24", "NVDA-25", "AMD-24", "AMD-25"}
        error(await http.get(f"{BASE}/{child}/artifacts/{head}"), 404)
        assert await rt.snapshot(run) == original
        assert await rt.events(run) == history
        assert await rt.read_published(run, head) == content
        error(
            await http.post(BASE, json={**fork, "head_id": "0" * 32}),
            409,
            "IDEMPOTENCY_CONFLICT",
            run=child,
        )

    async with api(Runtime(tmp_path, FIXTURE)) as http:
        assert posted(await http.post(BASE, json=fork), 201) == receipt
        assert (await http.get(f"{BASE}/{child}")).json()["source"] == state["source"]


def test_restart_selects_the_published_plan_even_if_a_later_one_exists(tmp_path):
    with Coordinator(tmp_path) as core:
        run = core.create(START)["run_id"]
        core.install(core.planning_snapshot(run), STEPS[0]["goal"], [PUBLISH])
        first = core.publish(*stage(core, run, b"earlier"), final=False)
        fork = {
            **START,
            "source_run_id": run,
            "head_id": first["head_id"],
            "client_event_id": "fork",
        }
        with pytest.raises(CoordinatorError) as active:
            core.create(fork)
        assert active.value.status_code == 409
        core.submit(run, command("add", "revise", text=STEPS[1]["text"]))
        core.install(core.planning_snapshot(run), STEPS[1]["goal"], [PUBLISH])
        core.publish(*stage(core, run, b"later"))
        with pytest.raises(CoordinatorError) as other_fixture:
            core.create({**fork, "fixture_id": "other"})
        assert other_fixture.value.status_code == 409
        assert core.run_ids() == [run]
        child = core.create(fork)["run_id"]
    with Coordinator(tmp_path) as core:
        snapshot = core.planning_snapshot(child)
        assert snapshot["goal"] == STEPS[0]["goal"]
        assert snapshot["source"]["plan_version"] == first["plan_version"]
        assert snapshot["nodes"] == [] and snapshot["head_id"] is None
        assert core.create(fork)["run_id"] == child


async def test_restart_rejects_incomplete_unpublished_and_damaged_origins(tmp_path):
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        state = await asyncio.wait_for(rt.wait(run), 5)
        head = state["head_id"]
        published = rt.core.publications(run)[0]
        other = posted(
            await http.post(BASE, json={**START, "client_event_id": "other"}), 201
        )["run_id"]
        await asyncio.wait_for(rt.wait(other), 5)
        request = {**START, "client_event_id": "new"}
        for invalid in (
            {"head_id": head},
            {"source_run_id": run},
            {"source_run_id": run, "head_id": None},
            {"source_run_id": [], "head_id": head},
        ):
            error(await http.post(BASE, json={**request, **invalid}), 422)
        fork = {**request, "source_run_id": run, "head_id": head}
        for invalid in (
            {"head_id": published["artifact_id"]},
            {"head_id": "0" * 32},
            {"source_run_id": "0" * 32},
            {"source_run_id": other},
        ):
            error(await http.post(BASE, json={**fork, **invalid}), 404)
        (rt.artifact_root(run) / published["path"]).unlink()
        error(await http.post(BASE, json=fork), 503, "DAMAGED_ARTIFACT")
        assert rt.core.run_ids() == [run, other]
        assert await rt.snapshot(run) == state


async def test_default_replay_continues_the_matching_script_across_restart(tmp_path):
    barriers = Barriers()
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS), checkpoint=barriers)
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        original = await asyncio.wait_for(rt.wait(run), 5)
        fork = {
            **START,
            "source_run_id": run,
            "head_id": original["head_id"],
            "client_event_id": "add",
            "goal_text": STEPS[1]["text"],
        }
        held = barriers.hold("planner.completed")
        requests = await asyncio.gather(*(http.post(BASE, json=fork) for _ in range(2)))
        receipt, duplicate = (posted(response, 201) for response in requests)
        assert receipt == duplicate
        assert rt.core.run_ids() == [run, receipt["run_id"]]
        await asyncio.wait_for(held.wait(), 5)
    changed = deepcopy(STEPS)
    changed[1]["changes"] = []
    mismatch = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(changed))
    async with api(mismatch) as http:
        child = receipt["run_id"]
        assert posted(await http.post(BASE, json=fork), 201) == receipt
        assert (await asyncio.wait_for(mismatch.wait(child), 5))[
            "freeze_reason"
        ] == "PROFILE_MISMATCH"
        assert not mismatch.requests(child)
    restored = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(restored) as http:
        fresh = {**fork, "client_event_id": "restart"}
        child = posted(await http.post(BASE, json=fresh), 201)["run_id"]
        final = await asyncio.wait_for(restored.wait(child), 5)
        assert final["status"] == "SUCCEEDED"
        assert set(final["goal"]["entities"]) == {"NVDA", "AMD"}
        assert await restored.snapshot(run) == original


async def test_replay_matches_a_published_dynamic_year_after_normalization(tmp_path):
    initial = deepcopy(STEPS[0])
    initial["text"] = "列出英伟达明细。另列英伟达最新共同财年的平均营收。"
    initial["goal"]["summary"] = {"members": ["NVDA"], "fy": 2025}
    refresh = {
        "text": "用更正的年报核对营收。",
        "goal": initial["goal"],
        "changes": [],
    }
    planner = ReplayPlanner([initial, refresh])
    async with Runtime(tmp_path, FIXTURE, planner=planner) as rt:
        start = {**START, "policy": "full_async", "goal_text": initial["text"]}
        run = (await rt.create(start))["run_id"]
        source = await asyncio.wait_for(rt.wait(run), 5)
        assert source["goal"]["summary"]["fy"] is None
        child = (
            await rt.create(
                {
                    **start,
                    "client_event_id": "again",
                    "goal_text": refresh["text"],
                    "source_run_id": run,
                    "head_id": source["head_id"],
                }
            )
        )["run_id"]
        final = await asyncio.wait_for(rt.wait(child), 5)
        assert final["status"] == "SUCCEEDED"
        assert final["goal"] == source["goal"]


@pytest.mark.parametrize("sliced", [False, True])
@pytest.mark.parametrize("policy", ["full_async", "patch_async"])
async def test_unmatched_replay_cannot_replace_the_published_goal(
    tmp_path, sliced, policy
):
    # The full script starts by adding an existing company. The sliced script
    # can add AMD, but its scripted target would lose Intel.
    initial = {"text": "整理英伟达和英特尔的营收。", "goal": STEPS[2]["goal"]}
    parent = ReplayPlanner([initial])
    async with Runtime(tmp_path, FIXTURE, planner=parent) as rt:
        start = {**START, "policy": "full_async", "goal_text": initial["text"]}
        run = (await rt.create(start))["run_id"]
        source = await asyncio.wait_for(rt.wait(run), 5)
        assert set(source["goal"]["entities"]) == {"INTC", "NVDA"}
    steps = STEPS[1:] if sliced else STEPS
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(steps)) as rt:
        child = (
            await rt.create(
                {
                    **start,
                    "policy": policy,
                    "client_event_id": "unmatched",
                    "goal_text": steps[0]["text"],
                    "source_run_id": run,
                    "head_id": source["head_id"],
                }
            )
        )["run_id"]
        blocked = await asyncio.wait_for(rt.wait(child), 5)
        assert blocked["status"] == "WAITING_USER"
        assert blocked["freeze_reason"] == "CLARIFY"
        assert blocked["goal"] == source["goal"]
        assert not any(
            row["type"] in {"plan.installed", "tool.sent"}
            for row in await rt.events(child)
        )


async def test_unpublished_terminal_hint_only_offers_a_fresh_run(tmp_path):
    rt = Runtime(tmp_path, FIXTURE)
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        path = f"{BASE}/{run}/commands"
        posted(await http.post(path, json=command("stop", "stop")))
        response = await http.post(path, json=command("again", "resume"))
        hint = error(response, 409, "TERMINAL", run=run)["new_run"]
        assert "source_run_id" not in hint and "head_id" not in hint
        method, url = hint.pop("method"), hint.pop("path")
        payload = {**hint, "client_event_id": "new", "goal_text": START["goal_text"]}
        assert (
            posted(await http.request(method, url, json=payload), 201)["run_id"] != run
        )


async def test_retry_completes_only_the_already_registered_fork(tmp_path, monkeypatch):
    rt = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(rt) as http:
        run = posted(await http.post(BASE, json=START), 201)["run_id"]
        parent = await asyncio.wait_for(rt.wait(run), 5)
        fork = {
            **START,
            "source_run_id": run,
            "head_id": parent["head_id"],
            "client_event_id": "add",
            "goal_text": STEPS[1]["text"],
        }

        def broken(*_):
            raise OSError("service offline")

        with monkeypatch.context() as patch:
            patch.setattr("streampilot.runtime.SourceService.attach_initial", broken)
            problem = error(
                await http.post(BASE, json=fork), 503, "SERVICE_UNAVAILABLE"
            )
        child = problem["run_id"]
        accepted = (await rt.events(child))[0]
        # The receipt was committed. Redelivery must not reopen the parent's file.
        old = rt.core.publications(run)[0]
        (rt.artifact_root(run) / old["path"]).unlink()

    repaired = Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS))
    async with api(repaired) as http:
        assert posted(await http.post(BASE, json=fork), 201)["run_id"] == child
        assert (await asyncio.wait_for(repaired.wait(child), 5))[
            "status"
        ] == "SUCCEEDED"
        assert (await repaired.events(child))[0] == accepted
        assert repaired.core.run_ids() == [run, child]


@pytest.mark.parametrize("problem", ["MUTABLE_SOURCE", "READ_DENIED"])
async def test_fork_revalidates_sources_and_grants(tmp_path, problem):
    async with Runtime(tmp_path, FIXTURE, planner=ReplayPlanner(STEPS)) as rt:
        run = (await rt.create(START))["run_id"]
        parent = await asyncio.wait_for(rt.wait(run), 5)
    local = deepcopy(FIXTURE)
    if problem == "MUTABLE_SOURCE":
        local["reports"][0]["revenue"] += 1
    else:
        local["grants"] = {r["id"]: "1" for r in local["reports"][1:]}
    async with Runtime(tmp_path, local, planner=ReplayPlanner(STEPS)) as rt:
        fork = {
            **START,
            "source_run_id": run,
            "head_id": parent["head_id"],
            "client_event_id": "add",
            "goal_text": STEPS[1]["text"],
        }
        receipt = await rt.create(fork)
        child = receipt["run_id"]
        blocked = await asyncio.wait_for(rt.wait(child), 5)
        assert blocked["status"] == "WAITING_USER"
        assert blocked["freeze_reason"] == problem
        assert not any(e["type"] == "tool.sent" for e in await rt.events(child))
        assert await rt.snapshot(run) == parent
