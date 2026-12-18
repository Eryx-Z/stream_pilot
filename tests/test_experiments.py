"""Independent checks of the preregistered population, isolation and execution."""

import asyncio
import json
from collections import Counter, defaultdict
from copy import deepcopy
from hashlib import sha256
from itertools import permutations
from pathlib import Path

import pytest

from streampilot.evaluation import cases, trial
from streampilot.evaluation._answers import derive
from streampilot.evaluation.driver import report_switch, run_case
from streampilot.evaluation.oracle import evaluate
from streampilot.providers.replay import RecordedPlanner, ReplayPlanner


def _structure(data, revisions):
    # Ignore names, family, prompts, fault IDs, absolute years and amounts. Preserve
    # row/metric edges, hidden inputs, contributor identities and versions over time.
    answers = [derive(data, r) for r in revisions]
    reports = {r["id"]: (r["company"], r["fy"]) for r in data["reports"]}
    symbols = sorted({name for name, _ in reports.values()})
    start = min(
        year for answer in answers for _, year in (reports[k] for k in answer.versions)
    )

    def anonymize(order):
        def source(key, version):
            company, year = reports[key]
            return order.index(company), year - start, version

        def metric(key):
            if key == "summary/mean_revenue":
                return -1, -1, "summary"
            company, year, name = key.split("/")
            return order.index(company), int(year) - start, name

        return tuple(
            (
                a.summary["unit"],
                sorted(
                    (metric(k), sorted(source(*p) for p in refs.items()))
                    for k, refs in a.sources.items()
                ),
            )
            for a in answers
        )

    return repr(min(anonymize(order) for order in permutations(symbols)))


def test_population_and_disjoint_dependency_structures():
    items = cases.cases()
    assert len(items) == len({item["case_id"] for item in items}) == 90
    assert len(cases.cases("dev")) == 18
    assert len(cases.cases("holdout")) == 72
    bases = defaultdict(list)
    for item in items:
        bases[item["task_id"]].append(item)
        assert item["case_id"] == f"{item['task_id']}.{item['position']}"
    assert len(bases) == 30
    assert {rows[0]["family"] for rows in bases.values()} == {
        "add",
        "edit",
        "drop",
        "mean",
        "global",
        "race",
    }
    assert {k for k, rows in bases.items() if rows[0]["filter_only"]} == {
        "add-01",
        "add-03",
        "edit-02",
        "drop-02",
        "report-switch-01",
    }
    assert set(
        Counter((r[0]["family"], r[0]["split"]) for r in bases.values()).values()
    ) == {1, 4}
    structures = {}
    count = 0
    for key, rows in bases.items():
        assert [i["position"] for i in rows] == list("ABC")
        assert all(
            i["split"] == ("dev" if key.endswith("-01") else "holdout") for i in rows
        )
        task = rows[0]["case_id"]
        truth = cases.expected(task)["revisions"]
        data = cases.fixture(task)
        signature = _structure(data, truth)
        assert signature not in structures, (key, structures.get(signature))
        structures[signature] = key
        count += len(truth)
        for i in rows:
            assert cases.expected(i["case_id"])["revisions"] == truth
            trigger = i["trigger"]
            assert (
                trigger["event"]
                == {"A": "read.ready", "B": "tool.sent", "C": "publication.staged"}[
                    i["position"]
                ]
            )
            assert trigger["occurrence"] == 1
            current = derive(data, truth[trigger["through_rev"] - 1])
            assert current.versions[trigger["resource"]] == trigger["version"] == "1"
        if key == "report-switch-01":
            assert data == json.loads(
                (
                    Path(__file__).parents[1] / "eval/fixtures/report-switch-01.json"
                ).read_text()
            )
            assert cases.scenario("report-switch-01.B") == report_switch()
        else:
            assert {"NVDA-23", "AMD-23"} <= {r["id"] for r in data["reports"]}
        assert len(cases.scenario(task)["steps"]) == len(truth)
        for revision in truth[1:]:
            assert revision["advance"]
    assert count == 64


def test_frozen_inputs_and_isolation(monkeypatch, tmp_path):
    hashes = cases.hashes()
    assert set(hashes) == {"public", "schedule", "replies", "assertions"}
    for name, h in hashes.items():
        (tmp_path / f"{name}.json").write_bytes(
            (cases.DATA / f"{name}.json").read_bytes()
        )
        assert sha256((tmp_path / f"{name}.json").read_bytes()).hexdigest() == h
    monkeypatch.setattr(cases, "DATA", tmp_path)
    data = tmp_path / "assertions.json"
    data.write_bytes(data.read_bytes() + b" ")
    with pytest.raises(ValueError, match="assertions"):
        cases.hashes()
    # Supply of public data and recorded replies cannot depend on private answers.
    assert cases.scenario("report-switch-01.B") == report_switch()
    assert len(cases.fixture("add-02.A")["reports"]) == 8
    with pytest.raises(ValueError):
        cases.scenario("add-02.A", reverse=True)
    with pytest.raises(ValueError):
        cases.fixture("add-01.X")


@pytest.mark.parametrize(
    "first,other", [("add-01.A", "race-03.A"), ("edit-01.B", "drop-04.B")]
)
async def test_identical_visible_prefixes(tmp_path, first, other):
    left, right = [await trial.run(tmp_path / case, case) for case in (first, other)]
    assert cases.fixture(first) == cases.fixture(other)
    assert left["public_inputs"][0] == right["public_inputs"][0]
    assert left["requests"][0]["proposal"] == right["requests"][0]["proposal"]
    assert left["public_inputs"][1] != right["public_inputs"][1]
    for r in (left, right):
        assert r["score"]["strict_success"], r["score"]["first_failure"]


@pytest.mark.parametrize("n", [1, 2])
async def test_t01_and_t02_from_same_script(tmp_path, n):
    key = "report-switch-01.C"
    data, truth = cases.fixture(key), cases.expected(key)
    scenario = {
        "steps": cases.scenario(key)["steps"][:n],
        "position": "C",
        "resource": "NVDA-25",
    }
    result = await run_case(tmp_path, data, scenario)
    score = evaluate(
        data,
        {"revisions": truth["revisions"][:n]},
        result["observations"],
        result["artifacts"],
    )
    assert score["strict_success"], score["first_failure"]
    events = result["observations"]
    assert Counter(
        e["resource"] for e in events if e["type"] == "tool.sent"
    ) == Counter(["NVDA-24", "NVDA-25"] + (["AMD-24", "AMD-25"] if n == 2 else []))
    if n == 2:
        assert max(
            e["seq"]
            for e in events
            if e["type"] == "node.adopted" and e["node_id"].startswith("parse/NVDA")
        ) < next(e["seq"] for e in events if e.get("accepted_rev") == 2)


@pytest.mark.parametrize("reverse", [True, False])
async def test_t03_trial_and_independent_binding(tmp_path, reverse):
    key = "report-switch-01.B"
    r = await trial.run(tmp_path, key, reverse=reverse)
    score = r["score"]
    assert score["strict_success"] and not score["violations"], score["first_failure"]
    assert not r["missing"]
    assert r["mode"] == "end_to_end" and not r["prefix_requests"]
    assert [
        e["through_rev"] for e in r["observations"] if e["type"] == "plan.installed"
    ] == [1, 2, 3]
    assert [
        e["resource"]
        for e in r["service"]
        if e["type"] == "callback.delivered" and e["resource"] in ("AMD-25", "NVDA-25")
    ] == (["NVDA-25", "AMD-25"] if reverse else ["AMD-25", "NVDA-25"])
    assert not trial.rescore(key, r, reverse=not reverse)["strict_success"]
    for kind, field in (
        ("result.adopted", "adopted_from_attempt"),
        ("tool.verified", "artifact_digest"),
        ("callback.delivered", "generation"),
    ):
        broken = deepcopy(r)
        e = next(
            e
            for e in broken["observations"]
            if e["type"] == kind and e.get("resource") == "NVDA-25"
        )
        e[field] = "damaged"
        assert not trial.rescore(key, broken, reverse=reverse)["strict_success"]


@pytest.mark.parametrize("position", list("ABC"))
async def test_same_state_restore_and_replay(tmp_path, position):
    key = "global-05." + position
    p = await trial.prepare(tmp_path / "reference", key, seed=9, repeat=2)
    other = await trial.prepare(tmp_path / "reference2", key, seed=9, repeat=2)
    assert p == other
    for policy in ("full_async", "patch_batch"):
        r = await trial.run(
            tmp_path / policy,
            key,
            policy=policy,
            seed=9,
            repeat=2,
            prefix=p,
            mode="same_state",
        )
        assert r["score"]["strict_success"], r["score"]["first_failure"]
        assert r["prefix"]["digest"] == p["digest"] and r["prefix_requests"] == 1
        assert r["seed"] == 9 and r["repeat"] == 2
        assert [
            {item["id"]: item["version"] for item in req["snapshot"]["catalog"]}[
                "AMD-24"
            ]
            for req in r["requests"]
        ] == ["1", "2"]
        replay = RecordedPlanner(r["requests"][1:])
        again = await trial.run(
            tmp_path / (policy + "-replay"),
            key,
            policy=policy,
            seed=9,
            repeat=2,
            prefix=p,
            mode="same_state",
            planner=replay,
        )
        assert again["score"]["strict_success"] and replay.remaining == 0
    invalid = deepcopy(p)
    invalid["state"]["goal"].clear()
    with pytest.raises(ValueError, match="前缀"):
        await trial.run(
            tmp_path / "invalid",
            key,
            prefix=invalid,
            mode="same_state",
            seed=9,
            repeat=2,
        )
    with pytest.raises(ValueError, match="前缀"):
        await trial.run(
            tmp_path / "wrong_repeat",
            key,
            prefix=p,
            mode="same_state",
            seed=9,
            repeat=1,
        )


@pytest.mark.parametrize("policy", ["full_batch", "patch_async"])
async def test_single_slot_planning_and_identity(tmp_path, policy):
    key = "drop-03.B"

    class Slow(ReplayPlanner):
        busy = False
        overlap = False

        async def propose(self, snapshot, revisions, budget):
            self.overlap |= self.busy
            self.busy = True
            if snapshot["accepted_rev"] == 2:
                for _ in range(24):
                    await asyncio.sleep(0)
            self.busy = False
            return await super().propose(snapshot, revisions, budget)

    planner = Slow(cases.scenario(key)["steps"])
    r = await trial.run(tmp_path, key, policy=policy, planner=planner)
    assert r["score"]["strict_success"], r["score"]["first_failure"]
    assert not planner.overlap
    assert [
        e["through_rev"] for e in r["observations"] if e["type"] == "plan.installed"
    ] == [1, 3]
    assert [m["revision"] for m in r["requests"][-1]["revisions"]] == [2, 3]
    events = r["observations"]
    order = [
        next(
            e["seq"]
            for e in events
            if e["type"] == kind and e.get("through_rev", e.get("accepted_rev")) == rev
        )
        for kind, rev in (
            ("model.completed", 2),
            ("control.accepted", 3),
            ("plan.installed", 3),
            ("planner.received", 2),
            ("plan.rejected", 2),
        )
    ]
    assert order == sorted(order)
    first, last = [
        e for e in events if e["type"] == "tool.sent" and e["resource"] == "AMD-25"
    ]
    assert first["generation"] < last["generation"]
    assert not any(
        e["type"] == "result.adopted" and e["attempt_id"] == first["attempt_id"]
        for e in events
    )
    bad = next(
        e
        for e in events
        if e["type"] == "result.adopted" and e["attempt_id"] == last["attempt_id"]
    )
    bad["generation"] = first["generation"]
    assert not trial.rescore(key, r)["strict_success"]


async def test_failed_trigger_is_scored_and_filter_subset_enforced(tmp_path):
    key = "mean-05.C"
    r = await trial.run(tmp_path / "failed", key, planner=ReplayPlanner())
    assert (
        r["missing"]
        and not r["score"]["strict_success"]
        and not r["score"]["final_success"]
    )
    assert r["score"]["first_failure"]
    with pytest.raises(ValueError, match="filter_only"):
        await trial.run(tmp_path / "ineligible", key, policy="filter_only")


@pytest.mark.parametrize("structured", [True, False])
async def test_cancelled_delivery_replays_without_untrusted_payload(
    tmp_path, structured
):
    from streampilot.execution.semantic import ProviderError

    key = "race-02.C"

    class Failure(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            if snapshot["accepted_rev"] == 2:
                return (
                    {"unvalidated": "private_value"} if structured else "private_value{"
                )
            if snapshot["accepted_rev"] == 3:
                raise ProviderError("MODEL_TIMEOUT")
            return await super().propose(snapshot, revisions, budget)

    original = await trial.run(
        tmp_path / "first", key, planner=Failure(cases.scenario(key)["steps"])
    )
    records = json.loads(json.dumps(original["requests"]))
    assert "private_value" not in json.dumps(original, default=str)
    cancelled = records[1]
    assert (
        cancelled.get("error_code") == "DELIVERY_CANCELLED"
        and "delivered_ns" not in cancelled
    )
    assert cancelled["delivery_wait_ns"] >= 0 and "proposal" not in cancelled
    assert ("structured_ns" in cancelled) == structured
    replay = RecordedPlanner(records)
    repeated = await trial.run(tmp_path / "again", key, planner=replay)
    assert replay.remaining == 0
    assert original["missing"] == repeated["missing"]
    for r in (original, repeated):
        assert r["state"]["accepted_rev"] == 3 and r["state"]["applied_rev"] == 1
        assert r["requests"][1]["error_code"] == "DELIVERY_CANCELLED"
        assert ("structured_ns" in r["requests"][1]) == structured
        assert not r["score"]["strict_success"]
    # A missing delivery barrier must never turn the cancelled response into work.
    normal = {
        **cases.scenario(key),
        "coalesced": False,
        "steps": cases.scenario(key)["steps"][:2],
    }
    without_hold = await run_case(
        tmp_path / "mistake",
        cases.fixture(key),
        normal,
        planner=RecordedPlanner(records),
    )
    assert without_hold["state"]["freeze_reason"] == "REPLAY_MISMATCH"
    assert without_hold["state"]["applied_rev"] == 1


@pytest.mark.parametrize("position", list("ABC"))
async def test_only_the_registered_intervention_can_count(tmp_path, position):
    key = "report-switch-01." + position
    r = await trial.run(tmp_path, key, policy="filter_only")
    assert r["score"]["strict_success"] and r["score"]["triggered"]
    broken = deepcopy(r)
    event = cases.describe(key)["trigger"]["event"]
    milestone = next(
        s
        for s in broken["schedule"]
        if s["type"] == "milestone"
        and s["event"] == event
        and s["match"]["through_rev"] == 2
    )
    milestone["detail"]["action_id"] = "other"
    score = trial.rescore(key, broken)
    assert (
        score["final_success"]
        and not score["strict_success"]
        and not score["triggered"]
    )
    if position == "C":
        path = (
            r["artifacts"] / "objects" / milestone["detail"]["sha256"] / "report.xlsx"
        )
        path.unlink()
        assert not trial.rescore(key, r)["strict_success"]


@pytest.mark.parametrize("task", ["race-03", "race-04", "race-05"])
async def test_controlled_delivery_faults(tmp_path, task):
    key = task + ".B"
    r = await trial.run(tmp_path, key, policy="patch_batch")
    assert r["score"]["strict_success"], r["score"]["first_failure"]
    if task == "race-03":
        next(e for e in r["observations"] if e["type"] == "graph.callback_repeated")[
            "completion_id"
        ] = "different"
    elif task == "race-04":
        next(e for e in r["schedule"] if e["type"] == "duplicate")["receipt"] = {}
    else:
        next(e for e in r["observations"] if e["type"] == "publication")[
            "notes_etag"
        ] = "1"
    assert not trial.rescore(key, r)["strict_success"]


async def test_no_transient_invalid_reuse_even_with_equal_values(tmp_path):
    key = "global-02.C"
    r = await trial.run(tmp_path, key)
    assert r["score"]["strict_success"]
    plan = next(
        e
        for e in r["observations"]
        if e["type"] == "plan.installed" and e["through_rev"] == 2
    )
    first = next(
        e
        for e in r["observations"]
        if e["type"] == "result.adopted" and e["resource"] == "NVDA-24"
    )
    plan["bindings"][first["node_id"]] = {
        "attempt_id": first["attempt_id"],
        "source_ids": {"NVDA-24": "1"},
    }
    score = trial.rescore(key, r)
    assert not score["strict_success"] and score["final_success"]
    assert score["first_failure"]["seq"] == plan["seq"]


async def test_external_planner_and_scorer_do_not_require_scripted_answers(
    tmp_path, monkeypatch
):
    key = "race-05.B"
    recorded = await trial.run(tmp_path / "recorded", key)
    model = RecordedPlanner(recorded["requests"])
    original = cases._raw

    def without_replies(name):
        assert name != "replies"
        return original(name)

    monkeypatch.setattr(cases, "_raw", without_replies)
    actual = await trial.run(tmp_path / "external", key, planner=model)
    assert model.remaining == 0 and actual["score"]["strict_success"]
    actual["requests"].pop()
    assert not trial.rescore(key, actual)["strict_success"]


async def test_checked_read_does_not_replace_missing_authorization(tmp_path):
    key = "add-01.B"
    r = await trial.run(tmp_path, key)
    e = next(e for e in r["observations"] if e["type"] == "action.ready")
    e["permit"]["generation"] = 99
    assert not trial.rescore(key, r)["strict_success"]


@pytest.mark.parametrize("position", list("ABC"))
@pytest.mark.parametrize("timeout", [False, True])
async def test_injection_survives_a_later_unsuccessful_proposal(
    tmp_path, position, timeout
):
    from streampilot.execution.semantic import ProviderError

    key = "drop-03." + position

    class FailsAfterBothCommands(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            if snapshot["accepted_rev"] != 3:
                return await super().propose(snapshot, revisions, budget)
            if timeout:
                raise ProviderError("MODEL_TIMEOUT")
            return await ReplayPlanner().propose(snapshot, revisions, budget)

    r = await trial.run(
        tmp_path, key, planner=FailsAfterBothCommands(cases.scenario(key)["steps"])
    )
    assert r["state"]["accepted_rev"] == 3
    assert r["score"]["triggered"]
    assert r["missing"] and not r["score"]["strict_success"]
    assert all(e["code"] != "intervention" for e in r["score"]["violations"])


@pytest.mark.parametrize("key", ["drop-03.B", "global-03.B"])
async def test_budget_ends_run_after_send_before_revision(tmp_path, key):
    r = await trial.run(
        tmp_path,
        key,
        policy="patch_batch",
        max_requests=10,
        max_tools=1,
        read_timeout_s=1.25,
        model_timeout_s=4.75,
        timeout_s=14.8,
    )
    assert r["state"]["status"] == "FAILED"
    assert r["state"]["freeze_reason"] == "TOOL_BUDGET"
    assert r["state"]["accepted_rev"] == len(r["requests"]) == 1
    assert [e["type"] for e in r["service"]].count("tool.sent") == 1
    assert any(
        e["type"] == "run.failed" and e["reason"] == "TOOL_BUDGET" for e in r["events"]
    )
    assert any(
        e["type"] == "milestone" and e["event"] == "tool.sent" for e in r["schedule"]
    )
    assert r["missing"] == [
        {
            "event": "control.accepted",
            "match": {"accepted_rev": 2},
            "reason": "TERMINAL_BEFORE_REVISION",
            "status": "FAILED",
            "freeze_reason": "TOOL_BUDGET",
        }
    ]
    assert trial.rescore(key, r) == r["score"]
    assert not r["score"]["triggered"] and not r["score"]["strict_success"]


async def test_budget_ends_run_after_revision_keeps_trigger(tmp_path):
    r = await trial.run(tmp_path, "add-01.B", policy="patch_batch", max_tools=1)
    assert r["state"]["freeze_reason"] == "TOOL_BUDGET"
    assert r["state"]["accepted_rev"] == 2
    assert r["score"]["triggered"] and not r["score"]["strict_success"]


@pytest.mark.parametrize("code", ["IDEMPOTENCY_CONFLICT", "TERMINAL"])
async def test_live_revision_errors_are_not_budget_exits(tmp_path, monkeypatch, code):
    from streampilot.core import CoordinatorError
    from streampilot.runtime import Runtime

    async def reject(self, run_id, command):
        raise CoordinatorError(409, code, "injected", await self.snapshot(run_id))

    monkeypatch.setattr(Runtime, "submit", reject)
    with pytest.raises(CoordinatorError, match="injected"):
        await trial.run(tmp_path, "add-01.A")
