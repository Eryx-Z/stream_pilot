"""Completed workbooks must not excuse a false intervention or a stale intermediate value."""

import json
from copy import deepcopy
from hashlib import sha256

import pytest

from streampilot.evaluation import cases, trial
from streampilot.evaluation._measurements import Trace
from streampilot.providers.replay import ReplayPlanner


def digest(value):
    return sha256(
        json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()
    ).hexdigest()


def observed(run, kind, **fields):
    return next(
        e
        for e in run["observations"]
        if e["type"] == kind and all(e.get(k) == v for k, v in fields.items())
    )


def reject(key, run):
    score = trial.rescore(key, run)
    assert score["final_success"] and not score["strict_success"]
    assert score["first_failure"]
    return score


async def wrong_plan(tmp_path, key, steps, extra):
    run = await trial.run(
        tmp_path, key, policy="full_async", planner=ReplayPlanner(steps)
    )
    score = run["score"]
    assert score["triggered"] and not score["strict_success"]
    failures = score["violations"]
    assert {"installed_goal", "compute_dependencies"} <= {c["code"] for c in failures}
    assert not [c for c in failures if c["category"] == "infrastructure"]
    for kind, code in (
        ("action.ready", "compute_inputs"),
        ("node.adopted", "compute_adoption"),
    ):
        seq = observed(run, kind, node_id=extra)["seq"]
        assert any(
            c["seq"] == seq and c["code"] == code and c["category"] == "dependency"
            for c in failures
        )
    return run


async def test_extra_metric_does_not_hide_or_prove_later_mean(tmp_path):
    key = "mean-01.C"
    steps = cases.scenario(key)["steps"]
    for step in steps:
        step["goal"]["entities"]["AMD"]["metrics"].append("gross_margin")
    extra = "margin/AMD/2025"
    run = await wrong_plan(tmp_path, key, steps, extra)
    statuses = {r["node_id"]: r["status"] for r in run["score"]["compute_reuse"]}
    assert statuses[extra] == "unverified"
    assert statuses["parse/NVDA/2025"] == "verified"
    mean = observed(run, "node.adopted", node_id="mean_latest", epoch=2)
    (change,) = Trace(key, run, "end_to_end").interventions()
    assert change["status"] == "exact" and change["action"]["seq"] == mean["seq"]

    # The mean still has the right value and digest, but one input has lost its proof.
    reused = observed(run, "artifact.reused", node_id="parse/NVDA/2025")
    reused["artifact_digest"] = "spoofed"
    run["score"] = trial.rescore(key, run)
    assert any(
        c["seq"] == mean["seq"] and c["code"] == "compute_adoption"
        for c in run["score"]["violations"]
    )
    (change,) = Trace(key, run, "end_to_end").interventions()
    assert change["status"] == "unresolved" and change["action"] is None


async def test_extra_company_does_not_hide_later_withdrawal(tmp_path):
    key = "edit-01.C"
    steps = cases.scenario(key)["steps"]
    goal = steps[0]["goal"]
    # Keep the requested all-company mean dynamic. A fixed subset is now
    # rejected during planning, before the independent oracle can observe
    # the extra company's calculation and subsequent withdrawal.
    goal["entities"]["AMD"] = {"display_years": [2025], "metrics": ["revenue"]}
    run = await wrong_plan(tmp_path, key, steps, "parse/AMD/2025")
    assert run["score"]["final_success"]
    (change,) = Trace(key, run, "end_to_end").interventions()
    assert change["kind"] == "withdrawal" and change["status"] == "exact"
    assert (
        change["action"]["seq"]
        == observed(run, "sources.active", plan_version=2)["seq"]
    )


@pytest.mark.parametrize("policy", ["full_async", "patch_batch"])
@pytest.mark.parametrize(
    "change",
    [
        "old_mean",
        "wrong_amount",
        "phantom",
        "unproven",
        "stale_adoption",
        "wrong_producer",
        "missing_adoption",
    ],
)
async def test_stale_or_unsupported_calculation_can_be_transient(
    tmp_path, policy, change
):
    key = "mean-02.C"
    r = await trial.run(tmp_path, key, policy=policy)
    assert r["score"]["strict_success"]
    plan = observed(r, "plan.installed", through_rev=2)
    original = observed(r, "node.adopted", node_id="mean_latest", epoch=1)
    next_mean = observed(r, "node.adopted", node_id="mean_latest", epoch=2)
    assert original["value"]["value"] == next_mean["value"]["value"] == "100"
    assert original["value"]["members"] != next_mean["value"]["members"]
    name = "margin/NVDA/2025"
    reused = plan["bindings"][name]
    if change == "old_mean":
        name = "mean_latest"
        plan["bindings"][name] = {
            "artifact_id": "before",
            "attempt_id": original["attempt_id"],
            "source_ids": {},
            "value": original["value"],
            "generation": original["generation"],
            "digest": original["artifact_digest"],
        }
    elif change == "wrong_amount":
        reused["value"]["value"] = "0.91"
        reused["digest"] = digest(reused["value"])
    elif change == "phantom":
        observed(r, "artifact.reused", node_id=name)["artifact_id"] = "unbound"
    elif change == "unproven":
        reused["attempt_id"] = "absent"
    elif change == "stale_adoption":
        next_mean.update(
            value=original["value"],
            resource_versions=original["resource_versions"],
            artifact_digest=original["artifact_digest"],
        )
    elif change == "wrong_producer":
        next_mean["producer_attempt"] = original["attempt_id"]
    else:
        next_mean["type"] = "unrecognized"
    score = reject(key, r)
    if change in {"old_mean", "wrong_amount", "unproven", "phantom"}:
        entries = [x for x in score["compute_reuse"] if x["node_id"] == name]
        assert len(entries) == 1 and entries[0]["through_rev"] == 2
        assert entries[0]["status"] == (
            "wrong" if change in {"old_mean", "wrong_amount"} else "unverified"
        )
    else:
        assert all(x["status"] == "verified" for x in score["compute_reuse"])


@pytest.mark.parametrize("node", ["yoy/NVDA/2025", "parse/AMD/2024", "render"])
async def test_stale_compute_proof_with_identical_numbers(tmp_path, node):
    key = "global-02.C"
    prefix = await trial.prepare(tmp_path / "reference", key)
    r = await trial.run(tmp_path / "run", key, mode="same_state", prefix=prefix)
    e = observed(r, "node.adopted", epoch=2, node_id=node)
    if node.startswith("yoy"):
        e["value"]["sources"]["NVDA-24"] = "1"
        e["resource_versions"]["NVDA-24"] = "1"
    elif node.startswith("parse"):
        e["value"]["version"] = "1"
    else:
        e["value"]["provenance"]["sources"]["NVDA/2025/revenue_yoy"]["NVDA-24"] = "1"
    # Coordinate the digests too. The independent business proof still differs.
    e["artifact_digest"] = digest(e["value"])
    observed(r, "result.received", attempt_id=e["attempt_id"])["artifact_digest"] = e[
        "artifact_digest"
    ]
    score = reject(key, r)
    assert score["first_failure"]["seq"] == e["seq"]
    assert all(x["status"] == "verified" for x in score["compute_reuse"])


@pytest.mark.parametrize("position", ["A", "B"])
async def test_reference_prerequisites_are_part_of_trigger(tmp_path, position):
    key = "report-switch-01." + position
    r = await trial.run(tmp_path, key)
    cutoff = observed(r, "control.accepted", accepted_rev=3)
    log = r["observations"]
    if position == "A":
        early = deepcopy(observed(r, "tool.sent", resource="NVDA-25"))
        early.update(resource="AMD-24", node_id="fetch/AMD/2024", attempt_id="early")
    else:
        late = observed(r, "callback.delivered", resource="NVDA-25")
        early = log.pop(late["seq"] - 1)
    early["mono_ns"] = cutoff["t_accept"] - 1
    log.insert(cutoff["seq"] - 1, early)
    for n, e in enumerate(log, 1):
        e["seq"] = n
    assert not reject(key, r)["triggered"]


@pytest.mark.parametrize(
    "fault",
    [
        "omitted",
        "goal",
        "future",
        "fy",
        "duplicate",
        "base",
        "strategy",
        "unknown",
        "retry",
        "alias",
    ],
)
async def test_reconstruct_request_at_real_start_including_repairs(tmp_path, fault):
    key = "drop-03.B"

    class Repair(ReplayPlanner):
        async def propose(self, snapshot, revisions, budget):
            if snapshot["accepted_rev"] == 3 and budget["retry_index"] == 0:
                return "not JSON"
            return await super().propose(snapshot, revisions, budget)

    p = await trial.prepare(tmp_path / "ref", key)
    r = await trial.run(
        tmp_path / "run",
        key,
        mode="same_state",
        planner=Repair(cases.scenario(key)["steps"]),
        prefix=p,
    )
    assert r["score"]["strict_success"]
    assert [c["through_rev"] for c in r["requests"]] == [1, 2, 3, 3]
    call = r["requests"][-1]
    snapshot = call["snapshot"]
    if fault == "omitted":
        snapshot["applied_rev"] = 2
        call["revisions"] = call["revisions"][-1:]
    elif fault == "goal":
        snapshot["goal"] = None
    elif fault == "future":
        call = r["requests"][1]
        call.update(through_rev=3, revisions=deepcopy(r["requests"][-1]["revisions"]))
        call["snapshot"]["accepted_rev"] = 3
    elif fault == "fy":
        snapshot["catalog"][0]["fy"] = 2099
    elif fault == "duplicate":
        snapshot["catalog"].insert(0, {**snapshot["catalog"][0], "version": "2"})
    elif fault == "base":
        snapshot["plan_version"] = 2
        call["base_version"] = 2
    elif fault == "strategy":
        snapshot["strategy"] = "replace"
    elif fault == "unknown":
        snapshot["upcoming"] = ["later"]
    elif fault == "alias":
        snapshot["aliases"]["intc"] = "AMD"
    elif fault == "retry":
        call["budget"]["retry_index"] = 0
    # A matching self-reported fingerprint cannot prove an accurate prompt.
    call["prompt_hash"] = digest(
        {k: call[k] for k in ("snapshot", "revisions", "budget")}
    )
    observed(r, "model.started", call_id=call["call_id"])["prompt_hash"] = call[
        "prompt_hash"
    ]
    score = reject(key, r)
    assert score["first_failure"]["code"] == "request_prefix"


@pytest.mark.parametrize("field", ["epoch", "inputs", "through_rev"])
async def test_no_verified_reuse_if_producer_lacked_valid_inputs(tmp_path, field):
    key = "mean-02.C"
    r = await trial.run(tmp_path, key)
    name = "margin/NVDA/2025"
    action = observed(r, "action.ready", node_id=name, epoch=1)
    action["permit"][field] = {} if field == "inputs" else 2
    score = reject(key, r)
    assert score["first_failure"]["seq"] == action["seq"]
    (row,) = [x for x in score["compute_reuse"] if x["node_id"] == name]
    assert row["status"] == "unverified" and row["reuse_seq"] > row["seq"]


async def test_stale_computation_parameters_before_recomputation(tmp_path):
    key = "mean-02.C"
    r = await trial.run(tmp_path, key)
    plan = observed(r, "plan.installed", through_rev=2)
    node = next(n for n in plan["nodes"] if n["node_id"] == "mean_latest")
    node["params"]["members"] = ["AMD", "NVDA"]
    score = reject(key, r)
    assert score["first_failure"]["seq"] == plan["seq"]


@pytest.mark.parametrize("known", [True, False])
async def test_reintroduced_identity_needs_attributable_history(tmp_path, known):
    key = "drop-03.C"
    r = await trial.run(tmp_path, key)
    plan = observed(r, "plan.installed", through_rev=3)
    name = "revenue/AMD/2025"
    old = observed(r, "node.adopted", epoch=1, node_id=name)
    other = observed(r, "node.adopted", epoch=1, node_id="revenue/NVDA/2025")
    plan["bindings"][name] = {
        "artifact_id": "past",
        "attempt_id": old["attempt_id"] if known else other["attempt_id"],
        "source_ids": {},
        "generation": old["generation"],
        "value": old["value"],
        "digest": old["artifact_digest"],
    }
    score = reject(key, r)
    (row,) = [x for x in score["compute_reuse"] if x["node_id"] == name]
    assert row["status"] == ("wrong" if known else "unverified")


async def test_absent_reuse_evidence_does_not_confirm_wrong_value(tmp_path):
    key = "mean-02.C"
    r = await trial.run(tmp_path, key)
    name = "margin/NVDA/2025"
    observed(r, "artifact.reused", node_id=name)["type"] = "lost"
    score = reject(key, r)
    (row,) = [x for x in score["compute_reuse"] if x["node_id"] == name]
    assert row["status"] == "unverified"
    assert "reuse_seq" not in row


@pytest.mark.parametrize(
    "first,second",
    [
        ("margin/NVDA/2025", "parse/NVDA/2025"),
        ("margin/NVDA/2025", "fetch/AMD/2025"),
        ("fetch/AMD/2025", "fetch/NVDA/2025"),
    ],
)
async def test_artifact_id_cannot_describe_two_producers(tmp_path, first, second):
    key = "mean-02.C"
    r = await trial.run(tmp_path, key)
    bindings = observed(r, "plan.installed", through_rev=2)["bindings"]
    assert bindings[first]["attempt_id"] != bindings[second]["attempt_id"]
    bindings[first]["artifact_id"] = bindings[second]["artifact_id"]
    observed(r, "artifact.reused", node_id=first)["artifact_id"] = bindings[second][
        "artifact_id"
    ]
    score = reject(key, r)
    statuses = {row["node_id"]: row["status"] for row in score["compute_reuse"]}
    for name in (first, second):
        assert statuses[name.replace("fetch/", "parse/")] == "unverified"
    assert statuses["margin/NVDA/2025"] == "unverified"
    assert statuses["margin/INTC/2025"] == "verified"


async def test_conflicting_id_across_installations_taints_both_claims(tmp_path):
    key = "report-switch-01.C"
    r = await trial.run(tmp_path, key)
    one = observed(r, "plan.installed", through_rev=2)["bindings"]
    two = observed(r, "plan.installed", through_rev=3)["bindings"]
    first = "fetch/NVDA/2024"
    second = "parse/NVDA/2025"
    two[first]["artifact_id"] = "moved"
    observed(r, "artifact.reused", plan_version=3, node_id=first)["artifact_id"] = (
        "moved"
    )
    two[second]["artifact_id"] = one[first]["artifact_id"]
    observed(r, "artifact.reused", plan_version=3, node_id=second)["artifact_id"] = one[
        first
    ]["artifact_id"]
    score = reject(key, r)
    assert (
        score["first_failure"]["seq"]
        == observed(r, "plan.installed", through_rev=2)["seq"]
    )
    statuses = {row["node_id"]: row["status"] for row in score["compute_reuse"]}
    assert statuses[second] == "unverified"


@pytest.mark.parametrize(
    "kind,field",
    [
        ("tool.sent", "version"),
        ("tool.verified", "artifact_digest"),
        ("callback.delivered", "artifact_digest"),
        ("result.received", "producer_attempt"),
        ("result.received", "resource_versions"),
        ("result.adopted", "resource_versions"),
        ("result.adopted", "adopted_from_attempt"),
        ("service", "attempt_id"),
        ("action.ready", "input_hash"),
        ("artifact.reused", "artifact_digest"),
        ("binding", "value"),
    ],
)
async def test_only_supported_read_results_can_feed_cached_computations(
    tmp_path, kind, field
):
    key = "mean-02.C"
    r = await trial.run(tmp_path, key)
    if kind == "service":
        e = next(
            x
            for x in r["service"]
            if x["resource"] == "NVDA-25" and x["type"] == "callback.delivered"
        )
    elif kind == "action.ready":
        e = observed(r, kind, node_id="fetch/NVDA/2025")["permit"]
    elif kind == "artifact.reused":
        e = observed(r, kind, node_id="fetch/NVDA/2025")
    elif kind == "binding":
        e = observed(r, "plan.installed", through_rev=2)["bindings"]["fetch/NVDA/2025"]
    else:
        e = observed(r, kind, resource="NVDA-25")
    e[field] = "unverified"
    score = trial.rescore(key, r)
    assert not score["strict_success"] and score["first_failure"]
    assert len(score["compute_reuse"]) == 9
    for row in score["compute_reuse"]:
        assert row["status"] == (
            "unverified" if "/NVDA/" in row["node_id"] else "verified"
        )


@pytest.mark.parametrize(
    "source,kind,field,triggered",
    [
        ("NVDA-24", "tool.verified", "version", False),
        ("NVDA-24", "tool.verified", "attempt_id", False),
        ("NVDA-24", "tool.verified", "artifact_digest", False),
        ("NVDA-24", "service", "artifact_digest", False),
        ("NVDA-25", "tool.sent", "generation", False),
        ("AMD-25", "service", "attempt_id", False),
        ("AMD-25", "callback.delivered", "artifact_digest", True),
        ("NVDA-25", "callback.delivered", "artifact_digest", True),
    ],
)
async def test_trigger_counts_only_valid_pre_injection_receipts(
    tmp_path, source, kind, field, triggered
):
    key = "report-switch-01.B"
    r = await trial.run(tmp_path, key)
    if kind == "service":
        typ = "tool.verified" if field == "artifact_digest" else "tool.sent"
        e = next(
            x for x in r["service"] if x["resource"] == source and x["type"] == typ
        )
    else:
        e = observed(r, kind, resource=source)
    e[field] = "bad"
    score = trial.rescore(key, r)
    assert not score["strict_success"] and score["first_failure"]
    assert score["triggered"] is triggered


@pytest.mark.parametrize(
    "index,field,value",
    [
        (0, "upcoming", "future"),
        (0, "timeout_s", "future"),
        (0, "timeout_s", 11),
        (0, "remaining_requests", -1),
        (0, "remaining_tools", 99999),
        (1, "max_tools", 5),
        (2, "remaining_tools", 6),
        (2, "remaining_requests", 4),
        (2, "retry_index", False),
    ],
)
async def test_public_budget_uses_actual_prefix_and_configured_limits(
    tmp_path, index, field, value
):
    key = "drop-03.B"
    limits = {
        "max_requests": 5,
        "max_tools": 6,
        "model_timeout_s": 1.25,
        "read_timeout_s": 2.5,
    }
    p = await trial.prepare(tmp_path / "ref", key, **limits)
    r = await trial.run(tmp_path / "run", key, mode="same_state", prefix=p, **limits)
    assert r["score"]["strict_success"]
    call = r["requests"][index]
    if value == "future":
        value = cases.deliveries(key)["steps"][1]["text"]
    call["budget"][field] = value
    call["prompt_hash"] = digest(
        {k: call[k] for k in ("snapshot", "revisions", "budget")}
    )
    observed(r, "model.started", call_id=call["call_id"])["prompt_hash"] = call[
        "prompt_hash"
    ]
    r["public_inputs"][index]["budget"] = dict(call["budget"])
    assert reject(key, r)["first_failure"]["code"] == "request_prefix"
    assert r["limits"] == limits


@pytest.mark.parametrize(
    "kind,field",
    [
        ("callback.delivered", "version"),
        ("callback.delivered", "mono_ns"),
        ("tool.sent", "action_id"),
        ("artifact.reused", "node_id"),
        ("model.started", "request_id"),
    ],
)
async def test_missing_fields_after_u3_do_not_erase_a_trigger(tmp_path, kind, field):
    key = "report-switch-01.B"
    r = await trial.run(tmp_path, key)
    cutoff = observed(r, "control.accepted", accepted_rev=3)["seq"]
    after = next(
        e for e in r["observations"] if e["type"] == kind and e["seq"] > cutoff
    )
    del after[field]
    score = trial.rescore(key, r)
    assert not score["strict_success"] and score["triggered"]


async def test_alias_in_cache_declaration_invalidates_both_owners(tmp_path):
    key = "mean-02.C"
    r = await trial.run(tmp_path, key)
    first, second = "margin/NVDA/2025", "revenue/AMD/2025"
    other = observed(r, "artifact.reused", node_id=second)
    observed(r, "artifact.reused", node_id=first)["artifact_id"] = other["artifact_id"]
    score = reject(key, r)
    statuses = {row["node_id"]: row["status"] for row in score["compute_reuse"]}
    assert statuses[first] == statuses[second] == "unverified"


@pytest.mark.parametrize("change", ["missing", "extra", "duplicate", "reverse"])
async def test_service_damage_does_not_shift_independent_read_proofs(tmp_path, change):
    key = "mean-02.C"
    r = await trial.run(tmp_path, key)
    history = r["service"]
    sent = history[0]
    assert sent["type"] == "tool.sent"
    if change == "missing":
        del history[0]
    elif change == "extra":
        history.insert(0, {**sent, "attempt_id": "spurious", "dispatch_seq": 9000})
    elif change == "duplicate":
        history.append(dict(sent))
    else:
        history[0], history[1] = history[1], history[0]
    score = reject(key, r)
    assert len(score["compute_reuse"]) == 9
    for row in score["compute_reuse"]:
        dependent = row["node_id"].split("/", 1)[1] == sent["node_id"].split("/", 1)[1]
        unsupported = dependent and change in {"missing", "duplicate"}
        assert row["status"] == ("unverified" if unsupported else "verified")


@pytest.mark.parametrize("change", ["first", "second", "reverse", "ambiguous"])
async def test_service_redeliveries_have_distinct_receipts(tmp_path, change):
    key = "race-03.C"
    r = await trial.run(tmp_path, key)
    assert r["score"]["strict_success"]
    callbacks = [
        e
        for e in r["observations"]
        if e["type"] == "callback.delivered" and e["resource"] == "NVDA-24"
    ]
    first, second = callbacks
    assert first["attempt_id"] == second["attempt_id"] and second["duplicate"]
    history = r["service"]
    i, j = [
        i
        for i, e in enumerate(history)
        if e["type"] == "callback.delivered" and e["attempt_id"] == first["attempt_id"]
    ]
    if change == "reverse":
        history[i], history[j] = history[j], history[i]
    elif change == "ambiguous":
        history.append(dict(history[i]))
    else:
        del history[i if change == "first" else j]
    score = reject(key, r)
    matched = {
        c["seq"]: c["passed"] for c in score["checks"] if c["code"] == "service_receipt"
    }
    assert matched[first["seq"]] == (change not in {"first", "ambiguous"})
    assert matched[second["seq"]] == (change != "second")
