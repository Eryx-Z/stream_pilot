"""Completed workbooks must not excuse a false intervention or a stale intermediate value."""

import json
from copy import deepcopy
from hashlib import sha256

import pytest

from streampilot.evaluation import cases, trial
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
