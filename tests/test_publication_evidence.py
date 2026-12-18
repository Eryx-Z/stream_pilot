"""Independent publication proof, distinct from the bytes the user sees."""

import json
import sqlite3
from contextlib import closing
from copy import deepcopy

import pytest
from openpyxl import load_workbook

from streampilot.evaluation import (
    archive,
    cases,
    diagnosis,
    experiments,
    manifest,
    trial,
)
from streampilot.evaluation.driver import run_case
from streampilot.evaluation.oracle import evaluate
from streampilot.execution.scheduler import Session
from streampilot.providers.replay import ReplayPlanner


def last(run, kind, **match):
    return next(
        e
        for e in reversed(run["observations"])
        if e["type"] == kind and match.items() <= e.items()
    )


def mirror(run, row):
    return run["events"][row["event_seq"] - 1]


def append_phase(run, event):
    observed = run["observations"]
    event["seq"] = len(run["events"]) + 1
    event["mono_ns"] = run["events"][-1]["mono_ns"]
    run["events"].append(event)
    run["state"]["seq"] = event["seq"]
    observed.insert(-1, {**event, "event_seq": event["seq"], "seq": len(observed)})
    observed[-1]["seq"] += 1
    return observed[-2]["seq"]


async def test_t05_withdraw_after_two_company_mean_and_private_workbook(tmp_path):
    key = "report-switch-01.C"
    fixture, truth = cases.fixture(key), cases.expected(key)
    single, both, _ = cases.scenario(key)["steps"]
    script = {
        "position": "C",
        "resource": "AMD-25",
        "steps": [
            {
                "text": "整理英伟达和 AMD 两年财报，并列出平均营收。",
                "goal": both["goal"],
                "changes": single["changes"] + both["changes"],
            },
            {
                "text": "撤回 AMD，其余保留。",
                "goal": single["goal"],
                "changes": [{"op": "remove_entity", "entity": "AMD"}],
            },
        ],
    }
    r = await run_case(tmp_path, fixture, script, policy="patch_async")
    log = r["observations"]
    old = last(r, "node.adopted", epoch=1, node_id="mean_latest")
    current = last(r, "node.adopted", epoch=2, node_id="mean_latest")
    draft = last(r, "publication.staged", epoch=1)
    denied = last(r, "publication.denied", artifact_id=draft["artifact_id"])
    revoke = last(r, "control.accepted", accepted_rev=2)
    assert old["seq"] < draft["seq"] < revoke["seq"] < denied["seq"] < current["seq"]
    assert (
        denied["action_id"] == draft["action_id"] and denied["reason"] == "STALE_EPOCH"
    )
    assert old["value"]["members"] == ["AMD", "NVDA"] and old["value"]["value"] == "100"
    assert (
        current["value"]["members"] == ["NVDA"] and current["value"]["value"] == "120"
    )
    assert current["value"]["sources"] == {"NVDA-25": "1"}
    assert old["attempt_id"] != current["attempt_id"]
    bindings = last(r, "plan.installed", through_rev=2)["bindings"]
    assert "mean_latest" not in bindings and "render" not in bindings
    assert all("AMD" not in node for node in bindings)
    for node in ("parse/NVDA/2025", "margin/NVDA/2025"):
        original = last(r, "node.adopted", node_id=node, epoch=1)
        assert bindings[node]["attempt_id"] == original["attempt_id"]
        assert (
            last(r, "artifact.reused", node_id=node)["artifact_id"]
            == bindings[node]["artifact_id"]
        )
    assert not any(e["type"] == "tool.sent" and e["seq"] > revoke["seq"] for e in log)
    (pub,) = [e for e in log if e["type"] == "publication"]
    assert pub["artifact_id"] != draft["artifact_id"]
    assert (
        pub["read_versions"]
        == pub["resource_versions"]
        == {"NVDA-24": "1", "NVDA-25": "1"}
    )
    assert pub["provenance"]["members"] == ["NVDA"]
    prior = load_workbook(r["artifacts"] / "objects" / draft["sha256"] / "report.xlsx")
    assert list(prior["summary"].values)[1] == (2025, 2, 100, "U")
    prior.close()
    one, two, _ = truth["revisions"]
    expected = {
        "revisions": [two, {**one, "forbidden_active_sources": ["AMD-24", "AMD-25"]}]
    }
    assert evaluate(fixture, expected, log, r["artifacts"])["strict_success"]


@pytest.mark.parametrize(
    "field", ["read_versions", "resource_versions", "goal_hash", "inputs", "path"]
)
async def test_controlled_publication_certificate_is_mandatory(tmp_path, field):
    key = "report-switch-01.B"
    r = await trial.run(tmp_path, key)
    pub = last(r, "publication")
    if field == "path":
        pub["path"] = "./" + pub["path"]  # aliases the exact same bytes
    else:
        del pub[field]
    score = trial.rescore(key, r)
    assert not score["final_success"] and not score["strict_success"]
    assert not score["wrong_reuse"]


@pytest.mark.parametrize(
    "damage",
    [
        "stage",
        "reordered",
        "duplicate_ready",
        "expired",
        "old_action",
        "draft",
        "workbook",
        "journal",
        "journal_gap",
        "incomplete_permit",
        "render_permit",
        "render_previous_head",
        "missing_denial",
        "retracted_stage",
        "inconsistent_sources",
        "missing_head_flag",
        "current_node",
        "render",
        "head",
        "goal",
        "missing",
    ],
)
async def test_proof_must_join_one_current_chain_even_with_unchanged_file(
    tmp_path, damage
):
    key = "report-switch-01.C"
    r = await trial.run(tmp_path, key)
    assert r["score"]["strict_success"]
    pub = last(r, "publication")
    ready = last(r, "action.ready", node_id="publish")
    stage = last(r, "publication.staged")
    book = last(r, "graph.workbook_verified")
    log = r["observations"]
    if damage == "stage":
        stage["permit_plan_version"] = 1
        mirror(r, stage)["permit_plan_version"] = 1
    elif damage == "reordered":
        for stream, key_seq in ((log, "seq"), (r["events"], "event_seq")):
            a, b = book[key_seq] - 1, pub[key_seq] - 1
            stream[a], stream[b] = stream[b], stream[a]
            stream[a]["seq"], stream[b]["seq"] = a + 1, b + 1
        book["event_seq"], pub["event_seq"] = pub["event_seq"], book["event_seq"]
    elif damage == "duplicate_ready":
        log.insert(ready["seq"], deepcopy(ready))
        for i, row in enumerate(log, 1):
            row["seq"] = i
    elif damage == "expired":
        for row in (ready, mirror(r, ready)):
            row["permit"]["deadline_ns"] = row["mono_ns"]
    elif damage == "old_action":
        old = last(r, "publication.denied")["action_id"]
        for row in (pub, ready, stage):
            for copy in (row, mirror(r, row)):
                copy["action_id"] = old
                if "permit" in copy:
                    copy["permit"]["action_id"] = old
    elif damage in ("draft", "workbook"):
        row = last(r, "graph.draft_verified") if damage == "draft" else book
        row["request_epoch"] = mirror(r, row)["request_epoch"] = 2
    elif damage == "journal":
        mirror(r, ready)["permit"]["previous_head"] = "unseen"
    elif damage == "journal_gap":
        del mirror(r, stage)["generation"]
    elif damage == "incomplete_permit":
        for row in (ready, mirror(r, ready)):
            del row["permit"]["generation"]
    elif damage in ("render_permit", "render_previous_head"):
        original = last(r, "action.ready", node_id="render")
        for row in (original, mirror(r, original)):
            del row["permit"][
                "notes_etag" if damage == "render_permit" else "previous_head"
            ]
    elif damage == "missing_denial":
        denied = last(r, "publication.denied")
        for row in (denied, mirror(r, denied)):
            del row["reason"]
    elif damage == "retracted_stage":
        old = last(r, "publication.staged", epoch=2)
        old["permit_plan_version"] = mirror(r, old)["permit_plan_version"] = 3
    elif damage == "inconsistent_sources":
        r["state"]["observation"]["resource_versions"]["NVDA-24"] = "0"
    elif damage == "missing_head_flag":
        pub["final"] = mirror(r, pub)["final"] = False
    elif damage == "current_node":
        next(n for n in r["state"]["nodes"] if n["node_id"] == "publish")[
            "generation"
        ] += 1
    elif damage == "render":
        r["state"]["verified_bindings"]["render"]["attempt_id"] = "unrelated"
    elif damage == "head":
        r["state"]["head_id"] = "wrong"
    elif damage == "goal":
        r["state"]["goal_hash"] = "other"
    else:
        log.remove(pub)
        log[-1].update(seq=len(log), publications=0)
    score = trial.rescore(key, r)
    assert not score["strict_success"] and score["triggered"]
    assert not score["wrong_reuse"]
    (proof,) = score["publication_checks"]
    assert proof["event_seq"] == pub["event_seq"]
    if damage == "expired":
        assert proof["authority"] == "invalid" and score["invalid_publications"] == 1
    if damage == "incomplete_permit":
        assert proof["authority"] == "unverified" and not score["invalid_publications"]
    if damage in {"missing", "head", "goal"}:
        assert not score["final_success"]
    if damage == "missing":
        assert (
            proof["seq"] is None
            and proof["content"] == proof["authority"] == "unverified"
        )
    if damage == "journal":
        assert proof["authority"] == "unverified" and score["final_success"]


async def test_current_permit_can_publish_wrong_goal(tmp_path):
    key = "report-switch-01.B"
    steps = cases.scenario(key)["steps"]
    steps[-1]["changes"] = [
        {"op": "add_entity", "entity": "INTC", "years": [2025], "metrics": ["revenue"]}
    ]
    r = await trial.run(tmp_path, key, planner=ReplayPlanner(steps))
    score = diagnosis.score(r, "replay")
    assert not score["final_success"] and not score["strict_success"]
    assert score["invalid_publications"] == 1
    assert score["first_issue"]["code"] == "installed_goal"
    (proof,) = score["publication_checks"]
    assert proof["authority"] == "verified" and proof["content"] == "invalid"


async def test_refuse_to_seal_if_publish_proof_changed_before_export(tmp_path):
    key = "report-switch-01.B"
    m = manifest.build(case_ids=[key], policies=["patch_async"])
    (entry,) = m["runs"]
    with archive.writer(tmp_path, m):
        stage = archive.begin(tmp_path, m, entry)
        run = await trial.run(stage, key)
        assert run["score"]["strict_success"]
        with closing(sqlite3.connect(stage / "state.sqlite3")) as db, db:
            db.execute(
                "UPDATE artifacts SET value='{}' WHERE artifact_id IN (SELECT artifact_id FROM publications)"
            )
        with pytest.raises(ValueError, match="artifacts"):
            archive.finish(tmp_path, m, entry, stage, run)
        assert not (stage.parent / "seal.json").exists()
        assert not archive.run_path(tmp_path, entry).exists()


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM publications",
        "UPDATE publications SET previous_head='unseen'",
        "UPDATE artifacts SET source_ids='{}' WHERE artifact_id IN (SELECT artifact_id FROM publications)",
        "UPDATE permits SET consumed=0 WHERE node_id='publish'",
        "UPDATE plans SET parent_version=42 WHERE plan_version IN (SELECT plan_version FROM publications)",
        "UPDATE nodes SET read_set='{}' WHERE node_id='publish'",
        "UPDATE attempts SET status='CANCELLED' WHERE node_id='render'",
        "DELETE FROM bindings WHERE node_id='render'",
    ],
)
async def test_resealed_sql_publication_mismatch_rejected_then_restored(tmp_path, sql):
    m = manifest.build(case_ids=["report-switch-01.C"], policies=["patch_async"])
    (entry,) = m["runs"]
    await experiments.evaluate(tmp_path, m)
    folder = archive.run_path(tmp_path, entry)
    file = folder / "state.sqlite3"
    seal = next(tmp_path.rglob("seal.json"))
    original = file.read_bytes(), seal.read_bytes()
    with closing(sqlite3.connect(file)) as db, db:
        assert db.execute(sql).rowcount
    record = json.loads(seal.read_text())
    record["files"]["state.sqlite3"] = archive._files.checksum(file)
    seal.write_text(json.dumps(record))
    with pytest.raises(ValueError):
        archive.read_run(tmp_path, m, entry)
    with pytest.raises(ValueError):
        await experiments.replay(tmp_path, entry)
    file.write_bytes(original[0])
    seal.write_bytes(original[1])
    assert archive.read_run(tmp_path, m, entry)["score"]["strict_success"]


@pytest.mark.parametrize("field", ["epoch", "plan_version"])
async def test_final_active_snapshot_requires_the_installed_plan(tmp_path, field):
    key = "report-switch-01.B"
    run = await trial.run(tmp_path, key)
    active = last(run, "sources.active")
    active[field] -= 1
    mirror(run, active)[field] = active[field]
    score = trial.rescore(key, run)
    assert not score["strict_success"]
    assert score["first_failure"]["seq"] == active["seq"]
    assert score["publication_checks"][0]["authority"] == "unverified"


@pytest.mark.parametrize("kind", ["graph.draft_verified", "graph.workbook_verified"])
async def test_no_unclaimed_verification_after_publication(tmp_path, kind):
    key = "report-switch-01.C"
    run = await trial.run(tmp_path, key)
    assert run["score"]["strict_success"]
    seq = append_phase(run, deepcopy(mirror(run, last(run, kind))))
    score = trial.rescore(key, run)
    assert not score["strict_success"] and score["final_success"]
    assert score["first_failure"]["seq"] == seq


@pytest.mark.parametrize("expired", [False, True])
@pytest.mark.parametrize("kind", ["action.ready", "publication.staged"])
async def test_malformed_tail_preserves_previous_publication(tmp_path, expired, kind):
    key = "report-switch-01.C"
    run = await trial.run(tmp_path, key)
    ready = last(run, "action.ready", node_id="publish")
    if expired:
        for row in (ready, mirror(run, ready)):
            row["permit"]["deadline_ns"] = row["mono_ns"]
    before = trial.rescore(key, run)
    assert before["invalid_publications"] == int(expired)
    event = deepcopy(mirror(run, last(run, kind)))
    if kind == "action.ready":
        event["action_id"] = event["permit"]["action_id"] = "unrelated"
        del event["node_id"]
    else:
        event["artifact_id"] = "unrelated"
        del event["action_id"]
    seq = append_phase(run, event)
    score = trial.rescore(key, run)
    assert not score["strict_success"]
    assert score["final_success"] == before["final_success"]
    assert score["publication_checks"] == before["publication_checks"]
    assert score["invalid_publications"] == int(expired)
    assert any(
        v["code"] == "publication_orphan" and v["seq"] == seq
        for v in score["violations"]
    )
    assert not any(v["code"] == "incomplete_trial" for v in score["violations"])


@pytest.mark.parametrize("kind", ["graph.draft_verified", "graph.workbook_verified"])
async def test_orphan_without_visible_publication(tmp_path, kind):
    key = "report-switch-01.B"
    run = await trial.run(tmp_path, key, max_tools=1)
    assert not run["state"]["head_id"]
    assert not any(
        v["code"] == "publication_orphan" for v in run["score"]["violations"]
    )
    event = {**run["events"][-1], "type": kind}
    seq = append_phase(run, event)
    score = trial.rescore(key, run)
    assert not score["strict_success"] and not score["publication_checks"]
    assert not score["invalid_publications"]
    assert any(
        v["code"] == "publication_orphan" and v["seq"] == seq
        for v in score["violations"]
    )


@pytest.mark.parametrize("operation", ["prepare_draft", "stage", "publish"])
async def test_failed_draft_is_not_an_orphan(tmp_path, monkeypatch, operation):
    original = Session._file

    async def interrupt(self, fn, *args, **kwargs):
        if fn.__name__ == operation:
            raise OSError("interrupted")
        return await original(self, fn, *args, **kwargs)

    monkeypatch.setattr(Session, "_file", interrupt)
    run = await trial.run(tmp_path, "report-switch-01.B")
    assert last(run, "run.failed")["reason"] == "OSError"
    assert not run["state"]["head_id"] and not run["score"]["publication_checks"]
    assert not any(
        v["code"] == "publication_orphan" for v in run["score"]["violations"]
    )
    seq = append_phase(run, {**run["events"][-1], "type": "graph.draft_verified"})
    score = trial.rescore("report-switch-01.B", run)
    assert [
        v["seq"] for v in score["violations"] if v["code"] == "publication_orphan"
    ] == [seq]


@pytest.mark.parametrize("owner", ["old_draft", "current_compute"])
async def test_current_render_cannot_alias_another_object(tmp_path, owner):
    key = "report-switch-01.C"
    run = await trial.run(tmp_path, key)
    bindings = run["state"]["verified_bindings"]
    other = (
        last(run, "publication.denied")
        if owner == "old_draft"
        else bindings["mean_latest"]
    )
    bindings["render"]["artifact_id"] = other["artifact_id"]
    score = trial.rescore(key, run)
    assert not score["strict_success"]
    assert score["publication_checks"][0]["authority"] == "unverified"


@pytest.mark.parametrize("field", ["members", "reasons", "sources"])
async def test_missing_provenance_is_not_evidence_of_wrong_values(tmp_path, field):
    key = "report-switch-01.B"
    run = await trial.run(tmp_path, key)
    pub = last(run, "publication")
    del pub["provenance"][field]
    score = trial.rescore(key, run)
    assert not score["strict_success"] and not score["final_success"]
    assert score["publication_checks"][0]["content"] == "unverified"
    assert score["invalid_publications"] == 0
    pub["read_versions"]["AMD-25"] = "1"
    score = trial.rescore(key, run)
    assert score["publication_checks"][0]["content"] == "invalid"
    assert score["invalid_publications"] == 1


@pytest.mark.parametrize("position", ["B", "C"])
async def test_missing_artifacts_root_keeps_independent_evidence(tmp_path, position):
    key = "report-switch-01." + position
    run = await trial.run(tmp_path, key)
    del run["artifacts"]
    score = trial.rescore(key, run)
    assert (
        score["triggered"]
        and not score["strict_success"]
        and not score["final_success"]
    )
    assert any(c["code"] == "artifact_root" for c in score["violations"])
    assert score["publication_checks"][0]["content"] == "unverified"
    assert score["invalid_publications"] == 0


async def test_final_binding_cannot_claim_a_denied_workbook_id(tmp_path):
    key = "report-switch-01.C"
    run = await trial.run(tmp_path, key)
    draft = last(run, "publication.denied")
    run["state"]["verified_bindings"]["mean_latest"]["artifact_id"] = draft[
        "artifact_id"
    ]
    score = trial.rescore(key, run)
    assert not score["strict_success"]
    # The publication itself still has a valid permit.
    assert not score["invalid_publications"]
