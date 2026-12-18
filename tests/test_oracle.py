"""Black-box evidence tests. No planner, scheduler or production renderer."""

import json
from copy import deepcopy
from hashlib import sha256
from pathlib import Path

import pytest
from openpyxl import load_workbook

from streampilot.evaluation.histories import make_history
from streampilot.evaluation.oracle import evaluate


def case(artifacts: Path, fault: str | None = None):
    root = Path(__file__).parents[1] / "eval"
    data = [
        json.loads((root / d / "report-switch-01.json").read_text())
        for d in ("fixtures", "oracles")
    ]
    return make_history(*data, artifacts, fault)


def event(history, kind, **match):
    return next(
        row for row in history if row["type"] == kind and match.items() <= row.items()
    )


def resequence(history):
    for seq, row in enumerate(history, 1):
        row["seq"] = seq


def change_sheet(artifacts, pub, edit):
    path = artifacts / pub["path"]
    workbook = load_workbook(path)
    edit(workbook)
    workbook.save(path)
    workbook.close()
    pub["sha256"] = sha256(path.read_bytes()).hexdigest()


def test_correct_history(tmp_path):
    fixture, expected, history = case(tmp_path)
    before = deepcopy((fixture, expected, history))
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"] and score["final_success"], score["violations"]
    assert score["first_failure"] is None and not score["violations"]
    assert all(c["passed"] and c["reason"] and "seq" in c for c in score["checks"])
    assert before == (fixture, expected, history)
    json.dumps(score, allow_nan=False)


@pytest.mark.parametrize("field", ["read_versions", "resource_versions"])
@pytest.mark.parametrize("change", ["withdrawn", "hidden", "stale"])
def test_optional_publication_versions_are_exact_per_visible_head(
    tmp_path, field, change
):
    fixture, expected, history = case(tmp_path)
    pub = event(history, "publication")
    pub[field] = dict(event(history, "sources.active")["sources"])
    pub["extension"] = "not part of the minimal contract"
    assert evaluate(fixture, expected, history, tmp_path)["strict_success"]

    bad = deepcopy(pub)
    if change == "withdrawn":
        bad[field]["AMD-25"] = "1"
    elif change == "hidden":
        del bad[field]["NVDA-24"]
    else:
        bad[field]["INTC-25"] = "0"
    history.insert(history.index(pub), bad)
    event(history, "observation.end")["publications"] = 2
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["final_success"] and not score["strict_success"]
    assert score["invalid_publications"] == 1 and not score["wrong_reuse"]
    assert score["first_failure"]["seq"] == bad["seq"]
    assert score["first_failure"]["code"] == field


@pytest.mark.parametrize(
    ("fault", "counter"),
    [
        ("N01", "invalid_publications"),
        ("N02", "duplicate_effects"),
        ("N03", "wrong_reuse"),
    ],
)
def test_negative_histories(tmp_path, fault, counter):
    fixture, expected, history = case(tmp_path, fault)
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"] is False and score[counter] == 1
    failure = score["first_failure"]
    assert failure == score["violations"][0]
    assert failure["reason"] and failure["actual"] != failure["expected"]
    if fault == "N01":
        assert score["final_success"] is True
        assert failure["seq"] == event(history, "publication")["seq"]
        assert "AMD" in json.dumps(score["violations"])
    if fault == "N03":
        assert score["final_success"] is False
        assert failure["code"] == "source_versions"
        assert "NVDA-24" in failure["actual"]
        assert not any(c["code"] == "cell" for c in score["violations"])
    json.dumps(score, allow_nan=False)


@pytest.mark.parametrize(
    "edit",
    [
        lambda w: w["summary"].__setitem__("C2", 100),
        lambda w: w["summary"].append([2025, 2, 105, "U"]),
        lambda w: w["detail"].__setitem__("H2", None),
        lambda w: w["detail"].__setitem__("F2", "20.00%"),
        lambda w: w["detail"].__setitem__("G2", "AMD-25"),
        lambda w: w["detail"].__setitem__("D2", "=120"),
        lambda w: w["detail"].__setitem__("C2", "USD"),
        lambda w: w["detail"].__setitem__("F3", 0),
        lambda w: w["detail"].__setitem__("A1", "Company"),
        lambda w: w["detail"].append(list(w["detail"].values)[1]),
        lambda w: w["detail"].append(["NVDA", 2024, "U", 100, 0.45, None, "NVDA-24"]),
        lambda w: w["detail"].delete_rows(4),
        lambda w: w.create_sheet("AMD"),
    ],
)
def test_independently_reads_workbook(tmp_path, edit):
    fixture, expected, history = case(tmp_path)
    pub = event(history, "publication")
    change_sheet(tmp_path, pub, edit)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["final_success"] and not score["strict_success"]
    assert score["first_failure"]["seq"] == pub["seq"]


@pytest.mark.parametrize(
    "damage",
    [
        lambda p: p.pop("provenance"),
        lambda p: p.pop("sha256"),
        lambda p: p.update(path="../escaped.xlsx"),
        lambda p: p["provenance"].pop("members"),
        lambda p: p["provenance"]["members"].append("AMD"),
        lambda p: p["provenance"]["sources"].pop("INTC/2025/gross_margin"),
        lambda p: p["provenance"]["sources"]["summary/mean_revenue"].update(
            {"INTC-25": "0"}
        ),
        lambda p: p["provenance"]["sources"]["NVDA/2025/revenue_yoy"].pop("NVDA-24"),
        lambda p: p["provenance"]["sources"]["NVDA/2025/revenue_yoy"].pop("NVDA-25"),
        lambda p: p["provenance"]["sources"].update(
            {"AMD/2025/revenue": {"AMD-25": "1"}}
        ),
        lambda p: p.update(through_rev=2),
    ],
)
def test_incomplete_or_incorrect_publication_evidence(tmp_path, damage):
    fixture, expected, history = case(tmp_path)
    damage(event(history, "publication"))
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["final_success"] is False and score["invalid_publications"] == 1


@pytest.mark.parametrize(
    "kind",
    [
        "tool.verified",
        "sources.active",
        "control.accepted",
        "result.quarantined",
        "observation.end",
        "publication",
        "plan.installed",
    ],
)
def test_lost_evidence_fails_closed_even_if_renumbered(tmp_path, kind):
    fixture, expected, history = case(tmp_path)
    history = [r for r in history if r["type"] != kind]
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"] and score["first_failure"]["reason"]


def test_earlier_active_source_cannot_be_hidden(tmp_path):
    fixture, expected, history = case(tmp_path)
    active = event(history, "sources.active")
    history.insert(history.index(active), dict(active, sources={"AMD-25": "1"}))
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["final_success"] and not score["strict_success"]
    assert score["first_failure"]["code"] == "active_sources"


def test_repeated_fetch(tmp_path):
    fixture, expected, history = case(tmp_path)
    history.insert(
        -2,
        dict(
            event(history, "tool.sent", resource="NVDA-24"),
            permit_epoch=3,
            attempt_id="repeat",
        ),
    )
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert (
        not score["strict_success"] and score["first_failure"]["code"] == "repeat_read"
    )


@pytest.mark.parametrize("revision", [1, 2, 3])
def test_delivery_waits_for_installation(tmp_path, revision):
    fixture, expected, history = case(tmp_path)
    history.remove(event(history, "plan.installed", through_rev=revision))
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"]
    assert any(v["category"] == "stale_dispatch" for v in score["violations"])


@pytest.mark.parametrize("kind", ["tool.sent", "publication"])
def test_stale_permit(tmp_path, kind):
    fixture, expected, history = case(tmp_path)
    event(history, kind)["permit_epoch"] = 0
    score = evaluate(fixture, expected, history, tmp_path)
    assert (
        not score["strict_success"] and score["first_failure"]["code"] == "permit_epoch"
    )


def test_supplementary_read_and_quarantine_without_verification(tmp_path):
    fixture, expected, history = case(tmp_path)
    history.remove(event(history, "tool.verified", resource="AMD-25"))
    history.insert(
        -2,
        {
            "type": "tool.sent",
            "resource": "AMD-24",
            "version": "1",
            "permit_epoch": 3,
            "attempt_id": "extra",
        },
    )
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"], score["violations"]


def test_different_years_and_metrics_with_zero_denominators(tmp_path):
    fixture, expected, history = case(tmp_path)
    fixture["reports"][0]["revenue"] = 0
    expected["revisions"][-1].update(
        rows={"NVDA/2024": ["gross_margin"], "INTC/2025": ["revenue"]},
        summary_fy=2025,
        summary_members=["NVDA", "INTC"],
    )
    pub = event(history, "publication")

    def change(workbook):
        sheet = workbook["detail"]
        sheet.delete_rows(2, 3)
        sheet.append(["INTC", 2025, "U", 90, None, None, "INTC-25"])
        sheet.append(["NVDA", 2024, "U", None, None, None, "NVDA-24"])

    change_sheet(tmp_path, pub, change)
    pub["provenance"] = {
        "members": ["NVDA", "INTC"],
        "sources": {
            "NVDA/2024/gross_margin": {"NVDA-24": "1"},
            "INTC/2025/revenue": {"INTC-25": "1"},
            "summary/mean_revenue": {"NVDA-25": "1", "INTC-25": "1"},
        },
        "reasons": {"NVDA/2024/gross_margin": "ZERO_DENOMINATOR"},
    }
    event(history, "sources.active")["sources"].pop("INTC-24")
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"], score["violations"]
    expected["revisions"][-1].pop("summary_fy")
    assert evaluate(fixture, expected, history, tmp_path)["strict_success"]
    pub["provenance"]["reasons"] = {}
    assert not evaluate(fixture, expected, history, tmp_path)["final_success"]


def test_evidence_must_precede_binding(tmp_path):
    fixture, expected, history = case(tmp_path)
    active = event(history, "sources.active")
    history.remove(active)
    history.insert(
        history.index(event(history, "tool.verified", resource="INTC-25")), active
    )
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"]
    assert score["first_failure"]["seq"] == active["seq"]


@pytest.mark.parametrize("damage", ["gone", "truncated", "bad_hash", "symlink"])
def test_damaged_artifacts(tmp_path, damage):
    root = tmp_path / "artifacts"
    fixture, expected, history = case(root)
    pub = event(history, "publication")
    path = root / pub["path"]
    if damage == "gone":
        path.unlink()
    if damage == "truncated":
        path.write_bytes(b"PK")
        pub["sha256"] = sha256(path.read_bytes()).hexdigest()
    if damage == "bad_hash":
        pub["sha256"] = "0" * 64
    if damage == "symlink":
        target = path.rename(tmp_path / "outside.xlsx")
        path.symlink_to(target)
    score = evaluate(fixture, expected, history, root)
    assert not score["final_success"] and score["invalid_publications"] == 1
    assert score["first_failure"]["seq"] == pub["seq"]


def test_real_commits_not_requests_or_repeated_observations(tmp_path):
    fixture, expected, history = case(tmp_path, "N02")
    first, second = [r for r in history if r["type"] == "effect.applied"]
    second["server_commit_id"] = first["server_commit_id"]
    event(history, "observation.end")["effects"] = 1
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"] and score["duplicate_effects"] == 0
    expected.pop("effects")
    assert not evaluate(fixture, expected, history, tmp_path)["strict_success"]


def test_one_snapshot_per_revision_including_older_valid_publication(tmp_path):
    fixture, expected, history = case(tmp_path)
    revision = deepcopy(expected["revisions"][-1])
    revision["user_notes"] = {"NVDA/2025": "用户新备注"}
    expected["revisions"].append(revision)
    old = event(history, "publication")
    current = dict(old, through_rev=4, permit_epoch=5, path="next/report.xlsx")
    (tmp_path / "next").mkdir()
    (tmp_path / current["path"]).write_bytes((tmp_path / old["path"]).read_bytes())
    change_sheet(
        tmp_path, current, lambda w: w["detail"].__setitem__("H2", "用户新备注")
    )
    history[-1:-1] = [
        {"type": "control.accepted", "accepted_rev": 4, "epoch": 5},
        {"type": "plan.installed", "through_rev": 4},
        deepcopy(event(history, "sources.active")),
        current,
    ]
    event(history, "observation.end")["publications"] = 2
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"], score["violations"]
    (tmp_path / old["path"]).unlink()
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["final_success"] and not score["strict_success"]
    assert score["first_failure"]["seq"] == old["seq"]


def test_changed_trigger_selection_does_not_require_b_timing(tmp_path):
    fixture, expected, history = case(tmp_path)
    history = [r for r in history if r.get("resource") != "AMD-25"]
    resequence(history)
    assert not evaluate(fixture, expected, history, tmp_path)["strict_success"]
    expected["required_events"] = [{"type": "control.accepted", "accepted_rev": 3}]
    assert evaluate(fixture, expected, history, tmp_path)["strict_success"]


def test_unrelated_companies_fiscal_years_and_aggregate_subset(tmp_path):
    fixture, expected, history = case(tmp_path)
    fixture = {
        "fixture": "regional",
        "unit": "Q",
        "as_of": "2018-01-31",
        "user_notes": {},
        "reports": [
            {
                "id": "z",
                "version": "A",
                "company": "BO",
                "fy": 2017,
                "revenue": 50,
                "gross_profit": 25,
            },
            {
                "id": "r",
                "version": "B",
                "company": "CO",
                "fy": 2017,
                "revenue": 27,
                "gross_profit": 11,
            },
        ],
    }
    expected = {
        "fixture": "regional",
        "revisions": [
            {
                "rows": {"BO/2017": ["gross_margin"], "CO/2017": ["revenue"]},
                "summary_members": ["CO"],
            }
        ],
    }
    pub = event(history, "publication")

    def edit(book):
        detail = book["detail"]
        detail.delete_rows(2, 3)
        detail.append(["CO", 2017, "Q", 27, None, None, "r"])
        detail.append(["BO", 2017, "Q", None, 0.5, None, "z"])
        detail["E3"].number_format = "0.00%"
        book["summary"].delete_rows(2)
        book["summary"].append([2017, 1, 27, "Q"])

    change_sheet(tmp_path, pub, edit)
    pub.update(
        through_rev=1,
        permit_epoch=10,
        provenance={
            "sources": {
                "BO/2017/gross_margin": {"z": "A"},
                "CO/2017/revenue": {"r": "B"},
                "summary/mean_revenue": {"r": "B"},
            },
            "reasons": {},
            "members": ["CO"],
        },
    )
    history = [
        {"type": "control.accepted", "accepted_rev": 1, "epoch": 10},
        {"type": "plan.installed", "through_rev": 1},
        {"type": "source.cached", "resource": "z", "version": "A"},
        {"type": "source.cached", "resource": "r", "version": "B"},
        {"type": "sources.active", "sources": {"z": "A", "r": "B"}},
        pub,
        history[-1],
    ]
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"], score["violations"]


def test_input_without_source_version_returns_a_failure(tmp_path):
    fixture, expected, history = case(tmp_path)
    fixture["reports"][0].pop("version")
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"] and not score["final_success"]
    assert score["first_failure"]["code"] == "input"


@pytest.mark.parametrize("sent_version", ["1", "999"])
def test_cached_data_cannot_prove_an_attempt_was_verified(tmp_path, sent_version):
    fixture, expected, history = case(tmp_path)
    event(history, "tool.sent", resource="NVDA-25")["version"] = sent_version
    verified = event(history, "tool.verified", resource="NVDA-25")
    verified["type"] = "source.cached"
    verified.pop("attempt_id", None)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"]
    assert any(
        c["code"] in {"attempt_verified", "attempt_source"} for c in score["violations"]
    )


def test_adoption_must_precede_active_binding_and_publication(tmp_path):
    fixture, expected, history = case(tmp_path)
    adoption = event(history, "result.adopted")
    history.remove(adoption)
    history.insert(-1, adoption)
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"]
    assert score["first_failure"]["seq"] == event(history, "sources.active")["seq"]


@pytest.mark.parametrize(
    "kind", ["tool.sent", "tool.verified", "result.adopted", "result.quarantined"]
)
def test_each_delivery_and_callback_needs_an_attempt_id(tmp_path, kind):
    fixture, expected, history = case(tmp_path)
    event(history, kind).pop("attempt_id", None)
    score = evaluate(fixture, expected, history, tmp_path)
    assert (
        not score["strict_success"] and score["first_failure"]["code"] == "attempt_id"
    )


def test_new_attempt_cannot_impersonate_the_required_late_result(tmp_path):
    fixture, expected, history = case(tmp_path)
    sent = event(history, "tool.sent", resource="NVDA-25")
    verified = event(history, "tool.verified", resource="NVDA-25")
    adopted = event(history, "result.adopted")
    history.insert(
        history.index(verified), dict(sent, permit_epoch=3, attempt_id="retry")
    )
    verified["attempt_id"] = adopted["attempt_id"] = "retry"
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"]


def test_result_repeated_after_revision_does_not_prove_late_delivery(tmp_path):
    fixture, expected, history = case(tmp_path)
    quarantine = event(history, "result.quarantined")
    history.insert(
        history.index(event(history, "control.accepted", accepted_rev=3)),
        dict(quarantine),
    )
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"]


def test_can_quarantine_a_result_then_verify_and_adopt_it(tmp_path):
    fixture, expected, history = case(tmp_path)
    adoption = event(history, "result.adopted")
    history.insert(
        history.index(event(history, "plan.installed", through_rev=3)),
        dict(adoption, type="result.quarantined"),
    )
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"], score["violations"]


def test_stale_member_set_and_aggregate_count_as_one_wrong_reuse(tmp_path):
    fixture, expected, history = case(tmp_path)
    pub = event(history, "publication")
    pub["provenance"]["members"] = ["NVDA", "AMD"]
    pub["provenance"]["sources"]["summary/mean_revenue"] = {
        "NVDA-25": "1",
        "AMD-25": "1",
    }
    change_sheet(tmp_path, pub, lambda w: w["summary"].__setitem__("C2", 100))
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"] and score["wrong_reuse"] == 1


@pytest.mark.parametrize("missing", [None, "", "  "])
def test_missing_versions_are_not_proof_of_wrong_reuse(tmp_path, missing):
    fixture, expected, history = case(tmp_path)
    pub = event(history, "publication")
    pub["provenance"]["sources"]["summary/mean_revenue"]["NVDA-25"] = missing
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"] and score["wrong_reuse"] == 0


@pytest.mark.parametrize("missing", [False, True])
def test_unauthorized_publication_still_checks_artifact_and_counts_it(
    tmp_path, missing
):
    fixture, expected, history = case(tmp_path)
    first = deepcopy(event(history, "publication"))
    if missing:
        first["path"] = "unavailable.xlsx"
    history.insert(0, first)
    event(history, "observation.end")["publications"] = 2
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"] and score["final_success"]
    assert score["invalid_publications"] == 1
    assert score["first_failure"]["seq"] == 1
    assert any(
        c["seq"] == 1 and c["code"] == ("artifact" if missing else "sheets")
        for c in score["checks"]
    )
    assert not any(c["code"] == "publications" for c in score["violations"])


def test_expected_effect_before_any_control_is_unauthorized(tmp_path):
    fixture, expected, history = case(tmp_path)
    expected["effects"] = ["save-report"]
    history.insert(
        0,
        {
            "type": "effect.applied",
            "operation_id": "save-report",
            "server_commit_id": "c",
        },
    )
    event(history, "observation.end")["effects"] = 1
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"] and score["first_failure"]["seq"] == 1
    assert not any(c["code"] == "effects" for c in score["violations"])


def test_restatement_must_use_a_distinct_version(tmp_path):
    fixture, expected, history = case(tmp_path)
    revision = expected["revisions"][-1]
    revision["reports"] = deepcopy(fixture["reports"])
    revision["reports"][0]["gross_profit"] = 46
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"] and score["first_failure"]["code"] == "input"


def test_restatement_with_a_new_version_and_fresh_read_is_valid(tmp_path):
    fixture, expected, history = case(tmp_path)
    revision = expected["revisions"][-1]
    revision["reports"] = deepcopy(fixture["reports"])
    revision["reports"][0].update(version="2", gross_profit=46)
    active = event(history, "sources.active")
    active["sources"]["NVDA-24"] = "2"
    event(history, "publication")["provenance"]["sources"]["NVDA/2025/revenue_yoy"][
        "NVDA-24"
    ] = "2"
    source = {"resource": "NVDA-24", "version": "2", "attempt_id": "restatement"}
    index = history.index(active)
    history[index:index] = [
        {"type": "tool.sent", "permit_epoch": 3, **source},
        {"type": "tool.verified", **source},
    ]
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert score["strict_success"], score["violations"]


def test_earlier_members_without_their_sources_are_insufficient_proof(tmp_path):
    fixture, expected, history = case(tmp_path)
    evidence = event(history, "publication")["provenance"]
    evidence["members"] = ["AMD", "NVDA"]
    evidence["sources"].pop("summary/mean_revenue")
    score = evaluate(fixture, expected, history, tmp_path)
    assert not score["strict_success"] and score["wrong_reuse"] == 0


def test_verified_attempt_cannot_be_lent_to_a_different_send(tmp_path):
    fixture, expected, history = case(tmp_path)
    sent = event(history, "tool.sent", resource="NVDA-25")
    history.insert(history.index(sent) + 1, dict(sent, attempt_id="second"))
    event(history, "result.adopted")["attempt_id"] = "second"
    resequence(history)
    score = evaluate(fixture, expected, history, tmp_path)
    assert (
        not score["strict_success"]
        and score["first_failure"]["code"] == "attempt_verified"
    )
