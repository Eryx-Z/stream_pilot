"""Real read/compute attempts, private XLSX verification and coordinator publication."""

import json
from copy import deepcopy
from decimal import Decimal
from io import BytesIO
from pathlib import Path

import pytest
from openpyxl import load_workbook

from streampilot.core import Coordinator
from streampilot.core.journal import digest
from streampilot.execution.tools import execute_node, prepare_draft
from streampilot.planning import ProposalError, compile_plan, observation


@pytest.fixture
def fixture():
    return json.loads(Path("eval/fixtures/report-switch-01.json").read_text())


def run_goal(c, fixture, entities, **goal):
    run = c.create(
        {
            "client_event_id": "u1",
            "goal_text": "整理财报",
            "fixture_id": "demo",
            "policy": "patch_async",
        },
        observation=observation(fixture),
    )["run_id"]
    s = c.planning_snapshot(run)
    request = {
        "schema_version": 1,
        "strategy": "replace",
        "base_plan_version": 0,
        "through_rev": 1,
        "goal": {"entities": entities, **goal},
    }
    assert c.install(s, **compile_plan(s, request, fixture))["type"] == "plan.installed"
    return run


def execute(c, run, fixture):

    state = c.snapshot(run)
    for node in state["nodes"]:
        key = node["node_id"]
        state = c.snapshot(run)
        if key in state["bindings"] or key == "publish":
            continue
        permit = c.issue(run, key)
        sent = []
        event = c.dispatch(permit, sent.append)
        attempt = event["attempt_id"]
        value = execute_node(node, state["bindings"], fixture, permit=sent[0])
        if node["effect_class"] == "read":
            assert c.verified(run, attempt, value)["type"] == "tool.verified"
        assert c.complete(run, attempt, value)["decision"] == "adopted"
    return c.snapshot(run)


def detail(*years, metrics=("revenue", "gross_margin", "revenue_yoy")):
    return {"display_years": list(years), "metrics": list(metrics)}


def test_section_two_computes_json_results_and_exact_provenance(tmp_path, fixture):
    with Coordinator(tmp_path) as c:
        run = run_goal(
            c,
            fixture,
            {
                "NVDA": detail(2025),
                "INTC": detail(2024, 2025, metrics=["revenue", "gross_margin"]),
            },
        )
        state = execute(c, run, fixture)
        value = state["bindings"]["render"]["value"]
        assert value["summary"] == {
            "fy": 2025,
            "unit": "U",
            "company_count": 2,
            "mean_revenue": "105",
        }
        assert value["rows"]["NVDA/2025"] == {
            "company": "NVDA",
            "fy": 2025,
            "unit": "U",
            "revenue": "120",
            "gross_margin": "0.5",
            "revenue_yoy": "0.2",
            "source_id": "NVDA-25",
            "note": "保留我的备注",
        }
        assert set(value["rows"]) == {"NVDA/2025", "INTC/2024", "INTC/2025"}
        assert value["provenance"] == {
            "members": ["INTC", "NVDA"],
            "reasons": {},
            "sources": {
                "NVDA/2025/revenue": {"NVDA-25": "1"},
                "NVDA/2025/gross_margin": {"NVDA-25": "1"},
                "NVDA/2025/revenue_yoy": {"NVDA-24": "1", "NVDA-25": "1"},
                "INTC/2024/revenue": {"INTC-24": "1"},
                "INTC/2024/gross_margin": {"INTC-24": "1"},
                "INTC/2025/revenue": {"INTC-25": "1"},
                "INTC/2025/gross_margin": {"INTC-25": "1"},
                "summary/mean_revenue": {"INTC-25": "1", "NVDA-25": "1"},
            },
        }
        assert not c.publications(run)


@pytest.mark.parametrize(
    "note",
    [
        "甲\r\n乙\r丙",
        "保留原备注\n二次复核",
        "=1+2",
        "#N/A",
        "<b> & 用户数据 </b>",
        " @客户\t表 ",
    ],
)
def test_private_xlsx_readback_and_presentation(tmp_path, fixture, note):

    fixture["user_notes"]["NVDA/2025"] = note
    with Coordinator(tmp_path) as c:
        run = run_goal(c, fixture, {"NVDA": detail(2025)})
        state = execute(c, run, fixture)
        permit = c.issue(run, "publish")
        d = prepare_draft(state, fixture)
        assert d.verify(d.content) and not d.verify(d.content + b"changed")
        assert prepare_draft(state, fixture).content == d.content
        workbook = load_workbook(BytesIO(d.content), data_only=False)
        assert workbook.sheetnames == ["detail", "summary"]
        sheet = workbook["detail"]
        assert list(sheet.values) == [
            (
                "company",
                "fy",
                "unit",
                "revenue",
                "gross_margin",
                "revenue_yoy",
                "source_id",
                "note",
            ),
            ("NVDA", 2025, "U", 120, 0.5, 0.2, "NVDA-25", note),
        ]
        assert list(workbook["summary"].values) == [
            ("fy", "company_count", "mean_revenue", "unit"),
            (2025, 1, 120, "U"),
        ]
        assert sheet["H2"].data_type == "s" and sheet["H2"].alignment.wrap_text
        assert sheet["E2"].number_format == sheet["F2"].number_format == "0.00%"
        for ws in workbook:
            assert ws.freeze_panes == "A2" and ws.auto_filter.ref
            assert (
                ws.sheet_properties.pageSetUpPr.fitToPage
                and ws.page_setup.fitToWidth == 1
            )
            assert all(
                c.data_type not in {"f", "e"} and c.hyperlink is None
                for row in ws
                for c in row
            )
            assert ws["A1"].font.bold and ws["A1"].fill.fill_type == "solid"
        provenance = d.provenance
        provenance["members"].clear()
        assert d.provenance["members"] == ["NVDA"]
        proof = c.stage(permit, d.content, d.provenance, verify=d.verify)
        assert not c.publications(run)
        publication = c.publish(permit, proof)
        assert c.read_published(run, publication["head_id"]) == d.content


def test_t18_cross_company_years_and_units_do_not_scale_ratios(tmp_path, fixture):

    fixture["reports"][0].update(revenue="0.0", gross_profit="0")
    fixture["reports"][1].update(revenue="123.125", gross_profit="-24.625")
    fixture["reports"][3].update(revenue="0", gross_profit="0")
    fixture["reports"].pop()  # latest common FY of NVDA and INTC is now 2024
    with Coordinator(tmp_path) as c:
        run = run_goal(
            c,
            fixture,
            {
                "NVDA": detail(2025),
                "INTC": detail(2024, metrics=["gross_margin"]),
                "AMD": detail(2025),
            },
            summary={"members": ["INTC", "NVDA"]},
        )
        prior = execute(c, run, fixture)
        assert prior["bindings"]["mean_latest"]["value"]["value"] == "37.5"
        c.submit(run, {"client_event_id": "u2", "kind": "revise", "text": "单位用千 U"})
        s = c.planning_snapshot(run)
        goal = {
            "schema_version": 1,
            "strategy": "patch",
            "base_plan_version": 1,
            "through_rev": 2,
            "changes": [{"op": "set_unit", "unit": "kU"}],
        }
        assert (
            c.install(s, **compile_plan(s, goal, fixture))["type"] == "plan.installed"
        )
        reused = c.snapshot(run)["bindings"]
        assert {k for k in prior["bindings"] if k not in reused} == {
            "mean_latest",
            "render",
            "revenue/NVDA/2025",
            "revenue/AMD/2025",
        }
        current = execute(c, run, fixture)
        draft = prepare_draft(current, fixture)
        assert draft.verify(draft.content)
        workbook = load_workbook(BytesIO(draft.content))
        rows = {r[0]: r for r in list(workbook["detail"].values)[1:]}
        assert rows["NVDA"][2:6] == ("kU", 0.123125, -0.2, None)
        assert rows["AMD"][3:6] == (0, None, -1)
        assert rows["INTC"][3:6] == (None, 0.4, None)
        summary = list(workbook["summary"].values)[1]
        assert summary[:2] == (2024, 2) and Decimal(str(summary[2])) == Decimal(
            "0.0375"
        )
        assert draft.provenance["reasons"] == {
            "AMD/2025/gross_margin": "ZERO_DENOMINATOR",
            "NVDA/2025/revenue_yoy": "ZERO_DENOMINATOR",
        }
        assert "INTC/2024/revenue" not in draft.provenance["sources"]
        assert draft.provenance["sources"]["summary/mean_revenue"] == {
            "NVDA-24": "1",
            "INTC-24": "1",
        }


def test_summary_only_period_and_same_amount_restatement_require_new_evidence(
    tmp_path, fixture
):

    with Coordinator(tmp_path) as c:
        run = run_goal(
            c,
            fixture,
            {
                "NVDA": detail(2025, metrics=["revenue_yoy"]),
                "AMD": detail(2025, metrics=["gross_margin"]),
            },
            summary={"members": ["NVDA", "AMD"], "fy": 2024},
        )
        first = execute(c, run, fixture)
        old = prepare_draft(first, fixture)
        fixture["reports"][0].update(version="2", gross_profit=46)
        c.observe(first, observation(fixture))
        request = c.planning_snapshot(run)
        candidate = compile_plan(
            request,
            {
                "schema_version": 1,
                "base_plan_version": 1,
                "through_rev": 1,
                "strategy": "patch",
                "changes": [],
            },
            fixture,
        )
        assert c.install(request, **candidate)["type"] == "plan.installed"
        active = c.snapshot(run)["bindings"]
        assert set(first["bindings"]) - set(active) == {
            "fetch/NVDA/2024",
            "parse/NVDA/2024",
            "yoy/NVDA/2025",
            "mean_latest",
            "render",
        }
        next_state = execute(c, run, fixture)
        new = prepare_draft(next_state, fixture)
        assert old.content == new.content
        assert new.provenance["sources"]["NVDA/2025/revenue_yoy"] == {
            "NVDA-25": "1",
            "NVDA-24": "2",
        }
        assert new.provenance["sources"]["summary/mean_revenue"] == {
            "NVDA-24": "2",
            "AMD-24": "1",
        }
        assert (
            next_state["bindings"]["render"]["value"]["summary"]["mean_revenue"] == "82"
        )


def test_tool_rejects_undeclared_reads_and_permit_mismatch(tmp_path, fixture):

    with Coordinator(tmp_path) as c:
        run = run_goal(c, fixture, {"NVDA": detail(2025)})
        state = execute(c, run, fixture)
        graph = {n["node_id"]: n for n in state["nodes"]}
        read = graph["fetch/NVDA/2025"]
        yoy = graph["yoy/NVDA/2025"]
        with pytest.raises(ProposalError):
            execute_node(
                dict(yoy, read_set={"NVDA-25": "1"}), state["bindings"], fixture
            )
        with pytest.raises(ProposalError):
            execute_node(graph["publish"], state["bindings"], fixture)
        with pytest.raises(ProposalError):
            execute_node(dict(read, resource="AMD-25"), {}, fixture)
        with pytest.raises(ProposalError):
            execute_node(
                {**read, "deps": ["parse/NVDA/2024"]}, state["bindings"], fixture
            )
        with pytest.raises(ProposalError):
            execute_node(yoy, state["bindings"], fixture, permit={"inputs": {}})
        for field in ("rows", "provenance"):
            stale = deepcopy(state)
            result = stale["bindings"]["render"]
            result["value"][field] = {}
            result["digest"] = digest(result["value"])
            with pytest.raises(ProposalError):
                prepare_draft(stale, fixture)
        wrong = deepcopy(state)
        wrong["bindings"]["parse/NVDA/2024"]["value"]["revenue"] = "0"
        with pytest.raises(ProposalError):
            execute_node(yoy, wrong["bindings"], fixture)
        fixture["reports"][1]["version"] = "2"
        with pytest.raises(ProposalError):
            execute_node(read, {}, fixture)
        with pytest.raises(ProposalError):
            prepare_draft(state, fixture)


def test_draft_verifies_bound_data_with_only_the_public_directory(tmp_path, fixture):

    with Coordinator(tmp_path) as c:
        run = run_goal(c, fixture, {"NVDA": detail(2025)})
        state = execute(c, run, fixture)
        permit = c.issue(run, "publish")
        catalogue = {
            "as_of": fixture["as_of"],
            "unit": fixture["unit"],
            "reports": [
                {k: v for k, v in row.items() if k not in {"gross_profit", "revenue"}}
                for row in fixture["reports"]
            ],
        }
        draft = prepare_draft(state, catalogue, permit=permit)
        assert draft.verify(draft.content)
        assert draft.provenance["members"] == ["NVDA"]
        for override in (
            {"epoch": 0},
            {"inputs": {}},
            {"notes_etag": "old"},
            {"run_id": "other"},
        ):
            with pytest.raises(ProposalError):
                prepare_draft(state, fixture, permit={**permit, **override})


def test_draft_rejects_source_content_changed_without_version(tmp_path, fixture):
    with Coordinator(tmp_path) as c:
        run = run_goal(c, fixture, {"NVDA": detail(2025)})
        state = execute(c, run, fixture)
        permit = c.issue(run, "publish")
        for key in ["revenue", "gross_profit"]:
            changed = deepcopy(fixture)
            changed["reports"][1][key] = 444
            with pytest.raises(ProposalError) as error:
                prepare_draft(state, changed, permit=permit)
            assert error.value.code == "RESOURCE_CHANGED"
        assert not c.publications(run)
        assert prepare_draft(state, fixture, permit=permit).verify(
            prepare_draft(state, fixture).content
        )
