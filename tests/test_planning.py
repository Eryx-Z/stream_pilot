"""Public model boundary and plan installation against the real coordinator."""

import json
from copy import deepcopy
from pathlib import Path

import pytest

from streampilot.core import Coordinator
from streampilot.planning import (
    Clarification,
    ProposalError,
    compile_plan,
    normalize_goal,
    observation,
    parse_proposal,
    proposal_schema,
    read_eligible,
    validate_graph,
)


@pytest.fixture
def fixture():
    return json.loads(Path("eval/fixtures/report-switch-01.json").read_text())


def proposal(through=1, version=0, strategy="replace", **fields):
    return {
        "schema_version": 1,
        "base_plan_version": version,
        "through_rev": through,
        "strategy": strategy,
        **fields,
    }


@pytest.mark.parametrize(
    "body",
    [
        '{"changes":[{"op":"remove_entity"}',
        '{"strategy":1,"strategy":2}',
        '{"x":NaN}',
        '{"x":Infinity}',
        "null",
        "[]",
        "invalid{}",
        "{} {}",
        b"\xff",
        '{"question":"\\ud800"}',
    ],
)
def test_t14_incomplete_or_non_json_never_becomes_a_request(body):
    with pytest.raises(ProposalError) as error:
        parse_proposal(body)
    assert error.value.as_dict()["path"] == "$"
    assert error.value.code == "INVALID_JSON"


def test_parse_preserves_order_and_returns_an_isolated_value():
    body = proposal(
        strategy="patch",
        changes=[
            {"op": "remove_entity", "entity": "AMD"},
            {
                "op": "add_entity",
                "entity": "AMD",
                "years": [2025],
                "metrics": ["revenue"],
            },
        ],
    )
    result = parse_proposal(body)
    body["changes"].clear()
    assert [c["op"] for c in result["changes"]] == ["remove_entity", "add_entity"]
    assert parse_proposal(json.dumps(result)) == result


def entity(*years, metrics=("revenue", "gross_margin")):
    return {"display_years": list(years), "metrics": list(metrics)}


def test_normalizes_registered_symbols_sets_and_immutable_defaults(fixture):

    fixture["reports"].append(
        {"id": "x-21", "company": "Q.X", "fy": 2021, "revenue": 0, "gross_profit": 0}
    )
    goal = normalize_goal(
        {
            "entities": [
                {"entity": " q.x ", **entity(2021)},
                {
                    "entity": "英伟达",
                    **entity(2025, 2024, metrics=["gross_margin", "revenue"]),
                },
            ]
        },
        fixture,
    )
    assert goal == {
        "entities": {"NVDA": entity(2024, 2025), "Q.X": entity(2021)},
        "summary": {"metric": "mean_revenue", "fy": None, "members": None},
        "as_of": "2026-03-01",
        "unit": "U",
        "user_owned_fields": ["note"],
    }
    assert observation(fixture)["resource_versions"]["x-21"] == "1"
    assert normalize_goal(goal, fixture) == goal


@pytest.mark.parametrize(
    "override",
    [
        {"entities": {"AMD": entity(True)}},
        {"entities": {"AMD": entity(2025, 2025)}},
        {"entities": {"AMD": entity(2025, metrics=["revenue", "revenue"])}},
        {"entities": {"AMD": entity(2025, metrics=["sql"])}},
        {"entities": {"AMD": entity(2025, metrics=[])}},
        {"entities": {"AMD": {**entity(2025), "generation": 4}}},
        {"entities": {"n/a": entity(2025)}},
        {"entities": {"NVDA": entity(2025), "nvda": entity(2024)}},
        {"entities": []},
        {"entities": {}},
        {"summary": {"members": []}},
        {"summary": {"members": ["NVDA", "nvda"]}},
        {"summary": {"members": ["AMD"]}},
        {"summary": {"metric": "sum"}},
        {"summary": {"fy": "latest"}},
        {"unit": "USD"},
        {"as_of": "2030-01-01"},
        {"user_owned_fields": []},
        {"path": "/tmp/workbook"},
        {"read_set": {}},
    ],
)
def test_domain_constraints_include_user_fields_and_unit_registry(fixture, override):

    with pytest.raises(ProposalError) as error:
        normalize_goal({"entities": {"NVDA": entity(2025)}, **override}, fixture)
    assert error.value.path.startswith("$.goal")


def create(c, fixture):

    return c.create(
        {
            "client_event_id": "u1",
            "goal_text": "整理营收和同比",
            "policy": "full_async",
            "fixture_id": "public",
        },
        observation=observation(fixture),
    )["run_id"]


def index(plan):
    return {n["node_id"]: n for n in plan["nodes"]}


def test_t04_plans_hidden_previous_year_but_one_display_row(tmp_path, fixture):

    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        s = c.planning_snapshot(run)
        request = proposal(
            goal={"entities": {"NVDA": entity(2025, metrics=["revenue_yoy"])}}
        )
        plan = compile_plan(s, json.dumps(request), fixture)
        graph = index(plan)
        assert graph["yoy/NVDA/2025"]["read_set"] == {"NVDA-24": "1", "NVDA-25": "1"}
        assert set(graph["yoy/NVDA/2025"]["deps"]) == {
            "parse/NVDA/2024",
            "parse/NVDA/2025",
        }
        assert graph["mean_latest"]["read_set"] == {"NVDA-25": "1"}
        assert plan["metadata"]["dependency_added"] == [
            {"node_id": "yoy/NVDA/2025", "dependency": "parse/NVDA/2024"}
        ]
        assert graph["publish"]["write_set"] == ["head"]
        assert graph["publish"]["read_set"] == {"NVDA-24": "1", "NVDA-25": "1"}
        assert set(graph["render"]["deps"]) == {"mean_latest", "yoy/NVDA/2025"}
        assert c.install(s, **plan)["type"] == "plan.installed"
        assert c.snapshot(run)["goal"]["entities"]["NVDA"]["display_years"] == [2025]


def revise(c, run, revision, **kwargs):
    c.submit(
        run,
        {
            "client_event_id": f"u{revision}",
            "kind": "revise",
            "text": f"修订 {revision}",
        },
        **kwargs,
    )
    return c.planning_snapshot(run)


def install(c, s, body, fixture):

    plan = compile_plan(s, body, fixture)
    assert c.install(s, **plan)["type"] == "plan.installed"
    return plan


def test_section_five_patch_with_reordered_inheritance_and_null(tmp_path, fixture):

    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        install(
            c,
            c.planning_snapshot(run),
            proposal(goal={"entities": {"NVDA": entity(2024, 2025)}}),
            fixture,
        )
        install(
            c,
            revise(c, run, 2),
            proposal(
                2,
                1,
                "patch",
                changes=[
                    {
                        "op": "add_entity",
                        "entity": "AMD",
                        "years": [2024, 2025],
                        "metrics": ["revenue", "gross_margin"],
                    },
                ],
            ),
            fixture,
        )
        plan = install(
            c,
            revise(c, run, 3),
            proposal(
                3,
                2,
                "patch",
                changes=[
                    {
                        "op": "replace_entity",
                        "from": "AMD",
                        "to": "Intel",
                        "inherit": ["metrics", "display_years"],
                    },
                    {"op": "set_years", "entity": "NVDA", "years": [2025]},
                    {"op": "add_metric", "entity": "NVDA", "metric": "revenue_yoy"},
                ],
                question=None,
            ),
            fixture,
        )
        assert plan["goal"]["entities"] == {
            "NVDA": entity(2025, metrics=["revenue", "gross_margin", "revenue_yoy"]),
            "INTC": entity(2024, 2025),
        }
        assert set(index(plan)["publish"]["read_set"]) == {
            "NVDA-24",
            "NVDA-25",
            "INTC-24",
            "INTC-25",
        }


def test_t14_strict_strategy_version_and_fields_preserve_the_freeze(tmp_path, fixture):

    initial = proposal(goal={"entities": {"AMD": entity(2025)}})
    add = {"op": "add_entity", "entity": "AMD", "years": [2025], "metrics": ["revenue"]}
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        s = c.planning_snapshot(run)
        for bad in [
            {"schema_version": True},
            {"through_rev": 2},
            {"base_plan_version": False},
            {"strategy": []},
            {"strategy": "automatic"},
            {"goal": None},
            {"question": "哪个年度？"},
            {"changes": []},
            {"epoch": 100},
            {"request_id": "abc"},
            {"read_set": []},
            {"sql": "SELECT 1"},
        ]:
            with pytest.raises(ProposalError):
                compile_plan(s, {**initial, **bad}, fixture)
        for changes in [
            [{"op": "run", "code": "print(1)"}],
            [add | {"sql": "SELECT 1"}],
            [add | {"permission": "read"}],
            [add | {"entity": "../secret"}],
            [add] * 33,
            [add, add],
            [{"op": "remove_entity", "entity": "AMD"}],
            [
                add,
                {
                    "op": "replace_entity",
                    "from": "AMD",
                    "to": "INTC",
                    "inherit": ["metrics", "metrics"],
                },
            ],
        ]:
            with pytest.raises(ProposalError):
                compile_plan(s, proposal(strategy="patch", changes=changes), fixture)
        for question in (
            "",
            None,
            "SELECT * FROM users",
            "/etc/passwd",
            "<script>attack()</script>",
        ):
            with pytest.raises(ProposalError):
                compile_plan(
                    s, proposal(strategy="clarify", question=question), fixture
                )
        with pytest.raises(ProposalError):
            compile_plan(s, initial, fixture, strategy="patch")
        with pytest.raises(Clarification) as ask:
            compile_plan(
                s,
                proposal(strategy="clarify", question="请选择公司。", goal=None),
                fixture,
            )
        assert ask.value.question == "请选择公司。"
        assert c.snapshot(run)["dispatch_frozen"] and not c.snapshot(run)["nodes"]
        assert all(e["type"] != "tool.sent" for e in c.events(run))


def test_t13_coalesced_delete_add_uses_history_for_both_strategies(tmp_path, fixture):

    both = {"entities": {"NVDA": entity(2025), "AMD": entity(2025)}}
    first = proposal(goal=both)
    drop = {"op": "remove_entity", "entity": "AMD"}
    add = {
        "op": "add_entity",
        "entity": "AMD",
        "years": [2025],
        "metrics": ["gross_margin", "revenue"],
    }
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        before = install(c, c.planning_snapshot(run), first, fixture)
        sent = []
        attempt = c.dispatch(c.issue(run, "fetch/AMD/2025"), sent.append)["attempt_id"]
        old = revise(c, run, 2)
        combined = revise(c, run, 3)
        patch = {
            "proposals": [
                proposal(2, 1, "patch", changes=[drop]),
                proposal(3, 1, "patch", changes=[add]),
            ]
        }
        full = {
            "proposals": [
                proposal(2, 1, goal={"entities": {"NVDA": entity(2025)}}),
                proposal(3, 1, goal=both),
            ]
        }
        for invalid in [
            full["proposals"][-1],
            {"proposals": list(reversed(full["proposals"]))},
            {"proposals": [*patch["proposals"], {}]},
        ]:
            with pytest.raises(ProposalError):
                compile_plan(combined, invalid, fixture)
        assert (
            compile_plan(old, proposal(2, 1, "patch", changes=[drop, add]), fixture)[
                "nodes"
            ]
            != before["nodes"]
        )
        new = compile_plan(combined, patch, fixture, strategy="patch")
        assert new == compile_plan(combined, full, fixture, strategy="replace")
        assert new["goal"] == before["goal"]
        for identity, node in index(new).items():
            prior = index(before)[identity]
            if "NVDA" in identity:
                assert node == prior
            else:
                assert node["generation"] > prior["generation"]
        assert read_eligible(index(before)["fetch/AMD/2025"], sent[0])
        assert not read_eligible(index(new)["fetch/AMD/2025"], sent[0])
        assert c.install(combined, **new)["type"] == "plan.installed"
        body = next(r for r in fixture["reports"] if r["id"] == "AMD-25")
        c.verified(run, attempt, body)
        assert c.complete(run, attempt, body)["type"] == "result.quarantined"
        assert not c.snapshot(run)["bindings"]
        assert (
            c.install(old, **compile_plan(old, patch["proposals"][0], fixture))[
                "reason"
            ]
            == "STALE_PLAN"
        )


def test_t05_registered_deletion_readdition_and_noop(tmp_path, fixture):

    initial = proposal(goal={"entities": {"NVDA": entity(2025), "AMD": entity(2025)}})
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        before = install(c, c.planning_snapshot(run), initial, fixture)
        same = install(
            c,
            revise(c, run, 2),
            proposal(
                2,
                1,
                "patch",
                changes=[
                    {"op": "add_metric", "entity": "AMD", "metric": "revenue"},
                    {"op": "set_years", "entity": "NVDA", "years": [2025]},
                ],
            ),
            fixture,
        )
        assert same["nodes"] == before["nodes"]
        dropped = install(
            c,
            revise(c, run, 3),
            proposal(3, 2, "patch", changes=[{"op": "remove_entity", "entity": "AMD"}]),
            fixture,
        )
        restored = install(
            c,
            revise(c, run, 4),
            dict(initial, through_rev=4, base_plan_version=3),
            fixture,
        )
        assert index(dropped)["mean_latest"]["read_set"] == {"NVDA-25": "1"}
        assert index(restored)["fetch/AMD/2025"]["generation"] == 2
        assert index(restored)["margin/NVDA/2025"] == index(before)["margin/NVDA/2025"]
        assert index(restored)["mean_latest"]["generation"] == 3


def test_later_patch_inherits_fields_from_uninstalled_revision(tmp_path, fixture):

    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        install(
            c,
            c.planning_snapshot(run),
            proposal(goal={"entities": {"NVDA": entity(2025)}}),
            fixture,
        )
        revise(c, run, 2)
        s = revise(c, run, 3)
        combined = {
            "proposals": [
                proposal(
                    2,
                    1,
                    "patch",
                    changes=[
                        {
                            "op": "add_entity",
                            "entity": "AMD",
                            "years": [2025],
                            "metrics": ["revenue"],
                        },
                        {"op": "set_summary", "summary": {"members": ["NVDA"]}},
                        {"op": "set_unit", "unit": "kU"},
                    ],
                ),
                proposal(
                    3,
                    1,
                    "patch",
                    changes=[
                        {"op": "set_years", "entity": "AMD", "years": [2024]},
                        {"op": "add_metric", "entity": "AMD", "metric": "gross_margin"},
                        {"op": "remove_metric", "entity": "AMD", "metric": "revenue"},
                        {"op": "set_unit", "unit": "U"},
                    ],
                ),
            ]
        }
        plan = compile_plan(s, combined, fixture)
        assert plan["goal"]["unit"] == "U"
        assert plan["goal"]["entities"]["AMD"] == entity(2024, metrics=["gross_margin"])
        assert set(index(plan)["publish"]["read_set"]) == {"NVDA-25", "AMD-24"}
        assert plan["goal"]["summary"]["members"] == ["NVDA"]


def test_t06_permission_note_and_restatement_dependencies(tmp_path, fixture):

    required = proposal(
        goal={
            "entities": {
                "NVDA": entity(2025, metrics=["revenue", "revenue_yoy"]),
                "AMD": entity(2025),
            }
        }
    )
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        before = install(c, c.planning_snapshot(run), required, fixture)

        def changed(plan):
            return {k for k, v in index(plan).items() if v != index(before)[k]}

        denied = revise(
            c,
            run,
            2,
            observation=observation(fixture, grants={"AMD-25": "1", "NVDA-25": "1"}),
        )
        noop = proposal(2, 1, "patch", changes=[])
        with pytest.raises(ProposalError, match="权限"):
            compile_plan(denied, noop, fixture)
        observe = observation(fixture)
        observe["grants"]["AMD-25"] = "2"
        c.observe(denied, observe)
        plan = compile_plan(c.planning_snapshot(run), noop, fixture)
        assert changed(plan) == {
            "fetch/AMD/2025",
            "parse/AMD/2025",
            "margin/AMD/2025",
            "revenue/AMD/2025",
            "mean_latest",
            "render",
            "publish",
        }
        fixture["user_notes"] = {"NVDA/2025": "用户手改"}
        c.observe(c.snapshot(run), observation(fixture, notes_etag="2"))
        new = c.planning_snapshot(run)
        assert changed(compile_plan(new, noop, fixture)) == {"render", "publish"}
        fixture["reports"][0]["gross_profit"] = 49
        with pytest.raises(ProposalError):
            compile_plan(new, noop, fixture)
        c.observe(new, observation(fixture, notes_etag="2"))
        with pytest.raises(ProposalError) as err:
            compile_plan(c.planning_snapshot(run), noop, fixture)
        assert err.value.code == "MUTABLE_SOURCE"
        fixture["reports"][0]["version"] = "2"
        c.observe(c.snapshot(run), observation(fixture, notes_etag="2"))
        plan = install(c, c.planning_snapshot(run), noop, fixture)
        assert changed(plan) == {
            "fetch/NVDA/2024",
            "parse/NVDA/2024",
            "yoy/NVDA/2025",
            "render",
            "publish",
        }
        assert index(plan)["yoy/NVDA/2025"]["read_set"] == {
            "NVDA-24": "2",
            "NVDA-25": "1",
        }


def test_t14_rejects_invalid_topology_unsafe_writers_missing_sources_and_excess(
    tmp_path, fixture
):

    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        s = c.planning_snapshot(run)
        plan = compile_plan(
            s,
            proposal(goal={"entities": {"NVDA": entity(2025), "AMD": entity(2024)}}),
            fixture,
        )
        for expected, node, fields in [
            ("CYCLE", "parse/NVDA/2025", {"deps": ["render"]}),
            ("DANGLING", "parse/NVDA/2025", {"deps": ["unknown"]}),
            ("UNDECLARED_READ", "mean_latest", {"read_set": {"NVDA-25": "1"}}),
            ("UNDECLARED_READ", "fetch/NVDA/2025", {"read_set": {"AMD-25": "1"}}),
            ("WRITE_DENIED", "render", {"write_set": ["note"]}),
            ("UNKNOWN_TOOL", "fetch/NVDA/2025", {"tool": "open_url"}),
        ]:
            bad = deepcopy(plan)
            index(bad)[node].update(fields)
            with pytest.raises(ProposalError) as err:
                validate_graph(bad["nodes"])
            assert err.value.code == expected
        bad = deepcopy(plan["nodes"])
        bad.append({**bad[-1], "node_id": "second"})
        with pytest.raises(ProposalError) as err:
            validate_graph(bad)
        assert err.value.code == "WRITE_CONFLICT"
        with pytest.raises(ProposalError):
            validate_graph(plan["nodes"][::-1])
        with pytest.raises(ProposalError):
            compile_plan(
                s,
                proposal(
                    goal={"entities": {"AMD": entity(2024, metrics=["revenue_yoy"])}}
                ),
                fixture,
            )
        for y in range(1980, 2010):
            fixture["reports"].append(
                {
                    "id": f"Z-{y}",
                    "company": "Z",
                    "fy": y,
                    "revenue": 1,
                    "gross_profit": 1,
                }
            )

        c.observe(s, observation(fixture))
        with pytest.raises(ProposalError) as err:
            compile_plan(
                c.planning_snapshot(run),
                proposal(
                    goal={
                        "entities": {
                            "Z": entity(
                                *range(1981, 2010),
                                metrics=["revenue", "gross_margin", "revenue_yoy"],
                            )
                        }
                    }
                ),
                fixture,
            )
        assert err.value.code == "GRAPH_LIMIT"


def test_model_schema_is_closed_compact_and_strategy_specific(tmp_path, fixture):

    def closed(schema):
        if schema.get("type") == "object":
            assert schema["additionalProperties"] is False
            assert set(schema["required"]) == set(schema["properties"])
            for child in schema["properties"].values():
                closed(child)
        for branch in schema.get("anyOf", []):
            closed(branch)
        if "items" in schema:
            closed(schema["items"])

    for strategy in ("replace", "patch"):
        schema = proposal_schema(strategy)
        assert schema["type"] == "object" and "anyOf" not in schema
        assert len(json.dumps(schema, separators=(",", ":"))) < 6000
        closed(schema)
        branches = schema["properties"]["proposals"]["items"]["anyOf"]
        assert {v["properties"]["strategy"]["enum"][0] for v in branches} == {
            strategy,
            "clarify",
        }
    wire = {
        "proposals": [
            proposal(
                goal={
                    "entities": [{"entity": "NVDA", **entity(2025)}],
                    "summary": {"metric": "mean_revenue", "members": None, "fy": None},
                    "unit": "U",
                }
            )
        ]
    }
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        s = c.planning_snapshot(run)
        full = compile_plan(s, json.dumps(wire), fixture, strategy="replace")
        assert full == compile_plan(
            s, proposal(goal={"entities": {"NVDA": entity(2025)}}), fixture
        )
        with pytest.raises(ProposalError):
            compile_plan(s, wire, fixture, strategy="patch")


def test_invalidation_reasons_and_history_are_durable(tmp_path, fixture):

    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        base = install(
            c,
            c.planning_snapshot(run),
            proposal(goal={"entities": {"AMD": entity(2025), "NVDA": entity(2025)}}),
            fixture,
        )
        fixture["reports"][3]["version"] = "restated"
        fixture["user_notes"]["NVDA/2025"] = "修订后的备注"
        updated = observation(fixture, notes_etag="2")
        s = revise(c, run, 2, observation=updated)
        result = install(c, s, proposal(2, 1, "patch", changes=[]), fixture)
        reasons = {
            event["node_id"]: event["reason"]
            for event in result["metadata"]["invalidations"]
        }
        assert reasons["fetch/AMD/2025"] == "RESOURCE_CHANGED"
        assert reasons["mean_latest"] == "RESOURCE_CHANGED"
        assert "fetch/NVDA/2025" not in reasons
        assert result["metadata"]["generations"]["fetch/AMD/2025"] == 2
        index(base)["parse/AMD/2025"]["input_hash"] = "0" * 64
        with pytest.raises(ProposalError, match="指纹"):
            validate_graph(base["nodes"])
        fixture["user_notes"]["NVDA/2025"] = "同版本冲突"
        state = revise(c, run, 3, observation=observation(fixture, notes_etag="2"))
        with pytest.raises(ProposalError) as err:
            compile_plan(state, proposal(3, 2, "patch", changes=[]), fixture)
        assert err.value.code == "MUTABLE_NOTES"


def test_sealed_directory_needs_no_amounts_and_denied_data_are_opaque(
    tmp_path, fixture
):
    only = {"NVDA-25": "read-1"}
    request = proposal(goal={"entities": {"NVDA": entity(2025)}})
    masked = deepcopy(fixture)
    for record in masked["reports"]:
        record.pop("gross_profit")
        record.pop("revenue")
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        observed = observation(fixture, grants=only)
        c.observe(c.snapshot(run), observed)
        s = c.planning_snapshot(run)
        visible = compile_plan(s, request, masked)
        assert visible == compile_plan(s, request, fixture)
        assert set(index(visible)["publish"]["read_set"]) == {"NVDA-25"}
        opaque = deepcopy(fixture)
        for r in opaque["reports"]:
            if r["id"] not in only:
                r["gross_profit"] = object()  # even hashing the value would fail
        assert compile_plan(s, request, opaque) == visible
        assert observation(opaque, grants=only) == observed
        with pytest.raises(ProposalError, match="权限"):
            compile_plan(s, proposal(goal={"entities": {"AMD": entity(2025)}}), masked)
        for missing in ({}, None):
            incomplete = deepcopy(observed)
            if missing is None:
                incomplete.pop("source_digests")
            else:
                incomplete["source_digests"] = missing
            c.observe(c.snapshot(run), incomplete)
            with pytest.raises(ProposalError):
                compile_plan(c.planning_snapshot(run), request, masked)


@pytest.mark.parametrize("wire", ["mapping", "array", "patch"])
def test_empty_intermediate_target_revokes_all_identities_but_is_never_installed(
    tmp_path, fixture, wire
):
    single = {"entities": {"NVDA": entity(2025)}}
    if wire == "patch":
        withdrawal = proposal(
            2, 1, "patch", changes=[{"op": "remove_entity", "entity": "NVDA"}]
        )
        redo = proposal(
            3,
            1,
            "patch",
            changes=[
                {
                    "op": "add_entity",
                    "entity": "NVDA",
                    "years": [2025],
                    "metrics": ["revenue", "gross_margin"],
                }
            ],
        )
    else:
        withdrawal = proposal(2, 1, goal={"entities": [] if wire == "array" else {}})
        redo = proposal(3, 1, goal=single)
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        initial = install(c, c.planning_snapshot(run), proposal(goal=single), fixture)
        pending = c.dispatch(c.issue(run, "fetch/NVDA/2025"), lambda envelope: None)[
            "attempt_id"
        ]
        raw = fixture["reports"][1]
        c.verified(run, pending, raw)
        alone = revise(c, run, 2)
        with pytest.raises(ProposalError):
            compile_plan(alone, withdrawal, fixture)
        assert c.snapshot(run)["dispatch_frozen"]
        combined = revise(c, run, 3)
        result = install(c, combined, {"proposals": [withdrawal, redo]}, fixture)
        assert result["goal"] == initial["goal"]
        assert all(n["generation"] == 2 for n in result["nodes"])
        assert c.complete(run, pending, raw)["type"] == "result.quarantined"
        assert not c.snapshot(run)["bindings"]
        assert [
            e["through_rev"] for e in c.events(run) if e["type"] == "plan.installed"
        ] == [1, 3]


def test_one_current_clarification_is_independent_of_wrapping(tmp_path, fixture):
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        install(
            c,
            c.planning_snapshot(run),
            proposal(goal={"entities": {"AMD": entity(2025)}}),
            fixture,
        )
        revise(c, run, 2)
        s = revise(c, run, 3)
        ask = proposal(3, 1, "clarify", question="请问要选择哪个财年？")
        for body in (ask, {"proposals": [ask]}):
            with pytest.raises(Clarification) as question:
                compile_plan(s, body, fixture, strategy="patch")
            assert question.value.question == ask["question"]
        early = {**ask, "through_rev": 2}
        for batch in (
            [early, {}],
            [early, ask],
            [proposal(2, 1, "patch", changes=[]), ask],
            [early],
        ):
            with pytest.raises(ProposalError):
                compile_plan(s, {"proposals": batch}, fixture)
        assert (
            c.snapshot(run)["applied_rev"] == 1 and c.snapshot(run)["dispatch_frozen"]
        )


def test_question_must_be_a_single_plain_language_prompt(tmp_path, fixture):
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        s = c.planning_snapshot(run)
        for text in (
            "Which year should I select?",
            "Please select a company.",
            "Please select one from the following years.",
            "Should I use U or kU?",
            "本报告要用 U 还是 kU？",
            "请选择年度。",
            "请确认统计口径",
        ):
            body = proposal(strategy="clarify", question=text)
            with pytest.raises(Clarification) as question:
                compile_plan(s, body, fixture)
            assert question.value.question == text
        for text in (
            "TRUNCATE TABLE reports",
            "TRUNCATE TABLE reports?",
            "请确认 TRUNCATE TABLE reports？",
            "请确认TRUNCATE TABLE reports？",
            "ALTER TABLE data ADD gross_profit",
            "SELECT fy FROM accounts",
            "哪个财年？哪个单位？",
            "What unit? DROP TABLE reports",
            "run.py",
            "执行 import os",
        ):
            with pytest.raises(ProposalError):
                compile_plan(s, proposal(strategy="clarify", question=text), fixture)


def test_omitted_authorized_report_cannot_change_the_common_year(tmp_path, fixture):
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        s = c.planning_snapshot(run)
        incomplete = {
            **fixture,
            "reports": [r for r in fixture["reports"] if r["id"] != "NVDA-25"],
        }
        with pytest.raises(ProposalError) as err:
            compile_plan(
                s, proposal(goal={"entities": {"NVDA": entity(2024)}}), incomplete
            )
        assert err.value.code == "RESOURCE_CHANGED"


@pytest.mark.parametrize("masked", [False, True])
@pytest.mark.parametrize(
    "missing",
    [
        ("directory", "digest"),
        ("directory", "version"),
        ("directory", "version", "digest"),
        ("directory", "digest", "no_acl"),
        ("version",),
        ("digest",),
    ],
)
def test_latest_period_cannot_disappear_with_partial_observation(
    tmp_path, fixture, masked, missing
):
    grants = {"NVDA-24": "1", "NVDA-25": "1"}
    obs = observation(fixture, grants=grants if "no_acl" not in missing else None)
    current = deepcopy(fixture)
    if "digest" in missing:
        del obs["source_digests"]["NVDA-25"]
    if "version" in missing:
        del obs["resource_versions"]["NVDA-25"]
    if "no_acl" in missing:
        del obs["grants"]
    if "directory" in missing:
        current["reports"] = [r for r in current["reports"] if r["id"] != "NVDA-25"]
    if masked:
        for row in current["reports"]:
            del row["revenue"], row["gross_profit"]
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        c.observe(c.snapshot(run), obs)
        s = c.planning_snapshot(run)
        with pytest.raises(ProposalError) as err:
            compile_plan(
                s, proposal(goal={"entities": {"NVDA": entity(2024)}}), current
            )
        assert err.value.code == "RESOURCE_CHANGED"
        assert c.snapshot(run)["dispatch_frozen"]


def test_environment_never_trims_authorization_to_an_incomplete_directory(fixture):
    fixture["reports"] = [r for r in fixture["reports"] if r["id"] != "NVDA-25"]
    with pytest.raises(ProposalError, match="目录"):
        observation(fixture, grants={"NVDA-24": "1", "NVDA-25": "1"})


@pytest.mark.parametrize(
    "text",
    [
        "Should I select NVDA from the listed companies?",
        "Which company should we select from these three?",
        "请确认营业收入（单位为 kU）？",
        "Do you need revenue (in kU) or margin?",
    ],
)
def test_business_question_allows_selection_and_parenthetical_units(
    tmp_path, fixture, text
):
    with Coordinator(tmp_path) as c:
        s = c.planning_snapshot(create(c, fixture))
        with pytest.raises(Clarification) as ask:
            compile_plan(s, proposal(strategy="clarify", question=text), fixture)
        assert ask.value.question == text


@pytest.mark.parametrize(
    "text",
    [
        "请确认 SELECT revenue, gross_profit FROM reports？",
        "请问select revenue,gross_profit,fy from reports where fy=2025？",
        "Can you run select revenue, fy from reports?",
        "Should I use SELECT revenue, gross_profit FROM reports ORDER BY fy?",
        "请问 print(1) 可以吗？",
        "请确认 os.system(1)？",
    ],
)
def test_business_question_cannot_embed_queries_or_function_calls(
    tmp_path, fixture, text
):
    with Coordinator(tmp_path) as c:
        s = c.planning_snapshot(create(c, fixture))
        with pytest.raises(ProposalError) as err:
            compile_plan(s, proposal(strategy="clarify", question=text), fixture)
        assert err.value.code == "INVALID_QUESTION"


def test_explicit_grants_must_be_backed_by_an_independent_digest_table(
    tmp_path, fixture
):
    obs = observation(fixture, grants={"NVDA-24": "1", "NVDA-25": "1"})
    del obs["source_digests"]
    with Coordinator(tmp_path) as c:
        run = create(c, fixture)
        c.observe(c.snapshot(run), obs)
        with pytest.raises(ProposalError) as err:
            compile_plan(
                c.planning_snapshot(run),
                proposal(goal={"entities": {"NVDA": entity(2024)}}),
                fixture,
            )
        assert err.value.code == "RESOURCE_CHANGED"


def test_catalog_uses_its_own_aliases_and_rejects_ambiguity(fixture):
    row = fixture["reports"][0]
    row["company"] = "LAB"
    fixture["aliases"] = {"LAB": ["另一个名字"], "not-listed": ["未登记"]}

    def resolve(name):
        return normalize_goal({"entities": {name: entity(row["fy"])}}, fixture)[
            "entities"
        ]

    assert resolve("另一个名字") == resolve("lab")
    for name in ("未登记", "英伟达"):
        with pytest.raises(ProposalError) as exc:
            resolve(name)
        assert exc.value.code == "UNKNOWN_ENTITY"
    fixture["aliases"]["LAB"].append(" amd ")
    with pytest.raises(ProposalError) as exc:
        resolve("lab")
    assert exc.value.code == "AMBIGUOUS_ENTITY"
