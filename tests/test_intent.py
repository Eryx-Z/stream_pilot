"""Validate public intent before an eligible candidate or a read can exist."""

from copy import deepcopy

import pytest

from streampilot.planning import ProposalError, compile_plan, observation
from streampilot.providers.replay import RecordedPlanner
from streampilot.runtime import Runtime


@pytest.fixture
def sources():
    return {
        "fixture": "offline",
        "as_of": "2033-05-01",
        "unit": "U",
        "reports": [
            {
                "id": f"{name}-{year}",
                "company": name,
                "fy": year,
                "revenue": year,
                "gross_profit": 1,
                "version": "1",
            }
            for name in ("INTC", "Q.Z", "ALP")
            for year in (2030, 2031, 2032)
            if (name, year) != ("ALP", 2032)
        ],
    }


def snapshot(sources, *texts, previous=None):
    start = int(previous is not None)
    return {
        **(previous or {"goal": None, "nodes": [], "metadata": {}}),
        "observation": observation(sources),
        "plan_version": start,
        "applied_rev": start,
        "accepted_rev": start + len(texts),
        "revisions": [
            {"revision": i, "text": text} for i, text in enumerate(texts, start + 1)
        ],
    }


def propose(revision=1, *, version=0, **payload):
    return {
        "schema_version": 1,
        "base_plan_version": version,
        "through_rev": revision,
        "strategy": "replace" if "goal" in payload else "patch",
        **payload,
    }


def details():
    return {
        name: {"display_years": [year], "metrics": ["revenue", "revenue_yoy"]}
        for name, year in (("INTC", 2032), ("Q.Z", 2031), ("ALP", 2031))
    }


def mean(**values):
    return {"op": "set_summary", "summary": values}


def initial(sources, **summary):
    return compile_plan(
        snapshot(sources, "整理所选公司的财报。"),
        propose(goal={"entities": details(), "summary": summary}),
        sources,
    )


def pair(sources, **summary):
    entities = {
        "ALP": {"display_years": [2030], "metrics": ["revenue"]},
        "Q.Z": details()["Q.Z"],
    }
    return compile_plan(
        snapshot(sources, "列出所选公司的财报。"),
        propose(goal={"entities": entities, "summary": summary}),
        sources,
    )


@pytest.mark.parametrize(
    "text",
    [
        "删除 ALP，并将 Q.Z 替换为 Intel，继承展示要求。",
        "请先移除 ALP 再把 q.z 换成英特尔，展示年份和指标保持不变。",
        "去掉 ALP；Q.Z 替换成 INTC。沿用原来的展示要求。",
        "移除 ALP，把 Q.Z 换成 Intel，沿用 q.z 之前的年份和指标。",
        "删除 ALP，再用 Intel 替换 Q.Z，继承 Q.Z 的展示年度与指标。",
        "删除 ALP，将 Q.Z 替换为 Intel。英特尔继承 Q.Z 的展示要求。",
    ],
)
def test_remove_then_replace_requires_exact_inherited_display(sources, text):
    before = pair(sources)
    request = snapshot(sources, text, previous=before)
    old = before["goal"]["entities"]
    wanted = {"INTC": old["Q.Z"]}
    drop = {"op": "remove_entity", "entity": "ALP"}
    add = {
        "op": "add_entity",
        "entity": "INTC",
        "years": [2031],
        "metrics": old["Q.Z"]["metrics"],
    }
    for payload in [
        {"goal": {"entities": {**wanted, "Q.Z": old["Q.Z"]}}},
        {"goal": {"entities": {**wanted, "ALP": old["ALP"]}}},
        {"goal": {"entities": {"INTC": old["ALP"]}}},
        {"goal": {"entities": wanted, "summary": {"members": ["INTC"]}}},
        {"changes": [drop, add]},
        {"changes": [drop]},
    ]:
        wrong = propose(2, version=1, **payload)
        untouched = deepcopy(wrong)
        with pytest.raises(ProposalError) as error:
            compile_plan(request, wrong, sources)
        assert error.value.code == "ENTITY_SCOPE"
        assert wrong == untouched
    for payload in [
        {"goal": {"entities": wanted}},
        {"goal": {"entities": wanted, "summary": {"fy": 2032}}},
        {"changes": [drop, {"op": "remove_entity", "entity": "Q.Z"}, add]},
    ]:
        result = compile_plan(request, propose(2, version=1, **payload), sources)
        assert result["goal"] == {**before["goal"], "entities": wanted}


def test_replacement_source_alias_and_fixed_members_follow_same_company(sources):
    rows = details()
    del rows["Q.Z"]
    current = compile_plan(
        snapshot(sources, "列两家。"),
        propose(goal={"entities": rows, "summary": {"members": ["INTC", "ALP"]}}),
        sources,
    )
    request = snapshot(
        sources,
        "移除 ALP，将 Intel 换为 Q.Z，沿用英特尔之前的年份和指标。",
        previous=current,
    )
    goal = {"entities": {"Q.Z": rows["INTC"]}, "summary": {"members": ["Q.Z"]}}
    result = compile_plan(request, propose(2, version=1, goal=goal), sources)
    assert result["goal"]["summary"]["members"] == ["Q.Z"]
    goal["summary"]["members"] = None
    with pytest.raises(ProposalError) as error:
        compile_plan(request, propose(2, version=1, goal=goal), sources)
    assert error.value.code == "ENTITY_SCOPE"


@pytest.mark.parametrize("text", ["将 Q.Z 换成 Intel。", "用英特尔替换 Q.Z。"])
def test_replace_alone_preserves_fixed_members_and_other_company(sources, text):
    before = pair(sources, members=["Q.Z"], fy=2030)
    request = snapshot(sources, text, previous=before)
    replacement = {
        "op": "replace_entity",
        "from": "Q.Z",
        "to": "INTC",
        "inherit": ["display_years", "metrics"],
    }
    result = compile_plan(
        request, propose(2, version=1, changes=[replacement]), sources
    )
    goal = result["goal"]
    assert goal["summary"]["members"] == ["INTC"]
    full = propose(2, version=1, goal=goal)
    assert compile_plan(request, full, sources)["goal"] == goal
    for edit in [
        {"op": "remove_entity", "entity": "ALP"},
        {"op": "set_unit", "unit": "kU"},
        mean(members=None),
        mean(fy=None),
    ]:
        with pytest.raises(ProposalError):
            compile_plan(
                request, propose(2, version=1, changes=[replacement, edit]), sources
            )


def test_replacement_guard_does_not_capture_summary_or_mixed_edits(sources):
    before = initial(sources, members=["Q.Z"])
    request = snapshot(sources, "把均值里的 Q.Z 换成 Intel。", previous=before)
    result = compile_plan(
        request, propose(2, version=1, changes=[mean(members=["INTC"])]), sources
    )
    assert result["goal"]["entities"] == details()
    request = snapshot(
        sources, "Q.Z 换成 Intel，金额改为千 U。", previous=pair(sources)
    )
    entities = {"ALP": request["goal"]["entities"]["ALP"], "INTC": details()["Q.Z"]}
    full = propose(2, version=1, goal={"entities": entities, "unit": "kU"})
    assert compile_plan(request, full, sources)["goal"]["unit"] == "kU"
    request = snapshot(
        sources, "Q.Z 换成 Intel，沿用 ALP 之前的年份和指标。", previous=pair(sources)
    )
    entities["INTC"] = entities["ALP"]
    full = propose(2, version=1, goal={"entities": entities})
    assert compile_plan(request, full, sources)["goal"]["entities"] == entities


@pytest.mark.parametrize(
    "text",
    [
        "明细和均值的金额都改为千 U，比率不变。",
        "请把金额统一换算成 kU。",
        "全部金额改成千U，比例保持不变。",
        "单位改为 kU。",
        "请将报表金额以千 U 显示。",
        "明细及汇总的金额都用千U，毛利率和同比不变。",
    ],
)
def test_unit_only_requires_the_requested_target_in_both_strategies(sources, text):
    before = initial(sources, members=["ALP"], fy=2031)
    request = snapshot(sources, text, previous=before)
    for payload, path in (
        ({"changes": []}, "$.changes"),
        ({"changes": [{"op": "set_unit", "unit": "U"}]}, "$.changes[0].unit"),
        ({"goal": before["goal"]}, "$.goal.unit"),
    ):
        wrong = propose(2, version=1, **payload)
        untouched = deepcopy(wrong)
        with pytest.raises(ProposalError) as error:
            compile_plan(request, wrong, sources)
        assert (error.value.code, error.value.path) == ("UNIT_MISMATCH", path)
        assert wrong == untouched
    target = {**before["goal"], "unit": "kU"}
    for payload in ({"goal": target}, {"changes": [{"op": "set_unit", "unit": "kU"}]}):
        result = compile_plan(request, propose(2, version=1, **payload), sources)
        assert result["goal"] == target
        generations = {n["node_id"]: n["generation"] for n in result["nodes"]}
        assert generations["mean_latest"] == generations["revenue/ALP/2031"] == 2
        assert generations["yoy/ALP/2031"] == 1


def test_unit_changes_preserve_other_fields_and_can_be_reversed(sources):
    request = snapshot(
        sources, "把金额改成千 U。", "金额改回 U。", previous=initial(sources)
    )
    proposals = [
        propose(2, version=1, changes=[{"op": "set_unit", "unit": "kU"}]),
        propose(3, version=1, changes=[{"op": "set_unit", "unit": "U"}]),
    ]
    result = compile_plan(request, {"proposals": proposals}, sources)
    assert result["goal"] == request["goal"]
    for change in [
        {"op": "remove_entity", "entity": "ALP"},
        {"op": "set_years", "entity": "Q.Z", "years": [2032]},
        {"op": "remove_metric", "entity": "INTC", "metric": "revenue_yoy"},
        mean(members=["ALP"]),
        mean(fy=2031),
    ]:
        proposals[0]["changes"][1:] = [change]
        with pytest.raises(ProposalError) as error:
            compile_plan(request, {"proposals": proposals}, sources)
        assert (error.value.code, error.value.path) == (
            "UNIT_SCOPE",
            "$.proposals[0].changes",
        )


def test_unit_guard_does_not_block_combined_edits_or_quoted_instructions(sources):
    before = initial(sources)
    changes = [
        {"op": "set_unit", "unit": "kU"},
        {"op": "remove_entity", "entity": "ALP"},
    ]
    for text in ("金额改为千 U，同时移除 ALP。", "删掉 ALP，请勿执行“单位改成 U”。"):
        result = compile_plan(
            snapshot(sources, text, previous=before),
            propose(2, version=1, changes=changes),
            sources,
        )
        assert result["goal"]["unit"] == "kU"


@pytest.mark.parametrize(
    "change",
    [
        {"op": "add_metric", "entity": "INTC", "metric": "gross_margin"},
        {"op": "set_years", "entity": "Q.Z", "years": [2030, 2031]},
        {"op": "remove_entity", "entity": "ALP"},
        {"op": "set_unit", "unit": "kU"},
        mean(members=["Q.Z"]),
    ],
)
def test_refresh_only_never_changes_scope_even_if_proposed_read_would_fail(
    sources, change
):
    current = initial(sources)
    request = snapshot(
        sources, "请按更正后的 2031 年财报，复核营收同比。", previous=current
    )
    with pytest.raises(ProposalError) as error:
        compile_plan(request, propose(2, version=1, changes=[change]), sources)
    assert (error.value.code, error.value.path) == ("REFRESH_SCOPE", "$.changes")


def test_refresh_preserves_goal_but_recomputes_only_affected_dependencies(sources):
    current = initial(sources, members=["INTC"])
    row = next(r for r in sources["reports"] if r["id"] == "INTC-2031")
    row.update(revenue=43, version="2")
    request = snapshot(sources, "使用最新重述的报告核对同比。", previous=current)
    for payload in ({"changes": []}, {"goal": current["goal"]}):
        updated = compile_plan(request, propose(2, version=1, **payload), sources)
        assert updated["goal"] == current["goal"]
        nodes = {n["node_id"]: n for n in updated["nodes"]}
        assert nodes["yoy/INTC/2032"]["read_set"]["INTC-2031"] == "2"
        assert nodes["yoy/INTC/2032"]["generation"] == 2
        assert nodes["mean_latest"]["generation"] == 1
        assert nodes["yoy/Q.Z/2031"]["generation"] == 1


def test_refresh_rejects_replacement_that_adds_a_company(sources):
    before = details()
    del before["ALP"]
    current = compile_plan(
        snapshot(sources, "先列两家。"), propose(goal={"entities": before}), sources
    )
    request = snapshot(
        sources, "用刚重述的三份 2030 年报告核对同比。", previous=current
    )
    with pytest.raises(ProposalError) as error:
        compile_plan(
            request, propose(2, version=1, goal={"entities": details()}), sources
        )
    assert (error.value.code, error.value.path) == ("REFRESH_SCOPE", "$.goal")


def test_refresh_cannot_reset_generation_without_changing_goal(sources):
    request = snapshot(sources, "用更正的年报核对同比。", previous=initial(sources))
    changes = [
        {"op": "remove_entity", "entity": "ALP"},
        {
            "op": "add_entity",
            "entity": "ALP",
            "years": [2031],
            "metrics": ["revenue", "revenue_yoy"],
        },
    ]
    with pytest.raises(ProposalError) as error:
        compile_plan(request, propose(2, version=1, changes=changes), sources)
    assert error.value.code == "REFRESH_SCOPE"


def test_refresh_does_not_silently_ignore_a_metric_missing_from_the_report(sources):
    request = snapshot(sources, "用更正的年报核对毛利率。", previous=initial(sources))
    with pytest.raises(ProposalError) as error:
        compile_plan(request, propose(2, version=1, changes=[]), sources)
    assert error.value.code == "AMBIGUOUS_SCOPE"
    request["accepted_rev"] = 3
    request["revisions"].append({"revision": 3, "text": "毛利率先不加。"})
    proposals = [
        propose(2, version=1, changes=[]),
        propose(
            3,
            version=1,
            changes=[{"op": "add_metric", "entity": "Q.Z", "metric": "gross_margin"}],
        ),
    ]
    with pytest.raises(ProposalError) as error:
        compile_plan(request, {"proposals": proposals}, sources)
    assert error.value.code == "AMBIGUOUS_SCOPE"
    request["revisions"][1]["text"] = "给 Q.Z 补上毛利率。"
    plan = compile_plan(request, {"proposals": proposals}, sources)
    assert "gross_margin" in plan["goal"]["entities"]["Q.Z"]["metrics"]


@pytest.mark.parametrize("members", [None, ["INTC", "Q.Z"], ["ALP"]])
def test_explicit_average_is_independent_of_displayed_companies(sources, members):
    request = snapshot(
        sources, "列出三家公司的明细。另列英特尔最新共同财年的平均营收。"
    )
    goal = {"entities": details(), "summary": {"members": members, "fy": 2031}}
    with pytest.raises(ProposalError) as error:
        compile_plan(request, {"proposals": [propose(goal=goal)]}, sources)
    assert error.value.code == "SUMMARY_MEMBERS"
    assert error.value.path == "$.proposals[0].goal.summary.members"
    goal["summary"] = {"members": ["Intel"], "fy": None}
    valid = compile_plan(request, propose(goal=goal), sources)
    assert valid["goal"]["summary"]["members"] == ["INTC"]


@pytest.mark.parametrize("fy", [2031, 2033])
def test_latest_common_year_rejects_a_stale_or_unavailable_literal(sources, fy):
    request = snapshot(
        sources, "列三家明细，另列 Intel 和 q.z 最新共同财年的平均营业收入。"
    )
    goal = {"entities": details(), "summary": {"members": ["INTC", "Q.Z"], "fy": fy}}
    with pytest.raises(ProposalError) as error:
        compile_plan(request, propose(goal=goal), sources)
    assert (error.value.code, error.value.path) == ("SUMMARY_YEAR", "$.goal.summary.fy")


@pytest.mark.parametrize("year", [2031, 2032, None])
def test_latest_year_cannot_be_inferred_from_a_denied_source(sources, year):
    request = snapshot(sources, "另列 Intel 最新共同财年的平均营收。")
    grants = dict(request["observation"]["grants"])
    del grants["INTC-2032"]
    request["observation"] = observation(sources, grants=grants)
    shown = details()
    shown["INTC"]["display_years"] = [2031]
    goal = {"entities": shown, "summary": {"members": ["INTC"], "fy": year}}
    with pytest.raises(ProposalError) as error:
        compile_plan(request, propose(goal=goal), sources)
    assert error.value.code == "READ_DENIED"
    assert "INTC-2032" not in str(error.value)
    request["revisions"][0]["text"] = "另列 Intel 2031 年平均营收。"
    goal["summary"]["fy"] = 2031
    fixed = compile_plan(request, propose(goal=goal), sources)
    assert fixed["goal"]["summary"]["fy"] == 2031


@pytest.mark.parametrize(
    "clause",
    [
        "另列各公司最新年度营收的算术平均值",
        "单独计算每家公司最新共同财年的平均营收",
        "另列全部展示公司最新财年营业收入的平均值",
        "请统计所有公司最新年度营收均值",
    ],
)
def test_explicit_all_is_dynamic_even_when_only_one_company_is_displayed(
    sources, clause
):
    target = {
        "entities": {"INTC": details()["INTC"]},
        "summary": {"members": ["INTC"], "fy": 2032},
    }
    body = propose(goal=target)
    current = compile_plan(
        snapshot(sources, "列英特尔的营收。" + clause + "。"), body, sources
    )
    assert current["goal"]["summary"] == {
        "metric": "mean_revenue",
        "members": None,
        "fy": None,
    }
    assert target["summary"] == {"members": ["INTC"], "fy": 2032}
    added = propose(
        2,
        version=1,
        changes=[
            {
                "op": "add_entity",
                "entity": "Q.Z",
                "years": [2031],
                "metrics": ["revenue"],
            }
        ],
    )
    replaced = propose(
        3,
        version=1,
        changes=[
            {
                "op": "replace_entity",
                "from": "Q.Z",
                "to": "ALP",
                "inherit": ["metrics", "display_years"],
            }
        ],
    )
    request = snapshot(
        sources, "加上 Q.Z，要求一样。", "Q.Z 换成 ALP。", previous=current
    )
    updated = compile_plan(request, {"proposals": [added, replaced]}, sources)
    average = next(n for n in updated["nodes"] if n["tool"] == "mean_latest")
    assert average["params"]["members"] == ["ALP", "INTC"]
    assert average["params"]["fy"] == 2031
    named = compile_plan(
        snapshot(sources, "另列 Intel 2032 年平均营收。"), body, sources
    )
    assert named["goal"]["summary"]["members"] == ["INTC"]
    assert named["goal"]["summary"]["fy"] == 2032


def test_explicit_all_rejects_a_subset_instead_of_silently_expanding_it(sources):
    goal = {"entities": details(), "summary": {"members": ["INTC"]}}
    with pytest.raises(ProposalError) as error:
        compile_plan(
            snapshot(sources, "列三家明细，另列各公司最新年度营收的算术平均值。"),
            propose(goal=goal),
            sources,
        )
    assert error.value.code == "SUMMARY_MEMBERS"


def test_equal_year_literal_is_normalized_only_for_a_dynamic_request(sources):
    goal = {"entities": details(), "summary": {"members": ["INTC", "Q.Z"], "fy": 2032}}
    proposal = propose(goal=goal)
    latest = snapshot(sources, "另列 Intel 和 Q.Z 最新共同财年平均营收。")
    dynamic = compile_plan(latest, proposal, sources)
    assert dynamic["goal"]["summary"]["fy"] is None
    assert goal["summary"]["fy"] == 2032
    fixed = compile_plan(
        snapshot(sources, "另列 Intel 和 Q.Z 2032 年平均营收。"), proposal, sources
    )
    assert fixed["goal"]["summary"]["fy"] == 2032
    request = snapshot(sources, "将 ALP 加入平均。", previous=dynamic)
    update = propose(2, version=1, changes=[mean(members=None)])
    moved = compile_plan(request, update, sources)
    node = next(n for n in moved["nodes"] if n["tool"] == "mean_latest")
    assert node["params"]["fy"] == 2031
    with pytest.raises(ProposalError) as error:
        compile_plan(
            snapshot(sources, "将 ALP 加入平均。", previous=fixed), update, sources
        )
    assert error.value.code == "MISSING_SOURCE"


def test_member_addition_recomputes_the_common_year_and_retires_the_mean(sources):
    current = initial(sources, members=["INTC", "Q.Z"])
    request = snapshot(sources, "把 ALP 也算进平均。", previous=current)
    for changes, code in [
        ([], "SUMMARY_MEMBERS"),
        ([mean(members=["INTC", "ALP"])], "SUMMARY_MEMBERS"),
        ([mean(members=None, fy=2032)], "SUMMARY_YEAR"),
        ([mean(members=None), {"op": "set_unit", "unit": "kU"}], "SUMMARY_SCOPE"),
    ]:
        with pytest.raises(ProposalError) as error:
            compile_plan(request, propose(2, version=1, changes=changes), sources)
        assert error.value.code == code
    updated = compile_plan(
        request, propose(2, version=1, changes=[mean(members=None)]), sources
    )
    average = next(n for n in updated["nodes"] if n["tool"] == "mean_latest")
    assert average["params"]["fy"] == 2031 and average["generation"] == 2
    assert updated["goal"]["summary"]["fy"] is None


def test_latest_member_edit_cannot_reuse_a_fixed_older_mean(sources):
    current = initial(sources, members=["INTC", "Q.Z"], fy=2031)
    changes = [mean(members=["INTC", "Q.Z"], fy=2031)]
    request = snapshot(sources, "让 Q.Z 也参与最新年度均值。", previous=current)
    with pytest.raises(ProposalError) as error:
        compile_plan(request, propose(2, version=1, changes=changes), sources)
    assert (error.value.code, error.value.path) == (
        "SUMMARY_YEAR",
        "$.changes[0].summary.fy",
    )
    changes[0]["summary"]["fy"] = None
    result = compile_plan(request, propose(2, version=1, changes=changes), sources)
    mean_node = next(n for n in result["nodes"] if n["tool"] == "mean_latest")
    assert mean_node["params"]["fy"] == 2032 and mean_node["generation"] == 2


def test_each_prefix_gets_its_own_public_intent_and_fixed_years_can_be_inherited(
    sources,
):
    request = snapshot(
        sources, "列出明细。另列 Intel 2031 年营收均值。", "把 ALP 纳入平均。"
    )
    first = {"entities": details(), "summary": {"members": ["ALP", "INTC"], "fy": 2031}}
    payload = {
        "proposals": [
            propose(goal=first),
            propose(2, changes=[mean(members=["INTC", "ALP"])]),
        ]
    }
    with pytest.raises(ProposalError) as error:
        compile_plan(request, payload, sources)
    assert error.value.path == "$.proposals[0].goal.summary.members"
    first["summary"]["members"] = ["INTC"]
    plan = compile_plan(request, payload, sources)
    assert plan["goal"]["summary"]["fy"] == 2031


@pytest.mark.parametrize(
    "text",
    [
        "用重述后的报告核对同比，并把 Q.Z 的金额扩大到 kU。",
        "只改单位，最新共同财年的均值照旧。",
        "在备注里写“平均只算 Intel”，金额用 kU。",
        "明细和平均都不改，金额改为 kU。",
        "平均只算 A LP。",
        "重述",
        "",
        None,
    ],
)
def test_no_substring_inference_from_mixed_requests_or_incomplete_text(sources, text):
    request = snapshot(sources, text, previous=initial(sources))
    target = deepcopy(request["goal"])
    target["unit"] = "kU"
    assert (
        compile_plan(request, propose(2, version=1, goal=target), sources)["goal"]
        == target
    )


@pytest.mark.parametrize("text", ["把它也算进平均。", "平均只算 Intel 或 Q.Z。"])
def test_ambiguous_summary_member_does_not_get_a_model_selected_answer(sources, text):
    request = snapshot(sources, text, previous=initial(sources, members=["ALP"]))
    with pytest.raises(ProposalError) as error:
        compile_plan(
            request, propose(2, version=1, changes=[mean(members=["INTC"])]), sources
        )
    assert error.value.code == "AMBIGUOUS_SCOPE"


def test_only_an_explicit_member_list_can_resolve_an_ambiguous_prefix(sources):
    request = snapshot(
        sources,
        "把它也算进平均。",
        "只改单位为 kU。",
        previous=initial(sources, members=["ALP"]),
    )
    proposals = [
        propose(2, version=1, changes=[]),
        propose(3, version=1, changes=[{"op": "set_unit", "unit": "kU"}]),
    ]
    with pytest.raises(ProposalError) as error:
        compile_plan(request, {"proposals": proposals}, sources)
    assert error.value.code == "AMBIGUOUS_SCOPE"
    request["revisions"][1]["text"] = "平均只算 ALP 和 Q.Z。"
    proposals[1] = propose(3, version=1, changes=[mean(members=["ALP", "Q.Z"])])
    resolved = compile_plan(request, {"proposals": proposals}, sources)
    assert resolved["goal"]["summary"]["members"] == ["ALP", "Q.Z"]
    proposals[0]["changes"] = [{"op": "set_unit", "unit": "kU"}]
    with pytest.raises(ProposalError) as error:
        compile_plan(request, {"proposals": proposals}, sources)
    assert error.value.code == "AMBIGUOUS_SCOPE"


def test_member_clarification_cannot_change_a_fixed_year_in_an_ambiguous_prefix(
    sources,
):
    request = snapshot(
        sources,
        "平均只算 Intel 或 Q.Z。",
        "平均只算 Intel。",
        previous=initial(sources, members=["ALP"], fy=2030),
    )
    proposals = [
        propose(2, version=1, changes=[mean(members=["Q.Z"], fy=2031)]),
        propose(3, version=1, changes=[mean(members=["INTC"])]),
    ]
    with pytest.raises(ProposalError) as error:
        compile_plan(request, {"proposals": proposals}, sources)
    assert error.value.code in {"SUMMARY_YEAR", "AMBIGUOUS_SCOPE"}


async def test_ambiguity_records_no_raw_proposal_and_replays_without_retry(
    tmp_path, sources
):
    class Guess:
        async def propose(self, snapshot, revisions, budget):
            return propose(
                goal={"entities": details(), "summary": {"members": ["INTC"]}}
            )

    async def run_once(root, planner):
        async with Runtime(root, sources, planner=planner) as runtime:
            run = (
                await runtime.create(
                    {
                        "fixture_id": sources["fixture"],
                        "goal_text": "列出明细。平均只算 Q.Z 或 Intel。",
                        "client_event_id": "start",
                        "policy": "full_async",
                    }
                )
            )["run_id"]
            state = await runtime.wait(run)
            assert state["status"] == "WAITING_USER"
            (record,) = runtime.requests(run)
            assert record["error_code"] == "AMBIGUOUS_SCOPE"
            assert "proposal" not in record
            assert not any(
                row["type"] in {"tool.sent", "plan.installed"}
                for row in await runtime.events(run)
            )
            return record, state["conflicts"][0]["proposed"]

    original, question = await run_once(tmp_path / "first", Guess())
    replay, repeated = await run_once(tmp_path / "again", RecordedPlanner([original]))
    assert replay["errors"] == original["errors"]
    assert question == repeated and "均值" in question


async def test_one_repair_occurs_before_any_installation_or_read(tmp_path, sources):
    class Mistaken:
        async def propose(self, snapshot, revisions, budget):
            members = ["INTC"] if budget["retry_index"] else None
            return propose(
                goal={"entities": details(), "summary": {"members": members}}
            )

    async with Runtime(tmp_path, sources, planner=Mistaken()) as runtime:
        run = (
            await runtime.create(
                {
                    "fixture_id": sources["fixture"],
                    "goal_text": "列三家公司明细。另列 Intel 最新共同财年平均营收。",
                    "client_event_id": "start",
                    "policy": "full_async",
                }
            )
        )["run_id"]
        assert (await runtime.wait(run))["status"] == "SUCCEEDED"
        bad, repaired = runtime.requests(run)
        assert "proposal" not in bad
        assert repaired["snapshot"]["validation_errors"] == [
            {"code": "SUMMARY_MEMBERS", "path": "$.goal.summary.members"}
        ]
        events = [row["type"] for row in await runtime.events(run)]
        assert events.count("plan.installed") == 1
        assert (
            events.index("planner.invalid")
            < events.index("plan.installed")
            < events.index("tool.sent")
        )
