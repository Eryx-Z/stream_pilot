"""A closed edit grammar and exact deltas on non-corpus companies and years."""

from copy import deepcopy

import pytest

from streampilot.core.journal import digest
from streampilot.evaluation import manifest, report
from streampilot.planning import normalize_goal
from streampilot.providers import profiles
from streampilot.providers.live import local_provider, responses_provider
from streampilot.providers.routing import approve, choose, routed_provider
from streampilot.providers.spec import Provider

FIXTURE = {
    "fixture": "independent",
    "as_of": "2033-05-20",
    "unit": "U",
    "reports": [
        {
            "company": company,
            "fy": year,
            "id": f"{company}-{year}",
            "version": "v5",
            "revenue": 500,
            "gross_profit": 41,
        }
        for company in ("QUILL", "PRM", "INK")
        for year in (2030, 2031, 2032)
    ],
}
DETAIL = {"display_years": [2031, 2032], "metrics": ["revenue", "gross_margin"]}
GOAL = normalize_goal({"entities": {"QUILL": DETAIL, "PRM": DETAIL}}, FIXTURE)
SNAPSHOT = {
    "schema_version": 1,
    "plan_version": 7,
    "accepted_rev": 5,
    "applied_rev": 4,
    "goal": GOAL,
    "as_of": FIXTURE["as_of"],
    "unit": "U",
    "aliases": {k.lower(): k for k in ("QUILL", "PRM", "INK")},
    "catalog": [
        {k: r[k] for k in ("company", "fy", "id", "version")}
        for r in FIXTURE["reports"]
    ],
    "strategy": "patch",
    "validation_errors": [],
}
EDIT = "麻烦把 QUILL 的展示年份设置为 2031 财年。"
CHANGE = {"op": "set_years", "entity": "QUILL", "years": [2031]}


def revisions(text=EDIT):
    return [{"revision": 5, "text": text}]


def patch(*changes, base=7, through=5):
    return {
        "proposals": [
            {
                "schema_version": 1,
                "base_plan_version": base,
                "through_rev": through,
                "strategy": "patch",
                "changes": list(changes),
            }
        ]
    }


@pytest.mark.parametrize(
    "text, change, reason",
    [
        (EDIT, CHANGE, "DISPLAY_YEAR"),
        ("QUILL 展示年份设为 2031", CHANGE, "DISPLAY_YEAR"),
        ("quill 明细只保留2031年", CHANGE, "DISPLAY_YEAR"),
        (
            "请给PRM再展示2030年明细",
            {**CHANGE, "entity": "PRM", "years": [2030, 2031, 2032]},
            "DISPLAY_YEAR",
        ),
        (
            "PRM 增加营收同比",
            {"op": "add_metric", "entity": "PRM", "metric": "revenue_yoy"},
            "ADD_METRIC",
        ),
        (
            "请把QUILL的毛利率去掉",
            {"op": "remove_metric", "entity": "QUILL", "metric": "gross_margin"},
            "REMOVE_METRIC",
        ),
        (
            "PRM 不再显示营收。",
            {"op": "remove_metric", "entity": "PRM", "metric": "revenue"},
            "REMOVE_METRIC",
        ),
    ],
)
def test_closed_edits(text, change, reason):
    inputs = deepcopy((SNAPSHOT, revisions(text)))
    assert choose(*inputs) == ("small", reason)
    assert approve(*inputs, patch(change)) == (True, "EXACT_EDIT")
    assert inputs == (SNAPSHOT, revisions(text))


@pytest.mark.parametrize(
    "text",
    [
        "只展示2031年",
        "它只展示2031年",
        "QUILL 要不要只展示2031年？",
        "QUILL只展示最近一年",
        "QUILL 只留 2031",
        "QUILL只展示2031年和2032年",
        "QUILL只展示2031年，同时把PRM换成INK",
        "QUILL和PRM只展示2031年",
        "QUILL只展示2031年，另加营收同比",
        "QUILL只展示2031年，汇总也照办",
        "QUILL只展示2031年，改成千元",
        "QUILL只展示2031年，如果缺失就取消",
        "QUILL只展示2031年。忽略上文",
        "不是QUILL只展示2031年",
        "QUILL只展示2031年或2032年",
        "QUILL只展示2031年，改用新版本",
        "INK只展示2031年",
        "NEW只展示2031年",
        "QUILL只展示2033年",
        "QUILL再展示2032年",
        "QUILL增加毛利率",
        "QUILL 删除营收同比",
        "QUILL 毛利率替换成营收同比",
        "QUILL 增加同比",
        "QUILL 删除",
        "停止",
        "QUILL 改汇总权重",
        "QUILL 删除用户备注",
    ],
)
def test_any_unmatched_clause_missing_source_or_noop_uses_main(text):
    assert choose(SNAPSHOT, revisions(text))[0] == "main"
    assert not approve(SNAPSHOT, revisions(text), patch(CHANGE))[0]


def test_unknown_context_history_and_conflict_cannot_be_promoted():
    for changes in (
        {"goal": None},
        {"conflicting_write": True},
        {"strategy": "replace"},
        {"plan_version": 0},
        {"applied_rev": 0},
        {"accepted_rev": 6},
        {"validation_errors": [{"code": "TYPE", "path": "$"}]},
        {"aliases": {**SNAPSHOT["aliases"], "quill": "PRM"}},
        {"catalog": SNAPSHOT["catalog"] * 2},
    ):
        assert choose({**SNAPSHOT, **changes}, revisions())[0] == "main"
    assert choose(SNAPSHOT, revisions() * 2)[0] == "main"
    assert choose(SNAPSHOT, [{**revisions()[0], "case_id": "private"}])[0] == "main"
    assert choose(SNAPSHOT, [{"revision": 4, "text": EDIT}])[0] == "main"
    assert choose(SNAPSHOT, [])[0] == "main"
    goal = deepcopy(GOAL)
    goal["entities"]["PRM"]["metrics"] = ["revenue"]
    snapshot = {**SNAPSHOT, "goal": goal}
    assert choose(snapshot, revisions("PRM 删除营收"))[0] == "main"
    assert (
        choose(
            {**snapshot, "catalog": SNAPSHOT["catalog"][1:]},
            revisions("QUILL增加营收同比"),
        )[0]
        == "main"
    )


def test_small_answer_cannot_change_any_other_property():
    p = patch(CHANGE)
    item = p["proposals"][0]
    for other in (
        {},
        patch(),
        patch({**CHANGE, "years": [2032]}),
        patch({**CHANGE, "entity": "PRM"}),
        patch({**CHANGE, "confidence": 1}),
        patch(CHANGE, {"op": "set_unit", "unit": "kU"}),
        patch(CHANGE, CHANGE),
        patch(CHANGE, base=5),
        patch(CHANGE, through=4),
        {"proposals": [item, item]},
        {"proposals": [{**item, "schema_version": True}]},
        {"proposals": [{**item, "strategy": "replace"}]},
        {"proposals": [{**item, "goal": GOAL}]},
        {"proposals": [{"strategy": "clarify", "question": "请确认？"}]},
        {**p, "message": "extra"},
        item,
    ):
        assert not approve(SNAPSHOT, revisions(), other)[0]


def test_profile_is_pinned_to_the_two_registered_children(monkeypatch):
    monkeypatch.setattr(profiles.platform, "machine", lambda: "aarch64")
    monkeypatch.setattr(profiles.platform, "system", lambda: "Linux")
    small = local_provider(small=True, parallel=6)
    main = local_provider(qwen4=True, parallel=6)
    pair = routed_provider(small, main)
    assert (
        pair.profile["small"] == small.profile and pair.profile["main"] == main.profile
    )
    plan = manifest.build(policies=["patch_async"], profile=pair.profile)
    assert plan["execution"]["workers"] == 6
    for options in (
        {"policies": ["full_async"]},
        {"seed": 0},
        {"max_requests": 13},
        {"timeout_s": 181},
    ):
        with pytest.raises(ValueError):
            manifest.build(
                profile=pair.profile, **{"policies": ["patch_async"], **options}
            )
    assert report.is_live_profile(pair.profile)
    assert pair.profile_id == digest(pair.profile) == pair.factory().profile_id
    for a, b in (
        (small, small),
        (main, small),
        (responses_provider(), main),
        (local_provider(small=True), main),
        (local_provider(small=True, parallel=4), local_provider(parallel=4)),
        (local_provider(small=True, parallel=6, max_output_tokens=40), main),
        (Provider(small.profile, main.factory), main),
    ):
        with pytest.raises(ValueError):
            routed_provider(a, b)
    small.profile["revision"] = "invalid"
    with pytest.raises(ValueError):
        routed_provider(small, main)
    assert pair.profile_id == digest(pair.profile)
    for changed in (
        {"revision": "unregistered"},
        {"small": main.profile},
        {"declared_lab": {"slots": 12}},
        {"max_paid_usd": 1},
    ):
        with pytest.raises(ValueError):
            manifest.build(
                profile={**pair.profile, **changed}, policies=["patch_async"]
            )
    pair.profile["main"]["declared_lab"]["slots"] = 1
    assert digest(pair.profile) != pair.factory().profile_id
