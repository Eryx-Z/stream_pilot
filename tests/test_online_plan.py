"""Visible steps in an externally executed workflow."""

import pytest

from streampilot.planning.online import EvidencePlan, Step


def test_callback_releases_only_its_dependents():
    plan = EvidencePlan()
    steps = [Step("a"), Step("b"), Step("c", deps=("b",)), Step("d", deps=("a", "c"))]
    plan.install(steps)
    assert plan.ready == ("a", "b")
    a, b = plan.dispatch("a"), plan.dispatch("b")
    assert plan.pending == {"a", "b"} and not plan.ready
    for key in ("a", "d", "absent"):
        with pytest.raises(ValueError):
            plan.dispatch(key)
    assert plan.accept(b, ["received"])
    assert not plan.accept(b, ["duplicate"])
    assert plan.install(steps) == {}
    assert plan.ready == ("c",) and plan.bound == {"b"}
    assert plan.accept(plan.dispatch("c"), True)
    assert not plan.ready
    assert plan.accept(a, None)
    assert plan.ready == ("d",)


def test_replan_invalidates_descendants_and_rejects_late_callback():
    plan = EvidencePlan()

    def steps(version):
        return [
            Step("independent"),
            Step("observe", read_set={"file": version}),
            Step("verify", deps=("observe",)),
            Step("finish", deps=("verify",)),
        ]

    plan.install(steps("1"))
    for key in ("independent", "observe", "verify"):
        assert plan.accept(plan.dispatch(key), "ok")
    old = plan.dispatch("finish")
    assert plan.install(steps("2")) == {
        "observe": "RESOURCE_CHANGED",
        "verify": "INPUT_CHANGED",
        "finish": "INPUT_CHANGED",
    }
    assert plan.bound == {"independent"} and not plan.pending
    assert plan.ready == ("observe",)
    for key in ("observe", "verify"):
        assert plan.accept(plan.dispatch(key), "ok")
    new = plan.dispatch("finish")
    assert not plan.accept(old, "should stay stale")
    assert plan.pending == {"finish"}
    assert plan.accept(new, "done")


def test_removal_recreation_and_cross_plan_isolation():
    step = Step("read", params={"args": [1]})
    plan, second = EvidencePlan(), EvidencePlan()
    for p in (plan, second):
        p.install([step])
    old = plan.dispatch("read")
    assert plan.install([]) == {"read": "REMOVED"}
    plan.install([step])
    new = plan.dispatch("read")
    assert not plan.accept(old, {})
    assert not plan.accept(second.dispatch("read"), {})
    assert plan.accept(new, {})
    step.params["args"].append(2)
    assert plan.install([step]) == {"read": "INPUT_CHANGED"}
    assert not plan.bound


@pytest.mark.parametrize(
    "invalid",
    [
        [Step("")],
        [Step("a"), Step("a")],
        [Step("a", deps=("a",))],
        [Step("a"), Step("b", deps=("a", "a"))],
        [Step("a", deps=("b",)), Step("b")],
        [Step("a"), Step("b", params={"value": float("nan")})],
    ],
)
def test_invalid_replacement_leaves_plan_intact(invalid):
    plan = EvidencePlan()
    plan.install([Step("a")])
    a = plan.dispatch("a")
    with pytest.raises(ValueError):
        plan.install(invalid)
    assert not plan.install([Step("a")])
    assert plan.accept(a, "ok")
