"""Check the design without network access or upstream imports."""

import json
from collections import Counter
from itertools import pairwise
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def plan(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import architecture_plan

    return architecture_plan


def population():
    return {
        f"p{w}_{mixed}_{i}": {
            "tasks": list("abc"[:w]),
            "mixed": mixed,
            "public_sha256": "0" * 64,
        }
        for (w, mixed), n in (
            ((2, False), 50),
            ((2, True), 20),
            ((3, False), 100),
            ((3, True), 10),
        )
        for i in range(n)
    }


def check_design(plan, data, count):
    jobs = plan.assignments(data)
    assert len(data["cases"]) == count
    assert len(jobs) == 8 * count
    first, positions, neighbors = Counter(), Counter(), Counter()
    for i in range(0, len(jobs), 8):
        block = jobs[i : i + 8]
        first[block[0]["profile"]] += 1
        assert len({r["case"] for r in block}) == 1
        assert {r["profile"] for r in block} == {"native", "skew"}
        for part in (block[:4], block[4:]):
            profile = part[0]["profile"]
            assert {r["policy"] for r in part} == set("ABCD")
            delay = part[0]["delay_ms"]
            assert set(delay) == set(data["cases"][block[0]["case"]]["tasks"])
            assert sorted(delay.values()) == (
                [0] * len(delay)
                if profile == "native"
                else [100] * (len(delay) - 1) + [1200]
            )
            for position, r in enumerate(part):
                assert r["profile"] == profile and r["delay_ms"] == delay
                assert r["arm"] == ("buffered" if r["policy"] in "AB" else "stream")
                positions[profile, position, r["policy"]] += 1
            for x, y in pairwise(part):
                neighbors[profile, x["policy"], y["policy"]] += 1
    assert first == {"native": count // 2, "skew": count // 2}
    assert len(positions) == 32 and set(positions.values()) == {count // 4}
    assert len(neighbors) == 24 and set(neighbors.values()) == {count // 4}


def test_pilot_is_a_fixed_stratified_subset_and_both_schedules_are_balanced(plan):
    people = population()
    full = plan.design(people, "e2")
    pilot = plan.design(people, "e1")
    assert full == plan.design(dict(reversed(people.items())), "e2")
    assert set(pilot["cases"]) < set(full["cases"])
    assert Counter((len(p["tasks"]), p["mixed"]) for p in pilot["cases"].values()) == {
        (2, False): 6,
        (2, True): 2,
        (3, False): 11,
        (3, True): 1,
    }
    check_design(plan, pilot, 20)
    check_design(plan, full, 180)
    assert full["primary"] == {"profile": "skew", "baseline": "B", "policy": "D"}
    assert full["limits"]["max_requests"] == 8
    assert full["limits"]["max_tools"] == 24
    assert full["deadline_s"] == 60


def test_design_rejects_missing_cases_or_unrecognized_stages(plan):
    people = population()
    with pytest.raises(ValueError):
        plan.design(people, "dev")
    people.popitem()
    with pytest.raises(ValueError):
        plan.design(people, "e2")


def test_tool_protocol_is_sealed_separately_from_the_randomized_design(plan, tmp_path):
    import architecture_trial
    import stream_trial
    from stream_benchmark import Problem

    public = [
        Problem(
            key,
            "goal",
            {k: k if entry["mixed"] else "same" for k in entry["tasks"]},
            [],
        )
        for key, entry in population().items()
    ]
    design = plan.design(plan.cohort(public), "e1")
    plan.seal(tmp_path / "e1.json", design, create=True)
    for kind in ("controls", "wire", "receipts"):
        plan.seal(tmp_path / f"e1-{kind}.json", {}, create=True)
    current = architecture_trial.manifest(public, "e1", "test", tmp_path)
    paired = stream_trial.manifest(public)
    assert paired["seed"] == design["seed"] == 20261220
    assert current["jobs"] == plan.assignments(design)
    assert current["tool_rng"] == paired["tool_rng"] == {"seed": 42, "max_draws": 4}
    assert current["receipt_control_sha256"] == plan.checksum(
        tmp_path / "e1-receipts.json"
    )
    old = dict(current)
    del old["tool_rng"]
    path = tmp_path / "manifest.json"
    plan.seal(path, old, create=True)
    with pytest.raises(ValueError, match="manifest"):
        plan.seal(path, current)


def test_archived_design_regenerates_and_matches_the_existing_public_catalog(plan):
    root = ROOT / "reports" / "m6"
    plan.main(["--verify", str(root)])
    expected = json.loads((ROOT / "reports/m5/manifest.json").read_bytes())
    for stage, count in (("e1", 20), ("e2", 180)):
        data = json.loads((root / f"{stage}.json").read_bytes())
        check_design(plan, data, count)
        assert all(
            p["public_sha256"] == expected["public_sha256"][name]
            for name, p in data["cases"].items()
        )
        control = json.loads((root / f"{stage}-controls.json").read_bytes())
        assert control["reference"]["passed"] == count
        assert control["empty"]["passed"] == 0


def test_jsonl_reference_records_changed_types_without_oracle_coercion(plan):
    from architecture_controls import wire_control

    tasks = [
        {"id": "k", "raw_data": [{"id": "left", "ground_truth": ["pack(x=[(2, 4)])"]}]},
        {"id": "j", "raw_data": [{"id": "right", "ground_truth": ["pack(z=1, a=2)"]}]},
    ]

    def score(items, calls):
        assert items == tasks
        assert calls == [[("left", "pack(x=[[2, 4]])")], [("right", "pack(a=2, z=1)")]]
        return {
            "passed": 1,
            "task_count": 2,
            "subtasks_passed": 1,
            "subtask_count": 2,
            "tasks": [{"id": "k", "acc_final": 0}, {"id": "j", "acc_final": 1}],
        }

    result = wire_control(tasks, scorer=score)
    assert result["missed"] == ["k"]
    assert result["changed"] == [{"case": "k", "task": "left", "step": 1}]
    assert result["passed"] == 1


def test_receipt_control_fails_if_collection_drifts_from_the_fixed_reference(plan):
    from architecture_controls import receipt_control
    from stream_benchmark import Problem

    public = [Problem("p", "goal", {"x": "f"}, [])]
    sub = {"id": "x", "ground_truth": ["draw()", "use(items=[1, 2])"]}
    tasks = [{"id": "p", "raw_data": [sub]}]

    def probe(domain, invocation, seed):
        return "[1, 2]" if seed == 42 else "[7, 8]"

    def score(items, calls):
        assert calls == [[("x", "draw()"), ("x", "use(items=[1, 2])")]]
        return {
            "passed": 1,
            "task_count": 1,
            "subtask_count": 1,
            "subtasks_passed": 1,
            "tasks": [{"id": "p", "acc_final": 1}],
        }

    result = receipt_control(public, tasks, run=probe, probe=probe, scorer=score)
    assert result["links"][0]["field"] == "items"
    assert result["reference"]["passed"] == result["wire"]["passed"] == 1
    with pytest.raises(ValueError, match="receipt mismatch"):
        receipt_control(
            public, tasks, run=lambda *_: "[7, 8]", probe=probe, scorer=score
        )


def test_wire_control_changes_nested_key_order_in_only_one_arm(plan):
    from architecture_controls import wire_control

    tasks = [
        {
            "id": "k",
            "raw_data": [
                {"id": "x", "ground_truth": ["inspect(obj={'z': 1, 'a': 2})"]}
            ],
        }
    ]
    seen = []

    def oracle(items, calls):
        text = calls[0][0][1]
        seen.append(text)
        ok = int(text.index("'z'") < text.index("'a'"))
        return {
            "passed": ok,
            "task_count": 1,
            "subtask_count": 1,
            "subtasks_passed": ok,
            "tasks": [{"id": "k", "acc_final": ok}],
        }

    report = wire_control(tasks, scorer=oracle)
    assert len(set(seen)) == 2
    assert report["without_nested_sort"]["passed"] == 1
    assert report["passed"] == 0
    assert report["changed"] == []
    assert report["nested_order"] == [{"case": "k", "task": "x", "step": 1}]


def test_forwarded_receipts_are_checked_in_both_argument_orders(plan):
    from architecture_controls import receipt_control
    from stream_benchmark import Problem

    public = [Problem("p", "goal", {"x": "f"}, [])]
    sub = {"id": "x", "ground_truth": ["inspect(obj={'z': 1, 'a': 2})"]}
    tasks = [{"id": "p", "raw_data": [sub]}]

    def score(items, calls):
        ok = int(calls == [[("x", "inspect(obj={'z': 1, 'a': 2})")]])
        return {
            "passed": ok,
            "task_count": 1,
            "subtask_count": 1,
            "subtasks_passed": ok,
            "tasks": [{"id": "p", "acc_final": ok}],
        }

    result = receipt_control(public, tasks, scorer=score)
    assert result["wire"]["passed"] == 0
    assert result["without_nested_sort"] == result["reference"]


def test_references_through_jsonl_are_an_independent_frozen_control(plan):
    root = ROOT / "reports/m6"
    for stage, exact, canonical, preserved in (
        ("e1", 20, 19, 19),
        ("e2", 180, 172, 177),
    ):
        control = json.loads((root / f"{stage}-wire.json").read_bytes())
        assert (control["task_count"], control["passed"]) == (exact, canonical)
        assert control["without_nested_sort"]["passed"] == preserved
        changed = {c["case"] for c in control["changed"]}
        ordered = {c["case"] for c in control["nested_order"]}
        assert set(control["without_nested_sort"]["missed"]) == changed
        assert len(set(control["missed"])) == exact - canonical
        assert set(control["missed"]) <= changed | ordered


@pytest.mark.parametrize(
    "stage,links,cases,old_misses,redrawn,unlinked",
    [("e1", 5, 5, 5, 0, 0), ("e2", 47, 42, 40, 4, 1)],
)
def test_receipt_controls_cover_the_same_cases_and_preserve_both_score_controls(
    plan, stage, links, cases, old_misses, redrawn, unlinked
):
    root = ROOT / "reports/m6"
    data = json.loads((root / f"{stage}-receipts.json").read_bytes())
    wire = json.loads((root / f"{stage}-wire.json").read_bytes())
    rows = data["links"]
    assert len(rows) == links
    assert len({r["case"] for r in rows}) == cases
    assert sum(not r["legacy_match"] for r in rows) == old_misses
    assert sum(r["redrawn"] for r in rows) == redrawn
    assert len(data["unlinked"]) == unlinked
    assert data["reference"]["passed"] == wire["task_count"]
    assert data["wire"] == {k: wire[k] for k in data["wire"]}
