"""Check the design without network access or upstream imports."""

import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def plan(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import architecture_plan

    return architecture_plan


def test_frozen_cases_match_public_tasks_and_keep_upstream_order(plan, monkeypatch):
    monkeypatch.chdir(ROOT)
    people = json.loads((plan.DEFAULT / "e2.json").read_bytes())["cases"]
    full = plan.design(people, "e2")
    pilot = plan.design(people, "e1")
    assert len(full["blocks"]) == 180 and len(pilot["blocks"]) == 20
    assert set(pilot["cases"]) < set(full["cases"])
    tasks = [{"id": k} for k in reversed(people)]
    chosen = plan.selected(pilot, tasks)
    assert chosen == [t for t in tasks if t["id"] in pilot["cases"]]
    with pytest.raises(ValueError):
        plan.design(people, "dev")
    people[chosen[0]["id"]]["public_sha256"] = "changed"
    with pytest.raises(ValueError):
        plan.design(people, "e1")
