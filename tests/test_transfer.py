"""Exercise the separate transfer protocol without contacting an inference service."""

import json
from pathlib import Path
from runpy import run_path

import pytest

from streampilot.providers.replay import ReplayPlanner

transfer = run_path(str(Path(__file__).resolve().parents[1] / "eval" / "transfer.py"))


def fixture_script(task):
    # Test-only. Never provide oracle rows to a measured planner.
    for message, truth in zip(task["messages"], task["revisions"], strict=True):
        entities = {}
        for row, metrics in truth["rows"].items():
            name, year = row.split("/")
            entity = entities.setdefault(
                name, {"display_years": [], "metrics": metrics}
            )
            entity["display_years"].append(int(year))
        yield {
            "text": message,
            "goal": {
                "entities": entities,
                "summary": {
                    "metric": "mean_revenue",
                    "members": truth.get("summary_members"),
                    "fy": truth.get("summary_fy"),
                },
                "unit": truth.get("unit", "U"),
            },
        }


@pytest.mark.parametrize("name", transfer["tasks"]())
async def test_transfer_offline(tmp_path, name):
    task = transfer["tasks"]()[name]
    result = await transfer["run_one"](
        tmp_path, task, "full_async", ReplayPlanner(list(fixture_script(task)))
    )
    evidence = json.loads((tmp_path / "evidence.json").read_text())
    assert result["triggered"] and result["strict_success"], evidence["score"][
        "first_failure"
    ]
    assert len(evidence["requests"][0]["revisions"]) == 1
    assert task["messages"][1] not in json.dumps(
        evidence["public_inputs"][0], ensure_ascii=False
    )
