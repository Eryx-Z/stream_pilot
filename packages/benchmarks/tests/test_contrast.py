"""Cross-policy comparisons start from already audited, ordered records."""

import json

import pytest

from streampilot_benchmarks import benchmarks, contrast
from streampilot_benchmarks.swe_shift.manifest import ARMS, PILOT_ID


@pytest.fixture
def runs(tmp_path, monkeypatch):
    def load(root, delay, *, require_trace):
        assert require_trace
        pilot = root.name == "streampilot"
        rows = {
            key: {
                "subtask_count": n,
                "acc_final": v,
                "turns": 1,
                "input_tokens": 9,
                "output_tokens": 3,
            }
            for key, n, v in zip(
                "abcd", [2, 2, 3, 3], [1, 0, 1, 0] if pilot else [0, 1, 1, 0]
            )
        }
        return {"policy": root.name, "delay": delay}, rows, {"passed": 2}

    monkeypatch.setattr(contrast, "_load", load)
    paths = tmp_path / "baseline", tmp_path / "streampilot"
    for path in paths:
        path.mkdir()
        runner = {"timeout_seconds": 120, "save_path_dir": str(path)}
        (path / "config.json").write_text(json.dumps({"runner": runner}))
    return paths


def test_contrast_tracks_lost_and_gained_even_when_totals_match(runs, tmp_path):
    base, pilot = runs
    out = tmp_path / "results.json"
    args = [
        "contrast",
        "asynctool",
        "--delay",
        "1",
        "--baseline",
        str(base),
        "--streampilot",
        str(pilot),
        "--out",
        str(out),
    ]
    assert benchmarks.main(args) == 0
    data = json.loads(out.read_text())
    assert data["gained"] == ["a"] and data["lost"] == ["b"]
    assert data["acc_final"]["delta_pp"] == 0
    assert data["by_subtask_count"]["3"]["both"] == 1
    assert data["agents"]["streampilot"]["input_tokens"] == 36
    assert benchmarks.main(args) == 2


def test_async_policy_and_budget_must_match(runs):
    base, pilot = runs
    with pytest.raises(ValueError, match="策略"):
        contrast.asynctool(pilot, base, 0)
    (pilot / "config.json").write_text('{"runner":{"timeout_seconds":99}}')
    with pytest.raises(ValueError, match="预算"):
        contrast.asynctool(base, pilot, 0)


def _pair(cell, passed, snapshot="same"):
    if passed is None:
        return {"cell": cell, "state": "benchmark_fault"}
    vector = {
        "task_success": True,
        "fresh_evidence_acquired": passed,
        "preservation_pass": passed,
        "recovery_complete": passed,
    }
    return {
        "cell": cell,
        "state": "valid_pair",
        "prefix_snapshot_digest": snapshot,
        "clean_noop": True,
        "relevant_shift": passed,
        "vectors": {arm: vector for arm in ARMS},
    }


def test_swe_excludes_one_sided_faults_from_each_metric(monkeypatch):
    plan = {
        "cases": {
            "a": {"family_id": "F11", "instance_id": "repo1"},
            "b": {"family_id": "F11", "instance_id": "repo2"},
        }
    }
    cells = ["a@T10", "a@T20", "b@T10", "b@T20", "b@T30"]
    images = {"local": "v1", "streampilot": "v1"}

    def collect(roots, manifest, family, *, agent):
        assert manifest == plan and family == "F11"
        flags = (
            [False, True, True, None, None]
            if agent == "local"
            else [True, False, None, True, None]
        )
        return {
            "pairs": [
                _pair(cell, value, agent if i == 1 else "same")
                for i, (cell, value) in enumerate(zip(cells, flags))
            ],
            "images": images[agent],
            "selection": {"policy": PILOT_ID} if agent == "streampilot" else {},
            "summary": {},
        }

    monkeypatch.setattr(contrast, "collect", collect)
    budgets = {"openai_reference": "b", PILOT_ID: "b"}

    def contexts(roots, report, plan, policy):
        return {
            cell: {
                "usage": {
                    "model_calls": 2,
                    "prompt_tokens": 12,
                    "completion_tokens": 4,
                },
                "config_sha256": "config",
                "budget_sha256": budgets[policy],
                "history_sha256": policy,
            }
            for cell in cells
        }

    monkeypatch.setattr(contrast, "_contexts", contexts)
    result = contrast.swe_shift([], [], plan, "F11")
    assert result["valid_pairs"]["both"] == 2
    assert result["valid_pairs"]["baseline_only"] == 1
    assert result["valid_pairs"]["streampilot_only"] == 1
    assert result["valid_pairs"]["neither"] == 1
    assert result["common"]["clean_noop"]["strict_success"]["both"] == 2
    assert result["common"]["relevant_shift"]["strict_success"]["delta_pp"] == 0
    assert (
        result["same_snapshot"]["relevant_shift"]["strict_success"]["delta_pp"] == 100
    )
    assert result["same_snapshot_and_history"]["n"] == 0
    assert result["common"]["usage"]["streampilot"]["model_calls"] == 4
    assert result["same_snapshot"]["usage"]["baseline"]["prompt_tokens"] == 12
    assert (
        result["by_instance"]["repo2"]["clean_noop"]["task_success"]["delta_pp"] is None
    )
    budgets["openai_reference"] = "different"
    with pytest.raises(ValueError, match="预算"):
        contrast.swe_shift([], [], plan, "F11")
    images["local"] = "v0"
    with pytest.raises(ValueError, match="镜像"):
        contrast.swe_shift([], [], plan, "F11")
