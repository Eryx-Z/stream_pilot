"""The prefix experiment can move one snapshot field, never interpret a value."""

import json
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.fixture
def report(monkeypatch):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "eval"))
    import prefix_report

    return prefix_report


def test_pending_last_changes_only_outer_order(report):
    state = {
        "goal": "pending receipts",
        "pending": [{"name": "receipts", "arguments": {"pending": "原样"}}],
        "receipts": [{"value": {"pending": [3, 1]}}, {"value": False}],
        "unknown": ["pending", None, 0],
    }
    system = {"role": "system", "content": "stable"}
    raw = json.dumps(state, ensure_ascii=False)
    messages = [system, {"role": "user", "content": raw}]
    result = report.pending_last(messages)
    assert result[0] == system
    assert messages[1]["content"] == raw
    shifted = json.loads(result[1]["content"])
    assert list(shifted) == ["goal", "receipts", "unknown", "pending"]
    assert shifted == state
    assert report.pending_last(result) == result


def test_prefix_count_excludes_other_sessions_and_last_token(report):
    from prefix_tokens import compare

    base = list(range(33))
    result = compare([[base, [0, 1, -1], base], [base]])
    assert result["followups"] == 2
    assert result["matched_tokens_by_alignment"]["1"] == 34
    assert result["matched_tokens_by_alignment"]["16"] == 32
    assert result["matched_tokens_by_alignment"]["64"] == 0


def test_prefix_evidence_replays_offline():
    # The evidence includes source digests and, for prefix, exact source line numbers.
    subprocess.run(
        [
            "bash",
            "scripts/replay_pre_progress.sh",
            sys.executable,
            "-P",
            "eval/prefix_report.py",
            "--verify",
        ],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
    )
