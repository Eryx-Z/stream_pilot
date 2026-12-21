from pathlib import Path

import pytest


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import pi_report

    return pi_report


def test_pi_cost_uses_answer_and_confirmation(report):
    sample = {"paths": ["a"], "values": [123], "delays": [0]}
    row = {
        "start": 1000,
        "end": 8000,
        "policy": "C",
        "profile": "native",
        "width": 1,
        "id": 0,
        "requests": [{"at": 1100}, {"at": 6000}],
        "turns": [
            {"at": 5000, "stop": "toolUse", "input": 1, "output": 1, "cached": 0},
            {"at": 7999, "stop": "stop", "input": 2, "output": 1, "cached": 0},
        ],
        "calls": [{"at": 2000, "path": "a"}],
        "reads": [{"file": 0, "start": 2100, "end": 2200}],
        "receiptOK": [True],
        "answer": "[123]",
        "ok": True,
    }
    result = report.metrics(row, sample)
    assert result["cost_ns"] == 7_000_000
    assert result["early_us"] == 2900
    with pytest.raises(ValueError):
        report.metrics({**row, "policy": "B"}, sample)
    with pytest.raises(ValueError):
        report.metrics({**row, "answer": "[124]"}, sample)
    with pytest.raises(ValueError):
        report.metrics({**row, "receiptOK": [False]}, sample)
    with pytest.raises(ValueError):
        report.metrics({**row, "receiptOK": [1]}, sample)
    with pytest.raises(ValueError):
        report.metrics(row, {**sample, "delays": [100]})
    for bad in (-1, 0.1, True):
        turns = [{**row["turns"][0], "cached": bad}, row["turns"][1]]
        with pytest.raises(ValueError):
            report.metrics({**row, "turns": turns}, sample)
    failed = report.metrics({**row, "ok": False, "answer": ""}, sample)
    assert failed["cost_ns"] == 60_000_000_000
