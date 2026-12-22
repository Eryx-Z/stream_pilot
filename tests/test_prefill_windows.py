"""A warm window contains only the read accepted before pytest finished."""

import gzip
import json
from collections import defaultdict
from pathlib import Path

import pytest


@pytest.fixture
def study(monkeypatch, tmp_path):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "eval"))
    import prefill_windows

    source = gzip.decompress(
        Path("reports/incremental-prefill/length/runtime.py.gz").read_bytes()
    )
    (tmp_path / "runtime.py").write_bytes(source)
    monkeypatch.setattr(prefill_windows.repo, "SOURCE", tmp_path)
    # Other symbols in the live archive belong to files outside this fixture.
    locations = defaultdict(lambda: ("external", 0), prefill_windows.repo.symbols())
    monkeypatch.setattr(prefill_windows.repo, "symbols", lambda: locations)
    return prefill_windows


async def test_windows_in_running_loop(study):
    from append_ablation import reconstruct
    from prefill_policy import preview

    samples = study.windows()
    assert [(s["case"], s["line"]) for s in samples] == [
        ("AgentRuntime.listen", 152),
        ("AgentRuntime.run", 814),
        ("AgentRuntime.revise", 192),
        ("AgentRuntime", 66),
    ]
    source = (study.repo.SOURCE / "runtime.py").read_text()
    for sample in samples:
        first, second = sample["history"]
        assert not reconstruct(first[1]["content"])["receipts"]
        warm = preview(second, sample["receipts"])
        early = reconstruct(warm[1]["content"])
        assert [p["call"]["name"] for p in early["pending"]] == ["run_check"]
        locate, definition = early["receipts"]
        assert locate["value"] == "runtime.py"
        assert definition["value"] == {"line": sample["line"], "source": source}
        assert sample["receipts"] == [definition]
        final = reconstruct(sample["final"][1]["content"])
        assert not final["pending"]
        assert final["receipts"][:-1] == early["receipts"]
        assert final["receipts"][-1]["value"] == {"status": "PASS", "tests": 414}


def test_windows_reject_changed_receipt_or_prompt(study):
    with gzip.open(study.LIVE) as data:
        next(data)
        row = json.loads(next(data))
    source = (study.repo.SOURCE / "runtime.py").read_bytes()
    with pytest.raises(ValueError, match="receipt"):
        study._window(row, 152, source + b"\n")
    row["turns"][-1]["prompt"] = "mismatch"
    with pytest.raises(ValueError, match="prompt"):
        study._window(row, 152, source)
