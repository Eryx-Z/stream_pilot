"""The fixed replay must not expose late check results to the warm request."""

import gzip
import json
from itertools import batched
from pathlib import Path


async def test_prefill_cases_preserve_the_early_receipt(monkeypatch):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "eval"))
    from append_ablation import reconstruct
    from prefill_cases import cases

    with gzip.open("reports/adaptive/sessions.jsonl.gz") as tape:
        archive = [
            row
            for row in map(json.loads, tape)
            if row["names"]["schedule"] == "adaptive"
            and row["names"]["check"] == "tests"
        ]
    samples = await cases()
    assert len(archive) == 12
    for row, (file, line) in zip(archive, batched(samples, 2), strict=True):
        assert (file["variant"], line["variant"]) == ("file", "line")
        assert file["case"] == line["case"] == row["case"]
        assert file["history"] == line["history"]
        assert file["gap_ms"] == line["gap_ms"] > 0
        assert row["answer"] == f"PASS,{line['line']}"
        for sample in (file, line):
            earlier = sample["history"][-1][1]["content"]
            warm = sample["probe"][1]["content"]
            formal = sample["final"][1]["content"]
            assert warm.startswith(earlier + "\n") and formal.startswith(earlier + "\n")
            state = reconstruct(formal)
            locate, definition, check = state["receipts"]
            assert locate["value"] == sample["filename"]
            assert check["value"] == {"status": "PASS", "tests": 414}
            assert not state["pending"]
            assert json.loads(warm.splitlines()[-1]) == {
                "append": {"receipts": [definition]}
            }
            preview = sample["extension"][1]["content"]
            assert json.loads(preview.splitlines()[-1]) == {
                "append": {"receipts": [definition, {}]}
            }
            assert reconstruct(warm)["pending"] == reconstruct(earlier)["pending"]
        full = reconstruct(file["final"][1]["content"])
        value = full["receipts"][1]["value"]
        assert value["line"] == line["line"]
        definition = value["source"].splitlines()[value["line"] - 1]
        assert file["case"].split(".")[-1] in definition
        full["receipts"][1]["value"] = value["line"]
        assert full == reconstruct(line["final"][1]["content"])
    assert samples[0]["gap_ms"] == 2195.80489
