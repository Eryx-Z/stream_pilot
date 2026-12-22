"""Replay a real idle window with a tiny deterministic tokenizer, offline."""

import gzip
import json
from pathlib import Path

import pytest


def test_custom_workload_recomputes_budget_and_prefill_size(monkeypatch, tmp_path):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "eval"))
    from prefill_audit import audit_live, fingerprint, repo

    source = gzip.decompress(
        Path("reports/incremental-prefill/length/runtime.py.gz").read_bytes()
    )
    (tmp_path / "runtime.py").write_bytes(source)
    monkeypatch.setattr(repo, "SOURCE", tmp_path)

    with gzip.open("reports/incremental-prefill/gb10/live.jsonl.gz") as data:
        header, *rows = map(json.loads, data)
    row = next(r for r in rows if r["arm"] == "D" and r["case"] == "AgentRuntime.run")
    row.update(arm="E", origin=row["start_ns"] - 1000)
    jobs = [[row["case"], row["check_first"], "E"]]
    sources = {"fixture": "offline"}
    header.update(jobs=jobs, sources=sources)

    def encode(messages):
        return [1, 2]

    def choose(arm, history, reads, encode, *, budget_ms):
        assert arm == "E" and len(reads) == 1
        if not budget_ms:
            return None, "time"
        return [5, 6, 7], "clipped"

    # The formal message fingerprints stay untouched. Substitute only the
    # tokenizer-dependent fields and the custom policy's warm request.
    for turn in row["turns"]:
        turn.update(tokens=2, ids=fingerprint([1, 2]))
    first, second = row["attempts"]
    first.update(decision_ns=first["idle"], size=0)
    second.update(decision_ns=second["idle"] + 1, prompt=fingerprint([5, 6, 7]), size=3)
    second["budget_ms"] = 2900 - (second["decision_ns"] - row["origin"]) / 1e6
    second["usage"]["prompt_tokens"] = 3

    def check():
        audit_live(header, [row], encode, choose=choose, jobs=jobs, sources=sources)

    check()
    for record, field in (
        (first, "size"),
        (second, "size"),
        (second, "decision_ns"),
        (second, "budget_ms"),
    ):
        record[field] += 1
        with pytest.raises(ValueError, match="size|budget"):
            check()
        record[field] -= 1
