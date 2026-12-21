"""Audit the two archived AsyncTool splits, without reading model logs."""

import csv
import json
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DATA = HERE.parent / "reports/benchmarks"


def parts(tasks):
    return {part for task in tasks for part in task.split("#")}


def check_holdout(development, holdout):
    """Reject shared IDs. Template and semantic checks remain separate."""
    development, holdout = tuple(development), tuple(holdout)
    for tasks in (development, holdout):
        if not tasks or any(
            not part or part != part.strip()
            for task in tasks
            for part in task.split("#")
        ):
            raise ValueError("empty or malformed task pool")
    if overlap := parts(development) & parts(holdout):
        raise ValueError(f"shared subtask IDs: {sorted(overlap)}")


def stats(group, arms):
    def totals(key):
        return [sum(int(arm[t][key]) for t in group) for arm in arms]

    a, b = arms
    changes = [int(b[t]["passed"]) - int(a[t]["passed"]) for t in group]
    return {
        "tasks": len(group),
        "passed": totals("passed"),
        "gains": changes.count(1),
        "losses": changes.count(-1),
        "calls": totals("calls"),
    }


def audit(bench: Path | None = None):
    manifest = json.loads((HERE / "fixtures/integration-baseline.json").read_bytes())

    def read(name):
        raw = (DATA / name).read_bytes()
        if sha256(raw).hexdigest() != manifest["csv_sha256"][name]:
            raise ValueError(f"changed historical input: {name}")
        return list(csv.DictReader(raw.decode().splitlines()))

    tasks = [r["task"] for r in read("asynctool-tasks.csv")]
    if bench is not None:
        raw = bench.read_bytes()
        if sha256(raw).hexdigest() != manifest["upstream_bench_sha256"]:
            raise ValueError("changed upstream benchmark")
        if [row["id"] for row in json.loads(raw)] != tasks:
            raise ValueError("upstream task order changed")
    rows = read("guard-v3/online/outcomes.csv")
    samples = {r["task"] for r in read("guard-v3/online/development.csv")}
    samples.update(r["id"] for r in read("guard-wait/development.csv"))
    seen = parts(tasks[:112])
    union = seen | parts(samples)
    shared, apart = [], []
    for t in tasks[112:]:
        (apart if seen.isdisjoint(t.split("#")) else shared).append(t)
    groups = {
        "all": tasks,
        "pilot": tasks[:84],
        "remaining": tasks[84:],
        "debug_first112": tasks[:112],
        "after112": tasks[112:],
        "after112_shared": shared,
        "after112_disjoint": apart,
    }
    delays = {}
    for delay in ("0", "1"):
        arms = []
        for policy in ("baseline", "v3", "v1"):
            selected = [
                r for r in rows if r["delay"] == delay and r["policy"] == policy
            ]
            if [r["task"] for r in selected] != (
                tasks[:84] if policy == "v1" else tasks
            ):
                raise ValueError(f"unpaired historical results: {delay}, {policy}")
            if policy != "v1":
                arms.append({r["task"]: r for r in selected})
        delays[delay] = {label: stats(group, arms) for label, group in groups.items()}
    return {
        "base_commit": manifest["base_commit"],
        "subtasks": len(parts(tasks)),
        "upstream_checked": bench is not None,
        "development_ids": len(union),
        "exact_overlap": len(samples.intersection(apart)),
        "no_shared_id": sum(union.isdisjoint(t.split("#")) for t in apart),
        "delays": delays,
    }


if __name__ == "__main__":
    import os

    source = os.getenv("ASYNCTOOL_BENCH")
    print(json.dumps(audit(Path(source) if source else None), indent=2))
