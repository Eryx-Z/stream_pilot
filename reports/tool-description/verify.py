"""Recompute paired statistics from the released scores, without a model."""

import csv
import json
from collections import Counter
from itertools import product
from pathlib import Path

ROOT = Path(__file__).resolve().parent
FLAGS = {"True": True, "False": False}


def load(protocol, jobs):
    scores = {variant: {} for variant in "ABC"}
    with (ROOT / f"{protocol}.csv").open(newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            index = int(row["index"])
            group = scores[row["variant"]]
            if not 0 <= index < len(jobs) or index in group:
                raise ValueError(f"Unexpected session in {protocol}: {index}")
            if any(row[key] != jobs[index][key] for key in ("before", "after", "arm")):
                raise ValueError(f"Unpaired session in {protocol}: {index}")
            accepted = FLAGS[row["verified"]]
            correct = FLAGS[row["upstream"]]
            passed = FLAGS[row["amended"]] and accepted and correct
            false_finish = accepted and not correct
            if (passed, false_finish) != (
                FLAGS[row["passed"]],
                FLAGS[row["false_finish"]],
            ):
                raise ValueError(f"Inconsistent score in {protocol}: {index}")
            label = "pass" if passed else "false" if false_finish else "stop"
            group[index] = label, int(row["requests"])
    for variant, group in scores.items():
        if len(group) != len(jobs):
            raise ValueError(f"Missing sessions in {protocol} {variant}")
        counts = Counter(label for label, _ in group.values())
        requests = sum(n for _, n in group.values())
        print(
            protocol, variant, counts["pass"], counts["false"], counts["stop"], requests
        )
    return scores


def compare(jobs, first, second, expected):
    pairs = [(first[i][0], second[i][0]) for i in range(len(jobs))]
    stats = {"transitions": Counter(f"{a}-{b}" for a, b in pairs)}
    for metric, label in (("passed", "pass"), ("false_finish", "false")):
        differences = [(b == label) - (a == label) for a, b in pairs]
        # Flip the sign once per task, keeping all four configurations together.
        totals = Counter()
        for job, delta in zip(jobs, differences, strict=True):
            totals[job["after"]] += delta
        changes = [d for d in totals.values() if d]
        net = sum(changes)
        signs = product((-1, 1), repeat=len(changes))
        extreme = sum(
            abs(sum(s * d for s, d in zip(sign, changes))) >= abs(net) for sign in signs
        )
        stats[metric] = {
            "up": differences.count(1),
            "down": differences.count(-1),
            "net": net,
            "cluster_up": sum(d > 0 for d in changes),
            "cluster_down": sum(d < 0 for d in changes),
            "p_two_sided": extreme / 2 ** len(changes),
        }
    if stats != expected:
        raise ValueError(f"Paired results differ from contrast.json: {stats}")


def main():
    jobs = json.loads(
        (ROOT.parent / "asynctool-completion/manifest.json").read_bytes()
    )["jobs"]
    saved = json.loads((ROOT / "contrast.json").read_bytes())
    print("protocol variant passed false_finish unverified requests")
    scores = {key: load(key, jobs) for key in ("jsonl", "native")}
    for protocol, groups in scores.items():
        for a, b in ("AB", "BC", "AC"):
            compare(jobs, groups[a], groups[b], saved[protocol]["within"][a + b])
    for v in "ABC":
        compare(jobs, scores["jsonl"][v], scores["native"][v], saved["across"][v])
    print("PASS · 9 paired comparisons")


if __name__ == "__main__":
    main()
