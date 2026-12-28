"""Recompute the published tables, optionally from the private run directory."""

import argparse
import csv
import hashlib
import io
import json
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCENARIOS = ("stream", "agent", "transfer", "inbox", "replace")
READS = {"base": "基线", "guard": "三项约束", "ref": "三项约束加引用"}
CACHE = {"repo": "代码库", "long": "长上下文"}
DELAYS = {"skew": "有慢工具", "native": "无人工延迟"}


def aggregate(root):
    hashes = {}

    def source(name):
        data = (root / name).read_bytes()
        hashes[name] = hashlib.sha256(data).hexdigest()
        return data.decode("utf-8")

    def rows(name):
        return list(csv.DictReader(io.StringIO(source(name))))

    def total(group, key):
        return sum(int(row[key]) for row in group)

    def totals(group, fields, prefix=""):
        counts = {key: total(group, prefix + key) for key in fields}
        return {"n": len(group), **counts}

    sdk = {}
    for case in SCENARIOS:
        log = source(f"sdk/{case}.replay")
        if case == "stream":
            sdk[case] = int(
                "2 tool starts before last model delta" in log and "VERIFIED" in log
            )
        else:
            sdk[case] = sum("PASS" in line.split() for line in log.splitlines())

    reads = {}
    records = rows("ref/comparison.csv")
    for arm in READS:
        group = [row for row in records if row["arm"] == arm]
        reads[arm] = totals(group, ("success", "strict", "false_finish", "requests"))

    cache = {}
    records = rows("ablation/sessions.csv")
    for suite in CACHE:
        cache[suite] = {}
        for arm in "OAP":
            group = [
                row for row in records if row["suite"] == suite and row["arm"] == arm
            ]
            cache[suite][arm] = {
                "n": len(group),
                "passed": total(group, "passed"),
                "elapsed_ns": int(sum(Decimal(r["elapsed_ms"]) for r in group) * 10**6),
            }

    grpc = {}
    records = rows("fixed/comparison.csv")
    for flag in ("1", "0"):
        group = [
            r
            for r in records
            if r["original_40"] == flag and r["retest_state"] == "valid_pair"
        ]
        control = "retest_clean_noop_strict"
        changed = "retest_relevant_shift_strict"
        grpc[flag] = {
            "n": len(group),
            "control": total(group, control),
            "changed": total(group, changed),
            "both": sum(r[control] == r[changed] == "1" for r in group),
        }

    schedule = {}
    for name, file, arms in (
        ("M5", "dispatch/pairs.csv", ("buffered", "stream")),
        ("M6", "m6/e2-pairs.csv", "ABCD"),
    ):
        records = rows(file)
        schedule[name] = {}
        for profile in DELAYS:
            group = [row for row in records if row["profile"] == profile]
            schedule[name][profile] = {
                arm: totals(group, ("strict", "cost_ns", "requests"), f"{arm}_")
                for arm in arms
            }
    return {
        "sdk": sdk,
        "reads": reads,
        "cache": cache,
        "grpc": grpc,
        "schedule": schedule,
        "sha256": hashes,
    }


def tables(data):
    sdk = data["sdk"]
    yield [*(sdk[k] for k in SCENARIOS), sum(sdk.values())]
    for arm, title in READS.items():
        g = data["reads"][arm]
        yield [
            title,
            f"{g['success']}/{g['n']}",
            g["strict"],
            g["false_finish"],
            g["requests"],
        ]
    for suite, title in CACHE.items():
        g = data["cache"][suite]
        means = [g[arm]["elapsed_ns"] / g[arm]["n"] / 1e9 for arm in "OAP"]
        yield [
            title,
            *(f"{g[a]['passed']}/{g[a]['n']}" for a in "OAP"),
            *(f"{t:.3f}" for t in means),
        ]
    for flag, title in (("1", "原有位置"), ("0", "新增位置")):
        g = data["grpc"][flag]
        yield [title, g["n"], g["control"], g["changed"], g["both"]]
    for experiment, left, right in (("M5", "buffered", "stream"), ("M6", "B", "D")):
        for profile, title in DELAYS.items():
            group = data["schedule"][experiment][profile]
            a, b = group[left], group[right]
            saved = (a["cost_ns"] / a["n"] - b["cost_ns"] / b["n"]) / 1e9
            yield [
                experiment,
                title,
                f"{a['strict']}/{a['n']} → {b['strict']}/{b['n']}",
                f"{a['requests']} → {b['requests']}",
                f"{saved:+.3f}",
            ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", type=Path, help="directory with the original replay logs and CSVs"
    )
    source = parser.parse_args().source
    data = json.loads((HERE / "summary.json").read_text(encoding="utf-8"))
    if source and aggregate(source) != data:
        raise SystemExit("Source digests or recomputed totals differ from summary.json")
    report = (HERE / "README.md").read_text(encoding="utf-8").splitlines()
    for cells in tables(data):
        row = "| " + " | ".join(map(str, cells)) + " |"
        if report.count(row) != 1:
            raise SystemExit(f"Expected exactly one report row: {row}")
    print(
        "PASS · SDK, reads, cache, gRPC, M5, M6" + (" + source files" if source else "")
    )


if __name__ == "__main__":
    main()
