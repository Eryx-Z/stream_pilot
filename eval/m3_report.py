"""Verify the recorded Agent comparisons and build a portable event timeline."""

import argparse
import asyncio
import json
from collections import Counter
from pathlib import Path
from statistics import median

import recovery_01 as recovery
import write_01 as write
from verify_paired import check_timings

from streampilot._json import load_object
from streampilot.agent import replay_trace
from streampilot.replay_view import render_agent

READS = {
    "expensive": "A 较慢",
    "short": "两次短读取",
    "parallel": "两次长读取并行",
    "serial": "单槽串行",
    "renamed": "中文指令与工具别名",
    "changed": "A 版本变化",
}
WRITES = {
    "confirmed": "写入确认",
    "lost_ack": "提交后丢失回执",
    "pending": "效果未知",
    "rejected": "服务拒绝",
    "changed": "目标被修改",
    "withdrawn": "交付后撤回",
    "denied": "应用拒绝授权",
}


def rows(root, name):
    recorded = [
        load_object(line) for line in (root / f"{name}.jsonl").read_bytes().splitlines()
    ]
    requests = [t["usage"] for row in recorded for t in row["turns"]]
    check_timings(root / f"{name}-timing.log.gz", requests)
    return recorded


def timing(row):
    """Milliseconds from the two-revision, completed recovery trials only."""
    events = replay_trace(json.dumps(row["trace"]))

    def at(kind, revision):
        return next(
            e.at_ns for e in events if e.kind == kind and e.revision == revision
        )

    edit = at("user.amendment", 2)
    first = at("tool.started", 1)
    second = [e for e in events if e.revision == 2]
    starts = [e.at_ns for e in second if e.kind == "tool.started"]
    ends = [e.at_ns for e in second if e.kind == "tool.completed"]
    if len(starts) != len(ends) or len(starts) not in (1, 2):
        raise ValueError("expected one or two completed reads after the edit")
    # Only the initial successful read can end before m1. The blocked read
    # cannot be discarded until both the stream and the first read have ended.
    ns = {
        "first": first,
        "overlap": max(
            0, min(at("inference.completed", 1), at("tool.completed", 1)) - first
        ),
        "discard": at("tool.discarded", 1) - edit,
        "resume": at("inference.started", 2) - edit,
        "retire": at("tool.retired", 1) - edit,
        "first_after_edit": min(starts) - edit,
        "parallel": max(0, min(ends) - max(starts)) if len(starts) == 2 else 0,
    }
    return {k: v / 1e6 for k, v in ns.items()}


async def reads(root, groups, *, explicit):
    data = rows(root, "explicit" if explicit else "recovery")
    prefix = "明确 ID" if explicit else "原始措辞"
    assignments = recovery.assignments(3, explicit_ids=explicit)
    pairs = {k: [] for k in READS}
    passed = Counter()
    totals = [Counter(), Counter()]
    for (case, reuse), row in zip(assignments, data, strict=True):
        ok = await recovery.verify(case, reuse, row)
        passed[reuse] += int(ok)
        totals[reuse].update(
            {k: v for k, v in recovery.metrics(row).items() if v is not None}
        )
        if not ok and (
            explicit or row["trace"]["events"][-1]["kind"] != "run.cancelled"
        ):
            raise ValueError("unexpected recovery failure")
    if (passed[False], passed[True]) != ((18, 18) if explicit else (3, 15)):
        raise ValueError("recovery score mismatch")
    for a, b in zip(data[::2], data[1::2], strict=True):
        if a["case"] != b["case"] or a["turns"][0] != b["turns"][0]:
            raise ValueError("inconsistent initial batch")
        pairs[a["case"]].append((b, a) if a["names"]["reuse"] else (a, b))
    for i, label in enumerate(("restart", "reuse")):
        stats = totals[i]
        print(
            prefix,
            label,
            f"{passed[bool(i)]}/18",
            {
                k: stats[k]
                for k in (
                    "requests",
                    "new_reads",
                    "retained",
                    "input_tokens",
                    "output_tokens",
                )
            },
        )
    if explicit:
        samples = [timing(row) for row in data]
        print(
            "recovery median (ms)",
            {k: round(median(s[k] for s in samples), 4) for k in samples[0]},
        )
        print(
            "new inference scheduled before old worker retired",
            sum(s["resume"] < s["retire"] for s in samples),
            "of",
            len(samples),
        )
        for i, label in enumerate(("restart", "reuse")):
            selected = [
                s
                for row, s in zip(data, samples, strict=True)
                if row["names"]["reuse"] == bool(i)
            ]
            print(
                label,
                "median first read after edit (ms)",
                round(median(s["first_after_edit"] for s in selected), 1),
            )
        print(
            "parallel restart median read overlap (ms)",
            round(
                median(timing(before)["parallel"] for before, _ in pairs["parallel"]), 1
            ),
        )
    for key, pairs_for_case in pairs.items():
        times = []
        for i, (before, after) in enumerate(pairs_for_case, 1):
            groups[f"{prefix} · {READS[key]} · {i} / 3"] = {
                "全部重读": json.dumps(before["trace"]),
                "选择性复用": json.dumps(after["trace"]),
            }
            times.append(
                tuple(recovery.metrics(r)["after_edit_ms"] for r in (before, after))
            )
        if explicit:
            print(
                key,
                "after edit (ms)",
                median(a for a, b in times),
                median(b for a, b in times),
                "paired median saving",
                round(median(a - b for a, b in times), 1),
            )


async def writes(root, groups):
    original = rows(root, "write")
    final = rows(root, "write-final")
    resources = rows(root, "replace")
    for case, a, b, resource in zip(
        write.CASES, original, final, resources, strict=True
    ):
        initial = await write.verify(case, a, static=True)
        current = await write.verify(case, b)
        transferred = await write.verify(case, resource, replace=True)
        if (
            not current
            or not transferred
            or b["turns"][0] != resource["turns"][0]
            or initial != (case.name != "lost_ack")
            or (
                not initial
                and a["trace"]["events"][-1]["detail"] != "WRITE_ALREADY_REQUESTED"
            )
        ):
            raise ValueError(f"unexpected write outcome in {case.name}")
        groups[f"写入 · {WRITES[case.name]}"] = {
            "始终列出动作": json.dumps(a["trace"]),
            "确认后移除动作": json.dumps(b["trace"]),
            "JSON 条件更新": json.dumps(resource["trace"]),
        }
    print("write 6/7 → 7/7, one blocked duplicate in the initial experiment")
    print("JSON replacement 7/7 with a matching initial turn in each case")


async def build(root):
    groups = {}
    await reads(root, groups, explicit=True)
    await writes(root, groups)
    await reads(root, groups, explicit=False)
    return render_agent(groups)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    html = asyncio.run(build(args.root))
    with args.out.open("x", encoding="utf-8") as f:
        f.write(html)
