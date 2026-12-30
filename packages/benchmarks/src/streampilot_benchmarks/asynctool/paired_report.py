"""Validate frozen assignments and report only matched, observed differences."""

import csv
import gzip
import json
import math
from collections import Counter
from itertools import zip_longest

from streampilot_benchmarks._json import digest, encode

from .agent import DONE, _unique
from .paired import assignments, save
from .paired_score import score
from .pilot import initial_request

CONTRASTS = {
    "E2": (("E2-B", "E2-A"), ("E2-C", "E2-B")),
    "E0": (
        ("E0-10", "E0-00"),
        ("E0-11", "E0-01"),
        ("E0-01", "E0-00"),
        ("E0-11", "E0-10"),
    ),
}


def _read(path):
    return json.loads(path.read_bytes(), object_pairs_hook=_unique)


def _valid_time(x):
    return type(x) in (int, float) and math.isfinite(x) and x >= 0


def _action(event):
    try:
        return json.loads(event["response"], object_pairs_hook=_unique)
    except ValueError:
        return event["response"]


def _check(m, row):
    trace = row["trace"]
    if not 1 <= len(trace) == row["steps"] <= m["budget"] or not _valid_time(
        row["latency"]
    ):
        raise ValueError("无效步数或耗时")
    calls = [(i, e) for i, e in enumerate(trace, 1) if e["kind"] != "auto_wait"]
    if (
        len(calls) != row["model_requests"]
        or len(trace) - len(calls) != row["auto_waits"]
    ):
        raise ValueError("模型请求或自动等待计数不一致")
    for (step, event), request in zip(calls, row["requests"], strict=True):
        if (
            request["step"] != step
            or not _valid_time(request["latency"])
            or type(request["limited"]) is not bool
            or any(
                type(request[k]) is not int or request[k] < 0
                for k in ("input_tokens", "output_tokens")
            )
            or any(
                encode(event[k]) != encode(request[k])
                for k in ("request", "response", "input_tokens", "output_tokens")
            )
        ):
            raise ValueError("请求记录与决策不符")
    for event in trace:
        if row["arm"] == "E2-D" and event["kind"] == "model_wait":
            raise ValueError("D 组禁止模型等待")
        if event["kind"] == "auto_wait" and (
            row["arm"] not in ("E2-C", "E2-D")
            or event["decision"] != ("WAIT" if m["version"] == 1 else "IDLE")
            or "request" in event
            or "response" in event
            or event["input_tokens"]
            or event["output_tokens"]
        ):
            raise ValueError("无效自动等待")
    if (
        not calls
        or calls[0][0] != 1
        or calls[0][1]["request"] != digest(initial_request(m, row["task"], row["arm"]))
    ):
        raise ValueError("首轮输入与冻结的题目或分组不一致")
    stop = row["stop"]
    done = (
        trace[-1]["kind"] == "model_decision"
        and _action(trace[-1]) == DONE
        and not row["requests"][-1]["limited"]
    )
    if (
        (stop == "all_completed") != done
        or stop == "turn_limit"
        and len(trace) != m["budget"]
        or stop
        not in (
            "all_completed",
            "invalid_action",
            "guard_stalled",
            "guard_limit",
            "turn_limit",
            "output_limit",
            "unapproved_write",
            "unconfirmed_effect",
        )
    ):
        raise ValueError("停止原因与轨迹不符")
    for k, value in score(m["tasks"][row["task"]], row).items():
        if encode(row[k]) != encode(value):
            raise ValueError(f"重新计分不一致 {k}")


def read_results(m, root):
    """Read raw checkpoints or the portable report. Check order before grouping."""
    if encode(_read(root / "manifest.json")) != encode(m):
        raise ValueError("结果清单与冻结清单不一致")
    index = _read(root / "index.json")
    if index["manifest_id"] != m["manifest_id"]:
        raise ValueError("索引不属于本次实验")
    bundle = root / "trials.jsonl.gz"
    expected = assignments(m)
    packed = None
    if bundle.exists():
        with gzip.open(bundle, "rt", encoding="utf-8") as stream:
            packed = [json.loads(line, object_pairs_hook=_unique) for line in stream]
        if len(packed) != len(expected):
            raise ValueError("归档记录数量不符")
    rows = []
    for i, (a, entry) in enumerate(zip(expected, index["rows"], strict=True)):
        if encode(a) != encode({k: entry[k] for k in a}):
            raise ValueError("分配与清单不一致")
        status = entry["status"]
        if status in ("not_run", "running", "error"):
            if "sha256" in entry or (packed is not None and packed[i] is not None):
                raise ValueError("未完成分配含有成绩")
            rows.append(None)
            continue
        if status != "complete":
            raise ValueError("未知分配状态")
        row = packed[i] if packed is not None else _read(root / str(i) / "result.json")
        if (
            digest(row) != entry["sha256"]
            or row["manifest_id"] != m["manifest_id"]
            or encode(a) != encode({k: row[k] for k in a})
        ):
            raise ValueError(f"结果摘要或分配不匹配 {i}")
        _check(m, row)
        rows.append(row)
    return index, rows


def _first(left, right, key):
    for i, (a, b) in enumerate(zip_longest(left["trace"], right["trace"]), 1):
        if a is None or b is None or key(a) != key(b):
            return i
    return None


def _behavior(e):
    return (
        e["kind"],
        encode(_action(e)) if "response" in e else None,
        e.get("guard", {}).get("decision"),
        e.get("feedback"),
    )


def _pairs(m, rows):
    table = {
        (a["task"], a["repeat"], a["arm"]): r
        for a, r in zip(assignments(m), rows, strict=True)
    }
    contrasts = CONTRASTS[m["experiment"]]
    if "E2-D" in m["arms"]:
        contrasts += (("E2-D", "E2-C"),)
    for new, base in contrasts:
        for block in m["blocks"]:
            task, repeat = block["task"], block["repeat"]
            a, b = table[task, repeat, base], table[task, repeat, new]
            data = {
                "contrast": f"{new} - {base}",
                "task": task,
                "repeat": repeat,
                "paired": a is not None and b is not None,
            }
            if m.get("strata"):
                data.update(m["strata"][task])
            if data["paired"]:
                data.update(
                    delta_passed=int(b["passed"]) - int(a["passed"]),
                    delta_requests=b["model_requests"] - a["model_requests"],
                    delta_latency_s=b["latency"] - a["latency"],
                    first_request_change=_first(a, b, lambda e: e.get("request")),
                    first_behavior_change=_first(a, b, _behavior),
                )
                if m["version"] == 2:
                    data.update(
                        joint_passed=a["passed"] and b["passed"],
                        base_requests=a["model_requests"],
                        new_requests=b["model_requests"],
                        new_omissions=len(set(b["omissions"]) - set(a["omissions"])),
                    )
            yield data


def _totals(pairs, *, extended):
    valid = [p for p in pairs if p["paired"]]
    totals = {
        "allocated": len(pairs),
        "paired": len(valid),
        "gains": sum(p["delta_passed"] == 1 for p in valid) if valid else None,
        "losses": sum(p["delta_passed"] == -1 for p in valid) if valid else None,
        "delta_passed": sum(p["delta_passed"] for p in valid) if valid else None,
        "delta_requests": sum(p["delta_requests"] for p in valid) if valid else None,
        "behavior_changes": sum(p["first_behavior_change"] is not None for p in valid)
        if valid
        else None,
    }
    if extended:
        joint = [p for p in valid if p["joint_passed"]]
        totals["joint_passed"] = len(joint) if valid else None
        totals["new_omissions"] = (
            sum(p["new_omissions"] for p in valid) if valid else None
        )
        for field in ("base_requests", "new_requests", "delta_requests"):
            totals["joint_" + field] = sum(p[field] for p in joint) if joint else None
    return totals


def _runtime_only(summary):
    arm = summary["arms"]["E2-D"]
    pair = summary["pairs"]["E2-D - E2-C"]
    checks = {
        "complete": summary["complete"] == summary["allocated"],
        "coverage": bool(pair["joint_passed"] and arm["auto_waits"]),
        "all_passed": arm["passed"] == arm["allocated"],
        "no_omissions": arm["omissions"] == 0,
        "no_losses": pair["losses"] == 0,
        "no_new_omissions": pair["new_omissions"] == 0,
        "no_model_wait": arm["model_waits"] == arm["incorrect_model_waits"] == 0,
        "valid_auto_wait": arm["incorrect_auto_waits"] == 0,
        "no_duplicates": arm["duplicate_effects"] == 0,
        "verified": arm["bad_evidence"] == 0,
    }
    return {"checks_met": all(checks.values()), "checks": checks}


def _trial(entry, r):
    if r is None:
        return entry
    fields = (
        "passed",
        "delivered",
        "stop",
        "latency",
        "model_requests",
        "steps",
        "auto_waits",
        "idle_requests",
        "incorrect_auto_waits",
        "incorrect_model_waits",
        "first_wrong_id",
        "first_wrong_tool",
        "first_wrong_params",
        "evidence_ok",
        "premature",
        "blocked",
        "repeated_proposals",
        "duplicate_effects",
        "input_tokens",
        "output_tokens",
    )
    return {
        **entry,
        **{k: r[k] for k in fields},
        "omissions": len(r["omissions"]),
        "omitted_ids": " ".join(r["omissions"]),
        "submitted": len(r["submitted"]),
        "executed": len(r["executed"]),
        "clock_ticks": sum("feedback" in e for e in r["trace"]),
        "model_waits": sum(e["kind"] == "model_wait" for e in r["trace"]),
        "wrong_id": r["first_wrong_id"] is not None,
        "wrong_tool": r["first_wrong_tool"] is not None,
        "bad_evidence": not r["evidence_ok"],
        "wrong_params": r["first_wrong_params"] is not None,
    }


def _summary(trials):
    observed = [r for r in trials if r["status"] == "complete"]
    times = sorted(r["latency"] for r in observed)
    n = len(times)
    counts = (
        "passed",
        "delivered",
        "model_requests",
        "steps",
        "auto_waits",
        "idle_requests",
        "incorrect_auto_waits",
        "incorrect_model_waits",
        "premature",
        "blocked",
        "repeated_proposals",
        "duplicate_effects",
        "input_tokens",
        "output_tokens",
        "omissions",
        "submitted",
        "executed",
        "clock_ticks",
        "model_waits",
        "wrong_params",
        "wrong_id",
        "wrong_tool",
        "bad_evidence",
    )
    return {
        "allocated": len(trials),
        "complete": n,
        **{k: sum(r[k] for r in observed) if n else None for k in counts},
        "stops": dict(Counter(r["stop"] for r in observed)),
        "p50_s": times[math.ceil(0.5 * n) - 1] if n else None,
        "p95_s": times[math.ceil(0.95 * n) - 1] if n else None,
    }


def _csv(path, rows):
    with path.open("x", encoding="utf-8", newline="") as f:
        fields = dict.fromkeys(k for r in rows for k in r)
        writer = csv.DictWriter(f, fieldnames=list(fields), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def _report(m, summary):
    def cell(value):
        if value is None:
            return "—"
        return f"{value:.3f}" if isinstance(value, float) else str(value)

    def table(headers, data, fields):
        lines = [
            "| 组别 | " + " | ".join(headers) + " |",
            "|---|" + "---:|" * len(headers),
        ]
        for name, r in data.items():
            lines.append(f"| {name} | " + " | ".join(cell(r[k]) for k in fields) + " |")
        return "\n".join(lines)

    arms = summary["arms"]
    sample = "开发" if m["split"] == "dev" else "保留"
    description = (
        "A 由模型等待，B 增加显式进度，C 在 B 的基础上允许自动等待。"
        if m["experiment"] == "E2"
        else "首位控制调度提示，次位控制精确重复拦截。四组均保留写入授权。"
    )
    if m["version"] == 2:
        description += f"协议 `{m['protocol']}`。"
    if "E2-D" in arms:
        description += (
            "D 复用 C 的调度器，移除模型的 WAIT 动作。D 与 C 的主比较是严格通过。"
        )
    sections = [
        f"# {m['experiment']} 配对{sample}实验",
        f"模型 `{m['model']}`，轨道 `{m['track']}`。{len(m['tasks'])} 个公开合成任务各重复 {m.get('repeats', 3)} 次。完成 {summary['complete']}/{summary['allocated']} 次分配。主指标 `{m['primary']}`。本表仅描述这批{sample}题。",
        description,
        "## 严格通过与成本",
        table(
            [
                "分配",
                "有记录",
                "严格通过",
                "全部送达",
                "模型请求",
                "自动等待",
                "空等请求",
                "输入 token",
                "输出 token",
                "p50 秒",
                "p95 秒",
            ],
            arms,
            (
                "allocated",
                "complete",
                "passed",
                "delivered",
                "model_requests",
                "auto_waits",
                "idle_requests",
                "input_tokens",
                "output_tokens",
                "p50_s",
                "p95_s",
            ),
        ),
        "全部送达按服务账本统计。严格通过还要求观察到匹配的成功回执、没有在途调用或错误等待，并正确结束。耗时从首次决策到停止，包含失败，按最近秩取分位数。缺测保留分配，其他列只统计有记录的样本，整组缺测显示为 —。",
        "## 行为与交付",
        table(
            [
                "模型错误等待",
                "自动错误等待",
                "错误 ID",
                "错参运行",
                "重复提议",
                "拦截",
                "提交",
                "执行",
                "重复生效",
                "漏操作",
                "过早完成",
            ],
            arms,
            (
                "incorrect_model_waits",
                "incorrect_auto_waits",
                "wrong_id",
                "wrong_params",
                "repeated_proposals",
                "blocked",
                "submitted",
                "executed",
                "duplicate_effects",
                "omissions",
                "premature",
            ),
        ),
        "## 配对差值",
        table(
            ["有效配对", "新增通过", "退步", "净通过", "请求差", "行为分歧"],
            summary["pairs"],
            (
                "paired",
                "gains",
                "losses",
                "delta_passed",
                "delta_requests",
                "behavior_changes",
            ),
        ),
        "差值为左组减右组。配对键为任务和重复序号。行为分歧比较动作、拦截、回执和等待来源。首次请求变化另列。",
    ]
    if m["version"] == 2:
        sections.extend(
            [
                "## 两组都严格通过时的请求数",
                table(
                    [
                        "共同通过",
                        "右组请求",
                        "左组请求",
                        "请求差",
                        "全部有效配对新增漏项",
                    ],
                    summary["pairs"],
                    (
                        "joint_passed",
                        "joint_base_requests",
                        "joint_new_requests",
                        "joint_delta_requests",
                        "new_omissions",
                    ),
                ),
                "共同通过的子集用于排查提前失败造成的请求减少。新增漏项按全部有效配对逐项核对，其他任务补做不能抵消。",
            ]
        )
    if "runtime_only" in summary:
        failed = [k for k, v in summary["runtime_only"]["checks"].items() if not v]
        sections.append(
            "D 组未通过的样本检查包括"
            + "、".join(f"`{item}`" for item in failed)
            + "。"
            if failed
            else "D 组通过本批样本检查。检查项和结果见分轮统计。"
        )
    sections.extend(
        [
            "## 分任务结果",
            table(
                [
                    "有记录",
                    "严格通过",
                    "全部送达",
                    "请求",
                    "自动等待",
                    "模型错误等待",
                    "漏操作",
                ],
                summary["tasks"],
                (
                    "complete",
                    "passed",
                    "delivered",
                    "model_requests",
                    "auto_waits",
                    "incorrect_model_waits",
                    "omissions",
                ),
            ),
            "[分配明细](trials.csv) · [逐对首处分歧](pairs.csv) · [分轮统计](summary.json) · [运行清单](manifest.json) · [记录索引](index.json) · [原始轨迹](trials.jsonl.gz)",
            f"清单摘要 `{m['manifest_id']}`。未预设非劣界值，不能据此认定非劣或推广到正式基准。",
        ]
    )
    return "\n\n".join(sections) + "\n"


def compare(m, root, out):
    try:
        index, rows = read_results(m, root)
    except (TypeError, KeyError, IndexError, AttributeError, EOFError) as e:
        raise ValueError("配对实验记录缺失或格式无效") from e
    trials = [_trial(a, r) for a, r in zip(index["rows"], rows, strict=True)]
    if m.get("strata"):
        for trial in trials:
            trial.update(m["strata"][trial["task"]])
    pairs = list(_pairs(m, rows))
    summary = {
        "manifest_id": m["manifest_id"],
        "allocated": len(rows),
        "complete": sum(r is not None for r in rows),
        "arms": {a: _summary([r for r in trials if r["arm"] == a]) for a in m["arms"]},
        "pairs": {
            name: _totals(
                [p for p in pairs if p["contrast"] == name], extended=m["version"] == 2
            )
            for name in dict.fromkeys(p["contrast"] for p in pairs)
        },
    }
    if "runtime_only" in m:
        summary["runtime_only"] = _runtime_only(summary)
    fields = [("task", "tasks"), ("repeat", "repeats")]
    if m.get("strata"):
        fields.extend([("shape", "shapes"), ("template", "templates")])
    for field, dest in fields:
        summary[dest] = {
            f"{value} / {arm}": _summary(
                [r for r in trials if r[field] == value and r["arm"] == arm]
            )
            for value in sorted({r[field] for r in trials})
            for arm in m["arms"]
        }
    out.mkdir(parents=True)
    save(out / "manifest.json", m)
    save(out / "index.json", index)
    save(out / "summary.json", summary)
    raw = "".join(encode(r) + "\n" for r in rows).encode()
    (out / "trials.jsonl.gz").write_bytes(gzip.compress(raw, mtime=0))
    _csv(out / "trials.csv", trials)
    _csv(out / "pairs.csv", pairs)
    (out / "report.md").write_text(_report(m, summary), encoding="utf-8")
    print(
        f"{m['experiment']} 已核对 {summary['complete']}/{len(rows)} 份记录",
        out / "report.md",
    )
    return 0 if summary["complete"] == len(rows) else 2
