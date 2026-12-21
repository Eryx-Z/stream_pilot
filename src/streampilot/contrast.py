"""Compare model policies using audited, matched observations from each suite."""

import argparse
import json
from collections import Counter
from collections.abc import Iterable
from pathlib import Path

from .asynctool.compare import _load
from .benchmarks import ROOT, verify_source
from .core.journal import digest
from .swe_shift.manifest import ARMS, FAMILIES, PILOT_ID, checked, read
from .swe_shift.report import collect, model_context


def _paired(values: Iterable[tuple[bool, bool]]) -> dict:
    """Counts only. In particular an empty intersection has no percentage."""
    counts = Counter(values)
    both = counts[True, True]
    lost, gained = counts[True, False], counts[False, True]
    n = counts.total()
    if n != both + gained + lost + counts[False, False]:
        raise ValueError("配对结果需要二元判定")
    return {
        "n": n,
        "baseline": both + lost,
        "streampilot": both + gained,
        "both": both,
        "baseline_only": lost,
        "streampilot_only": gained,
        "neither": counts[False, False],
        "delta_pp": round(100 * (gained - lost) / n, 4) if n else None,
    }


def asynctool(baseline: Path, streampilot: Path, delay: int) -> dict:
    """Reconcile each score with the upstream records before comparing policies."""
    left = _load(baseline, delay, require_trace=True)
    right = _load(streampilot, delay, require_trace=True)
    agents = {}
    for policy, root, (settings, rows, totals) in (
        ("baseline", baseline, left),
        ("streampilot", streampilot, right),
    ):
        if settings.pop("policy") != policy:
            raise ValueError("AsyncTool 对照组或实验组策略不符")
        version = settings.pop("policy_version", None)
        runner = read(root / "config.json")["runner"]
        settings["runner"] = {
            k: v for k, v in runner.items() if k not in ("input_path", "save_path_dir")
        }
        agents[policy] = {
            **totals,
            **({"policy_version": version} if version is not None else {}),
            **{
                key: sum(r[key] for r in rows.values())
                for key in ("turns", "input_tokens", "output_tokens")
            },
        }
    a, b = left[1], right[1]
    if (
        left[0] != right[0]
        or list(a) != list(b)
        or any(a[k]["subtask_count"] != b[k]["subtask_count"] for k in a)
    ):
        raise ValueError("模型、预算、输入或子任务分配不同")

    def count(keys):
        return _paired((a[k]["acc_final"], b[k]["acc_final"]) for k in keys)

    return {
        "suite": "asynctool",
        "settings": {**left[0], "delay": delay},
        "agents": agents,
        "acc_final": count(a),
        "by_subtask_count": {
            str(n): count(k for k in a if a[k]["subtask_count"] == n)
            for n in sorted({x["subtask_count"] for x in a.values()})
        },
        "gained": [k for k in a if a[k]["acc_final"] < b[k]["acc_final"]],
        "lost": [k for k in a if a[k]["acc_final"] > b[k]["acc_final"]],
    }


def _swe_metrics(pairs: list[tuple[dict, dict]]) -> dict:
    """Evaluate only jointly valid cells. Keep both branches separate."""
    result = {"n": len(pairs)}
    result["usage"] = {
        policy: {
            k: sum(pair[i]["context"]["usage"][k] for pair in pairs)
            for k in ("model_calls", "prompt_tokens", "completion_tokens")
        }
        for i, policy in enumerate(("baseline", "streampilot"))
    }
    for arm in ARMS:
        result[arm] = {"strict_success": _paired((a[arm], b[arm]) for a, b in pairs)}
        for metric in (
            "task_success",
            "fresh_evidence_acquired",
            "preservation_pass",
            "recovery_complete",
        ):
            result[arm][metric] = _paired(
                (a["vectors"][arm][metric], b["vectors"][arm][metric]) for a, b in pairs
            )
    return result


def _contexts(roots: list[Path], report: dict, plan: dict, policy: str) -> dict:
    folders = {
        p.parent.name: p.parent
        for root in roots
        for p in root.glob("cells/*/pair.json")
    }
    return {
        row["cell"]: model_context(
            folders[row["cell"]], row, plan["reference_agent"], policy
        )
        for row in report["pairs"]
        if row["state"] == "valid_pair"
    }


def swe_shift(
    baseline: list[Path], streampilot: list[Path], plan: dict, family: str
) -> dict:
    a = collect(baseline, plan, family, agent="local")
    b = collect(streampilot, plan, family, agent="streampilot")
    if a["images"] != b["images"]:
        raise ValueError("两种策略的任务镜像不同")
    rows = list(zip(a["pairs"], b["pairs"], strict=True))
    if any(x["cell"] != y["cell"] for x, y in rows):
        raise ValueError("两组配对单元不同")
    left = _contexts(baseline, a, plan, "openai_reference")
    right = _contexts(streampilot, b, plan, PILOT_ID)
    valid = []
    for x, y in rows:
        if x["state"] == y["state"] == "valid_pair":
            cell = x["cell"]
            if any(
                left[cell][k] != right[cell][k]
                for k in ("budget_sha256", "config_sha256")
            ):
                raise ValueError(f"两组实际预算或模型配置不同 {cell}")
            valid.append(({**x, "context": left[cell]}, {**y, "context": right[cell]}))
    same = [
        (x, y)
        for x, y in valid
        if x["prefix_snapshot_digest"] == y["prefix_snapshot_digest"]
    ]
    groups = {}
    for case_id, case in plan["cases"].items():
        if case["family_id"] == family:
            groups.setdefault(case["instance_id"], set()).add(case_id)
    return {
        "suite": "swe-shift",
        "official": False,
        "family": family,
        "manifest_sha256": digest(plan),
        "agents": {
            key: {"summary": report["summary"], "collection_sha256": digest(report)}
            for key, report in (("baseline", a), ("streampilot", b))
        },
        "valid_pairs": _paired(
            (x["state"] == "valid_pair", y["state"] == "valid_pair") for x, y in rows
        ),
        "common": _swe_metrics(valid),
        "same_snapshot": _swe_metrics(same),
        "same_snapshot_and_history": _swe_metrics(
            [
                (x, y)
                for x, y in same
                if x["context"]["history_sha256"] == y["context"]["history_sha256"]
            ]
        ),
        "by_instance": {
            task: _swe_metrics(
                [(x, y) for x, y in valid if x["cell"].split("@")[0] in cases]
            )
            for task, cases in groups.items()
        },
    }


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m streampilot benchmarks contrast",
        description="按原始记录比较基线与 StreamPilot",
    )
    suites = parser.add_subparsers(dest="suite", required=True)
    at = suites.add_parser("asynctool", help="比较相同延迟的两次模型运行")
    at.add_argument("--delay", required=True, type=int, choices=(0, 1))
    swe = suites.add_parser("swe-shift", help="在同一场景家族内按单元比较两种策略")
    swe.add_argument("--repo", type=Path, default=ROOT / "swe-shift")
    swe.add_argument("--manifest", required=True, type=Path)
    swe.add_argument("--family", required=True, choices=FAMILIES)
    for cmd in (at, swe):
        for policy in ("baseline", "streampilot"):
            cmd.add_argument(
                "--" + policy,
                required=True,
                type=Path,
                nargs="+" if cmd is swe else None,
            )
        cmd.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.suite == "asynctool":
            result = asynctool(args.baseline, args.streampilot, args.delay)
        else:
            plan = checked(
                args.manifest, args.repo, verify_source("swe-shift", args.repo)
            )
            result = swe_shift(args.baseline, args.streampilot, plan, args.family)
    except (KeyError, TypeError, IndexError) as exc:
        raise ValueError(f"对照记录格式错误 {exc}") from exc
    text = json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with args.out.open("x") as stream:
            stream.write(text + "\n")
    print(text)
    return 0
