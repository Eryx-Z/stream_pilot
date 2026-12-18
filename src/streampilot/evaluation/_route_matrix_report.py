"""Offline H3 evidence checks and paired exploratory estimates."""

from pathlib import Path

from streampilot.core.journal import digest

from . import _files, _statistics, archive, report


def _check_admissions(root: Path, plan: dict, studies: dict, reports: dict) -> int:
    folder = archive._safe(root.resolve() / "admissions")
    seals = {}
    last_ns = admitted = 0
    for index, slot in enumerate(plan["runs"]):
        arm = slot["arm"]
        pair = index // len(studies)
        row = reports[arm]["runs"][pair]
        if row["evidence"] == "invalid" or row["starts"] > 1:
            raise ValueError(f"H3 {arm} 存在无效归档或重复启动")
        if not row["starts"]:
            continue
        if admitted != index:
            raise ValueError("H3 实际启动不符合先进先出顺序")
        study = studies[arm]
        entry = study["runs"][pair]
        (attempt,) = archive._history(root / arm, study, entry)
        start = attempt / "start.json"
        record = _files.read(folder / f"{slot['ordinal']:04}.json")
        worker, ns = record.get("worker"), record.get("admitted_ns")
        if (
            type(worker) is not int
            or not 1 <= worker <= plan["workers"]
            or (index < plan["workers"] and worker != index + 1)
            or type(ns) is not int
            or ns < last_ns
        ):
            raise ValueError("H3 启动槽或单调时钟记录无效")
        if worker in seals and not seals[worker].is_file():
            raise ValueError("H3 槽位在前次封存前被再次使用")
        expected = {
            **slot,
            "schedule_id": plan["schedule_id"],
            "worker": worker,
            "previous_seal": _files.checksum(seals[worker])
            if worker in seals
            else None,
            "admitted_ns": ns,
            "started_utc": _files.read(start)["started_utc"],
            "start_sha256": _files.checksum(start),
        }
        if digest(record) != digest(expected):
            raise ValueError("H3 调度与实际启动或前次封存证据不符")
        seals[worker] = attempt / "seal.json"
        admitted += 1
        last_ns = ns
    if sum(1 for _ in folder.glob("*.json")) != admitted:
        raise ValueError("H3 启动记录数量与归档不符")
    return admitted


def _align(rows: list[dict]) -> dict:
    aligned = {}
    for row in rows:
        event = row["interventions"][-1]
        key = (
            row["task_id"],
            row["position"],
            row["case_id"],
            row["repeat"],
            event["revision"],
            event["kind"],
        )
        if not event["measured"] or not event["final"] or key in aligned:
            raise ValueError("H3 末次修订未分配测量或重复")
        aligned[key] = row
    return aligned


def _comparisons(reports: dict, timeout_s: int) -> list[dict]:
    routed = _align(reports["routed"]["runs"])
    comparisons = []
    for arm in ("main", "small"):
        baseline = _align(reports[arm]["runs"])
        if routed.keys() != baseline.keys():
            raise ValueError("H3 场景、重复或修订未完全配对")
        pairs = [(routed[k], baseline[k]) for k in sorted(routed)]
        for subset in ("all", "local", "shared", "withdrawal"):
            result = _statistics._compare(pairs, subset, timeout_s * 1_000_000_000)
            comparisons.append(
                {
                    "hypothesis": "H3",
                    "candidate": "routed",
                    "reference": arm,
                    "decision": "exploratory",
                    **_statistics._number(result),
                }
            )
    return comparisons


def analyze(root: Path, plan: dict, studies: dict) -> dict:
    reports = {arm: report.analyze(root / arm) for arm in studies}
    if len({digest(r["preparations"]) for r in reports.values()}) != 1:
        raise ValueError("H3 组间中立前缀或准备记录不一致")
    admitted = _check_admissions(root, plan, studies, reports)
    return {
        **{k: v for k, v in plan.items() if k != "runs"},
        "planned": len(plan["runs"]),
        "admitted": admitted,
        "live": all(r["live"] for r in reports.values()),
        "bootstrap": reports["main"]["bootstrap"],
        "summary": {arm: r["summary"]["patch_async"] for arm, r in reports.items()},
        "comparisons": _comparisons(reports, studies["main"]["timeout_s"]),
    }
