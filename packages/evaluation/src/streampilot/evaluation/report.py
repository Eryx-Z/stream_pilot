"""Reopen a frozen local experiment without resuming, connecting or dispatching."""

import fcntl
import sqlite3
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from statistics import median
from zipfile import BadZipFile

from streampilot.providers import profiles

from . import _charges, _report_storage, _statistics, archive, diagnosis, manifest
from ._measurements import Trace
from ._mechanisms import mechanisms

_ERRORS = (
    ValueError,
    OSError,
    TypeError,
    KeyError,
    IndexError,
    AttributeError,
    ArithmeticError,
    RecursionError,
    sqlite3.Error,
    BadZipFile,
)


def is_live_profile(profile: dict) -> bool:
    """Only validated, explicitly registered measured transports can qualify."""
    return profiles.measured(profile)


@contextmanager
def _reader(root: Path) -> Iterator[None]:
    lock = root / ".writer"
    if lock.is_symlink():
        raise ValueError("归档锁不能是符号链接")
    if not lock.exists():
        yield
        return
    with lock.open("rb") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("实验仍在写入，请待归档完成后复评") from exc
        yield


def _failure(error: Exception) -> str:
    # Never embed absolute archive paths, untrusted file names or database rows.
    if type(error) is ValueError:
        raw = str(error)
        known = {
            "service.jsonl",
            "events.jsonl",
            "requests.jsonl",
            "observations.jsonl",
            "run.json",
            "scores.json",
            "manifest.json",
            "state.sqlite3",
            "seal.json",
            "start.json",
            "inputs.json",
            "normalized.json",
            "report.xlsx",
            "reads.sqlite3",
            "writes.sqlite3",
        }
        files = sorted(known.intersection(Path(word).name for word in raw.split()))
        reason = raw.split(" /", 1)[0].split(" {", 1)[0][:160]
        return " ".join([reason, *files])
    return "证据格式无效或不完整"


def _missing(kind: str, reason: str) -> dict:
    return {
        "category": "infrastructure",
        "type": "archive",
        "event_seq": None,
        "code": f"EVIDENCE_{kind.upper()}",
        "actual": reason,
        "expected": "清单对应的完整封存与可核验的原始证据",
    }


def _entry(root: Path, m: dict, entry: dict) -> dict:
    starts = 0
    run = None
    issue = None
    evidence = "verified"
    try:
        history = archive._history(root, m, entry)
        starts = len(history)
        if not archive.run_path(root, entry).exists():
            if (
                history
                and (history[-1] / "seal.json").exists()
                and not (history[-1] / "stage").is_dir()
            ):
                raise ValueError("封存后的运行目录缺失")
            evidence = "interrupted" if starts else "missing"
            issue = _missing(
                evidence, "已登记但未完成归档" if starts else "未找到启动或归档证据"
            )
        else:
            verified = archive.read_run(root, m, entry)
            _report_storage.validate(verified, m)
            run = verified
    except _ERRORS as exc:
        evidence = "invalid"
        issue = _missing(evidence, _failure(exc))
    t = Trace(entry["case_id"], run, m["mode"])
    state = t.run.get("state", {})
    if run is not None:
        issue = t.score["first_issue"]
    path = Path("runs") / entry["case_id"] / entry["policy"] / str(entry["repeat"])
    records = _charges.calls(run, m["profile"]) if run else []
    strict = t.score.get("strict_success", False)
    unknown = int(run is None or starts != 1)
    metrics = mechanisms(t)
    if not run:
        metrics["safety"]["unverified"] = 1
    return {
        **entry,
        **{k: t.case[k] for k in ("task_id", "family", "position")},
        "evidence": evidence,
        "evidence_path": path.as_posix(),
        "starts": starts,
        "incomplete_starts": max(0, starts - int(bool(run))),
        "run_id": state.get("run_id"),
        "status": state.get("status"),
        "freeze_reason": state.get("freeze_reason"),
        "infrastructure": bool(issue and issue["category"] == "infrastructure"),
        "triggered": t.score.get("triggered", False),
        "strict_success": strict,
        "final_success": t.score.get("final_success", False),
        "first_issue": issue,
        "first_failure": t.score.get("first_failure"),
        "replay_command": diagnosis.replay_command(entry) if run else None,
        "missing": t.run.get("missing", []),
        "prefix_restored": t.run.get("prefix_restored", False),
        "interventions": t.interventions(),
        "calls": records,
        "usage": _charges.usage(records, int(strict), unknown),
        **metrics,
    }


def _preparation(root: Path, m: dict, entry: dict) -> dict:
    row = {k: entry[k] for k in ("case_id", "repeat")}
    try:
        prepared = archive.read_prefix(root, m, entry)
        prefix = prepared["prefix"]
        state = prefix["state"] if prefix else prepared.get("read_failure")
        return {
            **row,
            "preparation_ns": prepared["preparation_ns"],
            "digest": prefix["digest"] if prefix else None,
            "error": prepared["error"],
            "attempts": len(state["requests"]) if state else None,
            "sends": sum(e["type"] == "tool.sent" for e in state["events"])
            if state
            else None,
        }
    except _ERRORS as exc:
        return {
            **row,
            "preparation_ns": None,
            "digest": None,
            "error": _missing("invalid", _failure(exc)),
            "attempts": None,
            "sends": None,
        }


def _ratio(count: int, total: int) -> float | None:
    return count / total if total else None


def _latency(events: list[dict], cap: int) -> dict:
    counts = Counter(e["status"] for e in events)
    observed = [e for e in events if not e["infrastructure"]]
    applicable = [e for e in observed if e["status"] not in {"unchanged", "superseded"}]
    unresolved = sum(e["status"] in {"missing", "unresolved"} for e in applicable)

    def values(field: str) -> list[int]:
        return [e[field] for e in observed if e.get(field) is not None]

    def p50(field: str) -> float | None:
        samples = values(field)
        return median(samples) if samples else None

    capped = [
        min(e["recovery_ns"], cap) if e["status"] == "exact" else cap
        for e in applicable
    ]
    return {
        "planned": len(events),
        "infrastructure": len(events) - len(observed),
        "eligible": len(applicable),
        "triggered": sum(e["triggered"] for e in events),
        **{
            k: counts[k]
            for k in (
                "missing",
                "superseded",
                "unchanged",
                "unresolved",
                "upper_bound",
                "exact",
            )
        },
        "unrecovered": unresolved,
        "unrecovered_rate": _ratio(unresolved, len(applicable)),
        "p50_ns": p50("recovery_ns"),
        "published": len(values("publication_ns")),
        "publication_p50_ns": p50("publication_ns"),
        "registration_p50_ns": p50("registration_ns"),
        "registration_samples": len(values("registration_ns")),
        "capped_p50_ns": median(capped) if capped else None,
        "cap_ns": cap,
        "barrier_wait_p50_ns": p50("barrier_wait_ns"),
        "barrier_wait_samples": len(values("barrier_wait_ns")),
        "first_token_p50_ns": p50("first_token_ns"),
        "first_token_samples": len(values("first_token_ns")),
        "first_validated_p50_ns": p50("first_validated_ns"),
        "first_validated_samples": len(values("first_validated_ns")),
        "installed_p50_ns": p50("installed_ns"),
        "installed_samples": len(values("installed_ns")),
    }


def _group(rows: list[dict], cap: int) -> dict:
    planned = len(rows)
    valid = [r for r in rows if r["evidence"] == "verified"]
    eligible = [r for r in valid if not r["infrastructure"]]
    final = sum(r["final_success"] for r in eligible)
    strict = sum(r["strict_success"] for r in eligible)
    triggered = sum(r["triggered"] for r in rows)
    all_events = [
        {**e, "infrastructure": r["infrastructure"]}
        for r in rows
        for e in r["interventions"]
        if e["measured"]
    ]
    calls = [c for r in rows for c in r["calls"]]
    unknown = sum(r["usage"]["unknown_runs"] for r in rows)

    def totals(key: str) -> dict:
        return {k: sum(r[key][k] for r in rows) for k in rows[0][key]}

    reads = totals("reads")
    safety = totals("safety")
    work = totals("work")
    reads.update(
        reuse_rate=_ratio(reads["reused"], reads["completed"]),
        inflight_rate=_ratio(reads["inflight_adopted"], reads["inflight"]),
        obsolete_rate=_ratio(reads["obsolete_adopted"], reads["obsolete_deliveries"]),
    )
    safety.update(
        observed_runs=sum(r["run_id"] is not None for r in valid),
        wrong_reuse_rate=_ratio(safety["wrong_reuse"], safety["reuse_bindings"]),
        stale_dispatch_runs=sum(bool(r["safety"]["stale_dispatches"]) for r in valid),
        invalid_publication_runs=sum(
            bool(r["safety"]["invalid_publications"]) for r in valid
        ),
    )
    events = [e for e in all_events if e["final"]]
    return {
        "planned": planned,
        "tasks": len({r["task_id"] for r in rows}),
        "verified": len(valid),
        "eligible": len(eligible),
        "infrastructure": planned - len(eligible),
        "not_started": sum(r["status"] == "NOT_STARTED" for r in valid),
        "retried_runs": sum(r["starts"] > 1 for r in rows),
        "incomplete_starts": sum(r["incomplete_starts"] for r in rows),
        "evidence": dict(Counter(r["evidence"] for r in rows)),
        "issues": dict(
            Counter(r["first_issue"]["category"] for r in rows if r["first_issue"])
        ),
        "trigger_misses": dict(
            Counter(
                r["missing"][0]["reason"]
                if r["missing"]
                else (r["first_issue"] or {}).get("code", "unknown")
                for r in rows
                if not r["triggered"]
            )
        ),
        "triggered": triggered,
        "trigger_rate": _ratio(triggered, planned),
        "final_success": final,
        "final_rate": _ratio(final, len(eligible)),
        "strict_success": strict,
        "strict_rate": _ratio(strict, len(eligible)),
        "strict_including_infrastructure": _ratio(strict, planned),
        "final_including_infrastructure": _ratio(final, planned),
        "usage": _charges.usage(calls, strict, unknown),
        "work": work,
        "reads": reads,
        "safety": safety,
        "recovery": _latency([e for e in events if e["kind"] == "change"], cap),
        "withdrawal": _latency([e for e in events if e["kind"] == "withdrawal"], cap),
        "earlier": _latency([e for e in all_events if not e["final"]], cap),
        "stop_latency_ns": None,
        "missed_escalation_rate": None,
    }


def _measured(call: dict) -> bool:
    """Archive verification already binds the profile, payload, counters and price."""
    return (
        not call["prefix"]
        and call["wire_sends"] == 1
        and call["delivered_ns"] is not None
        and not call["token_errors"]
        and (call["input_tokens"] or 0) > 0
        and (call["output_tokens"] or 0) > 0
        and call["cost_usd"] is not None
    )


def analyze(root: Path) -> dict:
    """Re-score every assignment, preserving incomplete and unstarted slots."""
    root = root.resolve()
    with _reader(root):
        m = manifest.load(root / "manifest.json", analysis=True)
        prepared = {}
        rows = []
        for entry in m["runs"]:
            key = (entry["case_id"], entry["repeat"])
            if m["mode"] == "same_state" and key not in prepared:
                prepared[key] = _preparation(root, m, entry)
            rows.append(_entry(root, m, entry))
    registered = is_live_profile(m["profile"])
    measured = {
        row["policy"]
        for row in rows
        if registered and any(_measured(call) for call in row["calls"])
    }
    summary = {
        policy: _group(
            [r for r in rows if r["policy"] == policy], int(m["timeout_s"] * 1e9)
        )
        for policy in m["policies"]
    }
    return {
        "schema_version": 1,
        "report_version": 1,
        "manifest": m,
        "live": bool(measured) and measured == set(m["policies"]),
        "measured_policies": sorted(measured),
        "bootstrap": {
            "unit": "task_id",
            "resamples": _statistics.RESAMPLES,
            "seed": _statistics.SEED,
            "percentiles": [0.025, 0.975],
            "interpolation": "linear",
        },
        "preparations": list(prepared.values()),
        "runs": rows,
        "summary": summary,
        "comparisons": _statistics.comparisons(
            m, rows, live=registered, measured_policies=measured
        ),
    }


def generate(root: Path, out: Path) -> dict:
    from ._report_output import write

    target = out.resolve()
    if target.is_relative_to(root.resolve()) or out.is_symlink() or target.exists():
        raise ValueError("请指定归档之外尚不存在的新报告目录")
    report = analyze(root)
    write(target, report)
    return report
