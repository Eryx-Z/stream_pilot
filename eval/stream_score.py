"""Offline scoring for the paired Runtime experiment. Never supplies agent feedback."""

import random

from stream_benchmark import SEED, TIMEOUT
from streampilot_benchmarks.asynctool.agent import reference_steps
from streampilot_benchmarks.asynctool.policy import _invocation
from streampilot_benchmarks.asynctool.runner import summarize


def adjudicate(events, covered):
    """Failed trials cost the full session budget even if the model gave up early."""
    end = events[-1]
    ok = bool(
        covered
        and end["kind"] == "run.completed"
        and end["detail"] == "VERIFIED"
        and not any(
            e["kind"]
            in {"tool.denied", "tool.failed", "tool.timeout", "tool.discarded"}
            for e in events
        )
    )
    horizon = TIMEOUT * 10**9
    return ok, min(end["at_ns"], horizon) if ok else horizon


def upstream(tasks, accepted):
    """Score previously checked calls in submission order, including stopped trials."""
    from evalResult import EvalResult

    items = []
    for task, calls in zip(tasks, accepted, strict=True):
        grouped = {s["id"]: [] for s in task["raw_data"]}
        for key, text in calls:
            grouped[key].append(text)
        items.append(
            {
                "id": task["id"],
                "valid": {
                    "raw_data": task["raw_data"],
                    "valid_data": {
                        "current_model_response_extract": [
                            {k: v} for k, v in grouped.items()
                        ]
                    },
                },
            }
        )
    random.seed(SEED)
    acc, processes = EvalResult().compute_acc(items)
    return summarize(
        tasks, [{"acc": acc, "process_list": processes}], {t["id"]: {} for t in tasks}
    )


def controls(tasks):
    expected = [
        [
            (s["id"], _invocation(step))
            for s in t["raw_data"]
            for step in reference_steps(s)
        ]
        for t in tasks
    ]
    results = {}
    for name, calls, count in (
        ("reference", expected, len(tasks)),
        ("empty", [[] for _ in tasks], 0),
    ):
        report = upstream(tasks, calls)
        if report["passed"] != count:
            raise ValueError(f"invalid {name} control")
        results[name] = {k: v for k, v in report.items() if k != "tasks"}
        print(name, report["passed"], "/", len(tasks), flush=True)
    return results
