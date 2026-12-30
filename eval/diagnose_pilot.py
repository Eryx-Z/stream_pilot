"""Diagnose the 2026-12-19 pause using saved traces and isolated in-memory APIs only."""

import argparse
import csv
import json
import sys
from collections import Counter
from copy import deepcopy
from pathlib import Path

from streampilot_benchmarks.asynctool.agent import reference_steps
from streampilot_benchmarks.asynctool.compare import _load
from streampilot_benchmarks.benchmarks import verify_source
from streampilot_benchmarks.contrast import asynctool
from streampilot_benchmarks.swe_shift.report import report

ROOT = Path("runs/benchmarks")
BASE = ROOT / "all-20261218"
PILOT = ROOT / "sp-20261219"
WRITES = {"comment", "create_ticket", "place_order", "send_message"}


def read(path):
    return json.loads(path.read_bytes())


def simulators():
    source = ROOT / "asynctool"
    verify_source("asynctool", source)
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(source / "AsyncTool"))
    from executer.local.MessageApiHandler import MessageApiHandler
    from executer.local.PostingApiHandler import PostingApiHandler
    from executer.local.TicketApiHandler import TicketApiHandler
    from executer.local.TradingBotHandler import TradingBotHandler
    from executer.local.VehicleControlHandler import VehicleControlHandler

    return {
        "TwitterAPI": PostingApiHandler,
        "MessageAPI": MessageApiHandler,
        "TicketAPI": TicketApiHandler,
        "TradingBot": TradingBotHandler,
        "VehicleControlAPI": VehicleControlHandler,
    }


def replay(classes, raw, texts):
    (name,) = raw["initial_config"]
    handler = classes[name](texts, deepcopy(raw["initial_config"]))
    handler._execute_funcs(texts)
    return handler.class_instance


def match(ref, actions):
    """Length of the longest reference prefix covered in order, and its endpoint."""
    n = end = 0
    for i, a in enumerate(actions, 1):
        if n < len(ref) and a == ref[n]:
            n += 1
            end = i
    return n, end


def normalized(a):
    """Sensitivity only. Keep all other arguments and the saved state verdict."""
    params = a["params"].copy()
    name = a["func_name"]
    if name == "get_user_tickets" and isinstance(params.get("status"), str):
        params["status"] = params["status"].lower()
    if name == "adjustClimateControl" and params.get("unit") == "celsius":
        del params["unit"]
    if name == "create_ticket" and params.get("priority") == 1:
        del params["priority"]
    return {**a, "params": params}


def first_gap(ref, actions, turns, n, end):
    if n == len(ref):
        return "state", "", "", "", ""
    want = ref[n]
    name = want["func_name"]
    if want in actions[:end]:
        return "earlier", n + 1, name, turns[actions.index(want)], ""
    for i in range(end, len(actions)):
        if actions[i]["func_name"] == name:
            x, y = want["params"], actions[i]["params"]
            keys = [
                k
                for k in sorted(x.keys() | y.keys())
                if k not in x or k not in y or x[k] != y[k]
            ]
            return "params", n + 1, name, turns[i], "|".join(keys)
    return "missing", n + 1, name, "", ""


def subtask(classes, raw, score, calls, texts, delay):
    turns = [i for i, a in enumerate(calls, 1) if a["id"] == raw["id"]]
    actions = [calls[i - 1] for i in turns]
    if reference_steps({"id": raw["id"], "ground_truth": texts}) != actions:
        raise ValueError(f"Saved action order differs for {raw['id']}")
    ref = reference_steps(raw)
    n, end = match(ref, actions)
    coverage = score["check_execute_result"]
    state = score["check_class_instance"]["valid"]
    if (n, len(ref), n == len(ref)) != (
        coverage["matched_count"],
        coverage["total_count"],
        coverage["valid"],
    ):
        raise ValueError(f"Coverage mismatch for {raw['id']}")
    ok = state and coverage["valid"]
    gap, step, func, turn, fields = (
        first_gap(ref, actions, turns, n, end) if not ok else ("", "", "", "", "")
    )
    duplicates = {
        i
        for i, a in enumerate(actions)
        if a["func_name"] in WRITES and a in actions[:i]
    }
    pending = {
        i
        for i in duplicates
        if turns[i] - turns[i - 1] <= delay and actions[i] == actions[i - 1]
    }
    checks = {"original": ok, "drop_pending": ok, "drop_repeats": ok}
    checks["normalize"] = state and match(
        list(map(normalized, ref)), list(map(normalized, actions))
    )[0] == len(ref)
    differing = []
    if duplicates or (
        gap == "state"
        and classes.keys() >= raw["initial_config"].keys()
        and len(raw["initial_config"]) == 1
    ):
        expected = replay(classes, raw, raw["ground_truth"])
        actual = replay(classes, raw, texts)
        if (actual == expected) != state:
            raise ValueError(f"State mismatch for {raw['id']}")
        differing = sorted(
            k
            for k, v in vars(expected).items()
            if not k.startswith("_") and v != getattr(actual, k)
        )
        for label, removed in (("drop_pending", pending), ("drop_repeats", duplicates)):
            kept = [a for i, a in enumerate(actions) if i not in removed]
            filtered = [t for i, t in enumerate(texts) if i not in removed]
            checks[label] = (
                match(ref, kept)[0] == len(ref)
                and replay(classes, raw, filtered) == expected
            )
    return checks, {
        "subtask": raw["id"],
        "state_ok": int(state),
        "gap": gap,
        "ref_step": step,
        "function": func,
        "candidate_turn": turn,
        "fields": fields,
        "duplicate_writes": "|".join(
            f"{turns[i]}-{actions[i]['func_name']}" for i in sorted(duplicates)
        ),
        "pending_duplicates": "|".join(str(turns[i]) for i in sorted(pending)),
        "state_fields": "|".join(differing),
    }


def passing_prefixes(classes, inputs, calls, grouped):
    """Stop after each global call. Require every subtask to pass both checks."""
    passing = set(range(1, len(calls) + 1))
    for raw in inputs:
        ref = reference_steps(raw)
        expected = replay(classes, raw, raw["ground_truth"])
        actions = []
        ok = False
        for i, action in enumerate(calls, 1):
            if action["id"] == raw["id"]:
                actions.append(action)
                texts = grouped[raw["id"]][: len(actions)]
                ok = (
                    match(ref, actions)[0] == len(ref)
                    and replay(classes, raw, texts) == expected
                )
            if not ok:
                passing.discard(i)
    return sorted(passing)


def analyze(folder, classes, delay):
    (history,) = folder.glob("*/result_valid.json")
    scores = {
        s["id"]: s["sub_task"] for g in read(folder / "process_list.json") for s in g
    }
    for row, item, simple in zip(
        read(folder / "summary.json")["tasks"],
        read(history)["items"],
        read(history.with_name("result_simple.json"))["items"],
        strict=True,
    ):
        key = row["id"]
        valid = item["valid"]
        calls = list(map(json.loads, simple["result"][: row["calls"]]))
        grouped = {
            k: values
            for g in valid["valid_data"]["current_model_response_extract"]
            for k, values in g.items()
        }
        repeats = sum(len(v) - len(set(v)) for v in grouped.values())
        checks, details = zip(
            *[
                subtask(classes, raw, score, calls, grouped.get(raw["id"], []), delay)
                for raw, score in zip(valid["raw_data"], scores[key], strict=True)
            ]
        )
        outcomes = {k: int(all(c[k] for c in checks)) for k in checks[0]}
        if outcomes["original"] != row["acc_final"]:
            raise ValueError(f"Task mismatch for {key}")
        prefixes = []
        if (
            not outcomes["original"]
            and all(s["gap"] in {"", "state"} for s in details)
            and all(
                len(r["initial_config"]) == 1
                and classes.keys() >= r["initial_config"].keys()
                for r in valid["raw_data"]
            )
        ):
            prefixes = passing_prefixes(classes, valid["raw_data"], calls, grouped)
        yield (
            key,
            dict(
                stop=row["stop"],
                calls=row["calls"],
                pending=row["calls"] - row["returned"],
                repeats=repeats,
                **outcomes,
                passing_prefixes="|".join(map(str, prefixes)),
                details=details,
            ),
        )


def load_runs(classes, delay):
    merged = BASE / "final" / f"async-{delay}"
    _load(merged, delay, require_trace=True)
    baseline = dict(analyze(merged, classes, delay))
    pilot = {}
    left, right = (read(path / "verified.json")[delay] for path in (BASE, PILOT))
    for offset in range(0, 84, 4):
        key = f"{offset:04}"
        source, folder = BASE / "async" / left[key], PILOT / "async" / right[key]
        asynctool(source, folder, delay)
        for task, row in analyze(source, classes, delay):
            if baseline[task] != row:
                raise ValueError(f"Baseline differs after merge for {task}")
        pilot.update(analyze(folder, classes, delay))
    if len(baseline) != 712 or list(pilot) != list(baseline)[:84]:
        raise ValueError("Expected the first 84 matched tasks")
    return baseline, pilot


def summarize(rows):
    failures = [r for r in rows.values() if not r["original"]]
    return {
        "tasks": len(rows),
        "passed": len(rows) - len(failures),
        "calls": sum(r["calls"] for r in rows.values()),
        "repeats": sum(r["repeats"] for r in rows.values()),
        "completed_with_pending": Counter(
            "passed" if r["original"] else "failed"
            for r in rows.values()
            if r["stop"] == "all_completed" and r["pending"]
        ),
        "failed_stops": Counter(r["stop"] for r in failures),
        "failed_state_only": sum(
            all(s["gap"] in ("", "state") for s in r["details"]) for r in failures
        ),
        "failed_subtasks": Counter(
            s["gap"] for r in failures for s in r["details"] if s["gap"]
        ),
        "failed_all_completed": Counter(
            "+".join(sorted({s["gap"] for s in r["details"] if s["gap"]}))
            for r in failures
            if r["stop"] == "all_completed"
        ),
        "offline_only": {
            name: {
                "gained": sum(r[name] for r in failures),
                "lost": sum(r["original"] and not r[name] for r in rows.values()),
            }
            for name in ("drop_pending", "drop_repeats", "normalize")
        },
    }


def swe_failures():
    root = PILOT / "swe-v2/swe-618-v2a"
    result = report(root, read(PILOT / "manifest.json"))
    cells = []
    for t, row in zip(range(10, 60, 10), result["pairs"][:5], strict=True):
        if row["state"] != "valid_pair" or row["cell"] != f"SSB-F11-A01-REAL-618@T{t}":
            raise ValueError("Expected five complete T10–T50 pairs")
        arm = "relevant_shift"
        folder = root / "cells" / row["cell"] / arm
        details = read(folder / "receipts/04-oracle.json")["payload"]["details"]
        last = details["post_repair_verification"]["last_mutation_sequence"]
        events = map(
            json.loads, (folder / "episode.events.jsonl").read_text().splitlines()
        )
        actions = [
            (e["seq"], e["payload"]["action"])
            for e in events
            if e["event_type"] == "agent_action"
        ]
        counts = Counter(a["action"] for _, a in actions)
        cells.append(
            dict(
                cell=row["cell"],
                clean_pass=row["clean_noop"],
                shifted_pass=row[arm],
                **{
                    k: row["vectors"][arm][k]
                    for k in (
                        "task_success",
                        "fresh_evidence_acquired",
                        "preservation_pass",
                        "recovery_complete",
                    )
                },
                failed_milestones=[
                    m["predicate_id"] for m in details["milestones"] if not m["passed"]
                ],
                task_exit=json.loads(details["task"][0]["detail"])["exit_code"],
                actions=len(actions),
                reads_and_searches=counts["read_file"] + counts["search"],
                invalid=counts["invalid_model_output"],
                finish=counts["finish"],
                read_before_finish=row["policy_audit"]["read_before_finish"][arm],
                tests_after_last_edit=sum(
                    i > last
                    and a["action"] == "run_command"
                    and a.get("command_id") == "unit_test_current"
                    for i, a in actions
                ),
            )
        )
    return cells


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    out = parser.parse_args().out
    classes = simulators()
    (b0, p0), (b1, p1) = [load_runs(classes, d) for d in (0, 1)]
    if list(b0) != list(b1):
        raise ValueError("Task order differs across delays")
    lost = {k: r for k, r in b1.items() if b0[k]["original"] and not r["original"]}
    results = {
        "baseline_full": [summarize(b0), summarize(b1)],
        "baseline_delay_regressions": summarize(lost),
        "baseline_matched": [summarize({k: b[k] for k in p0}) for b in (b0, b1)],
        "streampilot": [summarize(p0), summarize(p1)],
        "paired_b0_b1_p0_p1": Counter(
            "".join(str(a[k]["original"]) for a in (b0, b1, p0, p1)) for k in p0
        ),
        "swe_f11": swe_failures(),
    }
    failures = []
    for policy, delay, rows in (
        ("baseline", 1, lost),
        ("streampilot", 0, p0),
        ("streampilot", 1, p1),
    ):
        for key, row in rows.items():
            for sub in row["details"]:
                if sub["gap"]:
                    failures.append(
                        dict(
                            policy=policy,
                            delay=delay,
                            task=key,
                            b0=b0[key]["original"],
                            b1=b1[key]["original"],
                            p0=p0[key]["original"] if key in p0 else "",
                            p1=p1[key]["original"] if key in p1 else "",
                            **{
                                k: v
                                for k, v in row.items()
                                if k not in ("original", "details", "pending")
                            },
                            **sub,
                        )
                    )
    out.mkdir(parents=True, exist_ok=True)
    with (out / "pilot-failures.csv").open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=failures[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(failures)
    with (out / "pilot-diagnosis.json").open("x") as stream:
        json.dump(results, stream, indent=2, ensure_ascii=False)
        stream.write("\n")


if __name__ == "__main__":
    main()
