"""Offline attribution for the 112 verified pairs and completed F11 cells at pause."""

import argparse
import csv
import json
from collections import Counter, defaultdict
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

from diagnose_pilot import first_gap, match, normalized
from guard_outcomes import (
    RUN,
    audit,
    compare,
    inspect_subtask,
    measure,
    shards,
    summarize,
    upstream,
)
from replay_guard import BASE, DATA, SOURCE, Frozen, history, read
from streampilot_benchmarks.asynctool.__main__ import load_tasks, write
from streampilot_benchmarks.asynctool.agent import Calls, reference_steps
from streampilot_benchmarks.asynctool.guard import failed
from streampilot_benchmarks.asynctool.merge import _turns
from streampilot_benchmarks.asynctool.policy import (
    POLICY_VERSION,
    _invocation,
    verify_policy,
)
from streampilot_benchmarks.asynctool.runner import execute
from trace_swe import swe_cases

COUNT = 112


def replay(tasks, items, version, *, delay=1, cap=False, checks=None):
    config = read(shards(RUN, delay)[0] / "config.json")
    keys = [item["id"] for item in items]
    config.update(offline=True, task_ids=keys)
    if version is None:
        config.update(policy="baseline")
        del config["policy_version"]
    else:
        config["policy_version"] = version
    tape = Frozen(items)
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        config["runner"].update(
            input_path=str(DATA.resolve()), save_path_dir=tmp, task_nums=len(items)
        )
        # A guard-substituted stop has no subsequent model decision on tape.
        if cap:
            if len(items) != 1:
                raise ValueError("A censored trace needs its own decision cap")
            config["max_turns"] = len(list(_turns(items[0], raw=True)))
            config["runner"]["max_interact_epoch"] = config["max_turns"] - 1
        write(folder / "config.json", config)
        with (
            (folder / "upstream.log").open("x") as log,
            redirect_stdout(log),
            redirect_stderr(log),
        ):
            scored = execute(
                SOURCE, folder, [deepcopy(tasks[k]) for k in keys], "model", tape
            )
        for original, after in zip(items, history(folder), strict=True):
            proposals = [t["response"] for t in _turns(original, raw=True)]
            used = [t["response"] for t in _turns(after, raw=True)]
            if used != proposals[: len(used)] or (
                version is None and used != proposals
            ):
                raise ValueError("Replay changed proposals")
            if version is not None:
                verify_policy(
                    after, "streampilot", version=version, max_turns=config["max_turns"]
                )
        if checks:
            outcomes = measure(folder, scored["tasks"], checks, delay)
    if tape.count != len(items) or [r["id"] for r in scored["tasks"]] != keys:
        raise ValueError("Incomplete replay")
    if checks:
        return outcomes
    return {row["id"]: row for row in scored["tasks"]}


def replay_past_stops(tasks, items, version, **kwargs):
    short, normal = [], []
    for item in items:
        stopped = any(
            t.get("guard", {}).get("decision") == "stop"
            for t in item["interaction_log"]["streampilot"]
        )
        (short if stopped else normal).append(item)
    rows = replay(tasks, normal, version, **kwargs) if normal else {}
    for item in short:
        rows.update(replay(tasks, [item], version, cap=True, **kwargs))
    return rows, [item["id"] for item in short]


def ablate(tasks, items):
    on = replay(tasks, items, 2)
    off, _ = replay_past_stops(tasks, items, None)
    baseline = history(BASE / "final/async-1")[: len(items)]
    return on, off, replay(tasks, baseline, 2)


def catalog(item):
    prompt = item["interaction_log"]["inference_data"][0]["content"]
    return {
        x["name"]: x["parameters"]
        for x in json.loads(prompt.partition("can invoke.\n")[2])
    }


def compatible(value, spec):
    """Conservative public type check, ignoring unknown types and optionality."""
    if not isinstance(spec, dict):
        return True
    t = spec.get("type")
    if isinstance(t, list):
        return any(compatible(value, {**spec, "type": kind}) for kind in t)
    if t == "array":
        return isinstance(value, (list, tuple)) and all(
            compatible(v, spec.get("items")) for v in value
        )
    if t in ("int", "integer"):
        return type(value) is int or (type(value) is float and value.is_integer())
    if t in ("number", "float"):
        return type(value) in (int, float)
    return isinstance(
        value,
        {"dict": dict, "object": dict, "string": str, "boolean": bool}.get(t, object),
    )


def canonical(action):
    value = normalized(action)
    params = value["params"]
    if value["func_name"] == "post_tweet" and params.get("mentions") == []:
        del params["mentions"]
    return value


def simulate(classes, raw, actions):
    texts = list(map(_invocation, actions))
    if reference_steps({"id": raw["id"], "ground_truth": texts}) != actions:
        raise ValueError("Round trip changed the action")
    handler = classes[raw["involved_classes"][0]].executer_handler(
        texts, deepcopy(raw["initial_config"])
    )
    results = handler._execute_funcs(texts)
    return results, handler.class_instance


def verdict(check, raw, actions):
    ref = reference_steps(raw)
    if match(ref, actions)[0] != len(ref):
        return False
    texts = list(map(_invocation, actions))
    if reference_steps({"id": raw["id"], "ground_truth": texts}) != actions:
        raise ValueError("Round trip changed the action")
    result = check(
        raw["involved_classes"][0],
        deepcopy(raw["initial_config"]),
        raw["ground_truth"],
        texts,
    )
    if "error" in result:
        raise ValueError("State check failed")
    return result["valid"]


def receipts(item):
    return [
        t["response"]
        for m in item["interaction_log"]["inference_data"][2:]
        if m["role"] == "user"
        for t in json.loads("[" + m["content"] + "]")
        if "id" in t
    ]


RANDOM = {
    "generate_random_phrase",
    "generate_six_digit_id",
    "generate_captcha",
    "generate_random_unique_string",
    "generate_colors",
    "die_roll",
}


def diagnose(checks, raw, saved, score, calls, item, texts):
    task = raw["id"]
    turns = [i for i, c in enumerate(calls, 1) if c["id"] == task]
    steps = [calls[i - 1] for i in turns]
    ref = reference_steps(raw)
    if (
        raw["ground_truth"] != saved["ground_truth"]
        or task != score["id"]
        or saved["id"] != task
    ):
        raise ValueError("Reference mismatch")
    # Inspect original and independently cloned initial states. Validate both
    # against the upstream verdict before measuring changes in the action test.
    result = inspect_subtask(checks, raw, score, steps, texts)
    if result.disagreement:
        raise ValueError(f"Isolated state changed the final verdict for {task}")
    state = score["check_class_instance"]["valid"]
    passed = state and score["check_execute_result"]["valid"]
    kind, step, func, turn, fields = (
        ("pass", "", "", "", "")
        if passed
        else first_gap(ref, steps, turns, *match(ref, steps))
    )
    conflict = []
    copied = []
    if kind == "params":
        schema = catalog(item)[func]
        props = schema.get("properties", schema)
        want = ref[step - 1]["params"]
        got = calls[turn - 1]["params"]
        for field in fields.split("|"):
            spec = props.get(field)
            if field in got and field in want:
                if compatible(got[field], spec) and not compatible(want[field], spec):
                    conflict.append(field)
                for i in turns:
                    if i + 1 < turn and calls[i - 1]["func_name"] in RANDOM:
                        value = receipts(item)[i - 1]
                        if value == str(got[field]) and value != str(want[field]):
                            copied.append(field)
    a, b = list(map(canonical, ref)), list(map(canonical, steps))
    equivalent = state and match(a, b)[0] == len(a)
    if passed != equivalent:
        for original, changed in ((ref, a), (steps, b)):
            if original != changed and simulate(checks[0], raw, original) != simulate(
                checks[0], raw, changed
            ):
                raise ValueError(f"Response or state changed for {task}")
    first_extra_ready = ""
    if result.extra:
        dispatched = [
            e for e in item["interaction_log"]["streampilot"] if "guard" not in e
        ]
        first_extra_ready = int(task in dispatched[turns[-result.extra] - 1]["ready"])
    return {
        "task": item["id"],
        "subtask": task,
        "gap": kind,
        "tool": func,
        "fields": fields,
        "state_ok": int(state),
        "schema_conflict": "|".join(conflict),
        "copied_random": "|".join(copied),
        "config_diff": int(raw["initial_config"] != saved["initial_config"]),
        "passed": int(passed),
        "canonical": int(equivalent),
        "extra_calls": result.extra,
        "first_extra_ready": first_extra_ready,
        "passed_prefix": int(passed or result.damaged),
    }


def ready_filter(check, records, calls, entries):
    """Delete off-schedule calls using the original hints. No replanning."""
    submitted = [e for e in entries if "guard" not in e][: len(calls)]
    kept = [
        c
        for c, e in zip(calls, submitted, strict=True)
        if not e["ready"] or c["id"] in e["ready"]
    ]
    passed = all(
        verdict(check, raw, [c for c in kept if c["id"] == raw["id"]])
        for raw, _ in records
    )
    return {"dropped": len(calls) - len(kept), "ready_only": int(passed)}


def cutoffs(check, records, calls, entries, stats):
    """End a frozen trace after N identical consecutive vetoes, charging N."""
    last = None
    repeats = submitted = 0
    seen = set()
    for turn, t in enumerate(entries, 1):
        proposal = t.get("guard", {}).get("proposal")
        if not proposal:
            submitted += 1
            last = None
            continue
        repeats = repeats + 1 if proposal == last else 1
        last = proposal
        if repeats > 3 or repeats in seen:
            continue
        seen.add(repeats)
        before, after = [], []
        for raw, row in records:
            before.append(row["passed"])
            after.append(
                verdict(
                    check, raw, [x for x in calls[:submitted] if x["id"] == raw["id"]]
                )
            )
        stats[repeats].update(
            affected=1,
            already_passed=int(all(before) and all(after)),
            saved_decisions=len(entries) - turn,
            lost=int(all(before) and not all(after)),
            gained=int(all(after) and not all(before)),
            changed_subtasks=sum(i != j for i, j in zip(before, after, strict=True)),
        )


def earlier_cutoffs(check, tasks):
    """Cross-check N on the other 600 older baseline tapes, under v2 replay."""
    saved = read(Path("reports/benchmarks/guard-replay/baseline-1.json"))
    previous = history(BASE / "final/async-1")
    if saved["policy_version"] != 2 or saved["tasks"] != len(previous):
        raise ValueError("Old guard replay does not cover this baseline")
    items = {s["id"]: s for s in previous[COUNT:]}
    stats = defaultdict(Counter)
    for row in saved["changes"]:
        key = row["id"]
        if key not in items:
            continue
        vetoes = {e["turn"] for e in row["events"]}
        replies = items[key]["result"][: row["turns_after"]]
        entries = [
            {"guard": {"proposal": v}} if i in vetoes else {}
            for i, v in enumerate(replies, 1)
        ]
        calls = [json.loads(v) for i, v in enumerate(replies, 1) if i not in vetoes][
            : row["calls_after"]
        ]
        records = [
            (
                raw,
                {
                    "passed": verdict(
                        check, raw, [c for c in calls if c["id"] == raw["id"]]
                    )
                },
            )
            for raw in tasks[key]["raw_data"]
        ]
        if (
            len(calls) != row["calls_after"]
            or sum(r["passed"] for _, r in records) != row["subtasks_after"]
            or all(r["passed"] for _, r in records) != row["after"]
        ):
            raise ValueError(f"Old replay drift for {key}")
        cutoffs(check, records, calls, entries, stats)
    return dict(stats)


def message_probe(check, tasks, folders, delay, *, older=False):
    """Use only visible evidence for the lookup heuristic. Score against references afterwards."""
    counts = Counter()
    for folder in folders:
        rows = read(folder / "summary.json")["tasks"]
        for n, (row, item) in enumerate(zip(rows, history(folder), strict=True)):
            if older and n < COUNT:
                continue
            key = row["id"]
            if "message_" not in key:
                continue
            actions = [json.loads(s) for s in item["result"][: row["calls"]]]
            replies = receipts(item)
            for raw in tasks[key]["raw_data"]:
                seq = [(i, a) for i, a in enumerate(actions) if a["id"] == raw["id"]]
                ref = reference_steps(raw)
                goals = [
                    j for j, a in enumerate(ref) if a["func_name"] == "send_message"
                ]
                if goals:
                    counts["send_required"] += 1
                    counts["more_required"] += goals[-1] + 1 < len(ref)
                done = None
                for i, a in seq:
                    if a["func_name"] != "send_message":
                        continue
                    recipient = a["params"].get("receiver_id")
                    grounded = any(
                        j + delay < i
                        and prev["func_name"] in {"get_user_id", "add_contact"}
                        and any(
                            isinstance(x, str) and x and x in raw["question"]
                            for x in prev["params"].values()
                        )
                        and not failed(replies[j])
                        and json.loads(replies[j]).get("user_id") == recipient
                        for j, prev in seq
                    )
                    correct = any(
                        ref[j]["params"]["receiver_id"] == recipient for j in goals
                    )
                    counts[
                        ("lookup" if grounded else "no_lookup")
                        + ("_match" if correct else "_mismatch")
                    ] += 1
                    if (
                        done is None
                        and i < len(replies)
                        and json.loads(replies[i]).get("sent_status") is True
                    ):
                        done = i + delay
                if done is not None and not older:
                    # An action may already have been sent by the time success is visible.
                    before = verdict(check, raw, [a for _, a in seq])
                    after = verdict(check, raw, [a for i, a in seq if i <= done])
                    counts.update(
                        visible_success=1,
                        close_lost=int(before and not after),
                        close_gained=int(after and not before),
                    )
    return counts


def receiver(checks, tasks, items, calls):
    from extractManager import ExtractManager

    key = "message_12#message_21"
    other = ["message_3#message_21", "message_17#message_21"]
    raw = tasks[key]["raw_data"][1]
    saved = calls[key]
    sample = items[key]
    if not all(tasks[k]["raw_data"][1] == raw for k in other):
        raise ValueError("Different starting scenarios")
    lookups = [
        next(
            c
            for c in calls[k]
            if c["id"] == raw["id"] and c["func_name"] == "get_user_id"
        )
        for k in other
    ]
    lookup = lookups[0]
    adapter = Calls(
        ExtractManager(), list(map(reference_steps, tasks[key]["raw_data"]))
    )
    if (
        lookup != lookups[1]
        or adapter.input_extract(lookup) is not None
        or adapter.stop != "invalid_action"
        or {"list_users", "get_user_id"} & catalog(sample).keys()
    ):
        raise ValueError("Lookup contract changed")
    prefix = [c for c in saved[:4] if c["id"] == raw["id"]]
    replies, _ = simulate(checks[0], raw, [*prefix, lookup])
    target = json.loads(replies[-1])["user_id"]
    if target in str(sample["interaction_log"]["inference_data"][:14]):
        raise ValueError("Target already visible")
    # Simulate an expanded catalog and a different sequence. Keep an independent
    # action between the lookup and consumption of its one-turn delayed reply.
    send = deepcopy(saved[5])
    send["params"]["receiver_id"] = target
    trial = [*saved[:4], lookup, saved[4], send]
    if send != saved[6] or saved[4]["id"] == raw["id"]:
        raise ValueError("Lookup did not reconstruct the reference recipient")

    def passed(data, sub):
        return verdict(checks[1], sub, [c for c in data if c["id"] == sub["id"]])

    return {
        "paired_lookups": len(lookups),
        "lookup_rejected": True,
        "original_passing_prefixes": [
            i for i in range(1, len(saved) + 1) if passed(saved[:i], raw)
        ],
        "first_veto_decision": next(
            i
            for i, t in enumerate(sample["interaction_log"]["streampilot"], 1)
            if "guard" in t
        ),
        "counterfactual_calls": len(trial),
        "counterfactual_passed": all(passed(trial, x) for x in tasks[key]["raw_data"]),
    }


def async_cases(tasks, checks):
    items = {}
    scores = {}
    valid = {}
    for folder in shards(RUN, 1):
        (file,) = folder.glob("*/result_valid.json")
        scores.update(
            {
                x["id"]: x["sub_task"]
                for g in read(folder / "process_list.json")
                for x in g
            }
        )
        for s, v in zip(history(folder), read(file)["items"], strict=True):
            if s["id"] != v["id"]:
                raise ValueError("Misaligned history")
            if s["id"] in tasks:
                items[s["id"]] = s
                valid[s["id"]] = v["valid"]
    if list(items) != list(tasks):
        raise ValueError("Missing or reordered tasks")
    on, off, bg = ablate(tasks, list(items.values()))

    def summaries(folders):
        rows = {
            row["id"]: row
            for d in folders
            for row in read(d / "summary.json")["tasks"]
            if row["id"] in tasks
        }
        if list(rows) != list(tasks):
            raise ValueError("Task order changed")
        return rows

    b0, b1 = [summaries([BASE / "final" / f"async-{i}"]) for i in range(2)]
    v0, v1 = [summaries(shards(RUN, i)) for i in range(2)]
    pairs = []
    subs = []
    stops = defaultdict(Counter)
    calls = {}
    for k, item in items.items():
        row = v1[k]
        if any(
            row[name] != on[k][name]
            for name in ("calls", "turns", "stop", "acc_final", "subtasks_passed")
        ):
            raise ValueError(f"Replay drift for {k}")
        v = valid[k]
        calls[k] = [json.loads(x) for x in item["result"][: row["calls"]]]
        grouped = {
            i: ts
            for g in v["valid_data"]["current_model_response_extract"]
            for i, ts in g.items()
        }
        records = []
        for raw, saved, z in zip(
            tasks[k]["raw_data"], v["raw_data"], scores[k], strict=True
        ):
            rec = diagnose(
                checks, raw, saved, z, calls[k], item, grouped.get(raw["id"], [])
            )
            subs.append(rec)
            records.append((raw, rec))
        entries = item["interaction_log"]["streampilot"]
        cutoffs(checks[1], records, calls[k], entries, stops)
        pairs.append(
            {
                "task": k,
                "baseline_0": b0[k]["acc_final"],
                "baseline_1": b1[k]["acc_final"],
                "v2_0": v0[k]["acc_final"],
                "v2_1": row["acc_final"],
                "baseline_with_guard": bg[k]["acc_final"],
                "v2_without_guard": off[k]["acc_final"],
                "canonical": int(all(r["canonical"] for _, r in records)),
                "best_prefix": int(all(r["passed_prefix"] for _, r in records)),
                "stop": row["stop"],
                "vetoes": sum("guard" in t for t in entries),
                **ready_filter(checks[1], records, calls[k], entries),
            }
        )
    totals = {
        label: {
            f: sum(v[f] for v in data.values())
            for f in ("acc_final", "subtasks_passed", "calls", "turns")
        }
        for label, data in [
            ("baseline", b1),
            ("baseline_with_guard", bg),
            ("v2_without_guard", off),
            ("v2", on),
        ]
    }
    result = {
        "totals": totals,
        "cutoffs": dict(stops),
        "receiver": receiver(checks, tasks, items, calls),
        "all_four_fail": sum(
            not any(r[a] for a in ("baseline_0", "baseline_1", "v2_0", "v2_1"))
            for r in pairs
        ),
        "no_veto_fail": sum(not r["v2_1"] and not r["vetoes"] for r in pairs),
        "ready_only": {
            "dropped": sum(r["dropped"] for r in pairs),
            "lost": sum(r["v2_1"] > r["ready_only"] for r in pairs),
            "gained": sum(r["v2_1"] < r["ready_only"] for r in pairs),
        },
        "gaps": Counter(s["gap"] for s in subs),
        "schema_conflicts": sum(bool(s["schema_conflict"]) for s in subs),
        "copied_random": sum(bool(s["copied_random"]) for s in subs),
        "canonical": sum(r["canonical"] for r in pairs),
        "best_prefix": sum(r["best_prefix"] for r in pairs),
    }
    return pairs, subs, result


def replay_v2_proposals(tasks, checks):
    """Score only available proposals. An old automatic stop censors the suffix."""
    result = {
        "offline": True,
        "source_version": 2,
        "policy_version": POLICY_VERSION,
        "delays": [],
    }
    for delay in (0, 1):
        folders = shards(RUN, delay)
        before = audit(folders, 2, checks, delay)
        items = [item for folder in folders for item in history(folder)]
        if list(before) != list(tasks)[:COUNT] or list(before) != [
            i["id"] for i in items
        ]:
            raise ValueError("Unexpected v2 cohort")
        after, censored = replay_past_stops(
            tasks, items, POLICY_VERSION, checks=checks, delay=delay
        )
        ids = list(before)
        summary = {
            "delay": delay,
            "censored": censored,
            "before": summarize(before, ids),
            "after": summarize(after, ids),
            "changes": compare(before, after, ids),
            "stalled": [i for i in ids if after[i]["stop"] == "guard_stalled"],
            "changed_subtask_counts": [
                i
                for i in ids
                if before[i]["subtasks_passed"] != after[i]["subtasks_passed"]
            ],
        }
        for side in ("before", "after"):
            # These token counts describe old prompts, not new inference.
            for metric in ("input_tokens", "output_tokens"):
                del summary[side][metric]
        result["delays"].append(summary)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument(
        "--replay-v2",
        action="store_true",
        help="Replay the 112 saved v2 pairs under the current policy",
    )
    args = parser.parse_args()
    out = args.out
    checks = upstream()
    records = load_tasks(SOURCE, DATA.read_bytes(), None)
    tasks = {x["id"]: x for x in records}
    if args.replay_v2:
        summary = replay_v2_proposals(tasks, checks)
        out.mkdir(mode=0o700, parents=True, exist_ok=False)
        write(out / "summary.json", summary)
        return
    pairs, subs, a = async_cases({x["id"]: x for x in records[:COUNT]}, checks)
    a["older_baseline_cutoffs"] = earlier_cutoffs(checks[1], tasks)
    a["recipient_evidence"] = {
        "v2_immediate": message_probe(checks[1], tasks, shards(RUN, 0), 0),
        "v2_delayed": message_probe(checks[1], tasks, shards(RUN, 1), 1),
        "older_baseline_delayed": message_probe(
            checks[1], tasks, [BASE / "final/async-1"], 1, older=True
        ),
    }
    swe, b = swe_cases()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, rows in [("async", pairs), ("subtasks", subs), ("swe", swe)]:
        with (out / f"{name}.csv").open("x", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    write(out / "summary.json", {"offline": True, "asynctool": a, "swe": b})


if __name__ == "__main__":
    main()
