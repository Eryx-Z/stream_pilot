"""Recompute the recovery report (offline; no model calls)."""

import collections
import gzip
import json
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "eval"))
import pi_asynctool_report as p
from asynctool_native_report import effect

plan = json.loads((HERE / "plan.json").read_text())
recovery = json.loads((HERE / "recovery.json").read_text())
inherited = set(recovery["inherited"])
first = {(d, i): a for i, a, d in plan["assignments"]}
groups, _ = p.parse(HERE)
with gzip.open(HERE / "attempts.jsonl.gz", "rt") as stream:
    ledger = [json.loads(line) for line in stream]
ret = {(e["delay"], e["index"], e["arm"]) for e in ledger if e["event"] == "retry"}


def phase(r):
    return (
        "inherited"
        if f"{r['delay']}-{r['index']:03d}-{r['arm']}.json.gz" in inherited
        else "resumed"
    )


def describe(pairs):
    if not pairs:
        return {"n": 0}
    a, b = zip(*pairs)
    out = {k: p.totals(x) for k, x in zip(p.ARMS, (a, b))}
    return {
        "n": len(a),
        **out,
        "pass_delta_pp": 100
        * (out["streampilot"]["acc_final"] - out["baseline"]["acc_final"])
        / len(a),
        "elapsed_saved_s": out["baseline"]["mean"] - out["streampilot"]["mean"],
        "pass_paired": effect(a, b, "acc_final"),
    }


def ci(diffs):
    result = p.saving(diffs)
    return {
        "mean": result["mean_saved"],
        "lower": result["lower"],
        "upper": result["upper"],
        "n": len(diffs),
    }


summary = {}
for d, group in sorted(groups.items()):
    pairs = list(group.values())
    assert all(phase(a) == phase(b) for a, b in pairs)
    result = describe(pairs)
    result["paired_pass_delta_pp_resample"] = ci(
        [100 * (b["acc_final"] - a["acc_final"]) for a, b in pairs]
    )
    result["paired_time_delta_s_resample"] = ci(
        [b["elapsed"] - a["elapsed"] for a, b in pairs]
    )
    result["cohorts"] = {
        ph: describe([x for x in pairs if phase(x[0]) == ph])
        for ph in ("inherited", "resumed")
    }
    result["arm_order"] = {
        ph: {
            arm: describe(
                [
                    x
                    for i, x in group.items()
                    if phase(x[0]) == ph and first[d, i] == arm
                ]
            )
            for arm in p.ARMS
        }
        for ph in ("inherited", "resumed")
    }
    result["no_retried_arm"] = describe(
        [x for i, x in group.items() if all((d, i, a["arm"]) not in ret for a in x)]
    )
    summary[str(d)] = result


def interaction(indices):
    n = list(indices)

    def diff(i, k):
        a0, b0 = groups[0][i]
        a1, b1 = groups[1][i]
        return (b1[k] - a1[k]) - (b0[k] - a0[k])

    return {
        "pass_delta_pp": ci([100 * diff(i, "acc_final") for i in n]),
        "elapsed_delta_s": ci([diff(i, "elapsed") for i in n]),
    }


summary["interaction"] = interaction(sorted(groups[0].keys() & groups[1].keys()))
summary["interaction_resumed_only"] = interaction(
    [i for i in sorted(groups[1]) if phase(groups[1][i][0]) == "resumed"]
)
summary["attempts"] = {
    "events": dict(collections.Counter(e["event"] for e in ledger)),
    "sessions_with_retry": len(ret),
    "pairs_with_retry": len({(d, i) for d, i, a in ret}),
    "max_attempt": max(e["attempt"] for e in ledger),
}
for d in (0, 1):
    summary["attempts"][str(d)] = {
        a: sum(
            e["delay"] == d and e["arm"] == a and e["event"] == "retry" for e in ledger
        )
        for a in p.ARMS
    }


def server(path, rows):
    with gzip.open(path, "rt") as stream:
        lines = [json.loads(line) for line in stream]
    samples = [x for x in lines if "num_requests_running" in x]
    s, e = samples[0], samples[-1]
    keys = (
        "requests",
        "prompt_tokens_total",
        "generation_tokens_total",
        "num_preemptions_total",
        "prefix_cache_hits_total",
    )
    assert all(e[k] >= s[k] for k in keys)
    assert all(
        z["num_requests_running"] == z["num_requests_waiting"] == 0 for z in (s, e)
    )
    delta = {k: int(e[k] - s[k]) for k in keys}
    client = {
        "requests": sum(r["turns"] for r in rows),
        "prompt_tokens_total": sum(r["input_tokens"] for r in rows),
        "generation_tokens_total": sum(r["output_tokens"] for r in rows),
    }
    return {
        "seconds": e["t"] - s["t"],
        "server_delta": delta,
        "saved_client": client,
        "unaccounted": {k: delta[k] - client[k] for k in client},
        "unavailable_samples": sum("unavailable" in x for x in lines),
        "header": lines[0],
    }


old_rows = [
    r
    for g in groups.values()
    for pair in g.values()
    for r in pair
    if phase(r) == "inherited"
] + json.loads((HERE / "original-orphans.json").read_text())
new_rows = [
    r
    for g in groups.values()
    for pair in g.values()
    for r in pair
    if phase(r) == "resumed"
]
summary["server_windows"] = {
    "original": server(HERE / "original-server.jsonl.gz", old_rows),
    "resume": server(HERE / "resumed-server.jsonl.gz", new_rows),
}
summary["canary"] = json.loads((HERE / "canary.json").read_text())
summary["retained"] = {
    "original_saved": len(old_rows),
    "inherited": len(inherited),
    "original_orphans": len(recovery["original_orphans"]),
    "resumed": len(new_rows),
}
(HERE / "summary.json").write_text(
    json.dumps(summary, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
)
print(
    json.dumps(
        {
            k: {
                "pass_delta_pp": summary[k]["pass_delta_pp"],
                "elapsed_saved_s": summary[k]["elapsed_saved_s"],
                "pass_paired": summary[k]["pass_paired"],
                "pass_ci": summary[k]["paired_pass_delta_pp_resample"],
                "time_ci": summary[k]["paired_time_delta_s_resample"],
            }
            for k in ("0", "1")
        },
        indent=2,
    )
)
print("interaction", summary["interaction"])
print("same phase interaction", summary["interaction_resumed_only"])
print("attempts", summary["attempts"])
print("windows", {k: v["unaccounted"] for k, v in summary["server_windows"].items()})
