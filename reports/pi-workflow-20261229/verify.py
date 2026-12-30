"""Audit the main Workflow experiment and report shared-server runs separately."""

import gzip
import json
import sys
from collections import Counter
from hashlib import sha256
from pathlib import Path
from statistics import fmean, median

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "eval"))
from pi_workflow.report import check, report


def duration(row):
    return (row["end"] - row["start"]) / 1000


def wait(row):
    # Portion after the initial model turn and before the follow-up request.
    return (row["requests"][1]["at"] - row["turns"][0]["at"]) / 1000


def complete_tools(row):
    """Keep the original tool requirements, ignoring only the final answer."""
    return (
        len(row["requests"]) == 2
        and len(row["tools"]) == 4
        and [t["target"] for t in row["calls"]] == row["targets"]
        and all(t["turn"] == 0 and t["ok"] for t in row["tools"])
        and [r["value"] for r in row["receipts"]] == row["expected"]
    )


def describe(pairs):
    both = [(b, c) for b, c in pairs if b["ok"] and c["ok"]]
    full = [(b, c) for b, c in pairs if complete_tools(b) and complete_tools(c)]
    result = {"pairs": len(pairs), "both": len(both), "four_tools_both": len(full)}
    for arm, rows in zip("BC", zip(*pairs, strict=True), strict=True):
        failed = [r for r in rows if not r["ok"]]
        result[arm] = {
            "passed": len(rows) - len(failed),
            "four_tools": sum(map(complete_tools, rows)),
            "failed_by_call_count": dict(Counter(len(r["calls"]) for r in failed)),
            "empty_answer": sum(not r["answer"].strip() for r in failed),
            "tool_errors": sum(not t["ok"] for r in rows for t in r["tools"]),
            "mean_s": fmean(map(duration, rows)),
        }
    for key, subset in [("both", both), ("four_tools_both", full)]:
        if not subset:
            continue
        for arm, rows in zip("BC", zip(*subset, strict=True), strict=True):
            result[arm][key + "_mean_s"] = fmean(map(duration, rows))
            result[arm][key + "_mean_wait_s"] = fmean(map(wait, rows))
            result[arm][key + "_check_lead_s"] = (
                fmean(r["earlyMs"] for r in rows) / 1000
            )
            result[arm][key + "_early_over_10ms"] = sum(r["earlyMs"] > 10 for r in rows)
        saved = [duration(b) - duration(c) for b, c in subset]
        result[key + "_saved_s"] = fmean(saved)
        result[key + "_median_saved_s"] = median(saved)
        result[key + "_C_faster"] = sum(t > 0 for t in saved)
    return result


def compare(folder, *, shared=False):
    summary = report(folder, sources=True, client_only=shared)
    check(
        summary == json.loads((folder / "summary.json").read_bytes()), "changed summary"
    )
    check(not summary["smoke"], "smoke included")
    manifest = json.loads((folder / "manifest.json").read_bytes())
    with (folder / "trials.jsonl").open() as f:
        waves = list(map(json.loads, f))
    pairs = []
    for i in range(0, len(waves), 2):
        pair = {wave[0]["arm"]: wave for wave in waves[i : i + 2]}
        pairs.extend(zip(pair["B"], pair["C"], strict=True))
    details = {"all": describe(pairs)}
    for position in ("first", "last"):
        subset = [(b, c) for b, c in pairs if b["slow"] == position]
        details[position] = describe(subset)
        for load in (1, 4):
            key = f"{position}_{load}"
            item = describe([(b, c) for b, c in subset if b["load"] == load])
            check(item["both"] == summary["conditions"][key]["both"], "wrong pairing")
            details[key] = item
    if shared:
        details["unmatched_server_window"] = shared_usage(folder, summary)
    return manifest, details


def shared_usage(folder, client):
    """Keep the busy window visible without counting it as a clean measurement."""
    raw = (folder / "server.jsonl.gz").read_bytes()
    header, *samples = map(json.loads, gzip.decompress(raw).splitlines())
    check(len(samples) > 1, "missing samples")
    result = {
        "server_sha256": sha256(raw).hexdigest(),
        "model": header["model"]["data"][0]["id"],
        "missing": sum("unavailable" in s for s in samples),
        "peak": max(s.get("num_requests_running", 0) for s in samples),
    }
    for metric, field in (
        ("requests", "requests"),
        ("prompt_tokens_total", "input"),
        ("generation_tokens_total", "output"),
    ):
        observed = int(samples[-1][metric] - samples[0][metric])
        measured = sum(client["all"][a][field] for a in "BC")
        result[field] = {
            "server": observed,
            "client": measured,
            "unaccounted": observed - measured,
        }
    check(result["requests"]["unaccounted"] > 0, "expected excess traffic")
    return result


if __name__ == "__main__":
    original, primary = compare(HERE / "original")
    results = {"original": primary}
    first, results["shared-1"] = compare(HERE / "shared-1", shared=True)
    second, results["shared-2"] = compare(HERE / "shared-2", shared=True)
    check(first == second, "different supplementary runs")
    check(original.pop("instructions") != first.pop("instructions"), "same prompt")
    check(original == first, "different protocol or tasks")
    print(json.dumps(results, indent=2, allow_nan=False))
