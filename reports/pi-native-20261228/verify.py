"""Reconcile both live Pi runs against the original vLLM counter samples."""

import gzip
import hashlib
import itertools
import json
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def verify_upstream(rows):
    archive = json.loads((HERE / "coding/upstream.json").read_bytes())
    controls = archive["controls"]
    # These two tests exercise other changes shipped in the same upstream commits.
    extras = {
        "boltons-hierarchy": {"tests/test_gcutils.py::test_toggle_gc_restores_state"},
        "boltons-lines": {
            "tests/test_jsonutils.py::test_jsonl_iterator_text_cur_byte_pos"
        },
    }
    public = [r for r in rows if r["id"].startswith("boltons-")]
    check(len(public) == 24 and len(controls) == 6, "public coverage")
    check(set(controls) == {r["id"] for r in public}, "public tasks")
    for key, control in controls.items():
        old, fixed = control["before"], control["after"]
        check(old["status"] == "tests_failed" and fixed["status"] == "passed", key)
        check(extras.get(key, set()) <= set(old["failed"]), "out-of-scope cases")
        check(old["suite"] == fixed["suite"], "control suite")
        check(
            old["passed"] + len(old["failed"])
            == old["collected"]
            == fixed["passed"]
            == fixed["collected"],
            "control coverage",
        )
    check(sum(v["before"]["passed"] for v in controls.values()) == 43, "before")
    check(sum(v["after"]["passed"] for v in controls.values()) == 57, "after")
    full, scoped = Counter(), Counter()
    for row, trial in zip(public, archive["trials"], strict=True):
        key, arm = row["id"], row["arm"]
        control = controls[key]
        check(all(row[k] == trial[k] for k in ("id", "round", "arm")), "wrong trial")
        check(all(row[k] == control[k] for k in ("caseHash", "baseHash")), "wrong base")
        check(trial["hash"] == row["grade"]["hash"], "different patch")
        r = trial["result"]
        check(r["status"] in ("passed", "tests_failed"), "incomplete suite")
        check(
            r["suite"] == control["after"]["suite"]
            and r["collected"] == control["after"]["collected"]
            and r["collected"] == r["passed"] + len(r["failed"]),
            "upstream coverage",
        )
        changed = bool(row["grade"]["changed"])
        check((not r["failed"]) == (r["status"] == "passed"), "status mismatch")
        check(trial["passed"] == (changed and not r["failed"]), "wrong result")
        full[arm] += trial["passed"]
        scoped[arm] += changed and set(r["failed"]) <= extras.get(key, set())
    print(
        "boltons patches passing per arm (12 each)",
        "full",
        dict(full),
        "scoped",
        dict(scoped),
    )


def verify(label):
    folder = HERE / label
    summary = json.loads((folder / "summary.json").read_bytes())
    for path in (folder / "manifest.json", folder / "trials.jsonl"):
        checksum = (
            summary[path.stem + "_sha256"]
            if label == "read"
            else summary["sha256"][path.name]
        )
        check(hashlib.sha256(path.read_bytes()).hexdigest() == checksum, path.name)
    with gzip.open(HERE / f"{label}.stats.jsonl.gz") as f:
        header = json.loads(next(f))
        points = [json.loads(line) for line in f]
    (model,) = header["model"]["data"]
    check(model["id"] == "Qwen/Qwen4-35B-A3B", "wrong model")
    check(model["root"] == "kenwaylabs/Qwen4-35B-A3B-NVFP4-FP8-Attn", "weights")
    check(model["max_model_len"] == 65536, "wrong window")
    for p in (points[0], points[-1]):
        check(
            p["num_requests_running"] == p["num_requests_waiting"] == 0, "busy service"
        )
    names = [
        "requests",
        "prompt_tokens_total",
        "generation_tokens_total",
        "prefix_cache_hits_total",
        "num_preemptions_total",
    ]
    for a, b in itertools.pairwise(points):
        check(a["t"] < b["t"] and all(a[k] <= b[k] for k in names), "counter reset")
    delta = {k: int(points[-1][k] - points[0][k]) for k in names}
    rows = [
        json.loads(line) for line in (folder / "trials.jsonl").read_bytes().splitlines()
    ]
    if label == "read":
        rows = [row for wave in rows for row in wave]
    else:
        verify_upstream(rows)
        for row in rows:
            check(
                [(t["id"], t["name"]) for t in row["calls"]]
                == [(t["id"], t["name"]) for t in row["receipts"]],
                "unmatched Pi receipts",
            )
    check(len(rows) == {"read": 768, "coding": 48}[label], "incomplete run")
    turns = [t for r in rows for t in r["turns"]]
    check(len(turns) == sum(len(r["requests"]) for r in rows), "missing response")
    check(
        delta
        == {
            "requests": len(turns),
            "prompt_tokens_total": sum(t["input"] for t in turns),
            "generation_tokens_total": sum(t["output"] for t in turns),
            "prefix_cache_hits_total": 0,
            "num_preemptions_total": 0,
        },
        f"{label}: unexplained usage {delta}",
    )
    peak = max(p["num_requests_running"] for p in points)
    check(peak == {"read": 32, "coding": 1}[label], "concurrency")
    print(
        label,
        len(rows),
        "sessions",
        delta,
        "peak",
        peak,
    )
    return header["version"], points[0]["t"], points[-1]["t"]


if __name__ == "__main__":
    version, _, end = verify("read")
    other, start, _ = verify("coding")
    check(end < start and version == other, "overlap or vLLM version change")
