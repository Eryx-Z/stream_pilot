"""Audit frozen public inbox tasks offline. No upstream labels enter the live driver."""

import argparse
import ast
import json
import unicodedata
from hashlib import sha256
from pathlib import Path

from integration_baseline import audit, check_holdout
from streampilot_benchmarks.asynctool.paired import load
from streampilot_benchmarks.asynctool.pilot import _setup


def norm(text):
    return "".join(
        c for c in unicodedata.normalize("NFKC", text).casefold() if c.isalnum()
    )


def fields(manifest):
    values = {k: [] for k in ("id", "receiver_id", "message", "question", "template")}
    for items in manifest["tasks"].values():
        _, _, messages = _setup(items)
        prompts = messages[1]["content"].splitlines()
        for item, line in zip(items, prompts, strict=True):
            for key in ("id", "receiver_id", "message"):
                values[key].append(item[key])
            question = line.partition("question:'")[2].removesuffix("'}")
            values["question"].append(question)
            pattern = question.replace(f'"{item["receiver_id"]}"', "TARGET").replace(
                f'"{item["message"]}"', "BODY"
            )
            if item["after"]:
                pattern = pattern.replace(item["after"], "PREDECESSOR")
            values["template"].append(pattern)
    return values


def reference(bench):
    audit(bench)
    data = json.loads(bench.read_bytes())
    values = {k: [] for k in ("id", "receiver_id", "message", "question")}
    for case in data:
        for entry in case["raw_data"]:
            for key in ("id", "question"):
                values[key].append(entry[key])
            for call in entry["ground_truth"]:
                if "send_message(" not in call:
                    continue
                node = ast.parse(call, mode="eval").body
                if (
                    not isinstance(node, ast.Call)
                    or ast.unparse(node.func) != "send_message"
                    or node.args
                ):
                    raise ValueError("unexpected upstream message format")
                args = {kw.arg: ast.literal_eval(kw.value) for kw in node.keywords}
                for key in ("receiver_id", "message"):
                    values[key].append(args[key])
    return values


def check(dev, holdout, control, bench):
    if (
        dev["split"] != "dev"
        or holdout["split"] != "holdout"
        or control["split"] != "holdout"
    ):
        raise ValueError("unexpected split")
    if (holdout["tasks"], holdout["strata"]) != (control["tasks"], control["strata"]):
        raise ValueError("holdout tasks or strata changed between protocols")
    blocks = [
        {**b, "order": [a for a in b["order"] if a != "E2-D"]}
        for b in holdout["blocks"]
    ]
    if control["blocks"] != blocks:
        raise ValueError("the v1 control is not paired")
    pool = fields(holdout)
    result = {
        "manifests": [m["manifest_id"] for m in (dev, holdout, control)],
        "upstream_sha256": sha256(bench.read_bytes()).hexdigest(),
        "holdout_graphs": len(holdout["tasks"]),
        "holdout_unique": {k: len(set(map(norm, v))) for k, v in pool.items()},
    }
    for key in ("id", "receiver_id", "message", "question"):
        if len(pool[key]) != result["holdout_unique"][key]:
            raise ValueError(f"reused holdout {key}")
    for label, prior in (("development", fields(dev)), ("upstream", reference(bench))):
        check_holdout(prior["id"], pool["id"])
        overlaps = {
            key: len(set(map(norm, values)) & set(map(norm, pool[key])))
            for key, values in prior.items()
        }
        if any(overlaps.values()):
            raise ValueError(f"{label} shared fields: {overlaps}")
        result[label] = {
            "distinct_ids": len(set(prior["id"])),
            "message_occurrences": len(prior["message"]),
            "normalized_overlaps": overlaps,
        }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bench", type=Path)
    parser.add_argument(
        "manifests",
        type=Path,
        nargs=3,
        metavar="MANIFEST",
        help="dev-v2, holdout-v2 and holdout-v1 manifests, in order",
    )
    args = parser.parse_args()
    print(
        json.dumps(
            check(*(load(p, for_comparison=True) for p in args.manifests), args.bench),
            indent=2,
        )
    )
