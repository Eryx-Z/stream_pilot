"""Offline input-prefix estimates for the two archived AsyncTool experiments.

Use the separate benchmark environment described in README.md. The original
requests pass through the existing replay and fingerprint checks before any
counterfactual formatting. No inference or generation takes place.
"""

import argparse
import ast
import asyncio
import base64
import csv
import gzip
import json
import os
import runpy
from collections import Counter, defaultdict
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

import asynctool_completion as completion
import asynctool_isolated_audit as isolated
import asynctool_native as native
import asynctool_revision_report as revision
import tiktoken
from agent_02 import fingerprint
from asynctool_progress import flags

# kenwaylabs/Qwen4-35B-A3B-NVFP4-FP8-Attn at 6380fbd69d392459fbabe75e516fc49ef5510ec9
FILES = {
    "encoding_qwen4.py": "65b904c1196040fce39387469b9c94a80d005a031eef441fdcdc282f2ee50ad7",
    "tokenization_qwen4.py": "ce4252e2cbc736892abbb28b20270c3aa72246c42699367d926de1128e6eaa18",
    "tokenizer_config.json": "905ca410d792e6ac350c8b3047f49ea51ab5e9a2e83f054226a68cf458112d15",
    "tiktoken.model": "0962a705e31bbe4a227efd28017240ad97378a5aeb16ea0fa0b818048dda7315",
}
RULE = (
    "Use each task's own results. Only perform remaining requested steps. "
    "Never change a write's target to poll. Retry only after explicit failure. "
    "Invoke one function or call finish with content='ALL COMPLETED' "
    "once every required step is submitted."
)
LAYOUT = [
    "goal",
    "amendments",
    "clarifications",
    "retained",
    "pending",
    "receipts",
    "progress",
    "finish_feedback",
    "write",
]


def encoder(folder):
    """Use the model's segment renderer and BPE, without loading weights."""
    for name, digest in FILES.items():
        if sha256((folder / name).read_bytes()).hexdigest() != digest:
            raise ValueError(f"unexpected model file: {name}")
    source = ast.parse((folder / "tokenization_qwen4.py").read_bytes())
    (pattern,) = [
        ast.literal_eval(n.value)
        for n in ast.walk(source)
        if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", None) == "pat_str"
    ]
    config = json.loads((folder / "tokenizer_config.json").read_bytes())
    specials = {v["content"]: int(k) for k, v in config["added_tokens_decoder"].items()}
    vocab = (folder / "tiktoken.model").read_bytes().splitlines()
    bpe = tiktoken.Encoding(
        name="qwen4",
        pat_str=pattern,
        special_tokens=specials,
        mergeable_ranks={
            base64.b64decode(k): int(v) for k, v in map(bytes.split, vocab)
        },
    )

    class Tokens:
        @staticmethod
        @lru_cache(maxsize=1024)
        def tokenize_segment(text, *, allow_special=False):
            if allow_special:
                return bpe.encode(text, allowed_special="all")
            return bpe.encode_ordinary(text)

    module = runpy.run_path(str(folder / "encoding_qwen4.py"))
    chat = module["Qwen4ChatEncoder"](Tokens())
    with gzip.open("reports/prefix/tokens.json.gz") as tape:
        controls = json.load(tape)
    for digest, ids in controls.items():
        text = (
            bpe.decode(ids)
            .removeprefix(
                "<|im_start|>system\nReasoning effort is set to off.<|im_end|>\n<|im_start|>system\n"
            )
            .removesuffix("<|im_end|>\n<|im_start|>assistant\n<think></think>")
        )
        system, user = text.split("<|im_end|>\n<|im_start|>user\n")
        messages = [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ]
        if fingerprint(messages) != digest or render(chat, messages) != ids:
            raise ValueError("historical tokenizer mismatch")
    print("Verified archived /tokenize examples:", len(controls), flush=True)
    return chat


def render(chat, messages, tools=None):
    return chat.render_tokens(
        messages, tools, add_generation_prompt=True, enable_thinking=False
    )


def measure(sequences, usage=None, changes=None):
    """Count input matches within one session. Exclude generated continuations."""
    result = Counter(sessions=1)
    for i, ids in enumerate(sequences):
        if usage is not None and usage[i] is not None:
            if len(ids) != usage[i]:
                raise ValueError("prompt length disagrees with usage")
            result["verified_lengths"] += 1
        result["requests"] += 1
        result["input"] += len(ids)
        if i:
            match = max(len(os.path.commonprefix([old, ids])) for old in sequences[:i])
            n = min(len(ids) - 1, match)
            result["candidates"] += int(n >= 2176)
            if changes is not None:
                result[f"candidates_{changes[i - 1]}"] += int(n >= 2176)
            previous = sequences[i - 1]
            result["full_previous"] += int(ids[: len(previous)] == previous)
            for step in (1, 128, 2176):
                result[f"matched_{step}"] += n // step * step
    return result


def fixed_rule(messages):
    # Move only the constant sentence group, keep its user role and all data.
    msgs = [m.copy() for m in messages]
    last = msgs[-1]["content"]
    if (
        msgs[1]["role"] != "user"
        or msgs[-1]["role"] != "user"
        or last.count("\n" + RULE) != 1
    ):
        raise ValueError("expected exactly one v3 instruction")
    msgs[-1]["content"] = last.replace("\n" + RULE, "")
    question, sep, tail = msgs[1]["content"].partition("\n\n[StreamPilot] ")
    msgs[1]["content"] = question + "\n\n" + RULE + sep + tail
    return msgs


def replay_session(job):
    # One fork per session, as required by the original simulator.
    raw, (_, _, turns) = job
    wire = native.wire
    requests = []

    def capture(*args):
        body = wire(*args)
        requests.append(body)
        return body

    with patch.object(native, "wire", capture):
        isolated.audit.replay_session(job)
    if len(requests) != len(turns) or any(
        b["chat_template_kwargs"] != {"enable_thinking": False} for b in requests
    ):
        raise ValueError("unexpected replay")
    counts = [t["reply"]["usage"]["prompt_tokens"] for t in turns]
    seqs = [render(CHAT, b["messages"], b["tools"]) for b in requests]
    arm = raw["arm"]
    result = {arm: measure(seqs, counts)}
    if arm == "streampilot":
        changed = [
            render(CHAT, fixed_rule(b["messages"]), b["tools"]) for b in requests
        ]
        result["fixed_rule_first"] = measure(changed)
    return result


async def amendments():
    plan, cases, _ = completion.prepare()
    stats = defaultdict(Counter)
    changes = Counter()
    gained = set()
    with gzip.open(completion.REPORT / "sessions.jsonl.gz") as tape:
        for (job, prior), row in zip(
            completion.baseline(plan), map(json.loads, tape), strict=True
        ):
            turns = prior["turns"] + row["turns"]
            prompts = []

            def capture(messages, collected=prompts):
                collected.append(messages)
                return fingerprint(messages)

            with patch.object(revision, "fingerprint", capture):
                await revision.inspect(
                    dict(row, turns=turns),
                    cases[job["before"]],
                    cases[job["after"]],
                    True,
                    acceptance=completion.acceptance,
                    **flags(job["arm"]),
                )
            counts = [t["usage"].get("input_tokens") for t in turns]
            variants = defaultdict(list)
            fields = []
            prev = None
            for system, user in prompts:
                state = json.loads(user["content"])
                if prev is not None:
                    key = next(
                        (
                            k
                            for k in sorted(state.keys() | prev.keys())
                            if state.get(k) != prev.get(k)
                        ),
                        "same",
                    )
                    changes[key] += 1
                    fields.append(key)
                prev = state
                orders = {
                    "current": list(state),
                    "retained_first": [
                        "amendments",
                        "clarifications",
                        "finish_feedback",
                        "goal",
                        "pending",
                        "progress",
                        "retained",
                        "receipts",
                        "write",
                    ],
                    "stable_first": LAYOUT,
                }
                for name, order in orders.items():
                    text = json.dumps(
                        {k: state[k] for k in order if k in state}, ensure_ascii=False
                    )
                    if json.loads(text) != state or (
                        name == "current" and text != user["content"]
                    ):
                        raise ValueError("snapshot mismatch")
                    variants[name].append(
                        render(CHAT, [system, dict(user, content=text)])
                    )
            results = {
                k: measure(v, counts if k == "current" else None, fields)
                for k, v in variants.items()
            }
            if results["stable_first"]["candidates"] > results["current"]["candidates"]:
                gained.add(job["after"])
            for name, result in results.items():
                stats[name].update(result)
    print(
        "First changed field:",
        dict(changes),
        "Tasks with more candidates:",
        len(gained),
    )
    return stats


def coverage():
    for name in ("isolated", "sdk"):
        with gzip.open(isolated.ROOT.parent / name / "server.jsonl.gz") as tape:
            next(tape)
            points = [r for r in map(json.loads, tape) if "unavailable" not in r]
        for metric in ("prefix_cache_queries_total", "prefix_cache_hits_total"):
            values = [p[metric] for p in points]
            if values != sorted(values):
                raise ValueError("counter reset")
            print(name, metric, values[-1] - values[0])
    with gzip.open(isolated.ROOT.parent / "sdk/sessions.jsonl.gz") as tape:
        usage = [t["usage"] for row in map(json.loads, tape) for t in row["turns"]]
    known = [u["input_tokens"] for u in usage if u]
    print("SDK requests, known, maximum:", len(usage), len(known), max(known))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tokenizer", type=Path)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    CHAT = encoder(args.tokenizer.resolve())
    coverage()
    stats = asyncio.run(amendments())
    isolated.trial.initialize(args.wheel)
    root = isolated.ROOT
    with (
        (root / "outcomes.csv").open() as f,
        gzip.open(root / "turns.jsonl.gz") as tape,
    ):
        jobs = list(zip(csv.DictReader(f), map(json.loads, tape), strict=True))
    for group in isolated.isolated(replay_session, jobs):
        for name, result in group.items():
            stats[name].update(result)
    print(json.dumps(stats, indent=2, sort_keys=True))
