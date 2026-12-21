"""Compare token prefixes with identical tool results and timing from P3."""

import asyncio
import gzip
import http.client
import json
from os.path import commonprefix
from unittest.mock import patch

import architecture_repo_report as oracle
from agent_02 import fingerprint
from prefix_study import ROOT, pending_last, study
from stream_trial import checksum, seal

from streampilot._json import load_object

ARCHIVE = ROOT / "tokens.json.gz"
SOURCE = study.ROOT / "sessions.jsonl.gz"


def tokenize(messages, plan):
    body = {
        "model": plan["model"],
        "messages": messages,
        "add_generation_prompt": True,
        "chat_template_kwargs": plan["options"]["chat_template_kwargs"],
    }
    conn = http.client.HTTPConnection("127.0.0.1", 18086, timeout=10)
    try:
        conn.request(
            "POST", "/tokenize", json.dumps(body), {"Content-Type": "application/json"}
        )
        result = json.load(conn.getresponse())
        if len(result["tokens"]) != result["count"]:
            raise ValueError("tokenizer count mismatch")
        return result["tokens"]
    finally:
        conn.close()


async def prefixes(*, collect=False):
    plan = study.plan()
    seal(study.ROOT / "manifest.json", plan)
    if (
        checksum(SOURCE)
        != load_object((study.ROOT / "summary.json").read_bytes())["sessions_sha256"]
    ):
        raise ValueError("changed adaptive trajectories")
    if collect:
        seal(study.ROOT / "server.json", study.idle_server())
        data = {}
    else:
        data = load_object(gzip.decompress(ARCHIVE.read_bytes()))
    expected = study.repo.symbols()
    layouts = {"original": [], "pending_last": []}

    def capture(messages):
        for key, prompt in zip(
            layouts, (messages, pending_last(messages)), strict=True
        ):
            digest = fingerprint(prompt)
            if collect and digest not in data:
                data[digest] = tokenize(prompt, plan)
            layouts[key][-1].append(data[digest])
        return fingerprint(messages)

    with gzip.open(SOURCE) as stream, patch.object(oracle, "fingerprint", capture):
        for job, row in zip(plan["jobs"], map(load_object, stream), strict=True):
            for sessions in layouts.values():
                sessions.append([])
            await oracle.audit(job, row, expected[job["symbol"]])
            if [len(tokens) for tokens in layouts["original"][-1]] != [
                t["usage"]["input_tokens"] for t in row["turns"]
            ]:
                raise ValueError("reconstructed token counts differ")
    if collect:
        with gzip.open(ARCHIVE, "xt") as out:
            json.dump(data, out, separators=(",", ":"))
    return {key: compare(sessions) for key, sessions in layouts.items()}


def compare(sessions):
    # Ignore other sessions, generated continuations and eviction. A repeated
    # full prompt still needs its last token to obtain logits.
    lengths = []
    matches = []
    for session in sessions:
        for i, tokens in enumerate(session):
            lengths.append(len(tokens))
            if i:
                longest = max(len(commonprefix([tokens, old])) for old in session[:i])
                matches.append(min(longest, len(tokens) - 1))
    return {
        "requests": len(lengths),
        "followups": len(matches),
        "prompt_tokens": sum(lengths),
        "max_prompt": max(lengths),
        "max_matched": max(matches),
        "matched_tokens_by_alignment": {
            str(block): sum(n // block * block for n in matches)
            for block in (1, 16, 64, 128, 256, 512, 2176)
        },
    }


if __name__ == "__main__":
    print(asyncio.run(prefixes(collect=True)))
