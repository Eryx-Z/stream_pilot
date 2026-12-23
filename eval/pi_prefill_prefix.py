"""Reconstruct the Pi Responses tool turn with vLLM's chat tokenizer, without generation."""

import argparse
import json
from http.client import HTTPConnection
from itertools import product
from os.path import commonprefix
from pathlib import Path

from pi_prefill import ROOT, TOKENS


def render(count, tokens, preview):
    calls = []
    tools = []
    results = []
    for i in range(count):
        name = f"lookup_{i}"
        tools.append(
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": "Read an immutable record.",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
        )
        calls.append(
            {
                "id": f"call_{i}",
                "type": "function",
                "function": {"name": name, "arguments": "{}"},
            }
        )
        content = f"Record {i}"
        if not i:
            content += " Padding." * (tokens // 2)
        if preview and i == count - 1:
            # Pi 1.10.0 transformMessages fills the unanswered call.
            content = "No result provided"
        results.append(
            {"role": "tool", "tool_call_id": f"call_{i}", "content": content}
        )
    return {
        "model": "Qwen/Qwen4-35B-A3B",
        "tools": tools,
        "messages": [
            {
                "role": "user",
                "content": "Read all records. Reply only with the digit 7.",
            },
            {"role": "assistant", "tool_calls": calls, "content": ""},
            *results,
        ],
        "add_generation_prompt": True,
        "chat_template_kwargs": {"enable_thinking": False},
    }


def tokenize(body):
    conn = HTTPConnection("127.0.0.1", 18086, timeout=10)
    try:
        conn.request(
            "POST", "/tokenize", json.dumps(body), {"Content-Type": "application/json"}
        )
        return json.load(conn.getresponse())["tokens"]
    finally:
        conn.close()


def probe(root):
    rows = []
    for count, tokens in product((2, 4), TOKENS):
        warm, formal = (
            tokenize(render(count, tokens, preview)) for preview in (True, False)
        )
        common = len(commonprefix([warm, formal]))
        rows.append(
            {
                "count": count,
                "tokens": tokens,
                "warm": len(warm),
                "formal": len(formal),
                "common": common,
                "full_blocks": common // 2176,
            }
        )
    with (root / "prefixes.json").open("x") as f:
        print(json.dumps(rows, indent=2), file=f)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT)
    parser.add_argument("--live", action="store_true", required=True)
    probe(parser.parse_args().out)
