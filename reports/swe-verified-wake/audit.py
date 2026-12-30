"""Check all archived prompt hashes. Optionally count input on the original tokenizer."""

import argparse
import json
import sys
import urllib.request
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace

from streampilot_benchmarks.swe_verified.agent import tools, verify

from streampilot import Agent
from streampilot.providers.streaming import loopback

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "adaptive-wake-live"))
from trace_prompts import receipts, reconstruct, text
from wake_stats import records


def rebuild(run, config, issue):
    host = SimpleNamespace(read=None, files=None, search=None, test=None)
    catalog = tools(host, run["test_environment"])
    history = []
    for session in run["sessions"]:
        goal = issue
        if history:
            goal += (
                "\n\nEarlier observations and edit receipts (historical, oldest first):\n"
                + "\n".join(history)[-18000:]
            )
        bound = Agent(
            None, catalog, instructions=config["instructions"], verify=verify
        ).adapter()
        yield from reconstruct(session, goal + config["reminder"], bound, verify)
        _, recs = receipts(session)
        history.extend(json.dumps(asdict(r), ensure_ascii=False) for r in recs.values())
        if session.get("retry"):
            history.append(session["retry_feedback"])
        if "edit_result" in session:
            history.append(
                json.dumps(
                    {
                        "edit": text(session["requests"][-1]),
                        "applied": session["applied"],
                        "result": session["edit_result"],
                    },
                    ensure_ascii=False,
                )
            )


def tokenize(url, model, prompt):
    data = {
        "model": model,
        "messages": prompt,
        "chat_template_kwargs": {"enable_thinking": False},
        "add_generation_prompt": True,
    }
    req = urllib.request.Request(
        loopback(url).removesuffix("/v1") + "/tokenize",
        json.dumps(data).encode(),
        {"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=20) as response:
        result = json.load(response)
    assert result["count"] == len(result["tokens"])
    return result["count"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--baseline", type=Path, help="Prior coding suite with fixed C")
    parser.add_argument(
        "--url", help="Original loopback vLLM URL. Omit to use cached counts only."
    )
    args = parser.parse_args()
    root = args.run
    index = {
        x["instance_id"]: x["problem_statement"] for x in records(root / "sample.jsonl")
    }
    conf = json.loads((root / "live/config.json").read_text())
    if args.baseline:
        old = json.loads((args.baseline / "live/config.json").read_text())
        assert records(args.baseline / "sample.jsonl") == records(root / "sample.jsonl")
        for field in conf.keys() - {"arms", "sources"}:
            assert conf[field] == old[field]
        assert conf["sources"]["workspace.py"] == old["sources"]["workspace.py"]
        for field in ("root", "id", "max_model_len"):
            assert (
                json.loads((root / "models.json").read_text())["data"][0][field]
                == json.loads((args.baseline / "models.json").read_text())["data"][0][
                    field
                ]
            )
    cache = root / "input_counts.jsonl"
    counts = dict(records(cache)) if cache.exists() else {}
    n = partial = missing = verified = matched = 0
    for p in sorted((root / "live/attempts").glob("*.json")):
        r = json.loads(p.read_bytes())
        if args.baseline:
            prior = json.loads((args.baseline / "live/attempts" / p.name).read_bytes())
            for field in (
                "instance_id",
                "base_commit",
                "image_id",
                "model",
                "test_environment",
            ):
                assert r[field] == prior[field]
            assert (
                r["sessions"][0]["requests"][0]["prompt_sha256"]
                == prior["sessions"][0]["requests"][0]["prompt_sha256"]
            )
            matched += 1
        for turn, req, prompt in rebuild(r, conf, index[r["instance_id"]]):
            n += 1
            system = prompt[0]["content"]
            assert (
                '"name": "test"' in system
                and "Emit all independent calls now" in system
            )
            assert ('{"type":"WAIT"}' in system) == bool(turn.pending)
            partial += bool(turn.pending)
            digest = req["prompt_sha256"]
            missing += not req["counts"]
            if args.url and digest not in counts:
                counts[digest] = tokenize(args.url, r["model"], prompt)
                with cache.open("a") as out:
                    print(json.dumps([digest, counts[digest]]), file=out)
            if digest in counts and req["counts"]:
                assert counts[digest] == req["counts"]["input_tokens"], (
                    p.name,
                    counts[digest],
                    req["counts"],
                )
                verified += 1
    print(
        json.dumps(
            {
                "prompts": n,
                "baseline_attempts_matched": matched,
                "partial": partial,
                "metered_tokenizer_matches": verified,
                "missing_usage": missing,
                "distinct_tokenized": len(counts),
            }
        )
    )


if __name__ == "__main__":
    main()
