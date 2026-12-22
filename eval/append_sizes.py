"""Supplemental 0/1k/2k receipt lengths for the same six frozen trajectories."""

import argparse
import json
from pathlib import Path

from agent_02 import fingerprint
from append_ablation import RULE, Context
from append_cache import REPORT, boundary, one_token, prepare
from append_long import jobs
from stream_trial import checksum, seal

SIZES = (0, 333, 666)


def sized_jobs(n):
    # Mark the condition at the start to prevent cross-length block sharing.
    if n not in SIZES:
        raise ValueError(n)
    states = {}
    pairs = list(jobs())
    for case, arm, prompts in pairs:
        if arm != "snapshot":
            continue
        states[case] = []
        for _, user in prompts:
            state = json.loads(user["content"])
            receipts = [r["receipt"] for r in state.get("retained", [])]
            for receipt in receipts + state["receipts"]:
                value = receipt["value"]
                if not isinstance(value, str):
                    continue
                base, sep, samples = value.rpartition("\nsynthetic_samples=")
                if sep:
                    data = json.loads(samples)
                    if len(data) != 1000:
                        raise ValueError("unexpected extension")
                    receipt["value"] = base + (
                        f"\nsynthetic_samples={data[:n]}" if n else ""
                    )
            states[case].append(json.dumps(state, sort_keys=True, ensure_ascii=False))

    for case, arm, prompts in pairs:
        context = Context(arm)
        resized = []
        for (system, user), text in zip(prompts, states[case], strict=True):
            original = dict(
                system,
                content=f"Replay {n:03d}.\n" + system["content"].removesuffix(RULE),
            )
            resized.append(context.render([original, dict(user, content=text)]))
        yield case, arm, resized


def manifest():
    return {
        "source": checksum(Path("eval/append_sizes.py")),
        "plan": checksum(REPORT / "sizes.md"),
        "parent": checksum(REPORT / "plan.md"),
        "lengths": list(SIZES),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPORT)
    parser.add_argument("mode", choices=("off", "on"))
    parser.add_argument("--freeze", action="store_true")
    args = parser.parse_args()
    root = args.root / args.mode
    seal(root / "sizes-plan.json", manifest(), create=args.freeze)
    if not args.freeze:
        from handoff_study import idle_server
        from vllm_sample import get

        plan = prepare()[0]
        seal(root / "manifest.json", plan)
        seal(root / "server.json", idle_server())
        config = json.loads((root / "cache.json").read_bytes())["config"]
        if (
            config not in get("/metrics").splitlines()
            or f'enable_prefix_caching="{args.mode == "on"}"' not in config
        ):
            raise ValueError("unexpected cache config")
        for n in SIZES:
            first = last = boundary()
            rows = []
            for case, arm, prompts in sized_jobs(n):
                for turn, messages in enumerate(prompts, 1):
                    usage = one_token(plan, messages)
                    last = boundary(last["requests"] + 1)
                    rows.append(
                        {
                            "case": case,
                            "arm": arm,
                            "turn": turn,
                            "wire_input": fingerprint(messages),
                            "usage": usage,
                            "after": last,
                        }
                    )
                print(
                    n,
                    case,
                    arm,
                    last["requests"],
                    last["prefix_cache_hits_total"],
                    flush=True,
                )
            seal(root / f"size-{n}.json", {"first": first, "rows": rows}, create=True)
