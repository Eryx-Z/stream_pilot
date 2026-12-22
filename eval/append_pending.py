"""Probe two fixed decision points per adaptive trace, with independent model calls."""

import argparse
import asyncio
import gzip
import json
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import architecture_repo_report as oracle
from agent_02 import fingerprint
from append_ablation import ARMS, REPORT, Context
from architecture_load import transport
from handoff_study import idle_server
from stream_trial import checksum, seal

from streampilot.agent import Finish, Text, ToolCall
from streampilot.agent.local import options
from streampilot.agent.protocol import decode

SOURCE = Path("reports/adaptive/sessions.jsonl.gz")


async def probes():
    if (
        checksum(SOURCE)
        != json.loads(SOURCE.with_name("summary.json").read_bytes())["sessions_sha256"]
    ):
        raise ValueError("unexpected source")
    jobs = []
    with gzip.open(SOURCE) as stream:
        for row in map(json.loads, stream):
            job = row["names"]
            if job["check"] != "tests" or job["schedule"] != "adaptive":
                continue
            messages = []

            def capture(prompt, collected=messages):
                collected.append(prompt)
                return fingerprint(prompt)

            values = {call["name"]: call["value"] for call in row["calls"]}
            expected = values["locate"], values["definition"]
            with patch.object(oracle, "fingerprint", capture):
                await oracle.audit(job, row, expected)
            if [len(json.loads(m[1]["content"])["pending"]) for m in messages] != [
                0,
                1,
                0,
            ]:
                raise ValueError("unexpected pending transitions")
            for arm in ARMS if len(jobs) % 8 == 0 else ARMS[::-1]:
                ctx = Context(arm)
                _first, middle, last = (ctx.render(m) for m in messages)
                symbol = job["symbol"]
                tool = ToolCall("definition", {"file": expected[0], "symbol": symbol})
                jobs.append((symbol, arm, "pending", middle, [tool]))
                jobs.append(
                    (symbol, arm, "settled", last, [Text(row["answer"]), Finish()])
                )
    if len(jobs) != 48:
        raise ValueError("unexpected cohort")
    return jobs


async def ask(job):
    symbol, arm, phase, messages, _ = job
    usage = {}
    reply = "".join(
        [
            part
            async for part in transport(
                messages, base_url="", context_tokens=65536, counts=usage
            )
        ]
    )
    if not usage:
        raise ValueError("missing response usage")
    return {
        "symbol": symbol,
        "arm": arm,
        "phase": phase,
        "input": fingerprint(messages),
        "output": reply,
        "usage": usage,
    }


async def study(root, live):
    jobs = await probes()
    path = root / "pending.json"
    if live:
        seal(root / "server.json", idle_server())
        rows = []
        for i in range(0, len(jobs), 4):
            rows.extend(await asyncio.gather(*(ask(job) for job in jobs[i : i + 4])))
        seal(
            path,
            {"source": checksum(SOURCE), "options": options(), "rows": rows},
            create=True,
        )
    data = json.loads(path.read_bytes())
    if data["source"] != checksum(SOURCE) or data["options"] != options():
        raise ValueError("unexpected settings")
    scores = {arm: Counter() for arm in ARMS}
    for job, row in zip(jobs, data["rows"], strict=True):
        symbol, arm, phase, messages, expected = job
        if (symbol, arm, phase, fingerprint(messages)) != (
            row["symbol"],
            row["arm"],
            row["phase"],
            row["input"],
        ):
            raise ValueError("prompt mismatch")

        async def stream(output=row["output"]):
            yield output

        try:
            frames = [f async for f in decode(stream())]
        except ValueError:
            frames = []
        scores[arm][phase] += int(frames == expected)
        scores[arm]["repeated_check"] += sum(
            isinstance(f, ToolCall) and f.name == "run_check" for f in frames
        )
    print(json.dumps(scores))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPORT)
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    asyncio.run(study(args.root, args.live))
