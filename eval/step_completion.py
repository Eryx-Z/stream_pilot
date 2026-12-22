"""Isolated opt-in test for omitted steps in the frozen handoff fixtures."""

import argparse
import asyncio
import gzip
import json
from contextlib import aclosing
from dataclasses import asdict
from unittest.mock import patch

import guarded_handoff as fixture
from agent_02 import fingerprint
from architecture_load import transport
from asynctool_completion import REPORT
from handoff_cases import suite
from stream_trial import checksum, seal

from streampilot.agent.protocol import freeze
from streampilot.reads import guarded_agent


async def recover(case, row, saved):
    turns = []

    # Reuse the pinned fixture's exact steps, schemas, archived proposals and
    # denial checks. Only this single-threaded test enables the new option.
    def enabled(model, *args, **kwargs):
        async def feed(messages):
            snapshot = json.loads(messages[1]["content"])
            if not turns and "finish_feedback" not in snapshot:
                async for chunk in model(messages):
                    yield chunk
                return
            if not turns and snapshot["finish_feedback"]["missing"] != ["preview"]:
                raise ValueError("unexpected missing step")
            if saved is not None:
                turn = saved["turns"][len(turns)]
                if fingerprint(messages) != turn["input"]:
                    raise ValueError("changed follow-up request")
                turns.append(turn)
                yield turn["output"]
                return
            turn = {"input": fingerprint(messages), "output": "", "usage": {}}
            turns.append(turn)
            stream = transport(
                messages, base_url="", context_tokens=65536, counts=turn["usage"]
            )
            async with aclosing(stream):
                async for chunk in stream:
                    turn["output"] += chunk
                    yield chunk

        return guarded_agent(feed, *args, **kwargs, retry_missing=True)

    with patch.object(fixture, "guarded_agent", enabled):
        result, _ = await fixture.replay(case, row)
    if not turns:
        raise ValueError("missing intervention")
    # The expected value is used only after the run, including transformation cases.
    preview = case.problem.docs[1]
    (field,) = preview["parameters"]
    accepted = [r for r in result.receipts if r.error is None]
    correct = (
        result.reason == "VERIFIED"
        and len(accepted) == 2
        and freeze(asdict(accepted[0].call)) == freeze(row["calls"][0]["call"])
        and freeze(accepted[0].value) == freeze(case.receipt)
        and accepted[1].call.name == preview["name"]
        and freeze(accepted[1].call.arguments)
        == freeze({"task_id": case.problem.name, "params": {field: case.expected}})
        and accepted[1].value == "processed"
    )
    return {
        "case": case.problem.name,
        "turns": turns,
        "correct": correct,
        "reason": result.reason,
        "receipts": [asdict(r) for r in result.receipts],
    }


async def main(live):
    path = REPORT / "steps.json"
    saved = {} if live else json.loads(path.read_bytes())
    if live and path.exists():
        raise FileExistsError(path)
    cases = {c.problem.name: c for c in suite()}
    results = {}
    for repeat in (1, 2):
        archive = fixture.ROOT / f"rep{repeat}.jsonl.gz"
        grades = json.loads((fixture.ROOT / f"rep{repeat}.json").read_bytes())
        if checksum(archive) != grades["sessions_sha256"]:
            raise ValueError("changed archive")
        with gzip.open(archive) as stream:
            for index, row in enumerate(map(json.loads, stream)):
                case = cases[row["case"]]
                baseline, _ = await fixture.replay(case, row)
                if baseline.reason != "FINISH_REJECTED":
                    continue
                key = f"{repeat}/{index}"
                results[key] = await recover(case, row, None if live else saved[key])
                entry = results[key]
                print(
                    key,
                    row["case"],
                    entry["reason"],
                    entry["correct"],
                    len(entry["turns"]),
                    flush=True,
                )
    seal(path, results, create=live)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    asyncio.run(main(parser.parse_args().live))
