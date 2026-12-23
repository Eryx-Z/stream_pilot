"""Non-scored live control to distinguish lack of overlap from a broken warm path."""

import argparse
import json
import subprocess
from pathlib import Path
from time import sleep

from prefill_probe import boundary, config


def probe(arm):
    tools = [
        {
            "name": f"read_{name}",
            "description": f"Read the {name} record.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        }
        for name in ("alpha", "beta")
    ]
    question = (
        "Call read_alpha and read_beta in that order in a single parallel tool call turn. "
        "Return the two record IDs in order. Ignore padding."
    )
    job = {
        "probe": True,
        "arm": arm,
        "questions": [question],
        "tools": tools,
        "reads": [t["name"] for t in tools],
    }
    calls = []
    with subprocess.Popen(
        ["node", "integrations/pi/bench/bfcl.mjs"],
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as proc:
        print(json.dumps(job), file=proc.stdin, flush=True)
        for line in proc.stdout:
            event = json.loads(line)
            if event.get("done"):
                proc.stdin.close()
                if proc.wait(timeout=10):
                    raise RuntimeError("Pi failed")
                return {"arm": arm, "tools": calls, **event}
            calls.append(
                {key: event[key] for key in ("step", "name", "early", "scheduled")}
            )
            text = "ID A17." + " Padding." * 2500
            if event["name"] == "read_beta":
                sleep(3)
                text = "ID B42."
            print(
                json.dumps({"id": event["id"], "text": text}),
                file=proc.stdin,
                flush=True,
            )
    raise RuntimeError("Pi did not finish")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    config(True)
    with args.out.open("x") as output:
        data = {
            "before": boundary(),
            "rows": [probe(arm) for arm in "BC"],
            "after": boundary(),
        }
        print(json.dumps(data, indent=2), file=output)
    b, c = data["rows"]
    print(b, c)
    assert not b["warm"] and len(c["warm"]) == 1
    assert c["warm"][0]["output"] == 1
    assert all([t["step"] for t in row["tools"]] == [0, 0] for row in (b, c))
    assert not b["requests"][1]["cached"] and c["requests"][1]["cached"] >= 2176
