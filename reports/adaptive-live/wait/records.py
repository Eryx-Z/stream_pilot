"""Audit the natural comparisons and export one row per missed opportunity."""

import asyncio
import csv
import json
import sys
from collections import Counter
from pathlib import Path
from statistics import median

from streampilot import ToolCall, Wait

sys.path.insert(0, str(Path(__file__).parent))
from reconstruct import ROOT, rebuild, sessions


async def main():
    rows = []
    counts = Counter()
    for line, run in sessions():
        chain = run["branch"] == "C"
        first = True
        prefix = None
        times = {
            (e["kind"], e["source"]): e["at_ns"] / 1e6 for e in run["trace"]["events"]
        }
        async for turn, msgs, out, tools in rebuild(run):
            counts["requests_checked"] += 1
            by_name = {r.call.name: r for r in turn.receipts if not r.error}
            pending = [p.call.name for p in turn.pending]
            if not chain:
                if (
                    turn.inference_id == "m3"
                    and pending == ["class_line"]
                    and "package_check" in by_name
                ):
                    ticket = by_name["package_check"].value["ticket"]
                    target = ToolCall("package_count", {"ticket": ticket})
                    assert tools["package_count"].authorize(turn, target)
                    assert out in ([target], [Wait()])
                    counts["fork.ready"] += 1
                    counts["fork.called"] += int(out == [target])
                continue
            if turn.inference_id == "m2" and pending == ["package_check"]:
                target = ToolCall(
                    "class_line", {"ref": by_name["locate_export"].value["ref"]}
                )
                assert out in ([target], [Wait()])
                counts["line.ready"] += 1
                counts["line.called"] += int(out == [target])
            if "class_line" not in by_name or "class_end" in by_name:
                continue
            c = by_name["class_line"]
            ticket = c.value["ticket"]
            target = ToolCall("class_end", {"ticket": ticket})
            assert tools["class_end"].authorize(turn, target)
            if not pending:
                assert "package_check" in by_name and out == [target]
                counts["settled.first" if first else "settled.after_wait"] += 1
                if not first:
                    assert turn.inference_id == "m4" and prefix is not None
                    assert msgs[1]["content"].startswith(prefix + "\n")
                    suffix = list(
                        map(
                            json.loads,
                            msgs[1]["content"][len(prefix) + 1 :].splitlines(),
                        )
                    )
                    assert (
                        len(suffix) == 2
                        and suffix[0]["receipt"]["call"]["name"] == "package_check"
                    )
                    assert suffix[1] == {"pending": []}
                first = False
                continue
            assert first and pending == ["package_check"] and turn.inference_id == "m3"
            assert out in ([Wait()], [])
            first = False
            prefix = msgs[1]["content"]
            data = list(map(json.loads, prefix.splitlines()))
            assert [list(d) for d in data] == [
                ["goal"],
                ["receipt"],
                ["pending"],
                ["receipt"],
            ]
            assert data[-1]["receipt"]["value"]["ticket"] == ticket
            req = run["requests"][2]
            start = times["inference.started", "m3"]
            done = times["tool.completed", c.call_id]
            row = {
                "session_line": line,
                "symbol": run["symbol"],
                "mode": run["mode"],
                "prompt_sha256": req["prompt_sha256"],
                "input_tokens": req["counts"]["input_tokens"],
                "ticket": ticket,
                "model_output": req["output"],
                "reason": run["reason"],
                "c_done_to_m3_ms": round(start - done, 3),
            }
            if out:
                end = times["inference.completed", "m3"]
                finish = times["tool.completed", turn.pending[0].call_id]
                d = times["tool.started", "m4.t1"]
                row.update(
                    b_remaining_ms=round(finish - start, 3),
                    wait_ms=round(end - start, 3),
                    b_done_after_wait_ms=round(finish - end, 3),
                    c_done_to_d_start_ms=round(d - done, 3),
                )
            else:
                assert (
                    run["reason"] == "INFERENCE_FAILED"
                    and ("tool.discarded", turn.pending[0].call_id) in times
                )
            rows.append(row)
    assert len(rows) == 22
    with (ROOT / "records.csv").open("w", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=dict.fromkeys(k for r in rows for k in r), lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(rows)
    print(counts)
    print(Counter(r["model_output"] for r in rows))
    for k in (
        "b_remaining_ms",
        "wait_ms",
        "b_done_after_wait_ms",
        "c_done_to_d_start_ms",
    ):
        values = [r[k] for r in rows if k in r]
        print(k, len(values), min(values), median(values), max(values))


if __name__ == "__main__":
    asyncio.run(main())
