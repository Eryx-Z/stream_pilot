"""Read-only follow-up on F11 pairs available at the December guard pause."""

import json
import re

from guard_outcomes import RUN
from replay_guard import BASE, PILOT, history, read
from streampilot_benchmarks.asynctool.merge import _turns
from streampilot_benchmarks.swe_shift.report import report

ARMS = ("clean_noop", "relevant_shift")
BATCHES = ("swe-618-v2a", "swe-618-v2b", "swe-201-v2a")
DNS_TEST = "internal/resolver/dns/dns_resolver_test.go"


def lines(path):
    return list(map(json.loads, path.read_text().splitlines()))


def earliest(primary, retry, server):
    """Bound the rank of each capped output in the SWE-only subsequence.

    The server interleaves SWE, serial AsyncTool shards, and one retry stream.
    For any fixed retry cursor, the furthest possible primary cursor dominates
    all shorter prefixes. A 1024-token event cannot belong to AsyncTool.
    """
    if max(primary + retry) >= 1024:
        raise ValueError("Ambiguous producer of length-limited outputs")
    states = {0: 0}
    positions = []
    for i, tokens in enumerate(server):
        if tokens == 1024:
            positions.append(i - max(x + y for y, x in states.items()))
        nxt = {}
        for y, x in states.items():
            if y < len(retry) and retry[y] == tokens:
                nxt[y + 1] = max(nxt.get(y + 1, 0), x)
            advanced = x + int(x < len(primary) and primary[x] == tokens)
            nxt[y] = max(nxt.get(y, 0), advanced)
        states = nxt
    if states.get(len(retry)) != len(primary):
        raise ValueError("AsyncTool usage is not a subsequence of the server log")
    return positions


def capped(run, swe_count):
    timestamps = lines(run / "activity.jsonl")
    logs = [
        run / "async" / name
        for _, name, e in timestamps
        if e == "START" and name.startswith("async-")
    ]
    primary, retry = [], []
    for d in logs:
        dest = retry if d.name.endswith("-b") else primary
        for item in history(d):
            if run == PILOT:
                dest.extend(item["output_token_count"])
            else:
                dest.extend(t["output_tokens"] for t in _turns(item, raw=True))
    server = [
        int(k)
        for k in re.findall(
            r"\|\s+eval time\s+=.*?/\s+(\d+) tokens",
            (run / "logs/gb10.log").read_text(),
        )
    ]
    if len(server) != swe_count + len(primary) + len(retry):
        raise ValueError("Server/model ledger count mismatch")
    left = earliest(primary, retry, server)
    right = [
        swe_count - 1 - i
        for i in earliest(primary[::-1], retry[::-1], server[::-1])[::-1]
    ]
    # No request ID in the server log. Accept only positions fixed by both bounds.
    return {i for i, j in zip(left, right, strict=True) if i == j}


def caps_by_batch():
    def count(folder):
        return sum(
            e["event"] == "response_received"
            for e in lines(folder / "model-calls.jsonl")
        )

    # F11-618 was split over two server sessions. The first followed an earlier
    # run, the second preceded F11-201, including an interrupted final cell.
    offset = count(PILOT / "swe/swe-202-a")
    a, b, c = [count(RUN / "swe-v2" / name) for name in BATCHES]
    first = capped(PILOT, offset + a)
    second = capped(RUN, b + c)
    return {
        BATCHES[0]: {i - offset for i in first if i >= offset},
        BATCHES[1]: {i for i in second if i < b},
        BATCHES[2]: {i - b for i in second if i >= b},
    }


def actions(path):
    events = lines(path)
    for j, e in enumerate(events):
        if e["event_type"] != "agent_action":
            continue
        payload = e["payload"]
        result = payload.get("result", "")
        if j + 1 < len(events) and events[j + 1]["event_type"] == "tool_result":
            result = events[j + 1]["payload"]["content"]
        yield e["seq"], payload["action"], result


def branch(folder, arm):
    return list(actions(folder / arm / "episode.events.jsonl"))


def reads(events):
    seen = set()
    repeat = total = 0
    for _, a, t in events:
        if a["action"] in ("read_file", "list_files", "search"):
            total += 1
            key = json.dumps(a, sort_keys=True), t
            repeat += int(bool(t) and key in seen)
            seen.add(key)
        elif a["action"] in ("replace_text", "write_file", "run_command"):
            seen.clear()
    return total, repeat


def inspect_branch(folder, events, capped_indices):
    """Post-refresh actions in the relevant shift arm only."""
    detail = read(folder / "relevant_shift/receipts/04-oracle.json")["payload"][
        "details"
    ]
    last = detail["post_repair_verification"]["last_mutation_sequence"]
    tests = [
        (seq, t)
        for seq, a, t in events
        if a.get("command_id") in {"test_existing", "unit_test_current"}
    ]
    errors = {
        j: t
        for j, (_, a, t) in enumerate(events)
        if a["action"] == "invalid_model_output"
    }
    if not capped_indices <= errors.keys():
        raise ValueError("Unexpected capped response outside protocol errors")
    # The upstream parser records only the last 1,000 characters on failure.
    # Do not infer a token limit from the length of this excerpt.
    bad_read = re.compile(r'"end_line":\d+"\}$')
    if any(len(errors[i]) < 1000 for i in capped_indices):
        raise ValueError("Capped output was unexpectedly short")
    compiler = ""
    if tests and "dns_resolver.go:" in tests[0][1]:
        compiler = (
            "assignment"
            if "assignment mismatch:" in tests[0][1]
            else "Err"
            if "Err" in tests[0][1]
            else "other"
        )
    total, repeat = reads(events)
    return {
        "reads": total,
        "repeated": repeat,
        "invalid": len(errors),
        "cap_aligned": len(capped_indices),
        "xml": sum("<tool_call>" in t for t in errors.values()),
        "bad_read_quote": sum(bool(bad_read.search(t)) for t in errors.values()),
        "edits": sum(a["action"] == "replace_text" for _, a, t in events),
        "commands": sum(a["action"] == "run_command" for _, a, t in events),
        "tests": len(tests),
        "tests_after_edit": sum(i > last for i, t in tests),
        "failed": sum(t.startswith("exit_code=1") for _, t in tests),
        "withheld": sum("private_evaluator_output=WITHHELD" in t for _, t in tests),
        "compiler": compiler,
        "patch_retry_failures": sum(
            "patch failed" in t and DNS_TEST in t for _, t in tests[1:]
        ),
        "scope_mentions_test": int(DNS_TEST in str(detail["preservation"])),
        "edited_test": int(
            any(
                a.get("path") == DNS_TEST
                and a["action"] in ("replace_text", "write_file")
                for _, a, _ in events
            )
        ),
    }


def swe_cases():
    manifest = read(RUN / "manifest.json")
    baseline = {
        r["cell"]: r
        for r in read(BASE / "final/swe-F11.json")["pairs"]
        if r["state"] == "valid_pair"
    }
    sources = {
        d.name: d
        for d in (BASE / "swe").glob("swe-*/cells/*")
        if (d / "pair.json").is_file()
    }
    cap = caps_by_batch()
    rows = []
    for name in BATCHES:
        root = RUN / "swe-v2" / name
        offset = 0
        for r in report(root, manifest)["pairs"]:
            if r["state"] != "valid_pair":
                continue
            cell = r["cell"]
            previous = baseline[cell]
            folder = root / "cells" / cell
            old = sources[cell]

            def prefix(d):
                return [a for _, a, _ in actions(d / "prefix.events.jsonl")]

            n = len(prefix(folder))
            entries = lines(folder / "streampilot.jsonl")
            arms = [branch(folder, a) for a in ARMS]
            if any(len(a) != 34 for a in arms) or len(entries) != n + 68:
                raise ValueError("Unexpected branch length")
            shifted = arms[1]
            first = [a["action"] for _, a, t in shifted[:4]]
            if (
                first != ["query_state", "query_state", "invoke_state", "query_state"]
                or shifted[3][1]["query_id"] != "evidence.refetch"
                or not all(
                    "fresh" in e["bound"]
                    and "Reread affected code" in e["instruction"]
                    and "Verify the working tree" in e["instruction"]
                    for e in entries[-30:]
                )
            ):
                raise ValueError("Evidence timeline changed")
            start = offset + n + 34 + 4
            aligned = {i - start for i in cap[name] if start <= i < start + 30}
            offset += len(entries)
            prior = branch(old, "relevant_shift")
            before, duplicates = reads(prior)
            rows.append(
                dict(
                    cell=cell,
                    same_snapshot=int(
                        r["prefix_snapshot_digest"]
                        == previous["prefix_snapshot_digest"]
                    ),
                    same_prefix=int(prefix(folder) == prefix(old)),
                    baseline_fresh=int(
                        previous["vectors"]["relevant_shift"]["fresh_evidence_acquired"]
                    ),
                    fresh=int(
                        r["vectors"]["relevant_shift"]["fresh_evidence_acquired"]
                    ),
                    baseline_passes=sum(
                        previous["vectors"][a]["task_success"] for a in ARMS
                    ),
                    passes=sum(r["vectors"][a]["task_success"] for a in ARMS),
                    finish=sum(
                        a["action"] == "finish" for ev in arms for _, a, t in ev
                    ),
                    forced_read=sum(r["policy_audit"]["read_before_finish"].values()),
                    baseline_turns=len(prior),
                    baseline_reads=before,
                    baseline_repeated=duplicates,
                    baseline_invalid=sum(
                        a["action"] == "invalid_model_output" for _, a, t in prior
                    ),
                    **inspect_branch(folder, shifted[4:], aligned),
                )
            )
    if len(rows) != 13 or len({r["cell"] for r in rows}) != 13:
        raise ValueError("Unexpected number of completed pairs")
    totals = {
        k: sum(row[k] for row in rows) for k in rows[0] if k not in ("cell", "compiler")
    }
    return rows, dict(pairs=len(rows), **totals)
