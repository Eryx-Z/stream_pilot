"""Offline H3 scoring against private assertions, including uninstalled prefixes."""

from collections import Counter
from collections.abc import Callable
from copy import deepcopy
from statistics import median

from streampilot.planning import Clarification, ProposalError, compile_plan

from . import cases
from ._answers import derive
from ._route_diag_call import Sample, compile_reply


def _matches(item: Sample, plan: dict, expected: dict) -> bool:
    goal = plan["goal"]
    rows = {
        f"{company}/{year}": scope["metrics"]
        for company, scope in goal["entities"].items()
        for year in scope["display_years"]
    }
    answer = derive(cases.fixture(item.key), expected)
    mean = next(n["params"] for n in plan["nodes"] if n["tool"] == "mean_latest")
    reads = {n["resource"]: n for n in plan["nodes"] if n["effect_class"] == "read"}
    prior = {
        n["resource"]: n["generation"]
        for n in item.context["nodes"]
        if n["effect_class"] == "read"
    }
    return (
        rows == expected["rows"]
        and mean["members"] == answer.members
        and mean["fy"] == answer.summary["fy"]
        and goal["unit"] == answer.summary["unit"]
        and {k: n["read_set"][k] for k, n in reads.items()} == answer.versions
        and all(
            k in prior and k in reads and reads[k]["generation"] > prior[k]
            for k in expected.get("advance", {}).get("new_identity", [])
        )
    )


def _score(item: Sample, row: dict, truth: list[dict]) -> dict:
    proposal = row.get("proposal")
    candidate = None
    if proposal is not None:
        candidate, error = compile_reply(item, proposal)
        if error != row["error_code"]:
            raise ValueError("离线编译与原提案校验记录不一致")
    results = []
    for i, change in enumerate(item.revisions, 1):
        rev = change["revision"]
        plan = candidate
        if proposal and i < len(item.revisions):
            # A later patch may repair or overwrite an earlier semantic error.
            context = {
                **item.context,
                "accepted_rev": rev,
                "revisions": item.revisions[:i],
            }
            try:
                plan = compile_plan(
                    context,
                    {"proposals": proposal["proposals"][:i]},
                    item.headers,
                    strategy="patch",
                )
            except (ProposalError, Clarification):
                plan = None
        results.append(
            {
                "revision": rev,
                "correct": _matches(item, plan, truth[rev - 1]) if plan else None,
            }
        )
    ok = candidate is not None and all(r["correct"] for r in results)
    elapsed = (
        (row["completed_ns"] - row["invoked_ns"]) / 1e6 if "invoked_ns" in row else None
    )
    return {
        "schema_ok": proposal is not None,
        "valid": candidate is not None,
        "elapsed_ms": elapsed,
        "valid_ms": elapsed if candidate is not None else None,
        "semantic_by_revision": results,
        "final_correct": results[-1]["correct"],
        "semantic_ok": ok,
        "error_code": row["error_code"] or (None if ok else "SEMANTIC_MISMATCH"),
        "invoked": "invoked_ns" in row,
        "wire_sends": row.get("wire_sends"),
        "token_usage": row.get("token_usage"),
        "cost_usd": row.get("cost_usd"),
    }


def _decision(
    item: Sample,
    row: dict,
    choose: Callable,
    approve: Callable,
    recoverable: Callable,
) -> dict:
    if item.request is None:
        return {"decision": "unavailable", "reason": item.error}
    public = item.request["snapshot"], item.revisions
    target, reason = choose(*deepcopy(public))
    if target not in ("small", "main"):
        raise ValueError("未知的诊断路由目标")
    result = {"initial": target, "initial_reason": reason}
    if target == "main":
        return {**result, "decision": "main", "reason": reason}
    if "invoked_ns" not in row:
        return {**result, "decision": "unavailable", "reason": row["error_code"]}
    if "proposal" in row:
        allowed, reason = approve(*deepcopy(public), deepcopy(row["proposal"]))
        if not allowed:
            return {**result, "decision": "upgrade", "reason": reason}
    if error := row["error_code"]:
        transport = "proposal" not in row and not row.get("schema_error")
        retry = recoverable(error, transport=transport)
        return {**result, "decision": "upgrade" if retry else "stop", "reason": error}
    return {**result, "decision": "small", "reason": reason}


def _stats(rows: list[dict]) -> dict:
    latencies = [r["valid_ms"] for r in rows if r["valid_ms"] is not None]
    revisions = [v for r in rows for v in r["semantic_by_revision"]]
    tokens = Counter()
    for row in rows:
        tokens.update(row["token_usage"] or {})
    counts = {
        name: sum(bool(r[name]) for r in rows)
        for name in (
            "invoked",
            "wire_sends",
            "schema_ok",
            "valid",
            "semantic_ok",
            "final_correct",
        )
    }
    correct = sum(r["correct"] is True for r in revisions)
    return {
        "planned": len(rows),
        **counts,
        "unavailable": len(rows) - counts["invoked"],
        "schema_rate": counts["schema_ok"] / len(rows),
        "valid_rate": counts["valid"] / len(rows),
        "semantic_rate": counts["semantic_ok"] / len(rows),
        "final_accuracy": counts["final_correct"] / len(rows),
        "revisions": len(revisions),
        "revisions_correct": correct,
        "revision_accuracy": correct / len(revisions),
        "revisions_unavailable": sum(r["correct"] is None for r in revisions),
        "valid_ms_p50": median(latencies) if latencies else None,
        "usage_known": sum(r["token_usage"] is not None for r in rows),
        "usage_missing": sum(
            r["wire_sends"] == 1 and r["token_usage"] is None for r in rows
        ),
        **{
            name: tokens[name]
            for name in ("input_tokens", "output_tokens", "total_tokens")
        },
        "cached_tokens": tokens.get("cached_tokens"),
        "reasoning_tokens": tokens.get("reasoning_tokens"),
        "cost_usd": "0",
        "failures": dict(Counter(r["error_code"] for r in rows if r["error_code"])),
    }


def summarize(
    samples: list[Sample],
    records: dict[str, list[dict]],
    choose: Callable,
    approve: Callable,
    recoverable: Callable,
) -> dict:
    pairs = []
    for i, item in enumerate(samples):
        decision = _decision(item, records["small"][i], choose, approve, recoverable)
        truth = cases.expected(item.key)["revisions"]
        pair = {arm: _score(item, rows[i], truth) for arm, rows in records.items()}
        small, main = pair["small"], pair["main"]
        paired = small["invoked"] and main["invoked"]
        opportunity = paired and not small["semantic_ok"] and main["semantic_ok"]
        pairs.append(
            {
                "case_id": item.key,
                **pair,
                **decision,
                "paired": paired,
                "opportunity": opportunity,
                "missed_upgrade": opportunity
                and decision["decision"] in ("small", "stop"),
            }
        )
    opportunities = sum(p["opportunity"] for p in pairs)
    missed = sum(p["missed_upgrade"] for p in pairs)
    return {
        "arms": {arm: _stats([p[arm] for p in pairs]) for arm in records},
        "paired": sum(p["paired"] for p in pairs),
        "decisions": dict(Counter(p["decision"] for p in pairs)),
        "opportunities": opportunities,
        "missed_upgrades": missed,
        "missed_upgrade_rate": missed / opportunities if opportunities else None,
        "pairs": pairs,
    }
