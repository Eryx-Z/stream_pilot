"""Check measured wire data independently of success and without opening a transport."""

import math
import re
from hashlib import sha256

from streampilot.core.journal import digest, encode

from . import profiles, prompts, validation
from .billing import CONTEXT, Rates, usd


def _counts(counts: dict) -> bool:
    return (
        isinstance(counts, dict)
        and not counts.keys()
        - {
            "input_tokens",
            "output_tokens",
            "total_tokens",
            "cached_tokens",
            "reasoning_tokens",
        }
        and all(type(n) is int and 0 <= n < 2**63 for n in counts.values())
        and counts["input_tokens"] + counts["output_tokens"] == counts["total_tokens"]
        and counts.get("cached_tokens", 0) <= counts["input_tokens"]
        and counts.get("reasoning_tokens", 0) <= counts["output_tokens"]
    )


def queue_valid(request: dict, original: dict | None = None) -> bool:
    """Only the original clock can bound queue latency copied during replay."""
    source = request if original is None else original
    queue = request.get("queue_ms")
    times = [source.get(k) for k in ("first_token_ns", "returned_ns", "completed_ns")]
    known = [t for t in times if t is not None]
    return (
        type(queue) in (int, float)
        and math.isfinite(queue)
        and type(source.get("queue_ms")) in (int, float)
        and source["queue_ms"] == queue
        and type(source.get("invoked_ns")) is int
        and bool(known)
        and all(type(t) is int for t in known)
        and 0 <= queue <= (min(known) - source["invoked_ns"]) / 1e6
    )


def _valid(profile: dict, r: dict, original: dict | None) -> bool:
    if r["model"] != profile["model"] or r["provider"] != profile["provider"]:
        return False
    inputs = {k: r[k] for k in ("snapshot", "revisions", "budget")}
    if digest(inputs) != r["prompt_hash"] or r["snapshot"]["strategy"] != r["strategy"]:
        return False
    if r["invoked_ns"] is None:
        return not r.keys() & {
            "model_id",
            "wire_hash",
            "wire_sends",
            "revision",
            "cost_usd",
            "token_usage",
        }
    sent = r["wire_sends"]
    if (
        type(sent) is not int
        or sent not in (0, 1)
        or r["model_id"] != profile["model"]
        or r["revision"] != profile["revision"]
        or r["price_version"] != profile["price_version"]
        or r.keys() & {"cost", "cached_tokens"}
    ):
        return False
    chat = profile["provider"] == profiles.LOCAL
    reserved = r.keys() & {"reservation_id", "reserved_usd"}
    if (reserved or sent and not chat) and (
        chat
        or not re.fullmatch("[0-9a-f]{32}", r["reservation_id"])
        or not profile["ledger_hash"]
        or not profile["rates"]
        or r["reserved_usd"] != profile["max_request_usd"]
    ):
        return False
    if not sent:
        return r["cost_usd"] == "0" and not r.keys() & {
            "queue_ms",
            "token_usage",
            "wire_hash",
            "wire_body_sha256",
            "first_token_ns",
            "proposal",
            "delivered_ns",
        }
    body = prompts.body(profile, **inputs)
    if (
        not queue_valid(r, original)
        or r["wire_hash"] != digest(body)
        or r["wire_body_sha256"] != sha256(prompts.serialize(body)).hexdigest()
    ):
        return False
    if "proposal" in r and digest(r["proposal"]) != digest(
        validation.proposal(encode(r["proposal"]), r["snapshot"])
    ):
        return False
    if chat and r.get("cost_usd") != "0":
        return False
    if not chat and "first_token_ns" in r:
        return False
    blocked = "delivered_ns" not in r and "proposal" not in r
    if "token_usage" not in r:
        return blocked and (chat or "cost_usd" not in r)
    counts = r["token_usage"]
    if not _counts(counts) or not counts["input_tokens"]:
        return False
    if not counts["output_tokens"] and (not blocked or "first_token_ns" in r):
        return False
    if not chat:
        if "cost_usd" not in r:
            return blocked
        if r["cost_usd"] != usd(Rates(**profile["rates"]).charge(counts)):
            return False
    if counts["output_tokens"] > profile["max_output_tokens"] or counts[
        "total_tokens"
    ] > (8192 if chat else CONTEXT):
        return blocked
    return not chat or blocked or "first_token_ns" in r


def _routes(data: dict) -> None:
    """Derive each H3 hop from its public input and the previous recorded outcome."""
    from . import routing

    calls = data["requests"]
    n = data["prefix_requests"]
    if (
        len(calls) != len(data["public_inputs"])
        or any(r["provider"] != "fixture-replay" for r in calls[:n])
        or data["mode"] == "same_state"
        and not data.get("prefix")
        and n != len(calls)
    ):
        raise ValueError
    history = {}
    by_id = {r["call_id"]: r for r in calls}
    if len(by_id) != len(calls):
        raise ValueError
    expected = {}
    upgrades = {}
    for i, r in enumerate(calls[n:], n):
        prior = history.get(r["request_id"])
        index = 0 if prior is None else prior["retry_index"] + 1
        errors = []
        if prior:
            code = prior["error_code"]
            transport = "errors" not in prior
            if (
                index > 2
                or (transport and prior["route"] != "small")
                or not routing.recoverable(code, transport=transport)
                or digest(prior["revisions"]) != digest(r["revisions"])
            ):
                raise ValueError
            errors = prior.get("errors", [{"code": code, "path": "$"}])
            if len(errors) != 1 or errors[0]["code"] != code:
                raise ValueError
        hop = routing.assignment(r["snapshot"], r["revisions"], index)
        if hop["upgrade"] != bool(prior and prior["route"] == "small"):
            raise ValueError
        if hop["upgrade"]:
            upgrades[prior["call_id"]] = r["call_id"]
        if (
            r["budget"]["retry_index"] != index
            or r["strategy"] != ("replace" if index == 2 else "patch")
            or r["fallback"] is not (index == 2)
            or r["validation_errors"] != errors
            or r["snapshot"]["validation_errors"] != errors
            or digest(data["public_inputs"][i]) != r["prompt_hash"]
            or hop["route"] == "small"
            and "proposal" in r
            and not routing.approve(r["snapshot"], r["revisions"], r["proposal"])[0]
        ):
            raise ValueError
        expected[r["call_id"]] = {
            **hop,
            "retry_index": index,
            "request_id": r["request_id"],
            "strategy": r["strategy"],
            "fallback": r["fallback"],
            "prompt_hash": r["prompt_hash"],
        }
        history[r["request_id"]] = r

    for rows in (calls, data["events"], data["observations"]):
        starts = []
        rejected = set()
        for row in rows:
            if rows is calls or row["type"] == "model.started":
                starts.append(row["call_id"])
            hop = expected.get(row.get("call_id"))
            if hop:
                request = by_id[row["call_id"]]
                if digest(hop) != digest({k: row[k] for k in hop}):
                    raise ValueError
                kind = row.get("type")
                if kind not in ("model.failed", "planner.invalid", "planner.clarify"):
                    continue
                if row["error_code"] != request["error_code"]:
                    raise ValueError
                if (
                    kind == "planner.invalid"
                    and row["validation_errors"] != request["errors"]
                ):
                    raise ValueError
                # Both event streams must independently establish exactly one
                # rejection of the small call before its upgrade is started.
                call = row["call_id"]
                if call in upgrades:
                    failure = (
                        "planner.invalid" if "errors" in request else "model.failed"
                    )
                    if (
                        kind != failure
                        or call in rejected
                        or call not in starts
                        or upgrades[call] in starts
                    ):
                        raise ValueError
                    rejected.add(call)
        if starts != [r["call_id"] for r in calls]:
            raise ValueError
        if rows is not calls and rejected != upgrades.keys():
            raise ValueError


def check(profile: dict, data: dict, *, replay_of: dict | None = None) -> None:
    if "transport" not in profile:
        return
    try:
        n = data["prefix_requests"]
        if data["mode"] == "end_to_end" and n:
            raise ValueError
        if data.get("prefix") and n != len(data["prefix"]["state"]["requests"]):
            raise ValueError
        requests = data["requests"][n:]
        routed = profile["provider"] == profiles.ROUTED
        if routed:
            _routes(data)
        ids = [r["reservation_id"] for r in requests if "reservation_id" in r]
        if len(set(ids)) != len(ids) or not all(
            _valid(
                profile[r["route"]] if routed else profile,
                r,
                None if replay_of is None else replay_of["requests"][i],
            )
            for i, r in enumerate(requests, n)
        ):
            raise ValueError
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError):
        raise ValueError("模型传输、公开请求或用量凭据与清单不符") from None
