"""Separate the public request, private compilation context and measured receipt."""

import asyncio
from copy import deepcopy
from dataclasses import dataclass
from time import monotonic_ns

from streampilot.core.journal import digest, encode
from streampilot.execution.semantic import ProviderError, Telemetry, public_request
from streampilot.execution.service import inspect_fixture
from streampilot.planning import Clarification, ProposalError, compile_plan
from streampilot.providers import receipts, validation
from streampilot.providers.spec import Provider

from . import cases


@dataclass(frozen=True)
class Sample:
    key: str
    revisions: list[dict]
    request: dict | None
    context: dict
    headers: dict
    error: str | None = None


def sample(row: dict, preparation: dict) -> Sample:
    """Reconstruct the exact public projection independently of the saved request."""
    key = row["case_id"]
    script = cases.deliveries(key)
    steps = script["steps"]
    applied = cases.describe(key)["trigger"]["through_rev"]
    revisions = [
        {"revision": i, "text": step["text"]}
        for i, step in enumerate(steps, 1)
        if i > applied
    ]
    if row["error"]:
        if (
            row["request"] is not None
            or row["error"]
            != (preparation["error"] or {"code": "INPUT_UNAVAILABLE"})["code"]
        ):
            raise ValueError("缺失输入与回放证据不一致")
        return Sample(key, revisions, None, {}, {}, row["error"])
    state = preparation["prefix"]["state"]
    fixture = cases.fixture(key)
    for step in steps:
        fixture.update(step.get("update", {}))
    headers = {
        "as_of": fixture["as_of"],
        "unit": fixture["unit"],
        "reports": [
            {k: r[k] for k in ("id", "company", "fy", "version")}
            for r in fixture["reports"]
        ],
    }
    context = {
        **{k: state[k] for k in ("plan_version", "goal", "nodes", "metadata")},
        "observation": inspect_fixture(fixture),
        "accepted_rev": len(steps),
        "applied_rev": applied,
        "revisions": revisions,
    }
    held = int(bool(script.get("coalesced")))
    budget = {
        **{
            name: state["remaining"][name]
            for name in (
                "max_requests",
                "max_tools",
                "remaining_requests",
                "remaining_tools",
            )
        },
        "retry_index": 0,
        "timeout_s": state["limits"]["model_timeout_s"],
    }
    budget["remaining_requests"] -= held
    public = {
        "snapshot": public_request(context, headers, "patch"),
        "revisions": revisions,
        "budget": budget,
    }
    if (
        state["plan_policy"] != "full_async"
        or state["through_rev"] != applied
        or row["replay_calls"] != len(state["requests"]) + held
        or digest(row["request"]) != digest(public)
    ):
        raise ValueError("公开请求与中立前缀、已送达指令或可用预算不一致")
    return Sample(key, revisions, public, context, headers)


def _clean(proposal: dict, snapshot: dict) -> dict:
    """Only company symbols are free-form in validated patches. Redact unknowns."""
    safe = validation.proposal(encode(proposal), snapshot)

    def symbol(value: str) -> str:
        return value if value.strip().casefold() in snapshot["aliases"] else "?"

    for item in safe["proposals"]:
        for change in item.get("changes", []):
            for field in ("entity", "from", "to"):
                if field in change:
                    change[field] = symbol(change[field])
            if members := change.get("summary", {}).get("members"):
                change["summary"]["members"] = [symbol(x) for x in members]
    return safe


def compile_reply(item: Sample, proposal: dict) -> tuple[dict | None, str | None]:
    try:
        return compile_plan(
            item.context, proposal, item.headers, strategy="patch"
        ), None
    except Clarification:
        return None, "CLARIFY"
    except ProposalError as exc:
        return None, exc.code


async def capture(provider: Provider, profile: dict, item: Sample) -> dict:
    if item.request is None:
        return {"error_code": item.error}
    try:
        planner = provider.factory()
    except (OSError, ProviderError):
        return {"error_code": "STARTUP_UNAVAILABLE"}
    stream = getattr(planner, "propose_with_telemetry", None)
    if (
        not callable(stream)
        or getattr(planner, "profile_id", None) != digest(profile)
        or any(getattr(planner, k, None) != profile[k] for k in ("model", "provider"))
    ):
        raise ValueError("诊断规划器与冻结身份或用量接口不符")
    telemetry = Telemetry(monotonic_ns)
    public = deepcopy(item.request)
    timeout = public["budget"]["timeout_s"]
    start = monotonic_ns()

    def within_budget() -> None:
        if monotonic_ns() - start >= timeout * 1_000_000_000:
            raise ProviderError("MODEL_TIMEOUT")

    telemetry.check_send = within_budget
    record = {"invoked_ns": start, "error_code": None}
    try:
        async with asyncio.timeout(timeout):
            raw = await stream(
                public["snapshot"],
                public["revisions"],
                public["budget"],
                telemetry=telemetry,
            )
        returned = monotonic_ns()
        if returned - start >= timeout * 1_000_000_000:
            raise ProviderError("MODEL_TIMEOUT")
        record["returned_ns"] = returned
        record["proposal"] = _clean(raw, item.request["snapshot"])
    except ProposalError as exc:
        record["error_code"] = (
            exc.code
            if exc.code
            in {
                "INVALID_STRATEGY",
                "UNKNOWN_OPERATION",
                "INVALID_VALUE",
                "TYPE",
                "INVALID_JSON",
                "MISSING_FIELD",
                "UNKNOWN_FIELD",
                "INVALID_QUESTION",
                "VERSION_MISMATCH",
                "INVALID_PAYLOAD",
            }
            else "INVALID_PROPOSAL"
        )
        record["schema_error"] = True
    except ProviderError as exc:
        record["error_code"] = exc.code
    except TimeoutError:
        record["error_code"] = "MODEL_TIMEOUT"
    except Exception:  # noqa: BLE001 - never persist third-party exception text
        record["error_code"] = "PROVIDER_ERROR"
    finally:
        telemetry.close()
        record.setdefault("returned_ns", monotonic_ns())
        record.update(telemetry.fields)
    if "proposal" in record:
        _, record["error_code"] = compile_reply(item, record["proposal"])
    record["completed_ns"] = monotonic_ns()
    return record


def check_receipt(profile: dict, item: Sample, record: dict) -> None:
    if "invoked_ns" not in record:
        if set(record) != {"start_id", "error_code"} or record["error_code"] not in (
            "INTERRUPTED",
            item.error or "STARTUP_UNAVAILABLE",
        ):
            raise ValueError("缺测原因不符合启动证据")
        return
    if item.request is None:
        raise ValueError("缺少冻结输入却有模型调用")
    wire = {
        **record,
        **item.request,
        "model": profile["model"],
        "provider": profile["provider"],
        "prompt_hash": digest(item.request),
        "strategy": "patch",
    }
    receipts.check(
        profile, {"prefix_requests": 0, "mode": "same_state", "requests": [wire]}
    )
    start = record["invoked_ns"]
    returned = record["returned_ns"]
    if not (
        all(
            type(t) is int
            for t in (
                start,
                returned,
                record["completed_ns"],
                record.get("first_token_ns", returned),
            )
        )
        and 0
        < start
        <= record.get("first_token_ns", returned)
        <= returned
        <= record["completed_ns"]
        and ("proposal" in record or record.get("error_code"))
    ):
        raise ValueError("缺少提案、失败原因或可核对的时间记录")
    if "proposal" in record and (
        returned - start >= item.request["budget"]["timeout_s"] * 1_000_000_000
        or digest(record["proposal"])
        != digest(_clean(record["proposal"], item.request["snapshot"]))
    ):
        raise ValueError("超时答复或提案记录不合法")
