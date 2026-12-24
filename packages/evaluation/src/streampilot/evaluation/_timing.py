"""Check causal times against actual receipts before comparing time-independent runs."""

from itertools import pairwise

from streampilot.providers.receipts import queue_valid

from . import cases
from ._evidence import same


def _ordered(*times: int) -> None:
    if any(type(t) is not int or t < 0 for t in times) or any(
        a > b for a, b in pairwise(times)
    ):
        raise ValueError("同一时钟内的记录缺少时刻或次序不符")


def _read_ending(row: dict) -> bool:
    return row.get("effect_class") == "read" and (
        row["type"] in {"attempt.timed_out", "cancel.completed"}
        or (row["type"] == "dispatch.denied" and row.get("reason") == "EXPIRED")
    )


def _observations(run: dict) -> int:
    events = run["events"]
    clock = events[0]["clock_id"]
    if not isinstance(clock, str) or not clock:
        raise ValueError("缺少实验时钟")
    closing = run["observations"][-1]
    if (
        closing["type"] != "observation.end"
        or closing.get("clock_id") != clock
        or "event_seq" in closing
    ):
        raise ValueError("缺少同一时钟的独立观察终点")
    until = closing.get("mono_ns")
    for e in events:
        if e["clock_id"] != clock:
            raise ValueError("一次独立实验中出现不同的时钟")
        if e["type"] == "control.accepted":
            _ordered(e["t_in"], e["t_accept"], e["t_accept_upper"], until)
            if e["mono_ns"] != e["t_accept"]:
                raise ValueError("受理时间与控制事件不符")
    _ordered(*(e["mono_ns"] for e in events), until)

    def stamps(row: dict) -> dict:
        return {
            k: v
            for k, v in row.items()
            if k.endswith(("_ns", "_ms"))
            or k in ("ts_utc", "clock_id", "t_in", "t_accept", "t_accept_upper")
        }

    receipts = iter(run["service"])
    endings = iter(e for e in events if _read_ending(e))
    for row in run["observations"]:
        if row["type"] == "observation.end":
            if row is not closing or stamps(row) != {
                "clock_id": clock,
                "mono_ns": until,
            }:
                raise ValueError("观察终点重复或含额外时刻")
            continue
        if "event_seq" not in row:
            if stamps(row):
                raise ValueError("观察记录时间缺少事件来源")
            continue
        source = events[row["event_seq"] - 1]
        expected = stamps(source)
        if _read_ending(row):
            ending = next(endings, None)
            if (
                ending is not source
                or row.keys() != source.keys() | {"event_seq"}
                or not same(row, source, tuple(source.keys() - {"seq"}))
            ):
                raise ValueError("读取结束观察与对应的原始尝试不符")
        if "call_id" in source:
            fields = {"error_code", "deadline_error", "run_timeout_phase"}
            fields &= source.keys() | row.keys()
            if not same(source, row, ("type", "call_id", "request_id", *fields)):
                raise ValueError("观察中的模型阶段与调用证据不符")
        # The independent service measures its own handoff before journal ACK.
        if row["type"] in {"tool.sent", "tool.verified", "callback.delivered"}:
            receipt = next(receipts, {})
            if not receipt or not same(row, receipt, tuple(receipt)):
                raise ValueError("服务计时回执与交付身份不符")
            expected["mono_ns"] = receipt["mono_ns"]
            if row["type"] == "tool.sent" and "timer_started_ns" in receipt:
                _ordered(receipt["timer_started_ns"])
                expected["timer_started_ns"] = receipt["timer_started_ns"]
            _ordered(receipt["mono_ns"], source["mono_ns"])
            if row["type"] == "callback.delivered":
                expected.pop("ts_utc")
        if stamps(row) != expected:
            raise ValueError("观察时间与对应事件或独立回执不符")
    if next(receipts, None) is not None or next(endings, None) is not None:
        raise ValueError("服务回执缺少匹配的观察记录")
    return until


def _deadline(run: dict) -> None:
    deadlines = [row["deadline_ns"] for row in run["requests"]]
    deadlines.extend(
        e["permit"]["deadline_ns"]
        for stream in ("events", "observations")
        for e in run[stream]
        if e["type"] == "action.ready"
    )
    if deadlines:
        first = run["events"][0]["t_in"]
        _ordered(first, *deadlines, first + int(run["timeout_s"] * 1e9))
        if len(set(deadlines)) != 1:
            raise ValueError("模型请求与动作许可须共用同一任务截止时间")


def _computations(run: dict, replay_of: dict | None) -> None:
    """Only an audited original can substitute for a replay's elapsed time."""
    keys = (
        "node_id",
        "generation",
        "input_hash",
        "permit_epoch",
        "permit_plan_version",
    )
    prior = iter(
        e
        for e in (replay_of or {}).get("events", ())
        if e["type"] == "node.quarantined" and e["reason"] == "RUN_TIMEOUT"
    )
    deadlines = {}
    for index, e in enumerate(run["events"]):
        if e["type"] == "action.ready" and e["permit"]["effect_class"] == "compute":
            deadlines[e["action_id"]] = e["permit"]["deadline_ns"]
        if e["type"] != "result.received" or e.get("effect_class") != "compute":
            continue
        if index + 1 >= len(run["events"]):
            raise ValueError("计算交付缺少处置记录")
        decision = run["events"][index + 1]
        expired = decision.get("reason") == "RUN_TIMEOUT"
        if (
            e["action_id"] not in deadlines
            or decision["type"] not in {"node.quarantined", "node.adopted"}
            or not same(
                e, decision, (*keys, "action_id", "attempt_id", "completion_id")
            )
            or (expired and decision["type"] != "node.quarantined")
            or (e["mono_ns"] >= deadlines[e["action_id"]])
            != (expired and replay_of is None)
            or (
                expired and replay_of is not None and not same(e, next(prior, {}), keys)
            )
        ):
            raise ValueError("计算结果与原许可、交付时刻或过期处置不符")
    if next(prior, None):
        raise ValueError("重放遗漏过期计算")


_READ_ID = (
    "action_id",
    "node_id",
    "generation",
    "resource",
    "version",
    "input_hash",
    "permit_epoch",
    "permit_plan_version",
)


def _reads(run: dict, replay_of: dict | None) -> None:
    """Bind the two journals at physical send, verification and every delivery."""
    permits = {}
    stages = {}
    receipts = iter(run["service"])
    originals = {}
    handled = set()
    original_denials = {}
    if replay_of is not None:
        originals = {
            e["attempt_id"]: e
            for e in replay_of["events"]
            if e["type"] == "attempt.timed_out"
            or e.get("transport_phase") == "delivery"
            or (e["type"] == "result.quarantined" and e["reason"] == "RUN_TIMEOUT")
        }
        previous = iter(
            e
            for e in replay_of["events"]
            if e["type"] == "dispatch.prepared" and e["effect_class"] == "read"
        )
        denied = {
            e["action_id"]
            for e in replay_of["events"]
            if e["type"] == "dispatch.denied"
            and _read_ending(e)
            and "attempt_id" not in e
        }
        original_denials = {
            i: e["permit"]
            for i, e in enumerate(
                e for e in replay_of["events"] if e["type"] == "action.ready"
            )
            if e["action_id"] in denied
        }
    _ordered(*(row["mono_ns"] for row in run["service"]))
    _ordered(
        *(
            row["timer_started_ns"]
            for row in run["service"]
            if "timer_started_ns" in row
        )
    )
    issued = {}
    for e in run["events"]:
        kind, attempt = e["type"], e.get("attempt_id")
        if kind == "action.ready":
            if e["action_id"] in permits:
                raise ValueError("动作许可重复登记")
            issued[e["action_id"]] = len(permits)
            permits[e["action_id"]] = e["permit"]
        if kind == "dispatch.prepared" and e["effect_class"] == "read":
            permit = permits[e["action_id"]]
            original = {
                **permit,
                "permit_epoch": permit["epoch"],
                "permit_plan_version": permit["plan_version"],
            }
            if (
                attempt in stages
                or e["action_id"] in handled
                or permit["effect_class"] != "read"
                or not same(e, original, _READ_ID)
            ):
                raise ValueError("读取尝试重复登记或与原许可不符")
            handled.add(e["action_id"])
            stages[attempt] = {"prepared": e, "deadline": permit["deadline_ns"]}
            if replay_of is not None:
                ref = next(previous, {})
                if not same(e, ref, _READ_ID[1:]):
                    raise ValueError("重放读取与原件的来源、版本或代数不符")
                stages[attempt]["original"] = originals.pop(ref["attempt_id"], None)
                stages[attempt]["outcome"] = replay_of["events"][ref["seq"]]["type"]
            continue
        if kind == "dispatch.denied" and e["reason"] == "EXPIRED":
            action = e["action_id"]
            permit = permits.get(action, {})
            if e.get("effect_class") != "read":
                if permit.get("effect_class") == "read":
                    raise ValueError("过期读取缺少许可类别")
                continue
            if "attempt_id" not in e:
                if (
                    action in handled
                    or permit.get("effect_class") != "read"
                    or not same(
                        e, permit, ("node_id", "action_id", "epoch", "plan_version")
                    )
                    or permit["epoch"] != e["permit_epoch"]
                    or (e["mono_ns"] >= permit["deadline_ns"])
                    == (replay_of is not None)
                ):
                    raise ValueError("读取登记前拒绝与原许可或任务时限不符")
                if replay_of is not None and not same(
                    permit,
                    original_denials.pop(issued[action], {}),
                    ("epoch", "plan_version", *_READ_ID[1:-2]),
                ):
                    raise ValueError("登记前拒绝的读取与原件不符")
                handled.add(action)
                continue
            prepared = stages.get(attempt, {}).get("prepared", {})
            if (
                not same(e, prepared, _READ_ID)
                or e["seq"] != prepared["seq"] + 1
                or stages[attempt].get("outcome", kind) != kind
                or (e["mono_ns"] >= permits[e["action_id"]]["deadline_ns"])
                == (replay_of is not None)
            ):
                raise ValueError("读取发送前拒绝与派发准备或任务时限不符")
            stages[attempt]["closed"] = e
            continue
        if kind not in {
            "tool.sent",
            "tool.verified",
            "result.received",
            "result.adopted",
            "result.quarantined",
            "graph.callback_repeated",
            "cancel.completed",
            "attempt.timed_out",
        } or e.get("effect_class") in {"compute", "write"}:
            continue
        if attempt not in stages:
            raise ValueError("读取缺少派发准备证据")
        read = stages[attempt]
        if "closed" in read:
            raise ValueError("已结束的读取不能再返回、交付或采纳")
        if kind == "tool.sent":
            if (
                "sent" in read
                or read.get("outcome", kind) != kind
                or not same(e, read["prepared"], _READ_ID)
                or e["dispatch_seq"] != e["seq"]
                or e["seq"] != read["prepared"]["seq"] + 1
            ):
                raise ValueError("读取身份与原许可或登记不符")
            read["sent"] = e
        if "sent" not in read:
            raise ValueError("读取缺少实际发送")
        sent = read["sent"]
        if kind != "graph.callback_repeated" and not same(e, sent, _READ_ID):
            raise ValueError("读取事件与实际发送身份不符")
        if kind in {"attempt.timed_out", "cancel.completed"}:
            if "delivered" in read:
                raise ValueError("已交付的读取不能再超时或取消")
            read["closed"] = e
            continue
        if kind in {"result.adopted", "result.quarantined"}:
            if "received" not in read or not same(
                read["received"], e, ("completion_id", "artifact_digest")
            ):
                raise ValueError("读取处置缺少同一尝试的实际交付")
            if "decision" in read and (
                read["decision"]["reason"] != "STATE_CHANGED"
                or kind != "result.adopted"
                or e["plan_version"] <= read["decision"]["plan_version"]
            ):
                raise ValueError("只有冻结期间隔离的及时结果可以在新计划中重审")
            read["decision"] = e
            continue
        row = next(receipts, {})
        callback = kind in {"result.received", "graph.callback_repeated"}
        if (
            row.get("type") != ("callback.delivered" if callback else kind)
            or not same(row, sent, (*_READ_ID, "attempt_id", "dispatch_seq"))
            or (kind != "tool.sent" and not same(row, e, ("artifact_digest",)))
        ):
            raise ValueError("独立服务记录与原读取尝试不符")
        at = row["mono_ns"]
        if kind == "tool.sent":
            _ordered(read["prepared"]["mono_ns"], at, e["mono_ns"])
            if at >= read["deadline"]:
                raise ValueError("超过任务截止时间仍实际发出读取")
            read["start"] = at
            read["timer_start"] = row.get("timer_started_ns")
        elif kind == "tool.verified":
            if "verified" in read:
                raise ValueError("同一读取重复核验")
            _ordered(sent["mono_ns"], at, e["mono_ns"])
            read.update(verified=e, returned=at)
        else:
            if (kind == "graph.callback_repeated") != ("decision" in read):
                raise ValueError("重复回调缺少先前结论或初次回调重复")
            if kind == "result.received":
                read["received"] = e
            if not same(read["verified"], row, ("artifact_digest",)):
                raise ValueError("回调内容与服务核验不符")
            _ordered(
                read.get("delivered", read["verified"])["mono_ns"], at, e["mono_ns"]
            )
            read["delivered"] = e
    if (
        next(receipts, None) is not None
        or originals
        or original_denials
        or (replay_of is not None and next(previous, None) is not None)
    ):
        raise ValueError("读取或重放缺少对应的尝试")
    for read in stages.values():
        if "sent" in read:
            _read_timeout(read, run["limits"]["read_timeout_s"], replay_of is not None)
        elif "closed" not in read:
            raise ValueError("读取准备后没有对应的发送或拒绝")


def _read_timeout(read: dict, duration: float, replay: bool) -> None:
    start, task = read["start"], read["deadline"]
    end, returned = start + int(duration * 1e9), read.get("returned")
    closed = read.get("closed", {})
    original = read.get("original")
    if "received" in read:
        decision = read.get("decision")
        if not decision or returned is None or returned >= min(task, end):
            raise ValueError("交付缺少及时的读取核验或处置")
        late = read["received"]["mono_ns"] >= task
        cutoff = (
            decision["type"] == "result.quarantined"
            and decision["reason"] == "RUN_TIMEOUT"
        )
        if replay:
            if (
                late
                or bool(original) != cutoff
                or (original and original["type"] != "result.quarantined")
            ):
                raise ValueError("交付重放超出本地预算或与原件处置不符")
        elif late != cutoff:
            raise ValueError("结果接收时刻与实际任务时限或隔离原因不符")
        return
    if closed.get("type") != "attempt.timed_out" and "transport_phase" not in closed:
        if (
            original
            or not closed
            or (returned is not None and returned >= min(task, end))
        ):
            raise ValueError("缺少读取结束证据或逾期答复仍可交付")
        return
    phase, code = closed["transport_phase"], closed["reason"]
    completed = closed["completed_ns"]
    if (
        phase
        not in {"dispatch", "worker", "tool.sent", "pending", "returned", "delivery"}
        or (phase in {"returned", "delivery"}) != (returned is not None)
        or (phase == "delivery") != (closed["type"] == "cancel.completed")
        or closed["started_ns"] != start
        or closed["returned_ns"] != returned
        or type(closed["returned_after_cancel"]) is not bool
        or (closed["returned_after_cancel"] and phase != "returned")
    ):
        raise ValueError("读取超时阶段或时刻与独立回执不符")
    _ordered(
        read.get("verified", read["sent"])["mono_ns"], completed, closed["mono_ns"]
    )
    timer = phase == "pending" or closed["returned_after_cancel"]
    timer_fields = ("timer_started_ns", "timer_deadline_ns", "timer_observed_ns")
    if timer:
        entered, due, observed = (closed.get(k) for k in timer_fields)
        _ordered(entered, due)
        _ordered(entered, observed)
        if (
            entered != read["timer_start"]
            or due != entered + min(task, end) - start
            or (observed >= due) == replay
        ):
            raise ValueError("读取取消与服务接收、实际计时或任务时限不符")
    elif any(k in closed for k in timer_fields):
        raise ValueError("未收到计时取消的读取不能记录取消时刻")
    if phase == "delivery":
        if (
            code != "RUN_TIMEOUT"
            or returned >= min(task, end)
            or (completed >= task) == replay
            or replay != bool(original)
            or (original and original["transport_phase"] != "delivery")
        ):
            raise ValueError("任务交付截止与读取核验或任务时限不符")
        return
    at = returned if returned is not None else completed
    if replay:
        if (
            not original
            or not same(
                original, closed, ("reason", "transport_phase", "returned_after_cancel")
            )
            or at >= min(task, end)
        ):
            raise ValueError("读取重放超出本地预算或与原件阶段不符")
        return
    # A pending asyncio cancellation need not advance the host monotonic clock.
    if at >= task or (timer and task <= end):
        expected = "RUN_TIMEOUT"
    elif at >= end or timer:
        expected = "READ_TIMEOUT"
    else:
        raise ValueError("实际读取未达截止时间")
    if expected != code:
        raise ValueError("读取超时原因与实际时限不符")


def _transport(run: dict, request: dict, call: dict, original: dict | None) -> None:
    end = call["model.completed"]
    required = (
        "started_ns",
        "invoked_ns",
        "returned_ns",
        "completed_ns",
        "deadline_ns",
        "elapsed_ms",
    )
    usage = {
        "queue_ms",
        "token_usage",
        "wire_hash",
        "wire_sends",
        "wire_body_sha256",
        "reservation_id",
        "reserved_usd",
        "model_id",
        "revision",
        "cost_usd",
        "cost",
        "cached_tokens",
        "price_version",
    }
    optional = usage | {"deadline_error", "first_token_ns"}
    if (
        not same(request, end, required)
        or not same(request, end, tuple(optional & (request.keys() | end.keys())))
        or request["elapsed_ms"] != (end["completed_ns"] - end["started_ns"]) / 1e6
    ):
        raise ValueError("模型调用时刻或计量与完成事件不符")

    entered, returned = request["invoked_ns"], request["returned_ns"]
    if request.get("wire_sends") == 1 and not queue_valid(request, original):
        raise ValueError("请求排队时间超过原始调用边界或与原件不符")
    model_end = request["started_ns"] + int(run["limits"]["model_timeout_s"] * 1e9)
    deadline = request["deadline_ns"]
    reason = request.get("deadline_error")
    failure = request.get("error_code")
    if entered is None:
        if (
            returned is not None
            or (usage | {"first_token_ns"}) & request.keys()
            or reason not in {"MODEL_TIMEOUT", "RUN_TIMEOUT"}
        ):
            raise ValueError("未进入提供器却出现答复、计量或缺少超时原因")
    elif entered >= min(model_end, deadline):
        raise ValueError("超过时限后仍进入提供器")
    if original is not None:
        # Only an already audited original, passed separately by replay(), can
        # account for a simulated cutoff. A new local overrun remains a failure.
        if (
            original["prompt_hash"] != request["prompt_hash"]
            or original.get("deadline_error") != reason
            or original.get("run_timeout_phase") != request.get("run_timeout_phase")
            or (original["invoked_ns"] is None) != (entered is None)
            or (original["returned_ns"] is None) != (returned is None)
            or (returned if returned is not None else end["completed_ns"])
            >= min(deadline, model_end)
        ):
            raise ValueError("重放超出本地预算或阶段与原件不符")
    elif returned is not None:
        expected = None
        if returned >= deadline:
            expected = "RUN_TIMEOUT"
        elif returned >= model_end:
            expected = "MODEL_TIMEOUT"
        if reason != expected:
            raise ValueError("模型返回时间与传输超时原因不符")
    elif reason == "MODEL_TIMEOUT" and deadline <= model_end:
        raise ValueError("任务截止早于或等于单次截止，不能判为单次超时")
    elif entered is None:
        cutoff = deadline if reason == "RUN_TIMEOUT" else model_end
        _ordered(cutoff, end["completed_ns"])
    # Once entered, pending cancellation runs on asyncio's timer. The host
    # completion sample cannot stand in for a nonexistent provider return.
    if entered is not None and returned is None and reason in (None, "RUN_TIMEOUT"):
        if (
            failure != "MODEL_CANCELLED"
            or call.get("model.cancelled", {}).get("error_code") != failure
            or "model.failed" in call
        ):
            raise ValueError("等待答复的请求缺少取消证明")
    elif reason is not None and (
        reason not in {"MODEL_TIMEOUT", "RUN_TIMEOUT"}
        or failure not in {reason, "RUN_TIMEOUT"}
        or (
            request.get("run_timeout_phase") != "model.completed"
            and call.get("model.failed", {}).get("error_code") != failure
        )
    ):
        raise ValueError("超时原因与模型失败事件不符")
    if (returned is None or reason is not None) and (
        failure not in {"RUN_TIMEOUT", "MODEL_TIMEOUT", "MODEL_CANCELLED"}
        or {"proposal", "structured_ns", "delivered_ns", "validated_ns", "errors"}
        & request.keys()
        or {"planner.received", "graph.compiled", "planner.invalid", "planner.clarify"}
        & call.keys()
    ):
        raise ValueError("未返回或已超时的答复不能交付、校验或安装")


def _post_timeout(request: dict, call: dict, original: dict | None) -> None:
    phase = request.get("run_timeout_phase")
    if phase is None and "planner.timeout" not in call:
        if request.get("error_code") == "RUN_TIMEOUT" and "model.failed" not in call:
            raise ValueError("任务超时缺少模型失败或规划阶段证明")
        return
    event = call.get("planner.timeout", {})
    # Every durable post-transport stage is causally bound to this call.
    stages = {
        "model.completed": (),
        "model.failed": ("model.failed",),
        "parse": (),
        "planner.completed": (),
        "planner.received": ("planner.received",),
        "validation": ("planner.received",),
        "planner.invalid": ("planner.received", "planner.invalid"),
        "planner.clarify": ("planner.received", "planner.clarify"),
        "graph.compiled": ("planner.received", "graph.compiled"),
    }
    kinds = list(call)
    after = kinds[kinds.index("model.completed") + 1 :]
    prior = {"planner.clarify", "planner.invalid", "model.failed"}
    if (
        phase not in stages
        or not same(
            request,
            event,
            ("through_rev", "request_epoch", "retry_index", "prompt_hash"),
        )
        or event.get("error_code") != "RUN_TIMEOUT"
        or event.get("run_timeout_phase") != phase
        or after != [*stages[phase], "planner.timeout"]
        or request.get("error_code")
        != (call[phase]["error_code"] if phase in prior else "RUN_TIMEOUT")
        or request.get("deadline_error") == "RUN_TIMEOUT"
        or (phase in {"model.failed", "model.completed"} and "structured_ns" in request)
        or (phase == "validation" and "structured_ns" not in request)
        or ("proposal" in request) != (phase in {"graph.compiled", "planner.clarify"})
        or ("errors" in request) != (phase == "planner.invalid")
        or (
            phase == "planner.invalid"
            and request["errors"] != call[phase]["validation_errors"]
        )
    ):
        raise ValueError("任务超时与实际完成的规划阶段不符")
    if (original is None) != (event["mono_ns"] >= request["deadline_ns"]):
        raise ValueError("规划收尾时间与任务截止不符")


def _model(run: dict, until: int, replay_of: dict | None) -> None:
    calls = {}
    for event in run["events"]:
        if "call_id" in event:
            call = calls.setdefault(event["call_id"], {})
            kind = event["type"]
            if kind in call:
                raise ValueError("同一次模型调用有重复阶段")
            call[kind] = event
    if list(calls) != [r["call_id"] for r in run["requests"]]:
        raise ValueError("调用记录与模型事件顺序不符")
    for index, request in enumerate(run["requests"]):
        call = calls[request["call_id"]]
        start = call["model.started"]
        end = call["model.completed"]
        if any(e["request_id"] != request["request_id"] for e in call.values()):
            raise ValueError("模型阶段的请求标识不一致")
        original = replay_of["requests"][index] if replay_of is not None else None
        _transport(run, request, call, original)
        _post_timeout(request, call, original)
        times = [request["started_ns"], start["mono_ns"]]
        if request["invoked_ns"] is not None:
            times.append(request["invoked_ns"])
        if "first_token_ns" in request or "model.first_token" in call:
            token = call["model.first_token"]
            if (
                not request["first_token_ns"]
                == end["first_token_ns"]
                == token["first_token_ns"]
            ):
                raise ValueError("首字时刻与调用记录不符")
            times.extend((request["first_token_ns"], token["mono_ns"]))
        if request["returned_ns"] is not None:
            times.append(request["returned_ns"])
        times.extend((request["completed_ns"], end["mono_ns"]))
        if "structured_ns" in request:
            times.append(request["structured_ns"])
        if "delivered_ns" in request or "planner.received" in call:
            received = call["planner.received"]
            if (
                request["delivered_ns"] != received["delivered_ns"]
                or request["delivery_wait_ns"] != received["delivery_wait_ns"]
                or request["delivery_wait_ns"]
                != request["delivered_ns"] - request["completed_ns"]
            ):
                raise ValueError("模型交付与等待记录不符")
            times.extend((request["delivered_ns"], received["mono_ns"]))
        elif "delivery_wait_ns" in request:
            # A response cancelled at the barrier has no delivery timestamp.
            if request.get("error_code") != "DELIVERY_CANCELLED":
                raise ValueError("未交付的调用缺少取消原因")
            _ordered(request["delivery_wait_ns"])
            times.append(request["completed_ns"] + request["delivery_wait_ns"])
        if "validated_ns" in request or "graph.compiled" in call:
            compiled = call["graph.compiled"]
            if request["structured_ns"] != compiled["structured_ns"]:
                raise ValueError("结构化提案时刻不符")
            times.extend((request["validated_ns"], compiled["mono_ns"]))
        if "planner.timeout" in call:
            times.append(call["planner.timeout"]["mono_ns"])
        _ordered(*times, until)


# Checkpoints before a journal ACK identify their source by immutable IDs.
# After an ACK the recorded sequence is part of the source as well.
_ORIGINS = {
    "read.ready": ({"action.ready"}, {"action_id"}),
    "tool.sent": ({"tool.sent"}, {"action_id", "attempt_id"}),
    "tool.verified": ({"tool.verified"}, {"seq", "action_id", "attempt_id"}),
    "callback.ready": ({"tool.verified"}, {"seq", "action_id", "attempt_id"}),
    "callback.received": (
        {"result.adopted", "result.quarantined"},
        {"seq", "action_id", "attempt_id", "completion_id"},
    ),
    "planner.started": ({"model.started"}, {"request_id", "call_id"}),
    "planner.completed": ({"model.completed"}, {"request_id", "call_id"}),
    "plan.installed": ({"plan.installed"}, {"seq", "request_id"}),
    "plan.rejected": ({"plan.rejected"}, {"seq", "request_id"}),
    "publication.staged": ({"publication.staged"}, {"action_id", "artifact_id"}),
    "publication.denied": ({"publication.denied"}, {"seq", "action_id", "artifact_id"}),
}


def _matches(row: dict, fields: dict) -> bool:
    return all(row.get(k) == v for k, v in fields.items())


def _passage(run: dict, gate: dict, permits: dict) -> None:
    name = gate["event"]
    arrived, passed, cancelled = (
        gate[k] for k in ("arrived_ns", "passed_ns", "cancelled_ns")
    )
    source = gate["source"]
    if not gate["hold"] and (gate["released_ns"] is not None or gate["cleanup"]):
        raise ValueError("仅观察的屏障不能要求放行")
    if arrived is None:
        if source is not None or passed is not None or cancelled is not None:
            raise ValueError("未到达的屏障不能产生通过或取消记录")
        return
    kinds, keys = _ORIGINS[name]
    if not source or source.keys() != keys:
        raise ValueError("屏障缺少原操作身份")
    events = run["events"]
    origins = [e for e in events if e["type"] in kinds and _matches(e, source)]
    permit = permits.get(source.get("action_id"), {})
    if len(origins) != 1 or not _matches({**permit, **origins[0]}, gate["match"]):
        raise ValueError("屏障与实际事件或原始许可不符")
    origin = origins[0]
    _ordered(origin["mono_ns"], arrived)
    if cancelled is not None:
        if not gate["hold"] or passed is not None:
            raise ValueError("取消等待与实际通过记录冲突")
        _ordered(arrived, cancelled)
    else:
        _ordered(arrived, passed)
        if gate["hold"]:
            # The driver may release before this particular worker arrives.
            _ordered(gate["released_ns"], passed)

    # Compare only the same operation, never a later replacement for that key.
    if name in ("tool.sent", "tool.verified", "callback.ready"):
        kind = "tool.verified" if name == "tool.sent" else "callback.delivered"
        for row in run["service"]:
            if row["attempt_id"] == source["attempt_id"] and row["type"] == kind:
                _ordered(passed, row["mono_ns"])
    elif name in ("read.ready", "publication.staged"):
        for e in events:
            if e.get("action_id") != source["action_id"]:
                continue
            if e["type"] in ("dispatch.prepared", "publication", "publication.denied"):
                _ordered(passed, e["mono_ns"])
            elif e["type"] == "dispatch.denied":
                # A synchronous revocation may precede release of the old worker.
                _ordered(arrived, e["mono_ns"])
    elif name in ("planner.started", "planner.completed"):
        request = next(r for r in run["requests"] if r["call_id"] == source["call_id"])
        if name == "planner.started":
            _ordered(request["invoked_ns"], arrived, passed, request["completed_ns"])
        else:
            if "structured_ns" in request:
                _ordered(request["structured_ns"], arrived)
            if "delivered_ns" in request:
                _ordered(passed, request["delivered_ns"])
            if request.get("error_code") == "DELIVERY_CANCELLED":
                _ordered(
                    cancelled, request["completed_ns"] + request["delivery_wait_ns"]
                )
            elif cancelled is not None:
                raise ValueError("交付取消缺少原调用的等待记录")
    elif name == "plan.installed":
        for e in events:
            if e["type"] == "action.ready" and e["epoch"] == origin["epoch"]:
                _ordered(passed, e["mono_ns"])
                break


def _barriers(run: dict, until: int) -> None:
    def key(row: dict) -> tuple:
        return row["event"], tuple(sorted(row["match"].items()))

    events = run["events"]
    permits = {
        e["action_id"]: e["permit"] for e in events if e["type"] == "action.ready"
    }
    held, watched = {}, {}
    for gate in run["barriers"]:
        index = held if gate["hold"] else watched
        if key(gate) in index:
            raise ValueError("同一屏障身份重复")
        index[key(gate)] = gate
        _passage(run, gate, permits)
        for phase in ("released_ns", "passed_ns", "cancelled_ns"):
            if gate[phase] is not None:
                _ordered(gate[phase], until)

    # The schedule is serialized by a single experiment driver, independently
    # of worker arrival order. Only consumed watches have a milestone.
    seen = set()
    last = 0
    controls = iter(e for e in events if e["type"] == "control.accepted")
    for step in run["schedule"]:
        kind = step["type"]
        if kind == "accepted":
            control = next(controls, {})
            if control.get("seq") != step["accepted_seq"] or not same(
                control,
                step,
                ("client_event_id", "accepted_rev", "epoch", "plan_version"),
            ):
                raise ValueError("日程缺少匹配的控制回执")
            _ordered(last, control["t_in"], control["t_accept_upper"])
            last = control["t_accept_upper"]
        elif kind == "redelivery":
            repeated = [
                e
                for e in events
                if e["type"] == "graph.callback_repeated"
                and e["attempt_id"] == step["attempt_id"]
                and e["completion_id"] == step["completion_id"]
            ]
            if len(repeated) != 1:
                raise ValueError("日程重复交付与实际回调不符")
            _ordered(last, repeated[0]["mono_ns"])
            last = repeated[0]["mono_ns"]
        elif kind == "prefix.restored":
            _ordered(last, step["mono_ns"])
            last = step["mono_ns"]
        elif kind in ("release", "milestone"):
            k = key(step)
            if (kind, k) in seen:
                raise ValueError("屏障里程碑或放行日程重复")
            seen.add((kind, k))
            at = step["mono_ns"]
            _ordered(last, at)
            if kind == "release":
                gate = held.get(k)
                if not gate or gate["cleanup"]:
                    raise ValueError("日程放行与被扣住的屏障不符")
                _ordered(at, gate["released_ns"])
                last = gate["released_ns"]
            else:
                gate = watched.get(k) or held.get(k)
                if (
                    not gate
                    or not gate["source"]
                    or not _matches(step["detail"], {**gate["match"], **gate["source"]})
                ):
                    raise ValueError("日程里程碑与屏障实际来源不符")
                if "seq" in gate["source"] and not _matches(
                    step["detail"], events[gate["source"]["seq"] - 1]
                ):
                    raise ValueError("里程碑事件与日志原件不符")
                # A watch is already open, so it returns without yielding.
                # A held worker may still be blocked when the driver observes it.
                _ordered(gate["arrived_ns" if gate["hold"] else "passed_ns"], at)
                last = at
    _ordered(last, until)
    if next(controls, None) is not None:
        raise ValueError("日程遗漏实际受理的控制")
    for k, gate in held.items():
        if gate["cleanup"]:
            if not run["missing"]:
                raise ValueError("完整干预日程不能以清理代替正常放行")
            _ordered(last, gate["released_ns"])
        elif ("release", k) not in seen:
            raise ValueError("屏障缺少对应的正常放行日程")
        if gate["event"] == "callback.ready":
            received = watched["callback.received", k[1]]["source"]
            if received is not None and (
                not gate["source"]
                or gate["source"]["attempt_id"] != received["attempt_id"]
            ):
                raise ValueError("回调交付缺少同一尝试的等待记录")


def _draft_gate(run: dict) -> None:
    """C gates only execution. Planning and old denial can finish in either order."""
    if not run["case_id"].endswith(".C"):
        return
    events = run["events"]
    through = cases.describe(run["case_id"])["trigger"]["through_rev"]
    if run["state"]["accepted_rev"] <= through:
        return
    (gate,) = (
        b for b in run["barriers"] if b["hold"] and b["event"] == "plan.installed"
    )
    latest = len(cases.deliveries(run["case_id"])["steps"])
    if gate["match"] != {"through_rev": latest}:
        raise ValueError("新计划执行屏障的修订号不符")
    plans = [
        e
        for e in events
        if e["type"] == "plan.installed" and e["through_rev"] == latest
    ]
    actions = [
        e
        for e in events
        if e["type"] == "action.ready" and plans and e["epoch"] == plans[0]["epoch"]
    ]
    if gate["cleanup"]:
        if not run["missing"] or actions:
            raise ValueError("清理时放行的屏障不能启动实际执行")
        return
    (watch,) = (b for b in run["barriers"] if b["event"] == "publication.denied")
    action = watch["match"]["action_id"]
    (denied,) = (
        e
        for e in events
        if e["type"] == "publication.denied" and e["action_id"] == action
    )
    (release,) = (
        s
        for s in run["schedule"]
        if s["type"] == "release"
        and s["event"] == "plan.installed"
        and s["match"] == gate["match"]
    )
    # The driver waits for this watch directly, without a milestone entry.
    _ordered(
        denied["mono_ns"],
        watch["arrived_ns"],
        watch["passed_ns"],
        release["mono_ns"],
        gate["released_ns"],
    )
    if plans:
        _ordered(plans[0]["mono_ns"], gate["arrived_ns"])
    elif gate["arrived_ns"] is not None:
        raise ValueError("未安装的计划触发了执行屏障")
    if actions:
        _ordered(max(gate["arrived_ns"], gate["released_ns"]), actions[0]["mono_ns"])


def check(run: dict, *, replay_of: dict | None = None) -> None:
    if replay_of is not None:
        # A virtual receipt never serves as its own original timing witness.
        check(replay_of)
        if not same(run, replay_of, ("limits", "timeout_s", "prefix_requests")) or len(
            run["requests"]
        ) != len(replay_of["requests"]):
            raise ValueError("重放预算、前缀或调用数与原件不符")
    until = _observations(run)
    _deadline(run)
    _computations(run, replay_of)
    _reads(run, replay_of)
    _model(run, until, replay_of)
    _barriers(run, until)
    _draft_gate(run)
