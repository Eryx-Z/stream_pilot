"""Check causal times against actual receipts before comparing time-independent runs."""

from itertools import pairwise

from . import cases


def _ordered(*times: int) -> None:
    if any(type(t) is not int or t < 0 for t in times) or any(
        a > b for a, b in pairwise(times)
    ):
        raise ValueError("同一时钟内的记录缺少时刻或次序不符")


def _observations(run: dict) -> None:
    events = run["events"]
    clock = events[0]["clock_id"]
    if not isinstance(clock, str) or not clock:
        raise ValueError("缺少实验时钟")
    for e in events:
        if e["clock_id"] != clock:
            raise ValueError("一次独立实验中出现不同的时钟")
        if e["type"] == "control.accepted":
            _ordered(e["t_in"], e["t_accept"], e["t_accept_upper"])
            if e["mono_ns"] != e["t_accept"]:
                raise ValueError("受理时间与控制事件不符")
    _ordered(*(e["mono_ns"] for e in events))

    def stamps(row: dict) -> dict:
        return {
            k: v
            for k, v in row.items()
            if k.endswith(("_ns", "_ms"))
            or k in ("ts_utc", "clock_id", "t_in", "t_accept", "t_accept_upper")
        }

    receipts = iter(run["service"])
    for row in run["observations"]:
        if "event_seq" not in row:
            if stamps(row):
                raise ValueError("观察记录时间缺少事件来源")
            continue
        source = events[row["event_seq"] - 1]
        expected = stamps(source)
        # The independent service measures its own handoff before journal ACK.
        if row["type"] in {"tool.sent", "tool.verified", "callback.delivered"}:
            receipt = next(receipts, {})
            if any(row[k] != receipt[k] for k in ("type", "attempt_id")):
                raise ValueError("服务计时回执与交付身份不符")
            expected["mono_ns"] = receipt["mono_ns"]
            _ordered(receipt["mono_ns"], source["mono_ns"])
            if row["type"] == "callback.delivered":
                expected.pop("ts_utc")
        if stamps(row) != expected:
            raise ValueError("观察时间与对应事件或独立回执不符")
    if next(receipts, None) is not None:
        raise ValueError("服务回执缺少匹配的观察记录")


def _model(run: dict) -> None:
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
    for request in run["requests"]:
        call = calls[request["call_id"]]
        start = call["model.started"]
        end = call["model.completed"]
        if any(e["request_id"] != request["request_id"] for e in call.values()):
            raise ValueError("模型阶段的请求标识不一致")
        if any(
            request[k] != end[k] for k in ("started_ns", "completed_ns", "elapsed_ms")
        ):
            raise ValueError("模型起止时刻与完成事件不符")
        times = [request["started_ns"], start["mono_ns"]]
        if "first_token_ns" in request or "model.first_token" in call:
            token = call["model.first_token"]
            if (
                not request["first_token_ns"]
                == end["first_token_ns"]
                == token["first_token_ns"]
            ):
                raise ValueError("首字时刻与调用记录不符")
            times.extend((request["first_token_ns"], token["mono_ns"]))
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
        if "validated_ns" in request or "graph.compiled" in call:
            compiled = call["graph.compiled"]
            if request["structured_ns"] != compiled["structured_ns"]:
                raise ValueError("结构化提案时刻不符")
            times.extend((request["validated_ns"], compiled["mono_ns"]))
        _ordered(*times)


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
    _ordered(
        denied["mono_ns"], watch["arrived_ns"], release["mono_ns"], gate["released_ns"]
    )
    if plans:
        _ordered(plans[0]["mono_ns"], gate["arrived_ns"])
    elif gate["arrived_ns"] is not None:
        raise ValueError("未安装的计划触发了执行屏障")
    if actions:
        _ordered(max(gate["arrived_ns"], gate["released_ns"]), actions[0]["mono_ns"])


def check(run: dict) -> None:
    _observations(run)
    _model(run)
    _draft_gate(run)
