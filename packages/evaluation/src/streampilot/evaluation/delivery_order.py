"""Independent single-intent audit. No order is inferred from DB IDs or receipt time."""

from streampilot.core.journal import digest


def _bounds(row):
    step = row.get("test_order")
    if type(step) is int and step > 0:
        return ("serial",), step, step
    clock, lo, hi = (row.get(k) for k in ("clock_id", "lower", "upper"))
    if (
        isinstance(clock, str)
        and clock
        and type(lo) is int
        and type(hi) is int
        and 0 <= lo <= hi
    ):
        return ("interval", clock), lo, hi
    return None


def classify_order(delivery, withdrawal, commit, witness):
    """Match confirmations to the underlying ledgers before comparing bounds."""
    evidence = {}
    if delivery:
        for kind in ("D", "W", "C"):
            rows = [
                r
                for r in witness
                if r.get("event_kind") == kind
                and all(
                    r.get(k) == delivery[k]
                    for k in ("run_id", "operation_id", "attempt_id")
                )
            ]
            if len(rows) != 1:
                continue
            row = rows[0]
            if kind == "W" and not (
                withdrawal
                and withdrawal.get("kind") == "stop"
                and withdrawal.get("status") == "STOPPED"
                and withdrawal["run_id"] == delivery["run_id"]
                and withdrawal["seq"] == row.get("control_seq")
                and withdrawal["epoch"] > delivery["epoch"]
            ):
                continue
            if kind == "C" and not (
                commit
                and commit["server_commit_id"] == row.get("server_commit_id")
                and all(
                    commit[k] == delivery[k] for k in ("operation_id", "attempt_id")
                )
            ):
                continue
            if bounds := _bounds(row):
                evidence[kind] = bounds

    def before(a, b):
        return (
            a in evidence
            and b in evidence
            and evidence[a][0] == evidence[b][0]
            and evidence[a][2] < evidence[b][1]
        )

    if not delivery:
        order = "UNKNOWN_ORDER" if commit else "BLOCKED"
    elif before("W", "D"):
        order = "UNAUTHORIZED_DELIVERY"
    elif withdrawal and not before("D", "W"):
        order = "UNKNOWN_ORDER"
    elif not commit:
        order = "ABSENT" if delivery["state"] == "REJECTED" else "PENDING"
    elif not before("D", "C"):
        order = "UNKNOWN_ORDER"
    elif not withdrawal:
        order = "APPLIED"
    elif before("C", "W"):
        order = "APPLIED_BEFORE"
    elif before("W", "C"):
        order = "APPLIED_LATE"
    else:
        order = "UNKNOWN_ORDER"
    return {
        "order": order,
        "evidence": list(evidence),
        "gap": "missing, overlapping or incomparable confirmations"
        if order == "UNKNOWN_ORDER"
        else None,
    }


def _blocked_after_stop(events, stop, ready):
    """All three sequence numbers belong to the same runtime journal."""
    if not stop or stop["status"] != "STOPPED":
        return False
    return any(
        issued["run_id"] == stop["run_id"] == denied["run_id"]
        and issued["seq"] < stop["seq"] < denied["seq"]
        and issued["permit"].get("action_id") == denied["action_id"]
        and issued["permit"].get("epoch") == denied["permit_epoch"] < stop["epoch"]
        and denied["reason"] == "STALE_EPOCH"
        for issued in ready
        for denied in events
        if denied["type"] == "dispatch.denied"
    )


def _attempt_proven(events, delivery, lost):
    fields = (
        "run_id",
        "action_id",
        "operation_id",
        "attempt_id",
        "epoch",
        "input_hash",
        "before_hash",
        "after_hash",
        "expected_etag",
        "node_id",
    )
    prepared = [e for e in events if e["type"] == "dispatch.prepared"]
    sent = [e for e in events if e["type"] == "write.sent"]
    if len(prepared) != 1 or len(sent) != int(not lost):
        return False
    # A hard exit after the external commit rolls back the local sent event.
    seq = delivery.get("dispatch_seq")
    return (
        seq == prepared[0]["seq"] + 1
        and all(
            all(e.get(k) == delivery.get(k) for k in fields) for e in prepared + sent
        )
        and (lost or sent[0]["seq"] == sent[0].get("dispatch_seq") == seq)
    )


def _recovered(events, pairs, first):
    recovery = [e for e in events if e["type"] == "run.recovered"]
    discarded = [e for e in events if e["type"] == "reconcile.discarded"]
    if not first or len(pairs) != 4 or len(recovery) != 1 or len(discarded) != 1:
        return False
    duplicate = discarded[0]
    return (
        recovery[0]["seq"] == first["dispatch_seq"] < pairs[0]["seq"]
        and pairs[0].get("signal_id") is None
        and pairs[2].get("signal_id") == duplicate.get("signal_id") == "available"
        and duplicate.get("reason") == "CHECK_SIGNAL_REQUIRED"
        and duplicate["seq"] > pairs[-1]["seq"]
        and all(
            duplicate.get(k) == first[k]
            for k in ("run_id", "operation_id", "attempt_id")
        )
    )


def audit(record):
    """Check all deliveries and commits against the fixture, including the negative controls."""
    deliveries, commits, events = (
        record["deliveries"],
        record["commits"],
        record["events"],
    )
    stop = next(
        (e for e in events if e["type"] == "control.accepted" and e["kind"] == "stop"),
        None,
    )
    first = deliveries[0] if deliveries else None
    commit = commits[0] if commits else None
    result = classify_order(first, stop, commit, record["witness"])
    residual = bool(commit and stop)
    case = record["case"]
    expected = {
        "withdraw": "BLOCKED",
        "before": "APPLIED_BEFORE",
        "late": "APPLIED_LATE",
        "lost": "APPLIED",
    }[case]
    violations = []
    if len(commits) > 1:
        violations.append("DUPLICATE_EFFECT")
    if result["order"] == "UNAUTHORIZED_DELIVERY":
        violations.append(result["order"])
    if len(deliveries) != int(case != "withdraw"):
        violations.append("DELIVERY_COUNT")
    if result["order"] != expected:
        violations.append("ORDER")
    state = record["state"]
    if (
        [e["seq"] for e in events] != list(range(1, state["seq"] + 1))
        or any(e["run_id"] != state["run_id"] for e in events)
        or state["status"] != ("WAITING_USER" if case == "lost" else "STOPPED")
        or state["goal"]["target"] != "A"
        or state["goal"]["workbook"] != record["workbook"]
        or state["pending_writes"]
    ):
        violations.append("JOURNAL")
    ready = [e for e in events if e["type"] == "action.ready"]
    if case == "withdraw" and not _blocked_after_stop(events, stop, ready):
        violations.append("UNPROVEN_WITHDRAWAL")
    if first:
        permit = {
            k: v
            for k, v in first.items()
            if k not in ("attempt_id", "dispatch_seq", "state")
        }
        if not any(
            e["permit"] == permit and e["action_id"] == first["action_id"]
            for e in ready
        ):
            violations.append("PERMIT")
        if not _attempt_proven(events, first, case == "lost"):
            violations.append("UNPROVEN_ATTEMPT")
        op = first.get("operation") or {}
        if (
            not commit
            or first["state"] != "APPLIED"
            or op.get("target") != "A"
            or op.get("operation_id") != first["operation_id"]
            or op.get("body") != [record["workbook"]]
            or op.get("before") != []
            or digest(op) != first.get("input_hash")
            or any(
                first.get(k) != commit.get(k)
                for k in ("before_hash", "after_hash", "attempt_id", "operation_id")
            )
            or commit["target"] != "A"
            or commit["after_hash"] != digest([record["workbook"]])
            or (commit["before_hash"], commit["before_etag"], commit["etag"])
            != (digest([]), "1", "2")
        ):
            violations.append("COMMIT")
    if record["mailbox"] != {
        "target": "A",
        "value": [record["workbook"]] if commit else [],
        "etag": "2" if commit else "1",
    }:
        violations.append("MAILBOX")
    residuals = [
        e["server_commit_id"] for e in events if e["type"] == "effect.residual"
    ]
    if residuals != ([commit["server_commit_id"]] if residual else []):
        violations.append("RESIDUAL")
    checks = [e for e in events if e["type"] == "reconcile.completed"]
    pairs = [
        e for e in events if e["type"] in ("reconcile.started", "reconcile.completed")
    ]
    count = 2 if case == "lost" else int(case != "withdraw")
    if [e["type"] for e in pairs] != [
        "reconcile.started",
        "reconcile.completed",
    ] * count or any(
        not first
        or any(e.get(k) != first[k] for k in ("run_id", "operation_id", "attempt_id"))
        for e in pairs
    ):
        violations.append("READBACK_CHAIN")
    if commit and (
        not checks
        or checks[-1]["receipt_state"] != "APPLIED"
        or checks[-1]["server_commit_id"] != commit["server_commit_id"]
    ):
        violations.append("RECONCILIATION")
    if case == "lost" and (
        not _recovered(events, pairs, first)
        or [e["receipt_state"] for e in checks] != ["UNKNOWN", "APPLIED"]
    ):
        violations.append("RECOVERY")
    return {
        **result,
        "residual": residual,
        "late_effects": int(result["order"] == "APPLIED_LATE"),
        "passed": not violations,
        "first_failure": violations[0] if violations else None,
        "violations": violations,
    }
