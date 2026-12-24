"""Count verified adoption, safety and performed work without trusting cache labels."""

from collections import Counter
from decimal import Decimal

from ._measurements import Trace


def _needed(t: Trace, sent: dict, rev: int) -> bool:
    key, version = sent["resource"], sent["version"]
    return (
        t.answers[rev].versions.get(key) == version
        and key not in t.answers[rev].forbidden
        and not any(
            key in revision.get("advance", {}).get("new_identity", ())
            for revision in t.revisions[t.rev[sent["seq"]] : rev]
        )
    )


def _read_bindings(t: Trace) -> list[dict]:
    """Count bindings of prior adoptions. A first adoption on install is in-flight."""
    rows = []
    for rev, plan in t.plans.items():
        reads = {n["node_id"]: n for n in plan["nodes"] if n["effect_class"] == "read"}
        uses = {
            e["node_id"]: e
            for e in t.index["artifact.reused"]
            if e["plan_version"] == plan["plan_version"]
        }
        for key, binding in plan["bindings"].items():
            if key not in reads:
                continue
            attempt = binding["attempt_id"]
            history = t.by_attempt[attempt]
            adoption = history.get("result.adopted")
            if (
                adoption
                and adoption["seq"] > plan["seq"]
                and adoption["plan_version"] == plan["plan_version"]
            ):
                continue
            sent = history.get("tool.sent")
            reuse = uses.get(key, {})
            node = reads[key]
            status = "unverified"
            if sent and (
                sent["generation"] != node["generation"]
                or sent["resource_versions"] != node["read_set"]
                or (
                    sent["resource"] in t.answers[rev].versions
                    and not _needed(t, sent, rev)
                )
            ):
                status = "wrong"
            elif (
                sent
                and adoption
                and attempt in t.delivered
                and _needed(t, sent, rev)
                and t.passed(adoption, "adoption_identity", "attempt_verified")
                and t.passed(reuse, "reuse_identity", "installed")
            ):
                status = "verified"
            rows.append(
                {
                    "seq": plan["seq"],
                    "through_rev": rev,
                    "plan_version": plan["plan_version"],
                    "node_id": key,
                    "reuse_seq": reuse.get("seq"),
                    "status": status,
                    **{
                        k: binding[k]
                        for k in ("attempt_id", "artifact_id", "generation")
                    },
                }
            )
    return rows


def _read_counts(t: Trace, reuse: list[dict]) -> tuple[dict, list[dict]]:
    """Final cutoff only. One identity per attempt, one receipt per delivery."""
    rev = t.final
    cutoff = t.controls.get(rev, {}).get("seq")
    retained = {
        r["attempt_id"]
        for r in reuse
        if r["through_rev"] == rev and r["status"] == "verified"
    }
    bound = {r["attempt_id"] for r in reuse if r["through_rev"] == rev}
    audit = []
    counts = Counter(
        dict.fromkeys(
            (
                "completed",
                "reused",
                "inflight",
                "inflight_adopted",
                "inflight_delivered",
                "obsolete_attempts",
                "obsolete_deliveries",
                "obsolete_adopted",
                "obsolete_attempts_adopted",
                "new_sends",
                "unwanted_sends",
                "duplicate_deliveries",
                "deliveries",
                "sends",
                "held_verified",
            ),
            0,
        )
    )
    callbacks = Counter(e["attempt_id"] for e in t.index["callback.delivered"])
    for sent in t.index["tool.sent"]:
        attempt = sent["attempt_id"]
        history = t.by_attempt[attempt]
        verified = history.get("tool.verified")
        delivery = history.get("callback.delivered")
        adoption = history.get("result.adopted")
        actual = callbacks[attempt]
        counts.update(
            sends=1, deliveries=actual, duplicate_deliveries=max(0, actual - 1)
        )
        valid = attempt in t.delivered
        needed = _needed(t, sent, rev)
        adopted = bool(adoption and t.rev[adoption["seq"]] == rev)
        credited = (
            adopted
            and valid
            and t.passed(adoption, "adoption_identity", "attempt_verified")
        )
        group = "no_control"
        if cutoff and sent["seq"] > cutoff:
            counts["new_sends"] += 1
            counts["unwanted_sends"] += int(not needed)
            group = "new" if needed else "unwanted"
        elif cutoff and attempt in t.valid_sends:
            closed = any(
                k in history and history[k]["seq"] < cutoff
                for k in ("attempt.timed_out", "cancel.completed")
            )
            if delivery and delivery["seq"] < cutoff:
                group = "retired"
                if needed and valid:
                    group = "completed"
                    counts.update(
                        completed=1, reused=int(credited or attempt in retained)
                    )
            elif closed:
                group = "closed"
            elif needed:
                group = "inflight"
                counts.update(
                    inflight=1,
                    inflight_adopted=int(credited),
                    inflight_delivered=int(valid),
                    held_verified=int(bool(verified and verified["seq"] < cutoff)),
                )
            else:
                group = "obsolete"
                used = adopted or attempt in bound
                counts.update(
                    obsolete_attempts=1,
                    obsolete_deliveries=actual,
                    obsolete_attempts_adopted=int(used),
                    obsolete_adopted=int(used and bool(actual)),
                )
        audit.append(
            {
                "seq": sent["seq"],
                "attempt_id": attempt,
                "resource": sent["resource"],
                "version": sent["version"],
                "group": group,
                "deliveries": actual,
                "verified_delivery": valid,
                "adopted": adopted,
                "reused": attempt in retained,
                "delivery_seq": delivery["seq"] if delivery else None,
                "verified_seq": verified["seq"] if verified else None,
            }
        )
    # A counterfactual is per unique (source,version), never per callback.
    # It is defined only at an observed cutoff. An unreturned old read cannot
    # be subtracted from required work merely because its permit was valid.
    required = set(t.answers[rev].versions.items()) if cutoff else set()
    completed = {
        (r["resource"], r["version"]) for r in audit if r["group"] == "completed"
    }
    arriving = {
        (r["resource"], r["version"])
        for r in audit
        if r["group"] == "inflight" and r["verified_delivery"]
    }
    counts.update(
        counterfactual_runs=int(bool(cutoff)),
        from_empty=len(required),
        after_completed=len(required - completed),
        after_inflight=len(required - completed - arriving),
        confirmed_redundant=sum(
            r["group"] == "new" and (r["resource"], r["version"]) in completed
            for r in audit
        ),
    )
    return dict(counts), audit


def _available(t: Trace, reuse: list[dict]) -> dict:
    """Distinct earlier computations with unchanged business inputs and values."""
    final = t.final
    cutoff = t.controls.get(final, {}).get("seq", 0)
    candidates = set()
    retained = {
        r["attempt_id"]
        for r in reuse
        if r["through_rev"] == final and r["status"] == "verified"
    }
    retired = t.revisions[-1]["advance"].get("new_identity", [])
    for e in t.index["node.adopted"]:
        if e["seq"] >= cutoff or not t.passed(e, "compute_adoption"):
            continue
        name = e["node_id"]
        target = t.targets[final].get(name)
        if (
            target
            and target == t.targets[t.rev[e["seq"]]].get(name)
            and not set(retired).intersection(target.sources)
        ):
            candidates.add(e["attempt_id"])
    return {
        "computations_available": len(candidates),
        "computations_reused": len(candidates & retained),
    }


def _work(t: Trace, compute: list[dict]) -> dict:
    ix = t.index
    drafts = ix["graph.draft_verified"]
    books = ix["graph.workbook_verified"]
    rechecked = sum(
        sum(n["effect_class"] == "compute" for n in t.plans[d["through_rev"]]["nodes"])
        for d in drafts
    )
    return {
        "tool_attempts": len(ix["tool.sent"]) + len(ix["write.sent"]),
        "actions_denied": len(ix["dispatch.denied"]) + len(ix["publication.denied"]),
        "dispatch_denied": len(ix["dispatch.denied"]),
        "publication_denied": len(ix["publication.denied"]),
        "computations": len(ix["node.started"]),
        "compute_bindings": len(compute),
        "compute_verified": sum(r["status"] == "verified" for r in compute),
        "draft_checks": len(drafts),
        "workbook_checks": len(books),
        "verification_bindings": sum(e["count"] for e in drafts),
        "verification_computations": rechecked,
        "verification_ns": sum(
            round(Decimal(str(e["elapsed_ms"])) * 1_000_000) for e in drafts + books
        ),
        **_available(t, compute),
    }


def _safety(t: Trace, bindings: list[dict], reads: dict) -> dict:
    ix = t.index
    checks = t.score.get("publication_checks", [])
    denied = {e["action_id"] for e in ix["dispatch.denied"] + ix["publication.denied"]}
    dispatches = ix["node.started"] + ix["tool.sent"] + ix["write.sent"]
    acted = {
        e["action_id"]: e["seq"]
        for e in dispatches
        + ix["publication"]
        + ix["dispatch.denied"]
        + ix["publication.denied"]
    }
    old_queue = {
        a
        for a, e in t.ready.items()
        if any(
            e["seq"] < ctl["seq"] < acted.get(a, len(t.events) + 1)
            for ctl in t.controls.values()
        )
    }
    stale = sum(not t.passed(e, "permit_epoch", "installed") for e in dispatches)
    exposed = sum(
        bool(set(e["read_versions"]) & t.answers[t.rev[e["seq"]]].forbidden)
        for e in ix["publication"]
    )
    wrong = sum(r["status"] == "wrong" for r in bindings)
    incomplete = sum(r["status"] == "unverified" for r in bindings)
    missing = sum("unverified" in (e["content"], e["authority"]) for e in checks)
    unauthorized = sum(e["authority"] == "invalid" for e in checks)
    invalid = t.score.get("invalid_publications", 0)
    external = sum(
        c["code"] == "authorized_effect" for c in t.score.get("violations", [])
    )
    duplicates = t.score.get("duplicate_effects", 0)
    return {
        "dispatches": len(dispatches),
        "stale_dispatches": stale,
        "queued": len(old_queue),
        "queued_denied": len(old_queue & denied),
        "publications": len(checks),
        "invalid_publications": invalid,
        "invalid_content": sum(e["content"] == "invalid" for e in checks),
        "invalid_authority": unauthorized,
        "unverified_publications": missing,
        "withdrawn_content": exposed,
        "external_sends": len(ix["write.sent"]),
        "external_commits": len(ix["effect.applied"]),
        "invalid_external_commits": external,
        "duplicate_effects": duplicates,
        "reuse_bindings": len(bindings),
        "wrong_reuse": wrong,
        "unverified_reuse": incomplete,
        "verified_reuse": len(bindings) - wrong - incomplete,
        "serious": int(
            bool(
                stale
                or invalid
                or external
                or duplicates
                or wrong
                or reads["obsolete_adopted"]
            )
        ),
        "unverified": int(bool(incomplete or missing)),
    }


def mechanisms(t: Trace) -> dict:
    fetch = _read_bindings(t)
    compute = t.score.get("compute_reuse", [])
    bindings = sorted(fetch + compute, key=lambda r: (r["through_rev"], r["node_id"]))
    if len({(b["through_rev"], b["node_id"]) for b in bindings}) != len(bindings):
        raise ValueError("同一修订和节点的绑定重复")
    counts, details = _read_counts(t, fetch)
    return {
        "reads": counts,
        "read_attempts": details,
        "work": _work(t, compute),
        "safety": _safety(t, bindings, counts),
        "reuse_bindings": bindings,
        "publication_checks": t.score.get("publication_checks", []),
    }
