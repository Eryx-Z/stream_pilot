"""One scheduling decision. IDLE is a runtime state, never a proposed action."""

from dataclasses import asdict, dataclass

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.planning.progress import Progress, Receipt, Snapshot, Ticket


@dataclass(frozen=True)
class Limits:
    # The caller grants one planning attempt only for new evidence within budget.
    may_plan: bool = False
    steps_left: int = 26
    # Passed by the owner of the physical slots. A detached task can still own one.
    slot_blockers: tuple[tuple[str, tuple[Ticket, ...]], ...] = ()


@dataclass(frozen=True)
class Decision:
    kind: str
    reason: str
    evidence_digest: str
    node_ids: tuple[str, ...] = ()
    wait_for: tuple[Ticket, ...] = ()
    inputs: tuple[Receipt, ...] = ()


def decide(
    snapshot: Snapshot, evidence: tuple[Progress, ...], limits: Limits
) -> Decision:
    # seq alone must not wake a duplicate callback or buy another planning turn.
    plan = snapshot.plan
    key = digest(
        {
            "plan": asdict(plan),
            "attempts": [asdict(t) for t in snapshot.tickets],
            "facts": [
                (p.step.requirement_id, p.state, p.verdict, p.evidence_refs)
                for p in evidence
            ],
        }
    )
    if tuple(p.step for p in evidence) != plan.steps or any(
        p.snapshot != snapshot for p in evidence
    ):
        return Decision("BLOCK", "stale or incomplete assessment", key)
    if any(p.state == "INVALIDATED" for p in evidence):
        return Decision("BLOCK", "invalid evidence", key)
    for p in evidence:
        if p.state == "UNKNOWN_EFFECT":
            return Decision(
                "RECONCILE", "unconfirmed effect", key, (p.step.spec.node_id,)
            )
    if not plan.goal.constraints:
        return Decision("BLOCK", "empty goal", key)
    if not plan.uncovered and evidence and all(p.verdict == "MET" for p in evidence):
        return Decision("RETURN", "verified", key)
    if limits.steps_left <= 0:
        return Decision("BLOCK", "exhausted budget", key)
    unresolved = plan.uncovered or any(p.state == "NEEDS_PLAN" for p in evidence)
    occupied = dict(limits.slot_blockers)
    blocked = {}
    for p in evidence:
        spec = p.step.spec
        if p.state == "READY" and not (unresolved and spec.source == "tool_contract"):
            if tickets := occupied.get(spec.node_id):
                blocked.update(dict.fromkeys(tickets))
                continue
            return Decision("DISPATCH", "ready", key, (spec.node_id,), inputs=p.inputs)
    if unresolved:
        return Decision(
            "PLAN" if limits.may_plan else "BLOCK", "unresolved requirement", key
        )
    remaining = [p for p in evidence if p.state != "SATISFIED"]
    if blocked:
        # Independent workers can also complete and unlock another branch.
        for p in remaining:
            blocked.update(dict.fromkeys(p.wait_for))
        return Decision("IDLE", "slots", key, wait_for=tuple(blocked))
    if remaining and all(
        p.state in {"WAITING", "IN_FLIGHT"} and p.wait_for for p in remaining
    ):
        pending = tuple(dict.fromkeys(t for p in remaining for t in p.wait_for))
        return Decision("IDLE", "await receipts", key, wait_for=pending)
    return Decision("BLOCK", "no progress", key)
