"""Evaluate adapter-verified facts without granting any execution authority."""

from dataclasses import asdict, dataclass

from streampilot_benchmarks._json import digest

from .requirements import Plan, Requirement


@dataclass(frozen=True, eq=False)
class Ticket:
    """The adapter retains this object through delivery, including duplicate callbacks."""

    node_id: str
    generation: int
    attempt_id: str
    inputs: tuple[str, ...] = ()


@dataclass(frozen=True)
class Receipt:
    """Only facts established by the registered validator belong here."""

    ticket: Ticket
    facts: tuple[tuple[str, bool], ...]
    values: tuple[tuple[str, str], ...] = ()
    reads: tuple[str, ...] = ()

    def __post_init__(self):
        # Frozen dataclasses alone do not protect nested lists. These records
        # are hashed as evidence and must stay immutable after verification.
        for entries in (self.facts, self.values):
            if not isinstance(entries, tuple) or any(
                not isinstance(pair, tuple)
                or len(pair) != 2
                or not isinstance(pair[0], str)
                for pair in entries
            ):
                raise ValueError("expected immutable named evidence")
        if not isinstance(self.reads, tuple) or any(
            not isinstance(path, str) for path in self.reads
        ):
            raise ValueError("expected an immutable read set")
        if len(dict(self.facts)) != len(self.facts) or any(
            type(v) is not bool for _, v in self.facts
        ):
            raise ValueError("ambiguous or non-boolean fact")
        if len(dict(self.values)) != len(self.values) or any(
            not isinstance(v, str) for _, v in self.values
        ):
            raise ValueError("ambiguous or invalid input value")

    @property
    def ref(self) -> str:
        return digest(asdict(self))


@dataclass(frozen=True)
class Snapshot:
    """Current tickets include completed attempts retained by the adapter."""

    plan: Plan
    seq: int
    tickets: tuple[Ticket, ...]

    def __post_init__(self):
        attempts = {t.attempt_id for t in self.tickets}
        if (
            "" in attempts
            or len(attempts) != len(self.tickets)
            or len({t.node_id for t in self.tickets}) != len(self.tickets)
        ):
            raise ValueError("ambiguous active attempt")


@dataclass(frozen=True)
class Progress:
    step: Requirement
    snapshot: Snapshot
    verdict: str
    state: str
    reason: str
    inputs: tuple[Receipt, ...] = ()
    receipt: Receipt | None = None
    wait_for: tuple[Ticket, ...] = ()
    missing_facts: tuple[str, ...] = ()

    @property
    def evidence_refs(self):
        return tuple(r.ref for r in self.inputs) + (
            (self.receipt.ref,) if self.receipt else ()
        )

    @property
    def evaluated_at_seq(self):
        return self.snapshot.seq

    @property
    def rule_version(self):
        return self.step.spec.validator_version


def assess_progress(
    step: Requirement, snapshot: Snapshot, receipts: tuple[Receipt, ...]
) -> Progress:
    """Assess one rule against the same evidence as its prerequisites."""
    for result in assess_all(snapshot, receipts):
        if result.step == step:
            return result
    raise ValueError("requirement outside snapshot")


def assess_all(
    snapshot: Snapshot, receipts: tuple[Receipt, ...]
) -> tuple[Progress, ...]:
    """One pass over current attempts, visible receipts and topologically ordered rules."""
    tickets = {(t.node_id, t.generation): t for t in snapshot.tickets}
    replies: dict[Ticket, set[Receipt]] = {}
    for reply in receipts:
        replies.setdefault(reply.ticket, set()).add(reply)
    progress: dict[str, Progress] = {}
    for step in snapshot.plan.steps:
        deps = [progress.get(key) for key in step.spec.deps]
        ticket = tickets.get((step.spec.node_id, step.spec.generation))
        progress[step.requirement_id] = _assess(
            step,
            snapshot,
            ticket,
            replies.get(ticket, set()) if ticket else set(),
            deps,
        )
    return tuple(progress.values())


def _assess(
    step: Requirement,
    snapshot: Snapshot,
    ticket: Ticket | None,
    matches: set[Receipt],
    deps: list[Progress | None],
) -> Progress:
    spec = step.spec

    def unknown(state, reason, **kwargs):
        return Progress(step, snapshot, "UNKNOWN", state, reason, **kwargs)

    if spec.source not in {
        "registered_rule",
        "validated_candidate",
        "tool_contract",
    } or not (spec.validator_version and spec.required_facts and spec.action):
        return unknown("NEEDS_PLAN", "no verifiable rule")
    if spec.source == "tool_contract" and "confirmed_effect" not in spec.required_facts:
        return unknown("NEEDS_PLAN", "missing effect contract")
    if not step.authorized:
        return unknown("NEEDS_PLAN", "missing authorization")
    if any(d is None or d.state in {"INVALIDATED", "NEEDS_PLAN"} for d in deps):
        return unknown("NEEDS_PLAN", "missing dependency")
    if any(d.state != "SATISFIED" for d in deps):
        return unknown(
            "WAITING",
            "dependency",
            wait_for=tuple(dict.fromkeys(t for d in deps for t in d.wait_for)),
        )
    inputs = tuple(d.receipt for d in deps)
    if not ticket:
        return unknown("READY", "inputs verified", inputs=inputs)
    if ticket.inputs != tuple(r.ref for r in inputs):
        return unknown("INVALIDATED", "dependency changed")
    if len(matches) > 1:
        return unknown("INVALIDATED", "conflicting receipts")
    reply = next(iter(matches), None)
    if reply is None:
        return unknown("IN_FLIGHT", "pending", wait_for=(ticket,), inputs=inputs)
    facts = dict(reply.facts)
    missing = tuple(key for key in spec.required_facts if key not in facts)
    values = dict(reply.values)
    missing += tuple(
        name for name in spec.required_values if not values.get(name, "").strip()
    )
    if spec.source == "tool_contract" and "confirmed_effect" in missing:
        return unknown(
            "UNKNOWN_EFFECT",
            "unconfirmed effect",
            inputs=inputs,
            receipt=reply,
            missing_facts=missing,
        )
    if any(facts.get(key) is False for key in spec.required_facts):
        return Progress(
            step,
            snapshot,
            "NOT_MET",
            "NEEDS_PLAN",
            "failed requirement",
            inputs,
            reply,
            missing_facts=missing,
        )
    if not missing and all(facts[key] is True for key in spec.required_facts):
        return Progress(step, snapshot, "MET", "SATISFIED", "verified", inputs, reply)
    return unknown(
        "NEEDS_PLAN",
        "missing proof",
        inputs=inputs,
        receipt=reply,
        missing_facts=missing,
    )
