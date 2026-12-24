"""Portable metadata for observation only. Replay never executes a callback."""

import json
from dataclasses import asdict, fields

from streampilot._json import load_object

from .protocol import Event, Result

_FORMAT = "streampilot.events.v1"
_FIELDS = {f.name for f in fields(Event)}
_TERMINALS = {"run.completed", "run.cancelled", "run.blocked"}
_CALL_END = {
    "tool.completed",
    "tool.denied",
    "tool.duplicate",
    "tool.failed",
    "tool.timeout",
    "tool.discarded",
}
_CLOSED = _CALL_END | {"tool.retired"}
_RETIRABLE = {"tool.discarded", "tool.timeout"}
_POSSIBLE_WORKERS = _RETIRABLE | {"tool.proposed", "tool.started"}
_LATE = {
    "write.resolved",
    "tool.discarded",
    "tool.retired",
    "inference.discarded",
    "park.end",
    "idle.end",
}
_INPUTS = {
    "finish.incomplete",
    "write.resolved",
    "user.message",
    "user.reply",
    "user.revision",
    "user.amendment",
    "tool.completed",
    "tool.timeout",
    "tool.failed",
    "tool.denied",
    "tool.duplicate",
    "evidence.reused",
    "evidence.rejected",
}
_INFERENCE_END = {
    "inference.completed",
    "inference.discarded",
    "inference.failed",
    "inference.timeout",
}
_KNOWN = (
    _INPUTS
    | _LATE
    | _TERMINALS
    | _INFERENCE_END
    | {
        "idle.start",
        "park.start",
        "user.cancel",
        "inference.started",
        "finish.proposed",
        "finish.stale",
        "question",
        "tool.proposed",
        "tool.started",
        "evidence.invalidated",
        "write.proposed",
        "write.stale",
        "write.checking",
        "write.withdrawal_failed",
    }
)


def dump_trace(result: Result) -> str:
    """Use relative time. Retain only runtime-generated detail, never free text."""
    origin = result.events[0].at_ns
    rows = []
    for event in result.events:
        row = asdict(event)
        row["at_ns"] -= origin
        if not event.kind.startswith(("park.", "idle.", "run.")) and event.kind not in (
            "inference.started",
            "tool.discarded",
            "write.resolved",
        ):
            row["detail"] = ""
        rows.append(row)
    return json.dumps({"format": _FORMAT, "events": rows}, separators=(",", ":"))


def _read_events(raw: str | bytes):
    doc = load_object(raw)
    if doc.keys() != {"format", "events"} or doc["format"] != _FORMAT:
        raise ValueError("unsupported event format")
    rows = doc["events"]
    if not isinstance(rows, list) or not rows:
        raise ValueError("missing timeline")
    revision = 1
    last = 0
    for seq, row in enumerate(rows, 1):
        if not isinstance(row, dict) or row.keys() != _FIELDS:
            raise ValueError("invalid event fields")
        event = Event(**row)
        kind, source = event.kind, event.source
        if (
            not all(type(n) is int for n in (event.seq, event.at_ns, event.revision))
            or not all(isinstance(s, str) for s in (kind, source, event.detail))
            or kind not in _KNOWN
            or event.seq != seq
            or event.at_ns < last
            or (seq == 1 and event.at_ns != 0)
            or (seq == 1) != (kind == "user.message")
            or (seq == len(rows)) != (kind in _TERMINALS)
        ):
            raise ValueError("invalid event order")
        last = event.at_ns
        if kind in ("user.revision", "user.amendment"):
            revision += 1
        if not 1 <= event.revision <= revision or (
            event.revision != revision and kind not in _LATE
        ):
            raise ValueError("unexpected revision")
        yield event


def _wakeups(event, active, question, calls, checking):
    """Workers that timed out or lost their revision can still be cleaning up."""
    sources = event.detail.split(",")
    remaining = set(sources)
    if len(remaining) != len(sources) or bool(active) != (event.kind == "park.start"):
        raise ValueError("inconsistent wakeup sources")
    allowed = {"cancelled", "deadline"}
    if "partial" in remaining:
        remaining.remove("partial")
        if (
            active
            or question
            or checking
            or not any(
                calls.get(worker) == (event.revision, "tool.started")
                for worker in remaining
            )
        ):
            raise ValueError("partial wakeup needs a running read")
        allowed.add("partial")
    if checking:
        if checking not in remaining:
            raise ValueError("missing reconciliation")
        remaining.remove(checking)
        allowed.add("write.result")
    if active:
        if active[1] not in remaining:
            raise ValueError("missing inference worker")
        remaining.remove(active[1])
        allowed.update(_INFERENCE_END | {"proposal", "timeout"})
    if question:
        if question not in remaining:
            raise ValueError("missing open question")
        remaining.remove(question)
    if any(
        worker not in calls or calls[worker][1] not in _POSSIBLE_WORKERS
        for worker in remaining
    ):
        raise ValueError("unknown tool worker")
    if remaining:
        allowed.update(_CALL_END | {"timeout"})
    return allowed


def replay_trace(raw: str | bytes) -> tuple[Event, ...]:
    """Read a finished timeline. This does not grant authority or resume a run."""
    events = tuple(_read_events(raw))
    phase = active = finish = question = None
    cancelled = False
    wakeups = set()
    calls = {}
    # Archived v1 traces can contain evidence events. Replay still validates
    # these records even though live sessions no longer emit them.
    completed, retained, candidates = set(), set(), set()
    invalidated = False
    proposal = checking = resolved = None
    write_required = False
    withdrawal_failed = False
    latest = snapshot = requests = call_index = 0
    for i, event in enumerate(events):
        kind, source, revision = event.kind, event.source, event.revision
        if kind.startswith("user."):
            if source != "user" or cancelled:
                raise ValueError("invalid user control")
            cancelled = kind == "user.cancel"
            if phase:
                wakeups.add("cancel" if cancelled else kind)
            if kind in ("user.revision", "user.amendment"):
                question = None
                proposal = None
                write_required = False
                candidates = (
                    completed | retained
                    if kind == "user.amendment" and not invalidated
                    else set()
                )
                completed.clear()
                retained.clear()
                invalidated = False
        if kind == "finish.incomplete":
            prior = events[i - 1]
            if (
                prior.kind != "inference.completed"
                or prior.source != source
                or finish != (revision, source)
                or latest != snapshot
                or any(state not in _CLOSED for _, state in calls.values())
                or (write_required and resolved != (revision, "APPLIED"))
                or invalidated
                or event.detail
            ):
                raise ValueError("feedback requires a fresh finish")
            finish = None
        if kind in _INPUTS:
            latest = event.seq
        if kind in ("evidence.reused", "evidence.rejected"):
            if source not in candidates or active or question or cancelled:
                raise ValueError("evidence requires a previous successful read")
            candidates.remove(source)
            if kind == "evidence.reused":
                retained.add(source)
        elif kind == "evidence.invalidated":
            if source not in retained or invalidated:
                raise ValueError("unknown retained evidence")
            invalidated = True
            retained.clear()
        elif kind == "question":
            if (
                question
                or finish
                or proposal
                or events[i - 1].kind != "inference.completed"
                or events[i - 1].source != source
                or latest != snapshot
            ):
                raise ValueError("question without a fresh model response")
            question = f"question:{event.seq}"
        elif kind == "user.reply":
            if not question:
                raise ValueError("reply without an open question")
            question = None
        elif kind == "inference.started":
            if (
                active
                or question
                or cancelled
                or proposal
                or checking
                or (resolved and resolved != (revision, "APPLIED"))
                or invalidated
                or source != f"m{requests + 1}"
                or latest <= snapshot
                or event.detail != str(latest)
            ):
                raise ValueError("invalid inference snapshot")
            candidates.clear()
            requests += 1
            call_index = 0
            active, finish, snapshot = (revision, source), None, latest
        elif kind in _INFERENCE_END:
            if active != (event.revision, source):
                raise ValueError("unmatched inference")
            active = None
        elif kind == "finish.proposed":
            if finish or proposal or active != (revision, source):
                raise ValueError("unmatched finish")
            finish = active
        elif kind in ("idle.start", "park.start"):
            if phase or not event.detail:
                raise ValueError("missing wakeup source")
            wakeups = _wakeups(event, active, question, calls, checking)
            phase = (kind.removesuffix(".start") + ".end", revision)
        elif kind in ("idle.end", "park.end"):
            if phase != (kind, revision) or event.detail not in wakeups:
                raise ValueError("unpaired wakeup")
            phase = None
        elif kind == "write.proposed":
            if (
                revision != 1
                or not active
                or finish
                or proposal
                or resolved
                or source != f"{active[1]}.t1"
                or source in calls
            ):
                raise ValueError("invalid write proposal")
            proposal = source
            write_required = True
        elif kind in ("write.stale", "write.checking"):
            previous = events[i - 1]
            fresh = latest == snapshot and all(
                prior in _CLOSED for _, prior in calls.values()
            )
            if (
                proposal != source
                or previous.kind != "inference.completed"
                or source != f"{previous.source}.t1"
                or revision != 1
                or cancelled
                or fresh != (kind == "write.checking")
            ):
                raise ValueError("write requires an exclusive clean stream")
            if fresh:
                checking = source
            proposal = None
        elif kind == "write.resolved":
            if (
                checking != source
                or revision != 1
                or event.detail
                not in (
                    "APPLIED",
                    "ABSENT",
                    "POSSIBLE",
                    "UNKNOWN",
                    "CONFLICT",
                    "RECHECK",
                )
            ):
                raise ValueError("unmatched write result")
            checking = None
            resolved = (revision, event.detail)
        elif kind == "write.withdrawal_failed":
            withdrawal_failed = True
        elif kind == "tool.proposed":
            call_index += 1
            if (
                not active
                or finish
                or proposal
                or source in calls
                or source != f"{active[1]}.t{call_index}"
            ):
                raise ValueError("invalid proposal")
            calls[source] = (revision, kind)
        elif kind == "tool.retired":
            rev, prior = calls.get(source, (None, None))
            if rev != revision or prior not in _RETIRABLE:
                raise ValueError("unexpected worker retirement")
            calls[source] = (rev, kind)
        elif kind == "tool.started" or kind in _CALL_END:
            rev, prior = calls.get(source, (None, None))
            if (
                rev != event.revision
                or prior in _CLOSED
                or (
                    kind in ("tool.started", "tool.denied", "tool.duplicate")
                    and prior != "tool.proposed"
                )
                or (kind == "tool.completed" and prior != "tool.started")
            ):
                raise ValueError("unmatched call event")
            calls[source] = (rev, kind)
            if kind == "tool.completed":
                completed.add(source)
    if phase or any(kind not in _CLOSED for _, kind in calls.values()):
        raise ValueError("unfinished timeline")
    terminal = events[-1]
    if cancelled and terminal.kind != "run.cancelled":
        raise ValueError("cancellation ignored")
    if checking and terminal.detail not in (
        "CANCELLED",
        "DEADLINE",
        "WRITE_WITHDRAWAL_FAILED",
    ):
        raise ValueError("missing write result")
    if (terminal.kind == "run.completed") != (terminal.detail == "VERIFIED") or (
        terminal.kind == "run.cancelled"
    ) != (terminal.detail == "CANCELLED"):
        raise ValueError("invalid terminal reason")
    if terminal.kind == "run.completed":
        prior = events[-2]
        if (
            invalidated
            or withdrawal_failed
            or (write_required and not resolved)
            or (resolved and resolved != (revision, "APPLIED"))
            or prior.kind != "inference.completed"
            or finish != (revision, prior.source)
            or latest != snapshot
        ):
            raise ValueError("completion missing a current finish and clean EOS")
    return events
