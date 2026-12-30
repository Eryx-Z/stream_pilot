"""Portable metadata for observation only. Replay never executes a callback."""

import json
from dataclasses import asdict, fields

from streampilot._json import load_object

from ._lifecycle import EDITS, Lifecycle, terminal_kind
from .protocol import RUN_ENDS, TOOL_OUTCOMES, USER_INPUTS, Event, Result

_FORMAT = "streampilot.events.v1"
_PARTIAL_FORMAT = "streampilot.events.v2"
_WINDOW_FORMAT = "streampilot.events.v3"
_FIELDS = {f.name for f in fields(Event)}
_CALL_END = TOOL_OUTCOMES | {"tool.discarded"}
_RETIRABLE = {"tool.discarded", "tool.timeout"}
_OPEN = {"tool.proposed", "tool.started"}
_POSSIBLE_WORKERS = _RETIRABLE | _OPEN
_PREVIOUS = {
    "tool.started": {"tool.proposed"},
    "tool.denied": {"tool.proposed"},
    "tool.duplicate": {"tool.proposed"},
    "tool.coalesced": {"tool.proposed"},
    "tool.completed": {"tool.started"},
    "tool.failed": _OPEN,
    "tool.timeout": _OPEN,
    "tool.discarded": _OPEN,
    "tool.retired": _RETIRABLE,
}
_LATE = {
    "write.resolved",
    "tool.discarded",
    "tool.retired",
    "inference.discarded",
    "park.end",
    "idle.end",
}
_INFERENCE_END = {
    "inference.completed",
    "inference.discarded",
    "inference.failed",
    "inference.timeout",
}
_WRITE_STATES = {"APPLIED", "ABSENT", "POSSIBLE", "UNKNOWN", "CONFLICT", "RECHECK"}


def _format(events: tuple[Event, ...]) -> str:
    version = _FORMAT
    for event in events:
        if event.kind == "idle.start" and "coalesce" in event.detail.split(","):
            return _WINDOW_FORMAT
        if event.kind == "reads.pending":
            version = _PARTIAL_FORMAT
    return version


def dump_trace(result: Result) -> str:
    """Use relative time. Retain only runtime-generated detail, never free text."""
    origin = result.events[0].at_ns
    rows = []
    version = _format(result.events)
    for event in result.events:
        row = asdict(event)
        row["at_ns"] -= origin
        if not event.kind.startswith(("park.", "idle.", "run.")) and event.kind not in (
            "inference.started",
            "reads.pending",
            "tool.coalesced",
            "tool.discarded",
            "write.resolved",
        ):
            row["detail"] = ""
        rows.append(row)
    return json.dumps({"format": version, "events": rows}, separators=(",", ":"))


def _read_events(rows):
    if not isinstance(rows, list) or not rows:
        raise ValueError("missing timeline")
    last = 0
    for seq, row in enumerate(rows, 1):
        if not isinstance(row, dict) or row.keys() != _FIELDS:
            raise ValueError("invalid event fields")
        event = Event(**row)
        kind, source = event.kind, event.source
        if (
            not all(type(n) is int for n in (event.seq, event.at_ns, event.revision))
            or not all(isinstance(s, str) for s in (kind, source, event.detail))
            or event.seq != seq
            or event.at_ns < last
            or (seq == 1 and event.at_ns != 0)
            or (seq == 1) != (kind == "user.message")
            or (seq == len(rows)) != (kind in RUN_ENDS)
        ):
            raise ValueError("invalid event order")
        last = event.at_ns
        yield event


def _wakeups(event, active, question, calls, checking, targets, has_receipt):
    """Workers that timed out or lost their revision can still be cleaning up."""
    sources = event.detail.split(",")
    remaining = set(sources)
    if len(remaining) != len(sources) or bool(active) != (event.kind == "park.start"):
        raise ValueError("inconsistent wakeup sources")
    allowed = {"cancelled", "deadline"}
    if "coalesce" in remaining:
        if active or question or checking or not has_receipt or not _pending(calls):
            raise ValueError("invalid collection window")
        remaining.remove("coalesce")
        allowed.add("coalesce")
    required = {checking, active and active[1], question and f"question:{question.seq}"}
    required.discard(None)
    if not required <= remaining:
        raise ValueError("missing wakeup source")
    remaining -= required
    if checking:
        allowed.add("write.result")
    if active:
        allowed.update(_INFERENCE_END | {"proposal", "timeout"})
    if not remaining <= calls.keys():
        raise ValueError("unknown tool worker")
    if remaining:
        allowed.update(_CALL_END | {"timeout"})
    if remaining & targets.keys():
        allowed.add("tool.coalesced")
        if not active:
            allowed.add("tool.started")
    return allowed


def _pending(calls):
    return any(status in _OPEN for _, status in calls.values())


def replay_trace(raw: str | bytes) -> tuple[Event, ...]:
    """Read a finished timeline. This does not grant authority or resume a run."""
    doc = load_object(raw)
    if doc.keys() != {"format", "events"}:
        raise ValueError("unsupported event format")
    events = tuple(_read_events(doc["events"]))
    if doc["format"] != _format(events):
        raise ValueError("unsupported event format")
    state = Lifecycle()
    phase = active = finish = None
    wakeups = set()
    calls = {}
    snapshot = ()
    targets = {}
    started = set()
    proposal = checking = resolved = None
    withdrawal_failed = False
    for i, event in enumerate(events):
        kind, source, revision = event.kind, event.source, event.revision
        if event.revision != state.event_revision(kind) and not (
            kind in _LATE and 1 <= event.revision < state.revision
        ):
            raise ValueError("unexpected revision")
        if kind in USER_INPUTS or kind == "user.cancel":
            if (
                source != "user"
                or state.cancelled
                or (kind == "user.reply" and not state.question)
            ):
                raise ValueError("invalid user control")
            if phase:
                wakeups.add("cancel" if kind == "user.cancel" else kind)
            if kind in EDITS:
                proposal = None
        elif kind == "reads.pending":
            snapshot = tuple(s for s, (_, k) in calls.items() if k in _OPEN)
            if (
                not snapshot
                or any(calls[s][0] != revision for s in snapshot)
                or event.detail != ",".join(snapshot)
                or source != state.next_inference
                or events[i + 1].kind != "inference.started"
                or state.input_seq is None
                or events[state.input_seq - 1].kind not in TOOL_OUTCOMES
            ):
                raise ValueError("invalid pending reads")
        elif kind == "inference.started":
            if events[i - 1].kind != "reads.pending":
                snapshot = ()
            if (
                source != state.next_inference
                or state.input_seq is None
                or event.detail != str(state.input_seq)
                or active
                or phase
                or state.question
                or state.cancelled
                or proposal
                or checking
                or (resolved and resolved != (revision, "APPLIED"))
                or (_pending(calls) and not snapshot)
            ):
                raise ValueError("invalid inference snapshot")
            active, finish = (revision, source), None
        elif kind in _INFERENCE_END:
            if active != (revision, source):
                raise ValueError("unmatched inference")
            active = None
        elif kind == "finish.proposed":
            if finish or proposal or active != (revision, source):
                raise ValueError("unmatched finish")
            finish = active
        elif kind in ("question", "finish.incomplete", "run.completed"):
            prior = events[i - 1]
            if (
                prior.kind != "inference.completed"
                or state.input_seq is not None
                or proposal
                or snapshot
                or _pending(calls)
                or (kind == "question" and finish)
                or (kind != "run.completed" and source != prior.source)
            ):
                raise ValueError("expected a fresh model response")
            if kind != "question" and (
                finish != (revision, prior.source)
                or (resolved and resolved != (revision, "APPLIED"))
                or (kind == "run.completed" and withdrawal_failed)
                or (kind == "finish.incomplete" and event.detail)
            ):
                raise ValueError("completion missing a current finish and clean EOS")
        elif kind in ("idle.start", "park.start"):
            if phase or not event.detail:
                raise ValueError("missing wakeup source")
            wakeups = _wakeups(
                event,
                active,
                state.question,
                calls,
                checking,
                targets,
                state.input_seq is not None
                and events[state.input_seq - 1].kind in TOOL_OUTCOMES,
            )
            phase = (kind.removesuffix(".start") + ".end", revision)
        elif kind in ("idle.end", "park.end"):
            if phase != (kind, revision) or event.detail not in wakeups:
                raise ValueError("unpaired wakeup")
            phase = None
        elif kind in ("tool.proposed", "write.proposed"):
            if not active or finish or proposal or source != state.next_call:
                raise ValueError("invalid proposal")
            if kind == "write.proposed":
                if revision != 1 or resolved or state.call_index:
                    raise ValueError("invalid write proposal")
                proposal = source
            else:
                calls[source] = (revision, kind)
                if snapshot:
                    # A queued call can be checked after its target has finished.
                    targets[source] = snapshot
        elif kind in _PREVIOUS:
            rev, status = calls.get(source, (None, None))
            if rev != revision or status not in _PREVIOUS[kind]:
                raise ValueError("unmatched call event")
            possible = targets.pop(source, ())
            if kind == "tool.started":
                started.add(source)
                # Dispatch can arm an age-based timer while the owner waits
                # on a fresh receipt. A start alone is never new input.
                if (
                    phase == ("idle.end", revision)
                    and state.input_seq is not None
                    and events[state.input_seq - 1].kind in TOOL_OUTCOMES
                ):
                    wakeups.add("tool.started")
            if kind == "tool.coalesced" and (
                event.detail not in possible or event.detail not in started
            ):
                raise ValueError("invalid coalescing target")
            if kind in _POSSIBLE_WORKERS:
                # Preserve proposal order even if workers start out of order.
                calls[source] = (revision, kind)
            else:
                del calls[source]
        elif kind == "write.checking":
            if (
                proposal != source
                or events[i - 1].kind != "inference.completed"
                or state.cancelled
                or state.input_seq is not None
                or snapshot
                or _pending(calls)
            ):
                raise ValueError("write requires an exclusive clean stream")
            checking = source
            proposal = None
        elif kind == "write.resolved":
            if checking != source or revision != 1 or event.detail not in _WRITE_STATES:
                raise ValueError("unmatched write result")
            checking = None
            resolved = (revision, event.detail)
        elif kind == "write.withdrawal_failed":
            withdrawal_failed = True
        elif kind == "finish.stale":
            if (
                events[i - 1].kind != "inference.completed"
                or events[i - 1].source != source
                or (proposal and not snapshot)
                or (state.input_seq is None and not snapshot and not _pending(calls))
            ):
                raise ValueError("expected a stale model response")
            proposal = None
        elif kind not in RUN_ENDS:
            raise ValueError(f"unknown event kind: {kind}")
        state.advance(event)

    if phase or _pending(calls):
        raise ValueError("unfinished timeline")
    terminal = events[-1]
    if checking and terminal.detail not in (
        "CANCELLED",
        "DEADLINE",
        "WRITE_WITHDRAWAL_FAILED",
    ):
        raise ValueError("missing write result")
    if terminal.kind != terminal_kind(terminal.detail) or (
        state.cancelled and terminal.kind != "run.cancelled"
    ):
        raise ValueError("invalid terminal reason")
    return events
