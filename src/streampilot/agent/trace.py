"""Portable metadata for observation only. Replay never executes a callback."""

import json
from dataclasses import asdict, fields

from streampilot._json import load_object

from ._lifecycle import ARCHIVED_INPUTS, EDITS, Lifecycle, terminal_kind
from .protocol import RUN_ENDS, TOOL_OUTCOMES, USER_INPUTS, Event, Result

_FORMAT = "streampilot.events.v1"
_FIELDS = {f.name for f in fields(Event)}
_CALL_END = TOOL_OUTCOMES | {"tool.discarded"}
_RETIRABLE = {"tool.discarded", "tool.timeout"}
_OPEN = {"tool.proposed", "tool.started"}
_POSSIBLE_WORKERS = _RETIRABLE | _OPEN
_PREVIOUS = {
    "tool.started": {"tool.proposed"},
    "tool.denied": {"tool.proposed"},
    "tool.duplicate": {"tool.proposed"},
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


def _wakeups(event, active, question, calls, checking):
    """Workers that timed out or lost their revision can still be cleaning up."""
    sources = event.detail.split(",")
    remaining = set(sources)
    if len(remaining) != len(sources) or bool(active) != (event.kind == "park.start"):
        raise ValueError("inconsistent wakeup sources")
    allowed = {"cancelled", "deadline"}
    required = {checking, active and active[1], question and f"question:{question.seq}"}
    required.discard(None)
    if not required <= remaining:
        raise ValueError("missing wakeup source")
    remaining -= required
    if "partial" in remaining:
        remaining.remove("partial")
        if required or not any(
            calls.get(worker) == (event.revision, "tool.started")
            for worker in remaining
        ):
            raise ValueError("partial wakeup needs a running read")
        allowed.add("partial")
    if checking:
        allowed.add("write.result")
    if active:
        allowed.update(_INFERENCE_END | {"proposal", "timeout"})
    if not remaining <= calls.keys():
        raise ValueError("unknown tool worker")
    if remaining:
        allowed.update(_CALL_END | {"timeout"})
    return allowed


def _pending(calls):
    return any(status in _OPEN for _, status in calls.values())


def replay_trace(raw: str | bytes) -> tuple[Event, ...]:
    """Read a finished timeline. This does not grant authority or resume a run."""
    state = Lifecycle()
    events = tuple(_read_events(raw))
    phase = active = finish = None
    wakeups = set()
    calls = {}
    # Current traces don't need a second index of completed reads.
    evidence = {e.source: None for e in events if e.kind in ARCHIVED_INPUTS}
    eligible = None
    invalidated = False
    proposal = checking = resolved = None
    write_required = withdrawal_failed = False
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
                write_required = False
                eligible = (
                    state.revision
                    if kind == "user.amendment" and not invalidated
                    else None
                )
                invalidated = False
        elif kind in ARCHIVED_INPUTS:
            if (
                active
                or state.question
                or state.cancelled
                or evidence.get(source)
                not in ((eligible, "tool.completed"), (eligible, "evidence.reused"))
            ):
                raise ValueError("evidence requires a previous successful read")
            evidence[source] = revision, kind
        elif kind == "evidence.invalidated":
            if invalidated or evidence.get(source) != (revision, "evidence.reused"):
                raise ValueError("unknown retained evidence")
            invalidated = True
        elif kind == "inference.started":
            if (
                source != state.next_inference
                or state.input_seq is None
                or event.detail != str(state.input_seq)
                or active
                or state.question
                or state.cancelled
                or proposal
                or checking
                or (resolved and resolved != (revision, "APPLIED"))
                or invalidated
            ):
                raise ValueError("invalid inference snapshot")
            eligible = None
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
                or (kind == "question" and finish)
                or (kind != "run.completed" and source != prior.source)
            ):
                raise ValueError("expected a fresh model response")
            if kind != "question" and (
                finish != (revision, prior.source)
                or invalidated
                or _pending(calls)
                or ((write_required or resolved) and resolved != (revision, "APPLIED"))
                or (kind == "run.completed" and withdrawal_failed)
                or (kind == "finish.incomplete" and event.detail)
            ):
                raise ValueError("completion missing a current finish and clean EOS")
        elif kind in ("idle.start", "park.start"):
            if phase or not event.detail:
                raise ValueError("missing wakeup source")
            wakeups = _wakeups(event, active, state.question, calls, checking)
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
                write_required = True
            else:
                calls[source] = (revision, kind)
        elif kind in _PREVIOUS:
            rev, status = calls.pop(source, (None, None))
            if rev != revision or status not in _PREVIOUS[kind]:
                raise ValueError("unmatched call event")
            if kind in _POSSIBLE_WORKERS:
                calls[source] = (revision, kind)
            elif kind == "tool.completed" and source in evidence:
                evidence[source] = revision, kind
        elif kind in ("write.stale", "write.checking"):
            # The proposal is already bound to the first call of this stream.
            fresh = state.input_seq is None and not _pending(calls)
            if (
                proposal != source
                or events[i - 1].kind != "inference.completed"
                or state.cancelled
                or fresh != (kind == "write.checking")
            ):
                raise ValueError("write requires an exclusive clean stream")
            if fresh:
                checking = source
            proposal = None
        elif kind == "write.resolved":
            if checking != source or revision != 1 or event.detail not in _WRITE_STATES:
                raise ValueError("unmatched write result")
            checking = None
            resolved = (revision, event.detail)
        elif kind == "write.withdrawal_failed":
            withdrawal_failed = True
        elif kind != "finish.stale" and kind not in RUN_ENDS:
            raise ValueError("unknown event kind")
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
