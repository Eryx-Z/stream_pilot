"""Portable metadata for observation only. Replay never executes a callback."""

import json
from dataclasses import asdict, fields

from streampilot._json import load_object

from ._lifecycle import EDITS, Lifecycle, terminal_kind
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
    state = Lifecycle()
    phase = active = finish = None
    wakeups = set()
    calls = {}
    # Only archived v1 traces can carry read evidence across amendments.
    available, candidates = {}, {}
    invalidated = False
    proposal = checking = resolved = None
    write_required = withdrawal_failed = False
    for i, event in enumerate(events):
        kind, source, revision = event.kind, event.source, event.revision
        if kind in USER_INPUTS or kind == "user.cancel":
            if phase:
                wakeups.add("cancel" if kind == "user.cancel" else kind)
            if kind in EDITS:
                proposal = None
                write_required = False
                candidates = (
                    available if kind == "user.amendment" and not invalidated else {}
                )
                available = {}
                invalidated = False
        elif kind in ("evidence.reused", "evidence.rejected"):
            if source not in candidates or active or state.question or state.cancelled:
                raise ValueError("evidence requires a previous successful read")
            del candidates[source]
            if kind == "evidence.reused":
                available[source] = kind
            state.input_seq = event.seq
        elif kind == "evidence.invalidated":
            if invalidated or available.get(source) != "evidence.reused":
                raise ValueError("unknown retained evidence")
            invalidated = True
        elif kind == "inference.started":
            if (
                active
                or state.question
                or state.cancelled
                or proposal
                or checking
                or (resolved and resolved != (revision, "APPLIED"))
                or invalidated
            ):
                raise ValueError("invalid inference snapshot")
            candidates.clear()
            active, finish = (revision, source), None
        elif kind in _INFERENCE_END:
            if active != (revision, source):
                raise ValueError("unmatched inference")
            active = None
        elif kind == "finish.proposed":
            if finish or proposal or active != (revision, source):
                raise ValueError("unmatched finish")
            finish = active
        elif kind == "question":
            prior = events[i - 1]
            if (
                state.question
                or finish
                or proposal
                or prior.kind != "inference.completed"
                or prior.source != source
                or state.input_seq is not None
            ):
                raise ValueError("question without a fresh model response")
        elif kind in ("finish.incomplete", "run.completed"):
            prior = events[i - 1]
            if (
                prior.kind != "inference.completed"
                or finish != (revision, prior.source)
                or state.input_seq is not None
                or any(status in _OPEN for _, status in calls.values())
                or ((write_required or resolved) and resolved != (revision, "APPLIED"))
                or invalidated
            ):
                raise ValueError("completion missing a current finish and clean EOS")
            if kind == "finish.incomplete" and (prior.source != source or event.detail):
                raise ValueError("invalid finish feedback")
            finish = None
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
            if not active or finish or proposal:
                raise ValueError("invalid proposal")
            if kind == "write.proposed":
                if revision != 1 or resolved or state.call_index:
                    raise ValueError("invalid write proposal")
                proposal = source
                write_required = True
            else:
                calls[source] = (revision, kind)
        elif kind in _PREVIOUS:
            rev, prior = calls.get(source, (None, None))
            if rev != revision or prior not in _PREVIOUS[kind]:
                raise ValueError("unmatched call event")
            calls[source] = (revision, kind)
            if kind == "tool.completed":
                available[source] = kind
        elif kind in ("write.stale", "write.checking"):
            prior = events[i - 1]
            fresh = state.input_seq is None and not any(
                status in _OPEN for _, status in calls.values()
            )
            if (
                proposal != source
                or prior.kind != "inference.completed"
                or source != f"{prior.source}.t1"
                or revision != 1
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

    if phase or any(status in _OPEN for _, status in calls.values()):
        raise ValueError("unfinished timeline")
    terminal = events[-1]
    if state.cancelled and terminal.kind != "run.cancelled":
        raise ValueError("cancellation ignored")
    if checking and terminal.detail not in (
        "CANCELLED",
        "DEADLINE",
        "WRITE_WITHDRAWAL_FAILED",
    ):
        raise ValueError("missing write result")
    if terminal.kind != terminal_kind(terminal.detail):
        raise ValueError("invalid terminal reason")
    if withdrawal_failed and terminal.kind == "run.completed":
        raise ValueError("completion after failed withdrawal")
    return events
