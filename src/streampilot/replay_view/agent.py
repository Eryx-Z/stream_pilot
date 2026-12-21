"""Project validated event intervals for a portable, read-only Agent timeline."""

from collections.abc import Mapping
from dataclasses import asdict

from streampilot.agent import replay_trace

_START = {
    "inference.started",
    "tool.started",
    "write.checking",
    "idle.start",
    "park.start",
}


def _project(label: str, raw: str | bytes) -> dict:
    events = replay_trace(raw)
    starts = {}
    spans = []
    for event in events:
        lane, _, action = event.kind.partition(".")
        key = lane, event.source
        if event.kind in _START:
            starts[key] = event.seq
        elif key in starts and action != "retired":
            spans.append({"lane": lane, "start": starts.pop(key), "end": event.seq})
    # Cancellation may cut off an inference. Do not extend it beyond the trace.
    for (lane, _), start in starts.items():
        spans.append({"lane": lane, "start": start, "end": events[-1].seq})
    return {
        "label": label,
        "events": [asdict(event) for event in events],
        "spans": sorted(spans, key=lambda s: s["start"]),
    }


def project_group(name: str, group: Mapping[str, str | bytes]) -> dict:
    if not group or any(
        not isinstance(key, str) or not key.strip() for key in (name, *group)
    ):
        raise ValueError("each group requires named traces")
    return {
        "name": name,
        "runs": [_project(label, raw) for label, raw in group.items()],
    }
