"""Offline review of automatic decisions on a common, independently labeled trace."""

from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from statistics import fmean


@dataclass(frozen=True)
class Checkpoint:
    case_id: str
    subtask_id: str
    goal_revision: int
    event_index: int
    truth: bool | None
    can_advance: bool | None = None


@dataclass(frozen=True)
class Observation:
    """closed is the current state. verified comes from independent evidence review."""

    verdict: str
    closed: bool = False
    verified: bool = False
    has_rule: bool = True
    auto_wait: bool = False


def _counts(events):
    counts = Counter(
        dict.fromkeys(
            (
                "checkpoints",
                "unknown",
                "unruled",
                "covered",
                "closed",
                "reopened",
                "unknown_truth_closures",
                "unsupported",
                "wrong",
                "eligible",
                "recalled",
                "waits",
                "verified_waits",
                "wrong_wait",
            ),
            0,
        )
    )
    closed, unruled, eligible, recalled = set(), set(), set(), set()
    for (subtask, revision, _), (point, obs) in sorted(events.items()):
        goal = (subtask, revision)
        if obs.verdict not in {"MET", "NOT_MET", "UNKNOWN"}:
            raise ValueError("unknown verdict")
        counts["checkpoints"] += 1
        counts["unknown"] += obs.verdict == "UNKNOWN"
        supported = obs.has_rule and obs.verified and obs.verdict != "UNKNOWN"
        counts["covered"] += supported
        if not obs.has_rule:
            unruled.add(goal)
        if point.truth is True:
            eligible.add(goal)
        if obs.auto_wait:
            counts["waits"] += 1
            counts["verified_waits"] += point.can_advance is not None
            counts["wrong_wait"] += point.can_advance is True
        if obs.closed and goal not in closed:
            closed.add(goal)
            counts["closed"] += 1
            counts["wrong"] += point.truth is False
            counts["unknown_truth_closures"] += point.truth is None
            if not supported or obs.verdict != "MET":
                counts["unsupported"] += 1
            elif point.truth is True:
                recalled.add(goal)
        elif not obs.closed and goal in closed:
            closed.remove(goal)
            counts["reopened"] += 1
    counts.update(unruled=len(unruled), eligible=len(eligible), recalled=len(recalled))
    return counts


def _rates(counts):
    def ratio(name, total):
        return counts[name] / total if total else None

    return {
        "coverage": ratio("covered", counts["checkpoints"]),
        "wrong": ratio("wrong", counts["closed"] - counts["unknown_truth_closures"]),
        "unsupported": ratio("unsupported", counts["closed"]),
        "recall": ratio("recalled", counts["eligible"]),
        "wrong_wait": ratio("wrong_wait", counts["verified_waits"]),
    }


def score_progress(
    checkpoints: Sequence[Checkpoint], observations: Sequence[Observation]
) -> dict:
    """Require one assessment per frozen point, with exact duplicate delivery allowed."""
    cases = defaultdict(dict)
    for point, obs in zip(checkpoints, observations, strict=True):
        events = cases[point.case_id]
        key = (point.subtask_id, point.goal_revision, point.event_index)
        if events.setdefault(key, (point, obs)) != (point, obs):
            raise ValueError("conflicting checkpoint")
    total = _counts({})
    per_case = []
    for events in cases.values():
        counts = _counts(events)
        total.update(counts)
        per_case.append(_rates(counts))
    rates = _rates(total)
    macro = {}
    for name in rates:
        values = [r[name] for r in per_case if r[name] is not None]
        macro[name] = fmean(values) if values else None
    return {**total, "rates": rates, "macro": macro}
