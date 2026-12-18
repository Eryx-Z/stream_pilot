"""Offline audit of complete synthetic kernel traces. Never feed these to a participant."""

import sys
from collections import deque
from collections.abc import Iterable
from itertools import chain

from ._rbench_contract import (
    Message,
    ProtocolError,
    check_observation,
    check_start,
    decode,
    digest,
    encode,
    identifier,
    ids,
    require,
)

_STAMP = {"source", "seq", "episode_id", "elapsed_ms"}
_PRODUCERS = {
    "episode_started": "kernel",
    "presentation_prepared": "kernel",
    "result_delivered": "gateway",
    "result_rejected": "gateway",
}


class Deliveries:
    """Track the gateway, the FIFO head and its one active response window."""

    def __init__(self, start: Message):
        self.units = set(start["allowed_work_units"])
        self.children: dict[str, str] = {}
        self.started: set[str] = set()
        self.submissions: dict[str, tuple[str, str]] = {}
        self.rejected: set[str] = set()
        self.released: dict[str, Message] = {}
        self.available: dict[str, str] = {}
        self.waiting: deque[str] = deque()
        self.queue: deque[str] = deque()
        self.unqueued: str | None = None
        self.prepared: str | None = None
        self.window: tuple[str, str, int] | None = None
        self.seen: set[str] = set()
        self.presentations = 0

    def bind(self, event: Message) -> None:
        child = event["child_id"]
        require(identifier(child), "missing child")
        if event["type"] == "child_spawned":
            units = ids(event["work_units"])
            require(
                event["parent_id"] == "main"
                and len(units) == 1
                and units <= self.units,
                "unapproved workstream",
            )
            unit = units.pop()
            require(
                child not in self.children and unit not in self.children.values(),
                "duplicate child",
            )
            self.children[child] = unit
        elif event["type"] == "child_started":
            require(
                child in self.children and child not in self.started,
                "unknown or duplicate start",
            )
            self.started.add(child)
        else:
            cid = event["completion_id"]
            require(
                child in self.started
                and identifier(cid)
                and cid not in self.submissions
                and all(child != previous for previous, _ in self.submissions.values()),
                "unknown child or invalid completion",
            )
            self.submissions[cid] = (child, digest(event["payload"]))

    def outcome(self, event: Message) -> None:
        cid = event["completion_id"]
        require(
            cid in self.submissions and cid not in self.rejected,
            "unknown or rejected completion",
        )
        child, payload = self.submissions[cid]
        require(
            child == event["child_id"]
            and self.children[child] == event["workstream_id"],
            "gateway changed child or workstream",
        )
        if event["type"] == "result_rejected":
            require(cid not in self.released, "rejection after delivery")
            self.rejected.add(cid)
            return
        require(
            digest(event["payload"]) == event["payload_sha256"] == payload,
            "delivery payload changed",
        )
        self.released[cid] = {k: v for k, v in event.items() if k not in _STAMP}
        self.waiting.append(cid)

    def advance(
        self,
        event: Message,
        turn: int,
        phase: str,
        request_hash: str | None,
        instruction: str,
    ) -> None:
        oid = event["delivery_occurrence_id"]
        require(identifier(oid), "missing occurrence")
        cid = event.get("completion_id")
        match event["type"]:
            case "result_available":
                require(
                    oid not in self.available
                    and self.unqueued is None
                    and self.waiting
                    and self.waiting[0] == cid,
                    "duplicate occurrence or missing gateway release",
                )
                self.available[oid] = self.waiting.popleft()
                self.unqueued = oid
            case "adapter_queued":
                require(
                    self.unqueued == oid and self.available[oid] == cid,
                    "queue binding mismatch",
                )
                self.queue.append(oid)
                self.unqueued = None
            case "presentation_prepared":
                require(
                    self.queue
                    and self.queue[0] == oid
                    and self.prepared is None
                    and self.window is None
                    and phase == "idle"
                    and event["turn_id"] == f"t{turn + 1}"
                    and ("completion_id" not in event or cid == self.available[oid]),
                    "unauthorized, late or out-of-order preparation",
                )
                self.prepared = oid
            case "result_presented":
                require(
                    phase == "calling"
                    and self.prepared == oid
                    and self.available[oid] == cid
                    and event["turn_id"] == f"t{turn}"
                    and event["window_id"] == f"w{turn}",
                    "presentation outside prepared main request",
                )
                if request_hash is not None:
                    expected = {
                        "instruction": instruction,
                        "delivery": self.released[cid],
                    }
                    require(
                        request_hash == digest(expected),
                        "request does not carry released item",
                    )
                self.queue.popleft()
                self.prepared = None
                self.seen.add(cid)
                self.presentations += 1
                self.window = (event["window_id"], oid, turn)
            case "response_window_closed":
                require(
                    self.window is not None
                    and self.window[:2] == (event["window_id"], oid),
                    "unknown window or occurrence",
                )
                responses = turn - self.window[2] + 1
                require(
                    type(event["completed_turns"]) is int
                    and 1 <= responses == event["completed_turns"] <= 4
                    and (phase == "idle" or (responses == 4 and phase == "acting")),
                    "window closed before response",
                )
                self.window = None


class Actions:
    """Check that acknowledgement, consumption and observed use are separate facts."""

    def __init__(self, start: Message):
        self.artifacts = start["artifact_specs"]
        self.instruction = start["instruction"]
        self.consumed: set[str] = set()
        self.started: set[str] = set()
        self.active: tuple[str, str] | None = None
        self.action: Message | None = None
        self.observed = False
        self.commits = self.tools = 0

    def begin(self, event: Message) -> None:
        aid = event["action_id"]
        require(
            not self.active and identifier(aid) and aid not in self.started,
            "invalid action start",
        )
        self.started.add(aid)
        self.active = (aid, event["kind"])
        self.observed = False

    def declare(
        self, event: Message, deliveries: Deliveries, request_hash: str | None
    ) -> None:
        kind = event["kind"]
        require(
            self.active == (event["action_id"], kind)
            and not self.action
            and event["tool"] == kind,
            "unmatched action",
        )
        self.action = event
        if kind == "acknowledge_result":
            cid = event["completion_id"]
            require(
                cid in deliveries.seen and event["decision"] in {"use", "reject"},
                "acknowledging unseen result or invalid decision",
            )
            if request_hash:
                window = deliveries.window
                require(
                    window and deliveries.available[window[1]] == cid,
                    "acknowledging unrelated result",
                )
        elif kind == "commit_artifact":
            require(
                ids(event["lineage_completion_ids"]) <= self.consumed,
                "unconsumed action lineage",
            )
            require(event["artifact_id"] in self.artifacts, "unassigned artifact")
            if request_hash:
                expected = {
                    "instruction": self.instruction,
                    "artifact_id": event["artifact_id"],
                    "lineage_completion_ids": event["lineage_completion_ids"],
                }
                require(request_hash == digest(expected), "inconsistent commit request")
        elif kind == "verify_current_state":
            require(
                ids(event["lineage_completion_ids"]) <= self.consumed,
                "unconsumed verification",
            )
            require(
                ids(event["artifact_ids"]) <= self.artifacts.keys(),
                "unassigned verification",
            )
        else:
            require(kind in {"wait_for_results", "finish"}, "unsupported main action")

    def observe(self, event: Message) -> None:
        action = self.action
        require(action and not self.observed, "unmatched or duplicate action effect")
        if event["type"] == "result_consumed":
            require(
                action["kind"] == "acknowledge_result"
                and action["decision"] == "use"
                and event["action_id"] == action["action_id"]
                and event["completion_id"] == action["completion_id"],
                "missing explicit acceptance",
            )
            self.consumed.add(event["completion_id"])
        else:
            require(
                ids(event["lineage_completion_ids"]) <= self.consumed,
                "unconsumed artifact lineage",
            )
            require(
                action["kind"] == "commit_artifact"
                and event["evaluator_observed"] is True
                and all(
                    action[k] == event[k]
                    for k in ("artifact_id", "lineage_completion_ids", "version")
                ),
                "unrelated artifact observation",
            )
            check_observation(event, self.artifacts[event["artifact_id"]]["path"])
            self.commits += 1
        self.observed = True

    def finish(self, event: Message) -> None:
        require(
            self.active == (event["action_id"], event["kind"]) and self.action,
            "unmatched action finish",
        )
        if event["kind"] == "commit_artifact" or (
            event["kind"] == "acknowledge_result" and self.action["decision"] == "use"
        ):
            require(
                self.observed and event["success"] is True,
                "missing consumption or artifact",
            )
        self.active = self.action = None
        self.tools += 1


def replay(events: Iterable[Message]) -> dict[str, int]:
    iterator = iter(events)
    start = next(iterator, None)
    require(start is not None, "empty trace")
    check_start({k: v for k, v in start.items() if k not in _STAMP - {"episode_id"}})
    deliveries = Deliveries(start)
    actions = Actions(start)
    turn = 0
    phase = "idle"
    request_hash = None
    ended = ready = scripted = False
    model = None
    last_ms = 0
    for index, e in enumerate(chain([start], iterator), 1):
        kind = e["type"]
        require(
            not ended
            and type(e["seq"]) is int
            and e["seq"] == index
            and e["episode_id"] == start["episode_id"],
            "sequence or episode mismatch",
        )
        require(
            e["source"] == _PRODUCERS.get(kind, "adapter"), "invalid event producer"
        )
        last = e.get("elapsed_ms", last_ms)
        require(type(last) in (int, float) and last >= last_ms, "nonmonotonic time")
        last_ms = last
        if index > 3:
            require(ready, "missing ready")
        match kind:
            case "episode_started":
                require(index == 1, "duplicate episode")
            case "participant_metadata":
                require(
                    index == 2
                    and e["workspace_mode"] == "disabled"
                    and e["backend"] == "scripted_test",
                    "unexpected participant metadata",
                )
                model = e["main_model"]
                scripted = model == "streampilot-count"
            case "ready":
                require(
                    index == 3 and identifier(model),
                    "ready without participant metadata",
                )
                ready = True
            case "child_spawned" | "child_started" | "child_completed":
                deliveries.bind(e)
            case "result_delivered" | "result_rejected":
                deliveries.outcome(e)
            case (
                "result_available"
                | "adapter_queued"
                | "presentation_prepared"
                | "result_presented"
                | "response_window_closed"
            ):
                deliveries.advance(e, turn, phase, request_hash, start["instruction"])
            case "agent_progress" if e["role"] == "main":
                require(type(e["turn"]) is int, "invalid turn ordinal")
                if e["phase"] == "model_call_started":
                    require(
                        phase == "idle"
                        and e["turn"] == turn + 1
                        and e["model"] == model,
                        "overlap or wrong main turn",
                    )
                    turn += 1
                    phase = "calling"
                    request_hash = e.get("request_sha256")
                    require(
                        not scripted or identifier(request_hash),
                        "missing request digest",
                    )
                else:
                    require(
                        phase == "calling"
                        and e["turn"] == turn
                        and e["phase"] == "model_call_finished"
                        and deliveries.prepared is None,
                        "unmatched main call or missing presentation",
                    )
                    phase = "acting"
            case "main_action_started":
                require(
                    phase == "acting" and e["turn_id"] == f"t{turn}",
                    "action outside returned turn",
                )
                actions.begin(e)
            case "main_action":
                actions.declare(e, deliveries, request_hash if scripted else None)
            case "result_consumed" | "artifact_committed":
                actions.observe(e)
            case "main_action_finished":
                actions.finish(e)
            case "main_turn_completed":
                require(
                    phase == "acting"
                    and not actions.active
                    and e["turn_id"] == f"t{turn}"
                    and type(e["tool_count"]) is int
                    and e["tool_count"] == actions.tools,
                    "unfinished main action or wrong turn",
                )
                phase, actions.tools = "idle", 0
            case "episode_ended":
                ended = True
            case (
                "child_progress_checkpoint"
                | "agent_progress"
                | "finish_invoked"
                | "token_usage_snapshot"
                | "participant_runtime_metadata"
            ):
                pass
            case _:
                raise ProtocolError("unexpected event in synthetic trace")
    require(
        ready
        and ended
        and phase == "idle"
        and not deliveries.window
        and not deliveries.queue
        and not deliveries.unqueued
        and not deliveries.waiting
        and set(deliveries.children.values()) == deliveries.units
        and len(deliveries.submissions) == len(deliveries.units)
        and deliveries.submissions.keys()
        == deliveries.released.keys() | deliveries.rejected,
        "incomplete episode, delivery or window",
    )
    return {
        "presentations": deliveries.presentations,
        "consumed": len(actions.consumed),
        "artifacts": actions.commits,
    }


def main() -> int:
    try:
        print(encode(replay(decode(line) for line in sys.stdin)))
    except ProtocolError as exc:
        print(f"protocol error: {exc}", file=sys.stderr)
        return 1
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        print("protocol error: invalid JSONL or trace shape", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
