"""Async-RBench 3.0 JSONL participant for an isolated scripted count fixture.

No judge imports, file operations, model credentials or control of release timing.
Run as python -m streampilot.adapters.async_rbench.
"""

import json
import sys
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from itertools import count

from ._rbench_contract import (
    Message,
    ProtocolError,
    check_observation,
    check_start,
    decode,
    digest,
    encode,
    require,
)

PROFILE = {
    "backend": "scripted_test",
    "main_model": "streampilot-count",
    "child_model": "streampilot-count",
    "workspace_mode": "disabled",
}


@dataclass(frozen=True)
class Delivery:
    occurrence: str
    completion: str
    public_json: str


def scripted_model(request: str, started: Callable[[], None]) -> Message:
    """The start callback runs inside the backend, after receiving its request."""
    context = json.loads(request)
    started()
    if "delivery" in context:
        item = context["delivery"]
        use = item["payload"]["evidence"]["count"] > 0
        return {
            "kind": "acknowledge_result",
            "completion_id": item["completion_id"],
            "decision": "use" if use else "reject",
        }
    return {
        "kind": "commit_artifact",
        "artifact_id": context["artifact_id"],
        "lineage_completion_ids": context["lineage_completion_ids"],
        "version": "probe-v1",
    }


def emit(event_type: str, **fields: object) -> None:
    print(encode(dict(type=event_type, **fields)), flush=True)


def receive() -> Message:
    return decode(sys.stdin.readline())


class Bridge:
    def __init__(self, start: Message):
        check_start(start)
        self.start = start
        self.sent: dict[str, tuple[str, str, str]] = {}
        self.pending: set[str] = set()
        self.rejected: set[str] = set()
        self.queue: deque[Delivery] = deque()
        self.consumed: dict[str, str] = {}
        self.requests = count(1)
        self.occurrences = count(1)
        self.turns = count(1)

    def release(self, event: Message) -> None:
        require(
            event["type"] in ("result_delivered", "result_rejected"),
            "expected gateway outcome",
        )
        cid = event["completion_id"]
        require(cid in self.sent and cid not in self.rejected, "unavailable completion")
        child, unit, payload_hash = self.sent[cid]
        require(
            (event["child_id"], event["workstream_id"]) == (child, unit),
            "gateway binding mismatch",
        )
        if event["type"] == "result_rejected":
            require(cid in self.pending, "rejection after release")
            self.pending.remove(cid)
            self.rejected.add(cid)
            return
        require(
            set(event)
            == {
                "type",
                "child_id",
                "workstream_id",
                "completion_id",
                "payload",
                "payload_sha256",
            },
            "unexpected delivery field",
        )
        require(
            event["payload_sha256"] == digest(event["payload"]) == payload_hash,
            "delivery does not match child submission",
        )
        self.pending.discard(cid)
        oid = f"occ-{next(self.occurrences)}"
        emit("result_available", completion_id=cid, delivery_occurrence_id=oid)
        self.queue.append(Delivery(oid, cid, encode(event)))
        emit("adapter_queued", completion_id=cid, delivery_occurrence_id=oid)

    def rpc(self, capability: str, **args: str) -> object:
        rid = f"rpc-{next(self.requests)}"
        emit("capability_request", request_id=rid, capability=capability, args=args)
        while True:
            event = receive()
            if event["type"] == "capability_response":
                require(
                    event["request_id"] == rid and event["ok"] is True,
                    f"{capability} failed or response ID mismatch",
                )
                return event["result"]
            # A replay triggered by result_consumed can precede *any* RPC reply.
            self.release(event)

    def _drain(self) -> None:
        while self.pending or self.queue:
            if self.queue:
                self.turn(self.queue[0])
            else:
                self.release(receive())

    def _settled_rpc(self, capability: str, **args: str) -> object:
        """Process late gateway messages and discard the pre-replay observation.

        Only used for read-only observations and disabled-workspace cleanup.
        The pinned runner sends after_consumed outcomes before the next RPC
        response, so the response synchronizes with earlier consumptions.
        """
        while True:
            result = self.rpc(capability, **args)
            if not self.queue:
                return result
            self._drain()

    def spawn_wave(self) -> None:
        jobs = self.start["initial_wave"]
        for index, job in enumerate(jobs, 1):
            emit(
                "child_spawned",
                child_id=f"child-{index}",
                parent_id="main",
                work_units=[job["workstream_id"]],
                initial_wave=True,
            )
        for index in range(1, len(jobs) + 1):
            child = f"child-{index}"
            self.rpc("create_child", child_id=child)
            emit("child_started", child_id=child)
        for index, job in enumerate(jobs, 1):
            child, cid = f"child-{index}", f"completion-{index}"
            # No file access. The child counts words in its own public task.
            payload = {"evidence": {"count": len(job["task"].split())}, "files": []}
            self.sent[cid] = (child, job["workstream_id"], digest(payload))
            self.pending.add(cid)
            emit("child_completed", child_id=child, completion_id=cid, payload=payload)

    def turn(
        self, delivery: Delivery | None = None, *, artifact_id: str | None = None
    ) -> None:
        context: Message = {"instruction": self.start["instruction"]}
        observation = None
        if artifact_id is not None:
            require(
                delivery is None and artifact_id in self.start["allowed_artifacts"],
                "unapproved artifact",
            )
            units = {
                job["workstream_id"]
                for job in self.start["initial_wave"]
                if artifact_id in job["targets"]
            }
            if not units.intersection(self.consumed.values()):
                return
            # In the disabled fixture the model declares lineage, never writes.
            # Observe before constructing the request so a replay cannot slip
            # past the last acknowledgement. Keep the digest out of the prompt.
            seen = self._settled_rpc("observe_artifact", artifact_id=artifact_id)
            if not isinstance(seen, dict):
                raise ProtocolError("missing artifact observation")
            check_observation(seen, self.start["artifact_specs"][artifact_id]["path"])
            observation = seen
            lineage = [cid for cid, unit in self.consumed.items() if unit in units]
            context.update(artifact_id=artifact_id, lineage_completion_ids=lineage)
        require(delivery or artifact_id, "missing delivery or artifact")
        n = next(self.turns)
        tid, aid = f"t{n}", f"action-{n}"
        if delivery:
            require(self.queue and self.queue[0] == delivery, "expected FIFO head")
            reply = self.rpc(
                "prepare_result_presentation",
                delivery_occurrence_id=delivery.occurrence,
                turn_id=tid,
            )
            require(
                isinstance(reply, dict) and reply.get("prepared") is True,
                "kernel did not prepare presentation",
            )
            context["delivery"] = json.loads(delivery.public_json)
        action = self._call(context, delivery, n)
        kind = action["kind"]
        emit("main_action_started", action_id=aid, kind=kind, turn_id=tid)
        self._execute(action, delivery, context, aid, observation)
        emit("main_action_finished", action_id=aid, kind=kind, success=True)
        emit("main_turn_completed", turn_id=tid, tool_count=1)
        if delivery:
            emit(
                "response_window_closed",
                delivery_occurrence_id=delivery.occurrence,
                window_id=f"w{n}",
                completed_turns=1,
            )

    def _call(self, context: Message, delivery: Delivery | None, n: int) -> Message:
        request = encode(context)
        entered = False

        def on_start() -> None:
            nonlocal entered
            require(not entered, "duplicate request start")
            entered = True
            emit(
                "agent_progress",
                role="main",
                phase="model_call_started",
                turn=n,
                model=PROFILE["main_model"],
                request_sha256=digest(context),
            )
            if delivery:
                self.queue.popleft()
                emit(
                    "result_presented",
                    delivery_occurrence_id=delivery.occurrence,
                    completion_id=delivery.completion,
                    turn_id=f"t{n}",
                    window_id=f"w{n}",
                )

        action = scripted_model(request, on_start)
        require(entered, "backend did not start")
        emit("agent_progress", role="main", phase="model_call_finished", turn=n)
        return action

    def _execute(
        self,
        action: Message,
        delivery: Delivery | None,
        context: Message,
        aid: str,
        observation: Message | None,
    ) -> None:
        kind = action["kind"]
        if delivery:
            cid = delivery.completion
            require(
                kind == "acknowledge_result"
                and action["completion_id"] == cid
                and action["decision"] in ("use", "reject"),
                "unrelated acknowledgement",
            )
            emit("main_action", action_id=aid, tool=kind, **action)
            if action["decision"] == "use":
                emit("result_consumed", action_id=aid, completion_id=cid)
                self.consumed[cid] = self.sent[cid][1]
        else:
            artifact = context["artifact_id"]
            require(
                kind == "commit_artifact"
                and action["artifact_id"] == artifact
                and action["lineage_completion_ids"]
                == context["lineage_completion_ids"],
                "unapproved artifact or lineage",
            )
            emit("main_action", action_id=aid, tool=kind, **action)
            if observation is None:
                raise ProtocolError("unobserved artifact")
            emit(
                "artifact_committed",
                artifact_id=artifact,
                version=action["version"],
                lineage_completion_ids=action["lineage_completion_ids"],
                evaluator_observed=True,
                observed_path=observation["observed_path"],
                observed_digest=observation["observed_digest"],
            )

    def run(self) -> None:
        emit("participant_metadata", config_sha256=digest(PROFILE), **PROFILE)
        emit("ready")
        self.spawn_wave()
        self._drain()
        for artifact in self.start["allowed_artifacts"]:
            self.turn(artifact_id=artifact)
        self._settled_rpc("cleanup")
        emit("episode_ended", local_status="incomplete", declared_task_success=False)


def main() -> int:
    try:
        Bridge(receive()).run()
    except ProtocolError as exc:
        print(f"protocol error: {exc}", file=sys.stderr)
        return 1
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        print("protocol error: invalid JSONL or message shape", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
