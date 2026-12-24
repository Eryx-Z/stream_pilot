"""Schedule from the chat visible to AsyncTool's model, one request per turn."""

import json
import math
import re
from collections import deque

from streampilot.core.journal import digest
from streampilot.planning.online import EvidencePlan, Step, Ticket

from .agent import (
    DONE,
    OPTIONS,
    GuardLimit,
    GuardStalled,
    OutputLimit,
    _unique,
    _validate,
)
from .guard import duplicate, failed

POLICY_VERSION = 3
STALL_AFTER = 3
POLICIES = ("baseline", "streampilot")


def policy_of(manifest: dict) -> str:
    # Original baseline shards predate the field. Controls never use a policy.
    value = manifest.get("policy", "baseline")
    if value not in POLICIES or ("policy" in manifest and manifest["mode"] != "model"):
        raise ValueError("AsyncTool 策略或运行模式无效")
    if "policy_version" in manifest and (
        value != "streampilot"
        or type(manifest["policy_version"]) is not int
        or manifest["policy_version"] not in (2, POLICY_VERSION)
    ):
        raise ValueError("不支持的 AsyncTool 策略版本")
    return value


def _invocation(action: dict) -> str:
    """Match the visible callback text produced by Calls and ExtractManager."""
    args = []
    for key, value in action["params"].items():
        if isinstance(value, str):
            value = json.dumps(value, ensure_ascii=False)
        args.append(f"{key}={value}")
    return f"{action['func_name']}({', '.join(args)})"


class StreamPilot:
    """One task's evidence plan. Only the upstream runner dispatches tools."""

    def __init__(
        self, model, *, version: int = POLICY_VERSION, max_turns: int = 26, on_skip=None
    ):
        if type(version) is not int or version not in (1, 2, POLICY_VERSION):
            raise ValueError("不支持的 AsyncTool 策略版本")
        self.max_turns = max_turns
        self.on_skip = on_skip
        self.skipped = 0
        self.version = version
        self.model = model
        self.plan = EvidencePlan()
        self.v2 = None
        self.tools: set[str] = set()
        self.tasks: dict[str, list[str]] = {}
        self.steps: dict[str, Step] = {}
        self.tickets: deque[Ticket] = deque()
        self.errors: set[str] = set()
        self.repeated: set[str] = set()
        self.turns: list[dict] = []

    def _install(self) -> None:
        # A task's next dependent step needs all outstanding calls for that ID.
        next_steps = [Step(key, deps=tuple(ids)) for key, ids in self.tasks.items()]
        self.plan.install([*self.steps.values(), *next_steps])

    def _observe(self, reply: str, feedback: str) -> None:
        # The runner only supplies a new user turn after a valid submission.
        action = json.loads(reply, object_pairs_hook=_unique)
        _validate(action)
        calls = self.tasks[action["id"]]
        node = f"call:{len(self.steps) + 1}"
        signature = digest(action)
        if any(digest(self.steps[k].params) == signature for k in calls):
            self.repeated.add(node)

        # The model can act on a pending task. Never pretend it had access to
        # that result, and keep a separate ticket even for identical calls.
        bound = self.plan.bound
        deps = tuple(k for k in calls if k in bound)
        self.steps[node] = Step(node, params=action, deps=deps)
        calls.append(node)
        self._install()
        self.tickets.append(self.plan.dispatch(node))
        self._receive(feedback)

    def _receive(self, feedback: str) -> None:
        for tool in json.loads("[" + feedback + "]", object_pairs_hook=_unique):
            if "id" not in tool:
                continue
            # The stock runner can return a wait and an older reply together.
            # Fixed delays preserve submission order, even for identical calls.
            if not self.tickets:
                raise ValueError("没有待处理调用却收到了工具回执")
            ticket = self.tickets.popleft()
            sent = self.steps[ticket.node_id].params
            if (
                tool["id"] != sent["id"]
                or tool["function name"] != _invocation(sent)
                or not self.plan.accept(ticket, tool["response"])
            ):
                raise ValueError("工具回执与待处理调用不匹配")
            if self.version != 1:
                if self.v2:
                    self.v2.receipts[ticket.node_id] = tool["response"]
                if failed(tool["response"]):
                    self.errors.add(ticket.node_id)
            elif re.match(
                r'^Error during execution:|^\s*\{\s*"error"\s*:', tool["response"]
            ):
                self.errors.add(ticket.node_id)

    def _schedule(self, blocked: dict | None = None) -> dict:
        # First start untouched tasks, then revisit the least recently served.
        last = {s.params["id"]: n for n, s in enumerate(self.steps.values(), 1)}
        ready = sorted(self.plan.ready, key=lambda task: last.get(task, 0))
        if blocked and not self.v2:
            ready.sort(key=lambda task: task == blocked["id"])
        pending, bound = self.plan.pending, self.plan.bound
        state = {}
        if self.v2:
            state = self.v2.statuses(self.tasks, self.steps, self.errors)
            ready = [task for task in ready if task not in state["closed"]]
        lines = ["[StreamPilot] Calls by task in submission order:"]
        for task, calls in self.tasks.items():
            history = []
            for key in calls:
                status = "pending" if key in pending else "returned"
                if key in self.errors:
                    status = "error"
                if key in self.repeated:
                    status += ", repeated"
                history.append(f"{self.steps[key].params['func_name']} ({status})")
            lines.append(f"{task}: {', '.join(history) or 'unstarted'}")
        if self.v2:
            self.v2.add_guidance(lines, state)
        lines.extend(self._instructions(ready, pending))
        return {
            **state,
            "ready": ready,
            "pending": [k for k in self.steps if k in pending],
            "bound": [k for k in self.steps if k in bound],
            "guidance": "\n".join(lines),
        }

    def _instructions(self, ready: list[str], pending: frozenset[str]) -> list[str]:
        lines = []
        if ready:
            lines.append("Prefer unfinished work in this order: " + ", ".join(ready))
        if pending:
            lines.append(
                "Only the next valid call releases the pending result. Advance an "
                "independent step. If all remaining work needs that result, use a "
                "relevant read-only check. If no step needs the final result, it "
                "may stay pending at completion. Never repeat a write to poll."
            )
        if self.version == POLICY_VERSION:
            lines.append(
                "Use each task's own results. Only perform remaining requested steps. "
                "Never change a write's target to poll. Retry only after explicit failure. "
                'Reply with one JSON call or {"content":"ALL COMPLETED"} once every required step is submitted.'
            )
        else:
            lines.append(
                "Check each task against its original request in order. Use that task's "
                "exact returned values, correct errors and skip completed steps. "
                "Do not repeat calls without a new reason. Reply with one JSON call. "
                'Use {"content":"ALL COMPLETED"} only after submitting every required step.'
            )
        return lines

    def request(self, messages: list[dict]) -> list[dict]:
        """Append this turn's schedule to a copy. Preserve the original chat."""
        if len(self.turns) >= self.max_turns:
            raise ValueError("超过模型轮数上限")
        veto = self.turns[-1].get("guard") if self.turns else None
        if veto and veto["decision"] != "skip":
            raise ValueError("提交检查已停止该任务")
        if (
            len(messages) != 2 * (len(self.turns) - self.skipped + 1)
            or messages[-1]["role"] != "user"
        ):
            raise ValueError("AsyncTool 推理消息顺序无效")
        latest = messages[-1]["content"]
        if not self.turns:
            ids = re.findall(r"\{id:'(\w+)',question:'", latest)
            self.tasks = {key: [] for key in ids}
            if not ids or len(ids) != len(self.tasks):
                raise ValueError("可见问题中缺少子任务 ID 或 ID 重复")
            if self.version != 1:
                # Only the public catalog is accessible here. An unknown
                # function must still reach the stock invalid-action path.
                _, _, catalog = (
                    messages[0].get("content", "").partition("can invoke.\n")
                )
                if catalog:
                    self.tools = {tool["name"] for tool in json.loads(catalog)}
                if self.version == 2:
                    from ._v2 import ReplayV2

                    self.v2 = ReplayV2(latest, ids)
            self._install()
        elif not veto:
            self._observe(messages[-2]["content"], latest)
        prior = json.loads(veto["proposal"]) if veto else None
        schedule = self._schedule(prior)
        if prior:
            schedule["guidance"] += (
                f"\nBlocked: {prior['id']} {prior['func_name']} was not sent. "
                f"No time advanced. Remaining decisions: {self.max_turns - len(self.turns)}. "
            )
            if self.v2:
                schedule["guidance"] += (
                    "Choose a different unfinished step. If every "
                    'required step has been submitted, reply {"content":"ALL COMPLETED"}.'
                )
            else:
                schedule["guidance"] += (
                    "If all requested steps have already been submitted, reply "
                    '{"content":"ALL COMPLETED"} even when the last call is pending. '
                    "Otherwise choose an independent required step. Never add a "
                    "write just to get a result or copy a step from another task."
                )
                if veto["streak"] == STALL_AFTER - 1:
                    schedule["guidance"] += " Another blocked call will stop this run."
        user = {**messages[-1], "content": latest + "\n\n" + schedule["guidance"]}
        request = [*messages[:-1], user]
        self.turns.append({**schedule, "messages_sha256": digest(request)})
        return request

    def inference(self, messages: list[dict]) -> dict:
        # A veto spends one of the existing model turns. It cannot advance
        # the upstream clock, mint a receipt or create a synthetic read.
        while True:
            result = self.model.inference(self.request(messages))
            reply = result["response"]
            effective = self.submit(reply)
            if effective is not None:
                return (
                    result if effective is reply else {**result, "response": effective}
                )
            self.turns[-1]["guard"]["usage"] = {
                k: result[k] for k in ("input_tokens", "output_tokens", "latency")
            }
            if self.on_skip:
                self.on_skip()

    def submit(self, reply: str) -> str | None:
        """Apply the same dispatch check live and when auditing recorded proposals."""
        if self.version == 1 or isinstance(reply, OutputLimit):
            return reply
        try:
            action = json.loads(reply, object_pairs_hook=_unique)
            _validate(action)
        except ValueError:
            return reply  # The stock adapter handles completion and malformed replies.
        reason = self.block_reason(action)
        if reason is None:
            return reply
        turn = self.turns[-1]
        guard = {"proposal": reply, "reason": reason}
        turn["guard"] = guard
        if self.v2 and len(turn["closed"]) + len(turn["finishing"]) == len(self.tasks):
            guard["decision"] = "stop"
            return json.dumps(DONE)
        if len(self.turns) == self.max_turns:
            guard["decision"] = "limit"
            return GuardLimit(reply)
        if self.version == POLICY_VERSION:
            # No dispatch means no new evidence, even if proposals alternate.
            previous = self.turns[-2].get("guard", {}) if len(self.turns) > 1 else {}
            guard["streak"] = previous.get("streak", 0) + 1
            if guard["streak"] >= STALL_AFTER:
                guard["decision"] = "stalled"
                return GuardStalled(reply)
        guard["decision"] = "skip"
        self.skipped += 1
        return None

    def block_reason(self, action: dict) -> str | None:
        """Read-only decision for both dispatch and saved-history diagnostics."""
        if (
            self.version == 1
            or action["id"] not in self.tasks
            or (self.tools and action["func_name"] not in self.tools)
        ):
            return None
        task = action["id"]
        turn = self.turns[-1]
        history = [
            self.steps[k].params for k in self.tasks[task] if k not in self.errors
        ]
        repeats = self.v2.duplicate if self.v2 else duplicate
        if repeats(action, history):
            pending = any(self.steps[k].params == action for k in self.plan.pending)
            return "pending_write" if pending else "repeated_write"
        if self.v2:
            if task in turn["closed"]:
                return "completed_task"
            if task in turn["finishing"]:
                return "final_pending"
        return None


def is_skip(entry: dict) -> bool:
    return entry.get("guard", {}).get("decision") == "skip"


def skipped_usage(entry: dict) -> dict:
    usage = entry["guard"].get("usage")
    if (
        not isinstance(usage, dict)
        or set(usage) != {"input_tokens", "output_tokens", "latency"}
        or any(
            type(usage[k]) is not int or usage[k] < 0
            for k in ("input_tokens", "output_tokens")
        )
        or usage["output_tokens"] > OPTIONS["max_tokens"]
        or type(usage["latency"]) not in (float, int)
        or not math.isfinite(usage["latency"])
        or usage["latency"] < 0
    ):
        raise ValueError("拦截轮次的模型用量无效")
    return usage


def verify_policy(
    simple: dict, policy: str, *, version: int = POLICY_VERSION, max_turns: int = 26
) -> None:
    """Rebuild all model requests, including vetoes with no new feedback."""
    log = simple["interaction_log"]
    if policy == "baseline":
        if "streampilot" in log:
            raise ValueError("基线轨迹含 StreamPilot 调度记录")
        return
    messages = log["inference_data"]
    entries = log.get("streampilot")
    if (
        not isinstance(entries, list)
        or not entries
        or not all(
            isinstance(t, dict) and isinstance(t.get("guard", {}), dict)
            for t in entries
        )
    ):
        raise ValueError("StreamPilot 调度记录与逐轮输入不符")
    pilot = StreamPilot(None, version=version, max_turns=max_turns)
    sent = 0
    for entry in entries:
        index = 2 * (sent + 1)
        if sent >= len(simple["result"]):
            raise ValueError("多余的调度记录")
        reply = simple["result"][sent]
        if index >= len(messages) or messages[index] != {
            "role": "assistant",
            "content": reply,
        }:
            raise ValueError("模型交互记录与回复不符")
        pilot.request(messages[:index])
        raw = entry.get("guard", {}).get("proposal", reply)
        if not isinstance(raw, str) or (is_skip(entry) and not raw.strip()):
            raise ValueError("模型提议无效")
        if (
            not is_skip(entry)
            and sent + 1 == len(simple["result"])
            and log.get("finish_reason") == "length"
        ):
            raw = OutputLimit(raw)
        effective = pilot.submit(raw)
        if effective is None and is_skip(entry):
            pilot.turns[-1]["guard"]["usage"] = skipped_usage(entry)
        elif effective == reply and not is_skip(entry):
            sent += 1
        else:
            raise ValueError(f"StreamPilot 逐轮提交与模型提议不符 {simple['id']}")
    if sent != len(simple["result"]) or digest(entries) != digest(pilot.turns):
        raise ValueError(f"StreamPilot 调度记录与逐轮输入不符 {simple['id']}")
