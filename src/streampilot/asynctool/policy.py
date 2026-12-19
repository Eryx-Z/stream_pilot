"""Schedule from the chat visible to AsyncTool's model, one request per turn."""

import json
import re
from collections import deque

from streampilot.core.journal import digest
from streampilot.planning.online import EvidencePlan, Step, Ticket

from .agent import _unique, _validate

POLICIES = ("baseline", "streampilot")


def policy_of(manifest: dict) -> str:
    # Original baseline shards predate the field. Controls never use a policy.
    value = manifest.get("policy", "baseline")
    if value not in POLICIES or ("policy" in manifest and manifest["mode"] != "model"):
        raise ValueError("AsyncTool 策略或运行模式无效")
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

    def __init__(self, model):
        self.model = model
        self.plan = EvidencePlan()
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
            if re.match(
                r'^Error during execution:|^\s*\{\s*"error"\s*:', tool["response"]
            ):
                self.errors.add(ticket.node_id)

    def _schedule(self) -> dict:
        # First start untouched tasks, then revisit the least recently served.
        last = {s.params["id"]: n for n, s in enumerate(self.steps.values(), 1)}
        ready = sorted(self.plan.ready, key=lambda task: last.get(task, 0))
        pending, bound = self.plan.pending, self.plan.bound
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
        if ready:
            lines.append("Prefer unfinished work in this order: " + ", ".join(ready))
        if pending:
            lines.append(
                "Only the next valid call releases the pending result. Advance an "
                "independent step. If all remaining work needs that result, use a "
                "relevant read-only check. If no step needs the final result, it "
                "may stay pending at completion. Never repeat a write to poll."
            )
        lines.append(
            "Check each task against its original request in order. Use that task's "
            "exact returned values, correct errors and skip completed steps. "
            "Do not repeat calls without a new reason. Reply with one JSON call. "
            'Use {"content":"ALL COMPLETED"} only after submitting every required step.'
        )
        return {
            "ready": ready,
            "pending": [k for k in self.steps if k in pending],
            "bound": [k for k in self.steps if k in bound],
            "guidance": "\n".join(lines),
        }

    def request(self, messages: list[dict]) -> list[dict]:
        """Append this turn's schedule to a copy. Preserve the original chat."""
        if len(messages) != 2 * (len(self.turns) + 1) or messages[-1]["role"] != "user":
            raise ValueError("AsyncTool 推理消息顺序无效")
        latest = messages[-1]["content"]
        if not self.turns:
            ids = re.findall(r"\{id:'(\w+)',question:'", latest)
            self.tasks = {key: [] for key in ids}
            if not ids or len(ids) != len(self.tasks):
                raise ValueError("可见问题中缺少子任务 ID 或 ID 重复")
            self._install()
        else:
            self._observe(messages[-2]["content"], latest)
        schedule = self._schedule()
        user = {**messages[-1], "content": latest + "\n\n" + schedule["guidance"]}
        request = [*messages[:-1], user]
        self.turns.append({**schedule, "messages_sha256": digest(request)})
        return request

    def inference(self, messages: list[dict]) -> dict:
        return self.model.inference(self.request(messages))


def verify_policy(simple: dict, policy: str) -> None:
    """Rebuild the actual model inputs, including any original random results."""
    log = simple["interaction_log"]
    if policy == "baseline":
        if "streampilot" in log:
            raise ValueError("基线轨迹含 StreamPilot 调度记录")
        return
    messages = log["inference_data"]
    pilot = StreamPilot(None)
    for turn, reply in enumerate(simple["result"], 1):
        index = 2 * turn
        if index >= len(messages) or messages[index] != {
            "role": "assistant",
            "content": reply,
        }:
            raise ValueError("模型交互记录与回复不符")
        pilot.request(messages[:index])
    if not pilot.turns or digest(log.get("streampilot")) != digest(pilot.turns):
        raise ValueError(f"StreamPilot 调度记录与逐轮输入不符 {simple['id']}")
