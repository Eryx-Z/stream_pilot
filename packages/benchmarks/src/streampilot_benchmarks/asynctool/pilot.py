"""A fixed public task graph, upstream clock and a fresh, kernel-gated SQLite inbox."""

import json
import random
from copy import deepcopy
from time import monotonic
from types import SimpleNamespace

from streampilot.core import Coordinator

from streampilot_benchmarks._json import digest, encode
from streampilot_benchmarks.execution.inbox import INBOX, Inbox, authorize
from streampilot_benchmarks.planning.progress import Receipt
from streampilot_benchmarks.planning.requirements import (
    Goal,
    StepSpec,
    derive_requirements,
)

from .agent import Calls, OutputLimit
from .extended import ExtendedRun
from .paired import ARMS
from .paired_score import score
from .paired_tasks import SYSTEM
from .wait import WaitPolicy


class _PilotPolicy(WaitPolicy):
    def _instructions(self, ready, pending):
        lines = [
            "Use each task's own results. Work on independent steps before waiting."
        ]
        if pending:
            lines.append("Never repeat a write to poll. Wait for its receipt.")
        return lines


class _Unguarded(_PilotPolicy):
    """Only the redundant proposal filter is off. The send contract stays active."""

    def block_reason(self, action):
        return None


class _PilotRun(ExtendedRun):
    arms = (*ARMS["E0"], *ExtendedRun.arms)

    def _make_policy(self):
        if self.arm == "E2-D":
            return super()._make_policy()
        if self.arm in ("E0-00", "E0-10"):
            return _Unguarded(max_turns=self.max_steps)
        return _PilotPolicy(max_turns=self.max_steps)

    def render_request(self):
        if self.arm not in ("E0-00", "E0-01"):
            return super().render_request()
        request = deepcopy(self.messages)
        if self._policy.turns and self._policy.turns[-1].get("guard"):
            request[-1]["content"] += "\nDuplicate blocked. No time advanced."
        return request


def _setup(tasks, system=SYSTEM):
    catalog, actions, questions = {}, {}, []
    for item in tasks:
        key, after = item["id"], item["after"]
        catalog[key] = StepSpec(
            key,
            "send_message",
            ("confirmed_effect",),
            source="tool_contract",
            capability=key,
            deps=(after,) if after else (),
        )
        params = {k: item[k] for k in ("receiver_id", "message")}
        actions[key] = {"id": key, "func_name": "send_message", "params": params}
        condition = f"Only after {after} returns success, " if after else ""
        question = item.get("question") or (
            condition
            + f'send "{item["message"]}" to receiver_id "{item["receiver_id"]}".'
        )
        questions.append(f"{{id:'{key}',question:'{question}'}}")
    plan = derive_requirements(Goal(1, tuple(catalog)), catalog, set(catalog))
    messages = [
        {"role": "system", "content": system},
        {"role": "user", "content": "\n".join(questions)},
    ]
    return plan, actions, messages


class _Executor:
    def __init__(self, coordinator, box, actions, manifest_id):
        self.c, self.box, self.actions, self.manifest_id = (
            coordinator,
            box,
            actions,
            manifest_id,
        )
        self.executed = []
        for action in actions.values():
            box.seed(action["params"]["receiver_id"], [])

    def execute_func(self, task, functions):
        # Only a released, typed ticket reaches this point. No model text is evaluated.
        action = self.actions[task]
        target = action["params"]["receiver_id"]
        run = authorize(
            self.c,
            self.box,
            digest(action),
            task,
            target=target,
            config_hash=self.manifest_id,
        )
        sent = self.c.dispatch(
            self.c.claim_write(run, ttl_ns=5_000_000_000), self.box.send
        )
        if sent["type"] != "write.sent":
            raise ValueError("unapproved kernel delivery")
        check = self.c.reconcile(run, sent["operation_id"], self.box)
        if check.get("receipt_state") != "APPLIED":
            raise ValueError("unconfirmed simulated write")
        self.executed.append(
            {
                "id": task,
                "attempt_id": sent["attempt_id"],
                "server_commit_id": check["server_commit_id"],
            }
        )
        return [encode({"sent_status": True, "receiver_id": target})]

    def verify(self, ticket, response):
        expected = self.actions[ticket.node_id]["params"]["receiver_id"]
        ok = encode(json.loads(response)) == encode(
            {"sent_status": True, "receiver_id": expected}
        )
        return Receipt(ticket, (("confirmed_effect", ok),))


def _inputs(m, name, arm):
    if arm not in m["arms"]:
        raise ValueError("arm is outside the frozen design")
    system = m["system_prompts"][arm] if m["version"] == 2 else SYSTEM
    return _setup(m["tasks"][name], system)


def initial_request(m, name, arm):
    """The empty clock needs no upstream dependency or live service to render."""
    plan, actions, messages = _inputs(m, name, arm)
    return _PilotRun(
        arm,
        messages,
        SimpleNamespace(tools={"send_message"}),
        SimpleNamespace(pending=None, sent=()),
        plan,
        actions,
        None,
        max_steps=m["budget"],
    ).render_request()


def trial(m, name, arm, root, infer, manager, clock_type):
    random.seed(m["seed"])
    tasks = m["tasks"][name]
    plan, actions, messages = _inputs(m, name, arm)
    root.mkdir()
    with (
        Coordinator(root, contracts=(INBOX,)) as coordinator,
        Inbox(root / "service.db") as box,
    ):
        pool = _Executor(coordinator, box, actions, m["manifest_id"])
        clock = clock_type(pool, tagged=True)
        run = _PilotRun(
            arm,
            messages,
            Calls(manager, [list(actions.values())]),
            clock,
            plan,
            actions,
            pool.verify,
            max_steps=m["budget"],
        )
        requests = []

        def request(index, messages):
            row = {"step": index + 1, "request": digest(messages)}
            requests.append(row)
            result = infer(messages)
            row.update(result, limited=isinstance(result["response"], OutputLimit))
            return result

        started = monotonic()
        while not run.stop:
            run.step(request)
        elapsed = monotonic() - started
        result = run.archive()
        if m["version"] == 1:
            # Preserve the decision label in the published v1 trace format only.
            for event in run.trace:
                if event["decision"] == "IDLE":
                    event["decision"] = "WAIT"
        if result["model_requests"] != len(requests):
            raise ValueError("provider count mismatch")
        result.update(
            task=name,
            trace=run.trace,
            requests=requests,
            latency=elapsed,
            executions=pool.executed,
            commits=box.commits(),
            deliveries=box.deliveries(),
        )
    return {**result, **score(tasks, result)}


def evaluate(path, root):
    import sys

    from streampilot_benchmarks.benchmarks import ROOT, verify_source

    from .agent import Local
    from .clock import Clock
    from .paired import assignments, load, save

    m = load(path)
    source = (ROOT / "asynctool").resolve()
    verify_source("asynctool", source)
    sys.path.insert(0, str(source / "AsyncTool"))
    from extractManager import ExtractManager

    model = Local(m["model"], m["base_url"], m["timeout_s"])
    root.mkdir(parents=True)
    save(root / "manifest.json", m)
    rows = [{**a, "status": "not_run"} for a in assignments(m)]

    def checkpoint():
        tmp = root / "index.tmp"
        save(tmp, {"manifest_id": m["manifest_id"], "rows": rows})
        tmp.replace(root / "index.json")

    checkpoint()
    for i, entry in enumerate(rows):
        name, arm = entry["task"], entry["arm"]
        entry["status"] = "running"
        checkpoint()
        try:
            row = trial(
                m, name, arm, root / str(i), model.inference, ExtractManager(), Clock
            )
            row.update(repeat=entry["repeat"], manifest_id=m["manifest_id"])
            save(root / str(i) / "result.json", row)
            entry.update(status="complete", sha256=digest(row))
        except (ValueError, RuntimeError, OSError, KeyError, TypeError) as e:
            entry.update(status="error", error=str(e))
            checkpoint()
            print(f"配对实验中断 {name} {arm} {e}", file=sys.stderr)
            return 2
        checkpoint()
        print(
            i + 1,
            len(rows),
            name,
            arm,
            entry["repeat"],
            row["stop"],
            row["model_requests"],
            row["auto_waits"],
            flush=True,
        )
    return 0


if __name__ == "__main__":
    import sys
    from pathlib import Path

    raise SystemExit(evaluate(Path(sys.argv[1]), Path(sys.argv[2])))
