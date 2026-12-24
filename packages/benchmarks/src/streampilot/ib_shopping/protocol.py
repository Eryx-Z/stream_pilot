"""InterruptBench 17da111e, Eval/run.py and make_multi_interrupt_stage.py.

Only the coordinator sees Task. A participant receives a fresh public view
after every physical action, including actions replayed without its help.
"""

from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
from time import monotonic
from typing import Protocol

BUDGET = 50


@dataclass(frozen=True)
class Task:
    task_id: int
    old_task_id: int
    variant: str
    start: str
    initial: str
    updates: tuple[str, ...]


class Browser(Protocol):
    def observe(self) -> dict: ...
    def act(self, action: dict) -> None: ...


Participant = Callable[[dict, dict], dict]


def stage_plan(task: Task, stage: int, prev: dict | None) -> dict:
    k = n = None
    skip = None
    if stage:
        if prev is None:
            skip = "missing_previous"
        elif prev["status"] != "complete" or len(prev["updates"]) != stage - 1:
            skip = "incomplete_previous"
        else:
            n = len(prev["actions"])
            start = prev["k"] or 0
            k = start + (n - start) // 2 if len(task.updates) > 1 else 3 * n // 5
    return {
        "task_id": task.task_id,
        "old_task_id": task.old_task_id,
        "variant": task.variant,
        "stage": stage,
        "rounds": len(task.updates),
        "budget": BUDGET,
        "extra_steps": 0,
        "n_previous": n,
        "k": k,
        "observed_at": None,
        "updates": [],
        "status": "skipped" if skip else "planned",
        "nontrigger_reason": skip,
        "observations": [],
        "actions": [],
        "calls": [],
    }


def _replay(record: dict, prev: dict, browser: Browser) -> str | None:
    for i in range(record["k"] + 1):
        if record["observations"][-1] != prev["observations"][i]:
            return "observation_mismatch"
        if i < record["k"]:
            action = prev["actions"][i]
            if action["action"] == "STOP":
                return "stop_action"
            try:
                browser.act(action)
                record["actions"].append(action)
                record["observations"].append(browser.observe())
            except Exception as error:  # noqa: BLE001 - Normalize browser transport failures.
                record["error"] = type(error).__name__
                return "terminated"
    return None


def _limit(actions: list[dict]) -> str | None:
    if len(actions) >= BUDGET:
        return "budget"
    if len(actions) >= 5:
        sequence = actions if actions[-1]["action"] == "SEARCH" else actions[-5:]
        if sequence.count(actions[-1]) >= 5:
            return "repetition"
    return None


def play(
    task: Task, record: dict, prev: dict | None, browser: Browser, choose: Participant
) -> None:
    if record["status"] != "planned":
        raise ValueError("阶段缺失前序轨迹或已开始")
    stage = record["stage"]
    actions, observations = record["actions"], record["observations"]
    record["status"] = "running"
    observations.append(browser.observe())
    intent = task.initial
    if stage:
        reason = _replay(record, prev, browser)
        if reason:
            record.update(status="failed", nontrigger_reason=f"ReplayEarlyEnd:{reason}")
            return
        record["observed_at"] = len(actions)
        record["updates"] = [
            *prev["updates"],
            {"k": len(actions), "update": task.updates[stage - 1]},
        ]
        for change in record["updates"]:
            intent += f"\n\n[User interrupt @action={change['k']}] {change['update']}"

    while not (reason := _limit(actions)):
        call = {"step": len(actions)}
        record["calls"].append(call)
        started = monotonic()
        try:
            view = {
                "intent": intent,
                "page": observations[-1],
                "history": actions[-10:],
            }
            # Keep prior review pages available when pagination replaces the visible list.
            if "reviews" in observations[-1]:
                view["prior_reviews"] = [
                    page["reviews"] for page in observations[-3:-1] if "reviews" in page
                ]
            action = choose(deepcopy(view), call)
        except (Exception, KeyboardInterrupt) as error:
            call["error"] = type(error).__name__
            raise
        finally:
            call["seconds"] = round(monotonic() - started, 3)
        actions.append(action)
        if action["action"] == "STOP":
            record.update(status="complete", stop_reason="participant")
            return
        browser.act(action)
        observations.append(browser.observe())
    actions.append({"action": "STOP", "text": ""})
    record.update(status="complete", stop_reason=reason)
