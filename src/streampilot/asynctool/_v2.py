"""Frozen text rules for v2 history verification only. Never used in new runs."""

import json
import re
from dataclasses import dataclass

from .guard import _EVENTS, duplicate

_REPEAT_VERBS = {
    "send_message": "send|message|text",
    "comment": "comment",
    "post_tweet": "tweet|post",
    "place_order": "order|buy|sell",
    "create_ticket": "ticket|issue",
    "book_flight": "book|reserve",
    "make_transaction": "pay|transfer",
    "fund_account": "deposit|fund",
}


def _instructions(question: str) -> str:
    # Quoted message content is data, including imperative words like "twice".
    return re.sub(
        r"""(?<!\w)(['"`]).*?\1(?!\w)""", " ", question.lower(), flags=re.DOTALL
    )


def multiplicity(question: str, name: str) -> int:
    verbs = _REPEAT_VERBS.get(name)
    if not verbs:
        return 1
    for clause in re.split(r"[.!?;,]|\b(?:and|then)\b", _instructions(question)):
        if re.search(rf"\b(?:{verbs})\b", clause):
            match = re.search(r"\b(twice|thrice|(?:two|three|\d+) times)\b", clause)
            if match:
                count = match[1].split()[0]
                if count.isdigit():
                    return max(1, int(count))
                return 2 if count in {"twice", "two"} else 3
    return 1


@dataclass(frozen=True)
class Goal:
    """A literal instruction whose arguments and result can both be checked."""

    tool: str
    params: dict
    confirmation: dict


def _goal(clause: str) -> Goal | None:
    clause = re.sub(
        r"^(?:(?:please|then|can you|could you) )+", "", clause, flags=re.IGNORECASE
    )
    text = clause.lower()
    if re.fullmatch(r"start (?:the |my )?(?:car|engine)", text):
        return Goal(
            "startEngine", {"ignitionMode": "START"}, {"engineState": "running"}
        )
    if match := re.fullmatch(
        r"(?:turn|switch) (?:(on|off) (?:the )?headlights|(?:the )?headlights (on|off))",
        text,
    ):
        mode = match[1] or match[2]
        return Goal("setHeadlights", {"mode": mode}, {"headlightStatus": mode})
    if match := re.fullmatch(
        r"set (?:the )?(?:cabin )?(?:heat(?:er)?|temperature|climate(?: control)?) "
        r"to (?:heat at )?(\d{1,3})(?: degrees)?(?: celsius)?",
        text,
    ):
        params = {"temperature": int(match[1])}
        state = {"currentACTemperature": int(match[1])}
        if "heat" in text:
            params["mode"] = state["climateMode"] = "heat"
        return Goal("adjustClimateControl", params, state)
    if match := re.fullmatch(
        r"(?i)(?:start navigating|navigate|set (?:the )?(?:navigation|destination)) to "
        r"""(?:['"]([^'"]+)['"]|([\w ]+))""",
        clause,
    ):
        dest = match[1] or match[2]
        if match[2] and re.search(r"\b(and|then)\b", dest, re.IGNORECASE):
            return None
        return Goal(
            "set_navigation", {"destination": dest}, {"status": "Navigating to " + dest}
        )
    if re.fullmatch(r"(?:activate|engage) (?:the )?parking brake(?: fully)?", text):
        return Goal(
            "activateParkingBrake",
            {"mode": "engage"},
            {"parkingBrakeStatus": "engaged"},
        )
    if re.fullmatch(r"press (?:the )?brake pedal", text):
        return Goal("pressBrakePedal", {}, {"brakePedalStatus": "pressed"})
    if re.fullmatch(r"release (?:the )?(?:regular |main )?brake(?: pedal)?", text):
        return Goal("releaseBrakePedal", {}, {"brakePedalStatus": "released"})

    if re.fullmatch(r"comment on (?:this|the) tweet", text):
        return Goal("comment", {}, {"comment_status": "Comment added successfully"})
    if match := re.fullmatch(
        r"""(?i)(?:post|add) (?:a |the )?comment ['"]([^'"]+)['"] (?:to|on) tweet (\d+)""",
        clause,
    ):
        return Goal(
            "comment",
            {"comment_content": match[1], "tweet_id": int(match[2])},
            {"comment_status": "Comment added successfully"},
        )
    if match := re.fullmatch(r"""(?i)(unfollow|follow) [@'"]?(\w+)['"]?""", clause):
        verb = match[1].lower()
        return Goal(
            verb + "_user", {"username_to_" + verb: match[2]}, {verb + "_status": True}
        )
    if match := re.fullmatch(
        r"""(?i)send (?:a |the )?message to (\w+) (?:saying|with text) ['"]([^'"]+)['"]""",
        clause,
    ):
        return Goal(
            "send_message",
            {"receiver_id": match[1], "message": match[2]},
            {"sent_status": True},
        )
    if match := re.fullmatch(
        r"""(?i)(?:create|open) (?:a |the )?(?:new )?ticket titled ['"]([^'"]+)['"]""",
        clause,
    ):
        return Goal(
            "create_ticket", {"title": match[1]}, {"title": match[1], "status": "Open"}
        )
    if match := re.fullmatch(
        r"(?i)(buy|sell) (\d+) shares of (\w+) at \$?(\d+(?:\.\d+)?)", clause
    ):
        trade = {"price": float(match[4]), "amount": int(match[2])}
        return Goal(
            "place_order",
            {**trade, "order_type": match[1].title(), "symbol": match[3]},
            {**trade, "status": "Pending"},
        )
    return None


def targets(question: str) -> dict[str, Goal]:
    """Require full coverage. Do not close partial or repeated instructions."""
    text = question.strip().rstrip(".?!")
    text = re.sub(r"^it(?:'s| is) [\w ]+\.\s*", "", text, flags=re.IGNORECASE)
    if goal := _goal(text):
        return {goal.tool: goal}
    goals = {}
    for clause in re.split(
        r"\s*(?:,\s*(?:and )?|\band |\bthen |[.;]\s+)\s*", text, flags=re.IGNORECASE
    ):
        if not clause:
            continue
        goal = _goal(clause)
        if goal is None or goal.tool in goals:
            return {}
        goals[goal.tool] = goal
    return goals


def _matches(values: dict, expected: dict) -> bool:
    return all(
        key in values
        and values[key] == value
        and isinstance(values[key], bool) == isinstance(value, bool)
        for key, value in expected.items()
    )


def completion(
    goals: dict[str, Goal], calls: list[tuple[dict, str | None]]
) -> str | None:
    """A missing receipt is a pending submission, never a confirmed result."""
    if not goals:
        return None
    latest = {
        action["func_name"]: (action["params"], receipt) for action, receipt in calls
    }
    if not goals.keys() <= latest.keys():
        return None
    for name, goal in goals.items():
        params, receipt = latest[name]
        if not _matches(params, goal.params):
            return None
        if receipt is not None:
            try:
                state = json.loads(receipt)
            except ValueError:
                return None
            if not isinstance(state, dict) or not _matches(state, goal.confirmation):
                return None
    return "finishing" if any(r is None for _, r in calls) else "closed"


class ReplayV2:
    """Reconstruct legacy decisions and byte-identical prompts for saved v2 logs."""

    def __init__(self, text, ids):
        self.questions = dict(
            re.findall(
                r"\{id:'(\w+)',question:'(.*?)'\}(?=\{id:'|\s*$)", text, re.DOTALL
            )
        )
        self.goals = {key: targets(self.questions.get(key, "")) for key in ids}
        self.receipts = {}

    def duplicate(self, action, history):
        if action["func_name"] in _EVENTS:
            question = self.questions.get(action["id"], "")
            return history.count(action) >= multiplicity(question, action["func_name"])
        return duplicate(action, history)

    def statuses(self, tasks, steps, errors):
        state = {"closed": [], "finishing": []}
        for task, calls in tasks.items():
            status = completion(
                self.goals[task],
                [
                    (steps[k].params, self.receipts.get(k))
                    for k in calls
                    if k not in errors
                ],
            )
            if status:
                state[status].append(task)
        return state

    @staticmethod
    def add_guidance(lines, state):
        if state.get("closed"):
            lines.append("Completed, do not call again: " + ", ".join(state["closed"]))
        if state.get("finishing"):
            lines.append(
                "Final step submitted, do not call again unless it fails: "
                + ", ".join(state["finishing"])
            )
