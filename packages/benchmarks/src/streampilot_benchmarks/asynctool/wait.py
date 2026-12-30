"""Opt-in, single-tick AsyncTool extension. WAIT never enters the tool catalog."""

import json

from .agent import OutputLimit, _unique
from .policy import StreamPilot

WAIT = '{"content":"WAIT"}'


class WaitPolicy(StreamPilot):
    """Use request/submit with an executor that supports a receipt-only tick."""

    def __init__(self, *, recommend=False, recover=False, max_turns=26):
        super().__init__(None, max_turns=max_turns)
        self.recommend = recommend
        self.recover = recover

    def _instructions(self, ready, pending):
        lines = super()._instructions(ready if self.recommend else [], frozenset())
        if pending:
            lines.append(
                "Pending calls are already submitted. Continue independent work first. "
                f"If you need a pending result to proceed, reply {WAIT} instead "
                "of calling a tool. Never repeat a write to poll."
            )
        return lines

    def submit(self, reply):
        if self.plan.pending and not isinstance(reply, OutputLimit):
            try:
                action = json.loads(reply, object_pairs_hook=_unique)
            except ValueError:
                return super().submit(reply)
            if action == {"content": "WAIT"}:
                self.turns[-1]["wait"] = "requested"
                return WAIT
            if (
                self.recover
                and any(self.steps[k].params == action for k in self.plan.pending)
                and self.block_reason(action) == "pending_write"
            ):
                self.turns[-1]["wait"] = "recovered"
                return WAIT
        return super().submit(reply)

    def _observe(self, reply, feedback):
        if "wait" not in self.turns[-1]:
            return super()._observe(reply, feedback)
        if reply != WAIT or len(self.plan.pending) != 1:
            raise ValueError("等待动作与在途记录不一致")
        self._receive(feedback)
        if self.plan.pending:
            raise ValueError("等待未取回在途结果")
