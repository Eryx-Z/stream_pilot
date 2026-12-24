"""SWE-Shift agent loaded only in the pinned upstream Python environment."""

from collections.abc import Callable
from copy import deepcopy

from swe_shift.agents.reference import OpenAIReferenceAgent, OpenAIReferenceAgentFactory
from swe_shift.errors import AgentProtocolError

from streampilot.core.journal import digest

from .manifest import PILOT_ID
from .review import Review


class StreamPilotAgent(OpenAIReferenceAgent):
    name = PILOT_ID

    def __init__(self, reference: OpenAIReferenceAgent, audit: Callable[[dict], None]):
        super().__init__(
            reference.config,
            reference.task_prompt,
            history=reference.history,
            counters=reference.counters,
        )
        self._audit = audit

    def _complete(self, prompt: str) -> str:
        if self._advice.instruction:
            prompt += (
                "\n\n" + self._advice.instruction + "\nReturn exactly one JSON action."
            )
        return super()._complete(prompt)

    def next_action(self, observation: dict) -> dict:
        review = Review.replay(self.history, observation)
        self._advice = review.advice()
        entry = {
            "policy": self.name,
            "turn": self.usage["model_calls"] + 1,
            "ready": list(review.plan.ready),
            "bound": sorted(review.plan.bound),
            "invalidated": review.invalidated,
            "instruction": self._advice.instruction,
        }
        try:
            action = super().next_action(observation)
        except AgentProtocolError:
            # Retain the public change even when the first reply after it is
            # invalid. The controller records this same placeholder action.
            if self._advice.instruction:
                self.history.append(
                    {
                        "observation": deepcopy(observation),
                        "action": {"action": "invalid_model_output"},
                    }
                )
            self._audit({**entry, "decision": "invalid"})
            raise
        decision = "model"
        if action["action"] == "finish" and self._advice.read:
            # Replace only an unverified finish with the advertised read.
            # The controller sees this one action and charges this one turn.
            decision = "read_before_finish"
            entry["proposal"] = action
            action = self._advice.read
            self.history[-1]["action"] = action.copy()
        self._audit({**entry, "decision": decision, "action_sha256": digest(action)})
        return action

    def dump_state(self) -> dict:
        return {**super().dump_state(), "agent_type": self.name}


class StreamPilotFactory(OpenAIReferenceAgentFactory):
    def __init__(self, config, audit: Callable[[dict], None]):
        super().__init__(config)
        self._audit = audit

    def create(self, task_prompt: str) -> StreamPilotAgent:
        return StreamPilotAgent(super().create(task_prompt), self._audit)

    def from_state(self, state: dict) -> StreamPilotAgent:
        if state.get("agent_type") != PILOT_ID:
            raise AgentProtocolError("unexpected serialized agent policy")
        return StreamPilotAgent(super().from_state(state), self._audit)
