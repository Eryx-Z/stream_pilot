"""Fixed structured replies. A response is available only for matching user input."""

from collections.abc import Iterable
from copy import deepcopy

from streampilot.core.journal import digest
from streampilot.execution.semantic import (
    InvalidOutput,
    OfflineDeadlines,
    ProviderError,
    RecordedDeadline,
)
from streampilot.planning import ProposalError
from streampilot.planning.catalog import Catalog
from streampilot.planning.goals import goal
from streampilot.planning.intent import check_intent
from streampilot.planning.proposals import patch


def _script_goal(
    catalog: Catalog, prior: dict | None, step: dict, *, apply_patch: bool = False
) -> dict | None:
    """Compare targets after the same public intent normalization as compilation."""
    raw, removed = step.get("goal"), set()
    request = {"strategy": "replace"}
    if apply_patch:
        request = {"strategy": "patch", "changes": step.get("changes")}
        raw, removed = patch(prior, request["changes"], catalog, "$.changes")
    target = goal(raw, catalog, "$.goal")
    unresolved = {}
    check_intent(
        step.get("text"),
        prior,
        target,
        removed,
        catalog,
        request,
        "$.goal",
        unresolved,
    )
    return None if unresolved else target


class ReplayPlanner:
    provider = model = "fixture-replay"

    def __init__(self, steps: Iterable[dict] = ()):
        self._steps: list[dict] = []
        self._slice_source: tuple[str, Catalog] | None = None
        for step in steps:
            self.supply(step)

    @property
    def profile_id(self) -> str:
        return digest(self._steps)

    def revision_digest(self, revision: int) -> str:
        """Identify just this delivered proposal, never any future steps."""
        return digest(
            self._steps[revision - 1] if 0 < revision <= len(self._steps) else None
        )

    def from_publication(
        self, fixture: dict, goal_hash: str, text: str
    ) -> "ReplayPlanner":
        """Rebase only a scripted continuation of this exact published goal."""
        positions = [
            i for i, step in enumerate(self._steps) if step.get("text") == text
        ]
        if not positions:
            return ReplayPlanner()
        catalog = Catalog(fixture, grants=fixture.get("grants"))
        prior = None
        for index in range(1, positions[-1] + 1):
            try:
                prior = _script_goal(catalog, prior, self._steps[index - 1])
            except ProposalError:
                prior = None
                continue
            if (
                prior
                and self._steps[index].get("text") == text
                and digest(prior) == goal_hash
            ):
                return ReplayPlanner(self._steps[index:])
        if positions[0] == 0:
            # A sliced script lacks the preceding goal. Verify its patch against
            # the actual published snapshot before releasing either strategy.
            sliced = ReplayPlanner(self._steps)
            sliced._slice_source = goal_hash, catalog
            return sliced
        return ReplayPlanner()

    def _matches_slice(self, prior: dict | None) -> bool:
        if not self._slice_source:
            return True
        goal_hash, catalog = self._slice_source
        if not prior or digest(prior) != goal_hash:
            return False
        step = self._steps[0]
        try:
            target = _script_goal(catalog, prior, step)
            return bool(target) and target == _script_goal(
                catalog, prior, step, apply_patch=True
            )
        except ProposalError:
            return False

    def supply(self, step: dict) -> None:
        """Called only by the fixed-response driver as the corresponding text is delivered."""
        self._steps.append(
            {
                key: deepcopy(step[key])
                for key in ("text", "changes", "goal")
                if key in step
            }
        )

    async def propose(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> dict:
        base = {"schema_version": 1, "base_plan_version": snapshot["plan_version"]}
        strategy = snapshot["strategy"]
        key = "changes" if strategy == "patch" else "goal"
        proposals = []
        for revision in revisions:
            rev = revision["revision"]
            if (
                rev > len(self._steps)
                or self._steps[rev - 1]["text"] != revision["text"]
                or (rev == 1 and not self._matches_slice(snapshot.get("goal")))
            ):
                return {
                    **base,
                    "through_rev": snapshot["accepted_rev"],
                    "strategy": "clarify",
                    "question": "当前回放没有对应的指令，请确认原文或改用其他规划器。",
                }
            proposals.append(
                {
                    **base,
                    "through_rev": rev,
                    "strategy": strategy,
                    key: deepcopy(self._steps[rev - 1][key]),
                }
            )
        return {"proposals": proposals}


class RecordedPlanner(OfflineDeadlines):
    """Offline-only reconstruction from validated replies or public failure codes."""

    model = provider = "recorded-replay"

    def __init__(self, records: Iterable[dict]):
        self._records = deepcopy(list(records))
        self.profile_id = digest(self._records)
        self.routed = any("route" in row for row in self._records)
        self._next = 0

    @property
    def remaining(self) -> int:
        return len(self._records) - self._next

    def _match(self, snapshot: dict, revisions: list[dict], budget: dict) -> dict:
        if not self.remaining:
            raise ProviderError("REPLAY_MISMATCH")
        record = self._records[self._next]
        inputs = {"snapshot": snapshot, "revisions": revisions, "budget": budget}
        if digest({k: record.get(k) for k in inputs}) != digest(inputs):
            raise ProviderError("REPLAY_MISMATCH")
        return record

    def recorded_deadline(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> RecordedDeadline | None:
        if not self.remaining:
            return None
        record = self._records[self._next]
        reason = record.get("deadline_error")
        after = record.get("run_timeout_phase")
        if not reason and not after:
            return None
        self._match(snapshot, revisions, budget)
        if not reason:
            return RecordedDeadline(None, None, run_timeout_phase=after)
        if reason not in {"RUN_TIMEOUT", "MODEL_TIMEOUT"}:
            raise ProviderError("REPLAY_MISMATCH")
        if record["invoked_ns"] is None:
            # No provider received this input. Verify and consume the logical
            # attempt here, without calling even the simulated transport.
            self._next += 1
            return RecordedDeadline(reason, "entry", run_timeout_phase=after)
        return RecordedDeadline(
            reason,
            "pending" if record["returned_ns"] is None else "return",
            run_timeout_phase=after,
        )

    async def propose(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> dict | InvalidOutput:
        record = self._match(snapshot, revisions, budget)
        self._next += 1
        if record.get("error_code") == "DELIVERY_CANCELLED":
            return InvalidOutput("DELIVERY_CANCELLED", "$", "structured_ns" in record)
        if "proposal" in record:
            return deepcopy(record["proposal"])
        if errors := record.get("errors"):
            return InvalidOutput(
                errors[0]["code"], errors[0]["path"], "structured_ns" in record
            )
        if record.get("run_timeout_phase") in {
            "parse",
            "planner.completed",
            "planner.received",
            "validation",
        }:
            # The interrupted stage never yielded an approved proposal.
            return InvalidOutput("RUN_TIMEOUT", "$", "structured_ns" in record)
        raise ProviderError(record.get("error_code", "REPLAY_MISMATCH"))
