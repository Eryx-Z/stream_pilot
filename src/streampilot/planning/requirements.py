"""Compile structured constraint IDs against an adapter-owned catalog.

A goal contains all user constraints, including those with no known rule.
Only the trusted adapter supplies actions, dependencies and validator versions.
"""

from collections.abc import Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Goal:
    revision: int
    constraints: tuple[str, ...]


@dataclass(frozen=True)
class StepSpec:
    node_id: str
    action: str
    required_facts: tuple[str, ...]
    deps: tuple[str, ...] = ()
    generation: int = 1
    source: Literal[
        "registered_rule",
        "tool_contract",
        "validated_candidate",
        "model_claim",
        "unresolved",
    ] = "registered_rule"
    validator_version: str = "v1"
    selectors: tuple[str, ...] = ()
    capability: str | None = None
    required_values: tuple[str, ...] = ()
    params: tuple[tuple[str, str], ...] = ()
    read_set: tuple[tuple[str, str], ...] = ()
    coverage: Literal["complete", "coarse", "unknown"] = "complete"


@dataclass(frozen=True)
class Requirement:
    requirement_id: str
    goal_revision: int
    spec: StepSpec
    authorized: bool


@dataclass(frozen=True)
class Plan:
    goal: Goal
    steps: tuple[Requirement, ...]
    uncovered: tuple[str, ...]


def derive_requirements(
    goal: Goal, catalog: Mapping[str, StepSpec], capabilities: AbstractSet[str]
) -> Plan:
    """Return dependencies before consumers. Missing constraints stay visible."""
    steps: dict[str, Requirement] = {}
    missing: dict[str, None] = {}
    visiting = set()
    nodes = set()

    def visit(key):
        if key in steps or key in missing:
            return
        if key in visiting:
            raise ValueError("cyclic requirements")
        spec = catalog.get(key)
        if spec is None:
            missing[key] = None
            return
        if not key or not spec.node_id or spec.node_id in nodes:
            raise ValueError("duplicate or empty node identity")
        if len(set(spec.deps)) != len(spec.deps):
            raise ValueError("duplicate dependency")
        nodes.add(spec.node_id)
        visiting.add(key)
        for dep in spec.deps:
            visit(dep)
        visiting.remove(key)
        authorized = spec.capability is None or spec.capability in capabilities
        if spec.source == "tool_contract":
            authorized = authorized and bool(spec.capability)
        steps[key] = Requirement(key, goal.revision, spec, authorized)

    for key in goal.constraints:
        visit(key)
    return Plan(goal, tuple(steps.values()), tuple(missing))
