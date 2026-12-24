"""Evidence scheduling when an external runner owns execution and the event log.

Adapters replay visible events into this in-memory plan. A step represents the
receipt for an operation, never a permit to execute it or proof of task success.
"""

from collections.abc import Iterable
from copy import deepcopy
from dataclasses import KW_ONLY, dataclass, field

from streampilot.core import results
from streampilot.core.journal import digest

from ._stamp import stamp


@dataclass(frozen=True)
class Step:
    node_id: str
    _: KW_ONLY
    params: dict = field(default_factory=dict)
    deps: tuple[str, ...] = ()
    read_set: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, eq=False)
class Ticket:
    node_id: str


class EvidencePlan:
    """Reuse the planner's generation stamps and the coordinator's binding rule."""

    def __init__(self) -> None:
        self._nodes: dict[str, dict] = {}
        self._generations: dict[str, int] = {}
        self._bound: dict[str, dict] = {}
        self._pending: dict[str, tuple[Ticket, dict]] = {}

    def install(self, steps: Iterable[Step]) -> dict[str, str]:
        """Replace the plan in topological order, retaining unaffected work."""
        nodes = {}
        for step in steps:
            name = step.node_id
            if not isinstance(name, str) or not name or name in nodes:
                raise ValueError("节点标识缺失或重复")
            if (
                len(set(step.deps)) != len(step.deps)
                or not set(step.deps) <= nodes.keys()
            ):
                raise ValueError("依赖应互不重复且已在计划中列出")
            nodes[name] = {
                "node_id": name,
                "params": {"operation": deepcopy(step.params)},
                "deps": list(step.deps),
                "read_set": dict(step.read_set),
                "effect_class": "compute",
            }
        generations = self._generations.copy()
        changed = stamp(
            list(nodes.values()), list(self._nodes.values()), generations, set()
        )
        self._nodes, self._generations = nodes, generations
        for name in changed:
            self._bound.pop(name, None)
            self._pending.pop(name, None)
        return changed

    @property
    def ready(self) -> tuple[str, ...]:
        return tuple(
            name
            for name, node in self._nodes.items()
            if name not in self._pending
            and name not in self._bound
            and all(dep in self._bound for dep in node["deps"])
        )

    @property
    def pending(self) -> frozenset[str]:
        return frozenset(self._pending)

    @property
    def bound(self) -> frozenset[str]:
        return frozenset(self._bound)

    def dispatch(self, node_id: str) -> Ticket:
        if node_id not in self.ready:
            raise ValueError("节点尚不可调度")
        node = self._nodes[node_id]
        ticket = Ticket(node_id)
        envelope = {
            **{
                k: node[k]
                for k in ("node_id", "generation", "input_hash", "effect_class")
            },
            "resource_versions": node["read_set"],
            "inputs": {dep: self._bound[dep]["digest"] for dep in node["deps"]},
        }
        self._pending[node_id] = (ticket, envelope)
        return ticket

    def accept(self, ticket: Ticket, value: object) -> bool:
        """Bind a visible result once. Late callbacks cannot consume a newer ticket."""
        name = ticket.node_id
        sent = self._pending.get(name)
        if not sent or ticket is not sent[0]:
            return False
        if not results.matches(self._nodes[name], sent[1], self._bound):
            return False
        self._bound[name] = {"digest": digest(value)}
        del self._pending[name]
        return True
