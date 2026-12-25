"""Evidence scheduling when an external runner owns execution and the event log.

Adapters replay visible events into this in-memory plan. A step represents the
receipt for an operation, never a permit to execute it or proof of task success.
"""

from collections.abc import Iterable
from dataclasses import KW_ONLY, dataclass, field

from streampilot._json import digest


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
    """A changed step invalidates its tickets and all dependent steps."""

    def __init__(self) -> None:
        self._nodes: dict[str, tuple[tuple[str, ...], str, str]] = {}
        self._bound: dict[str, str] = {}
        self._pending: dict[str, Ticket] = {}

    def install(self, steps: Iterable[Step]) -> dict[str, str]:
        """Replace the plan in topological order, retaining unaffected work."""
        nodes = {}
        changed = {}
        for step in steps:
            name = step.node_id
            if not isinstance(name, str) or not name or name in nodes:
                raise ValueError("节点标识缺失或重复")
            if (
                len(set(step.deps)) != len(step.deps)
                or not set(step.deps) <= nodes.keys()
            ):
                raise ValueError("依赖应互不重复且已在计划中列出")
            spec = step.deps, digest(step.read_set), digest(step.params)
            old = self._nodes.get(name)
            if old is None:
                changed[name] = "ADDED"
            elif old[0] != step.deps:
                changed[name] = "DEPENDENCY_CHANGED"
            elif old[1] != spec[1]:
                changed[name] = "RESOURCE_CHANGED"
            elif old != spec or any(dep in changed for dep in step.deps):
                changed[name] = "INPUT_CHANGED"
            nodes[name] = spec
        changed.update(dict.fromkeys(self._nodes.keys() - nodes.keys(), "REMOVED"))
        self._nodes = nodes
        for name in changed:
            self._bound.pop(name, None)
            self._pending.pop(name, None)
        return changed

    @property
    def ready(self) -> tuple[str, ...]:
        return tuple(
            name
            for name, (deps, _, _) in self._nodes.items()
            if name not in self._pending
            and name not in self._bound
            and all(dep in self._bound for dep in deps)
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
        ticket = Ticket(node_id)
        self._pending[node_id] = ticket
        return ticket

    def accept(self, ticket: Ticket, value: object) -> bool:
        """Bind a visible result once. Late callbacks cannot consume a newer ticket."""
        name = ticket.node_id
        if ticket is not self._pending.get(name):
            return False
        self._bound[name] = digest(value)
        del self._pending[name]
        return True
