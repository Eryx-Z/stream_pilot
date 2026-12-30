"""Evidence scheduling when an external runner owns execution and the event log.

Adapters replay visible events into this in-memory plan. A step represents the
receipt for an operation, never a permit to execute it or proof of task success.
"""

from collections.abc import Iterable
from dataclasses import KW_ONLY, dataclass, field

from streampilot_benchmarks._json import digest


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
        self._nodes: dict[str, tuple[tuple[str, ...], str]] = {}
        self._bound: set[str] = set()
        self._pending: dict[str, Ticket] = {}

    def install(self, steps: Iterable[Step]) -> None:
        """Replace the plan in topological order, retaining unaffected work."""
        nodes = {}
        retained = set()
        for step in steps:
            name = step.node_id
            if not isinstance(name, str) or not name or name in nodes:
                raise ValueError("节点标识缺失或重复")
            deps = tuple(step.deps)
            if len(set(deps)) != len(deps) or not set(deps) <= nodes.keys():
                raise ValueError("依赖应互不重复且已在计划中列出")
            nodes[name] = deps, digest((step.read_set, step.params))
            if nodes[name] == self._nodes.get(name) and retained.issuperset(deps):
                retained.add(name)
        self._nodes = nodes
        self._bound.intersection_update(retained)
        for name in self._pending.keys() - retained:
            del self._pending[name]

    @property
    def ready(self) -> tuple[str, ...]:
        return tuple(
            name
            for name, (deps, _) in self._nodes.items()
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

    def accept(self, ticket: Ticket) -> bool:
        """Bind a visible result once. Late callbacks cannot consume a newer ticket."""
        name = ticket.node_id
        if ticket is not self._pending.get(name):
            return False
        self._bound.add(name)
        del self._pending[name]
        return True
