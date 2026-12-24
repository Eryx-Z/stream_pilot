"""Check derived values at adoption and on every cache binding, before publication."""

from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from typing import NamedTuple

from ._answers import Answer
from ._evidence import Provenance, digest, same


class Target(NamedTuple):
    value: dict
    sources: dict
    deps: list[str]
    params: dict


def _targets(fixture: dict, answer: Answer, reports: dict) -> dict[str, Target]:
    """Translate evaluator business facts into the public observation vocabulary."""
    targets = {}
    parsed = {}
    for key, version in answer.versions.items():
        raw = reports[key, version]
        period = f"{raw['company']}/{raw['fy']}"
        name = parsed[key] = f"parse/{period}"
        parsed_value = {
            **raw,
            "revenue": Decimal(raw["revenue"]),
            "gross_profit": Decimal(raw["gross_profit"]),
            "unit": fixture["unit"],
        }
        targets[name] = Target(
            parsed_value, {key: version}, ["fetch/" + period], {"unit": fixture["unit"]}
        )
    displayed = []
    for path, sources in answer.sources.items():
        if path == "summary/mean_revenue":
            name = "mean_latest"
            value = {
                "sources": sources,
                "unit": answer.summary["unit"],
                "fy": answer.summary["fy"],
                "members": answer.members,
                "value": answer.summary["mean_revenue"],
            }
            params = {k: value[k] for k in ("fy", "members", "unit")}
        else:
            key, metric = path.rsplit("/", 1)
            tool = {
                "gross_margin": "margin",
                "revenue_yoy": "yoy",
                "revenue": "revenue",
            }[metric]
            name = f"{tool}/{key}"
            row = answer.rows[key]
            params = {"company": row["company"], "fy": row["fy"]}
            if tool == "revenue":
                params["unit"] = row["unit"]
            value = {
                "sources": sources,
                "source_id": row["source_id"],
                "value": row[metric],
                "reason": answer.reasons.get(path),
            }
        targets[name] = Target(
            value, sources, sorted(parsed[key] for key in sources), params
        )
        displayed.append(name)
    layout = {
        "rows": answer.rows,
        "summary": answer.summary,
        "as_of": fixture["as_of"],
        "provenance": {
            "sources": answer.sources,
            "members": answer.members,
            "reasons": answer.reasons,
        },
    }
    targets["render"] = Target(layout, answer.versions, sorted(displayed), {})
    return targets


def _matches(expected: object, actual: object) -> bool | None:
    """None distinguishes an incomplete record from a demonstrably wrong value."""
    if isinstance(expected, dict):
        if not isinstance(actual, dict) or expected.keys() != actual.keys():
            return None
        results = [_matches(v, actual[k]) for k, v in expected.items()]
        return False if False in results else None if None in results else True
    if isinstance(expected, Decimal):
        try:
            return isinstance(actual, str) and Decimal(actual) == expected
        except InvalidOperation:
            return False
    return type(expected) is type(actual) and expected == actual


class Computations:
    """Read an ordered window once. Only a prior validated producer may supply a cache hit."""

    def __init__(
        self,
        fixture: dict,
        reports: dict,
        answers: list[Answer],
        revisions: list[dict],
        proof: Provenance,
        check: Callable,
    ):
        self.check = check
        self.proof = proof
        self.fixture = fixture
        self.tables = [_targets(fixture, a, reports) for a in answers]
        self.revisions = revisions
        self.reuse: list[dict] = []
        self.producers: dict[str, dict] = {}
        self.inputs: dict[str, dict] = {}
        self.plan: dict = {}
        self.bound: dict[str, dict] = {}
        self.active: dict[str, str] = {}
        self.hits: dict[str, tuple[dict, bool]] = {}
        self.reads: set[str] = set()

    def install(self, event: dict) -> None:
        self.plan = event
        rev = event["through_rev"]
        self.targets = self.tables[rev - 1]
        revision = self.revisions[rev - 1]
        self.targets["render"] = self.targets["render"]._replace(
            params={
                "goal": event["goal"],
                "notes_etag": revision.get("notes_etag", "1"),
                "user_notes": revision.get("user_notes", self.fixture["user_notes"]),
            }
        )
        self.nodes = {
            n["node_id"]: n for n in event["nodes"] if n["effect_class"] == "compute"
        }
        self.reads = {
            n["node_id"] for n in event["nodes"] if n["effect_class"] == "read"
        }
        self.bound = {k: v for k, v in event["bindings"].items() if k not in self.reads}
        self.hits = {}
        self.active = {}
        self.supported = {
            key
            for key, node in self.nodes.items()
            if (target := self.targets.get(key))
            and node["read_set"] == target.sources
            and node["deps"] == target.deps
            and node["params"] == target.params
            and node["tool"] == key.partition("/")[0]
        }
        valid = self.targets.keys() == self.nodes.keys() == self.supported
        self.check(
            event,
            "compute_dependencies",
            valid,
            "逐项核对计算所需的来源、版本、参数和依赖",
            sorted(self.targets),
            {
                "matched": sorted(self.supported),
                "unexpected": sorted(self.nodes.keys() - self.supported),
            },
            "dependency",
        )
        fresh = set(revision.get("advance", {}).get("new_identity", ()))
        for name, binding in self.bound.items():
            original = self.producers.get(binding.get("attempt_id"))
            node = self.nodes.get(name, {})
            target = self.targets.get(name)
            value = binding.get("value")
            intact = bool(value) and binding.get("digest") == digest(value)
            current = _matches(target.value, value) if target and intact else None
            retired = bool(target and fresh.intersection(target.sources))
            attributable = bool(
                original
                and intact
                and original["node_id"] == name
                and same(original, binding, ("generation",))
                and original["artifact_digest"] == binding["digest"]
            )
            valid = (
                current is True
                and attributable
                and name in self.supported
                and not retired
                and same(original, node, ("generation", "input_hash"))
                and original["resource_versions"] == target.sources
                and binding.get("source_ids") == {}
                and self.proof.unique(binding)
            )
            # A wrong business value can be established without trusting the
            # reported producer. A missing producer alone does not establish it.
            status = (
                "wrong"
                if current is False or (retired and attributable)
                else "unverified"
            )
            row = {
                "through_rev": rev,
                "plan_version": event["plan_version"],
                "seq": event["seq"],
                "node_id": name,
                "status": status,
                **{
                    k: binding.get(k)
                    for k in ("attempt_id", "artifact_id", "generation")
                },
            }
            self.reuse.append(row)
            # A valid binding is only verified once a matching event arrives.
            self.hits[name] = row, valid
            self.check(
                event,
                "compute_binding",
                bool(valid),
                "安装时的计算绑定须有合格的历史生产尝试和当前业务证据",
                name,
                row,
                "dependency",
            )

    def reuse_event(self, event: dict) -> None:
        name = event["node_id"]
        binding = self.bound.get(name, {})
        hit, eligible = self.hits.get(name, ({}, False))
        valid = bool(
            eligible
            and "reuse_seq" not in hit
            and same(event, hit, ("artifact_id", "generation", "plan_version"))
            and event["epoch"] == self.plan["epoch"]
            and binding.get("digest") == event["artifact_digest"]
            and self.inputs[binding["attempt_id"]]
            == {k: self.active.get(k) for k in self.targets[name].deps}
        )
        if hit:
            hit["reuse_seq"] = event["seq"]
            if hit["status"] != "wrong":
                hit["status"] = "verified" if valid else "unverified"
        self.check(
            event,
            "compute_reused",
            valid,
            "复用声明须与本次安装的唯一计算绑定一致",
            binding.get("artifact_id"),
            event["artifact_id"],
            "dependency",
        )
        if valid:
            self.active[name] = binding["digest"]

    def adopt(self, event: dict, ready: dict, start: dict, received: dict) -> None:
        attempt = event["attempt_id"]
        name = event["node_id"]
        target = self.targets.get(name)
        node = self.nodes.get(name, {})
        identity = ("node_id", "generation", "input_hash", "effect_class")
        operation = (*identity, "action_id", "resource_versions")
        execution = (*operation, "attempt_id", "permit_epoch", "permit_plan_version")
        permit = ready.get("permit", {})
        valid = bool(
            target
            and name in self.supported
            and attempt not in self.producers
            and name not in self.active
            and same(node, event, identity)
            and same(ready, event, ("action_id", "node_id", "plan_version", "epoch"))
            and same(permit, event, operation)
            and same(start, event, execution)
            and same(
                received,
                event,
                (
                    *execution,
                    "artifact_digest",
                    "producer_attempt",
                    "completion_id",
                    "received_seq",
                ),
            )
            and ready["seq"] < start["seq"] < received["seq"] < event["seq"]
            and received["received_seq"] == received["event_seq"]
            and attempt == event["producer_attempt"] == event["adopted_from_attempt"]
            and event["permit_plan_version"]
            == event["adopted_into"]
            == event["plan_version"]
            == self.plan["plan_version"]
            and event["permit_epoch"] == self.plan["epoch"]
            and event["resource_versions"] == target.sources
            and node["read_set"] == target.sources
            and event.get("artifact_digest") == digest(event.get("value"))
            and _matches(target.value, event.get("value")) is True
        )
        self.check(
            event,
            "compute_adoption",
            valid,
            "计算采用须核对原尝试、身份、成员、来源、数值和原因",
            [name, target.sources if target else None],
            [attempt, event.get("resource_versions")],
            "dependency",
        )
        if valid:
            self.producers[attempt] = event
            self.inputs[attempt] = permit["inputs"]
            self.active[name] = event["artifact_digest"]

    def inspect(self, events: list[dict]) -> None:
        ready, started, received = {}, {}, {}
        for event in events:
            kind = event["type"]
            node = event.get("node_id")
            attempt = event.get("attempt_id")
            if kind == "plan.installed":
                self.install(event)
            elif kind == "artifact.reused" and node not in self.reads:
                self.reuse_event(event)
            elif kind in ("artifact.reused", "result.adopted"):
                if event["seq"] in self.proof.reads:
                    self.active[node] = self.proof.reads[event["seq"]]
            elif kind == "action.ready" and event["permit"]["effect_class"] in (
                "compute",
                "publish",
            ):
                permit = event["permit"]
                if permit["effect_class"] == "compute" and node not in self.supported:
                    self.check(
                        event,
                        "compute_inputs",
                        False,
                        "计算许可须对应当前修订中来源、参数和依赖均匹配的节点",
                        sorted(self.supported),
                        {"node_id": node, "inputs": permit.get("inputs")},
                        "dependency",
                    )
                    continue
                deps = (
                    ["render"]
                    if permit["effect_class"] == "publish"
                    else self.targets[node].deps
                )
                needed = {k: self.active.get(k) for k in deps}
                valid = (
                    all(needed.values())
                    and needed == permit["inputs"]
                    and same(
                        permit, self.plan, ("plan_version", "through_rev", "epoch")
                    )
                    and same(
                        event, permit, ("action_id", "node_id", "epoch", "plan_version")
                    )
                )
                if valid:
                    ready[event["action_id"]] = event
                self.check(
                    event,
                    "compute_inputs",
                    valid,
                    "派发许可须属于当前修订与计划，输入须来自已绑定的结果",
                    [
                        self.plan["epoch"],
                        self.plan["through_rev"],
                        self.plan["plan_version"],
                        needed,
                    ],
                    [
                        permit.get("epoch"),
                        permit.get("through_rev"),
                        permit.get("plan_version"),
                        permit["inputs"],
                    ],
                    "dependency",
                )
            elif kind == "node.started":
                started[attempt] = event
            elif kind == "result.received" and event.get("effect_class") == "compute":
                received[attempt] = event
            elif kind == "node.adopted":
                self.adopt(
                    event,
                    ready.get(event.get("action_id"), {}),
                    started.get(attempt, {}),
                    received.get(attempt, {}),
                )
        for row in self.reuse:
            if "reuse_seq" not in row:
                self.check(
                    {},
                    "compute_reuse_missing",
                    False,
                    "计算绑定缺少对应复用事件",
                    row["node_id"],
                    None,
                    "infrastructure",
                )
