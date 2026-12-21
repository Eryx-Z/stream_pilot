"""The only tool templates available to a financial report proposal."""

from dataclasses import asdict, replace
from graphlib import CycleError, TopologicalSorter

from streampilot.core.journal import digest

from .catalog import Catalog
from .requirements import Plan
from .validation import ProposalError

TOOLS = {"revenue": "revenue", "gross_margin": "margin", "revenue_yoy": "yoy"}


def templates(goal: dict, catalog: Catalog, obs: dict) -> tuple[list[dict], list[dict]]:
    nodes: dict[str, dict] = {}
    additions = []
    visible = []
    seals = catalog.seals

    def add(
        tool: str,
        key: str = "",
        *,
        deps: tuple[str, ...] = (),
        resource: str | None = None,
        **params,
    ) -> str:
        node_id = tool + key
        reads = {r: v for dep in deps for r, v in nodes[dep]["read_set"].items()}
        effect = "compute"
        if resource is not None:
            effect = "read"
            reads[resource] = catalog.versions[resource]
        elif tool == "publish":
            effect = "publish"
        nodes[node_id] = {
            "node_id": node_id,
            "tool": tool,
            "tool_version": 1,
            "params": params,
            "deps": sorted(deps),
            "effect_class": effect,
            "read_set": reads,
            "write_set": ["head"] if effect == "publish" else [],
        }
        if resource is not None:
            nodes[node_id]["resource"] = resource
        return node_id

    def parse(company: str, fy: int) -> str:
        key = f"/{company}/{fy}"
        if "parse" + key in nodes:
            return "parse" + key
        source = catalog.source.get((company, fy))
        if source is None:
            raise ProposalError(
                "MISSING_SOURCE",
                f"$.goal.entities.{company}",
                f"找不到 {company} 财年 {fy} 的报告",
            )
        grant = catalog.grants.get(source)
        if not grant:
            raise ProposalError(
                "READ_DENIED", "$.observation.grants", f"缺少读取 {source} 的权限"
            )
        read = add(
            "fetch",
            key,
            resource=source,
            company=company,
            fy=fy,
            source_digest=seals[source],
            grant=grant,
        )
        return add("parse", key, deps=(read,), unit=catalog.unit)

    for company, scope in goal["entities"].items():
        for fy in scope["display_years"]:
            current = parse(company, fy)
            for metric in scope["metrics"]:
                tool = TOOLS[metric]
                params = {"company": company, "fy": fy}
                deps = (current,)
                if tool == "yoy":
                    deps += (parse(company, fy - 1),)
                if tool == "revenue":
                    params["unit"] = goal["unit"]
                node = add(tool, f"/{company}/{fy}", deps=deps, **params)
                if tool == "yoy":
                    additions.append({"node_id": node, "dependency": deps[1]})
                visible.append(node)
    summary = goal["summary"]
    members = (
        summary["members"] if summary["members"] is not None else list(goal["entities"])
    )
    fy = catalog.summary_year(members, summary["fy"])
    inputs = tuple(parse(m, fy) for m in members)
    visible.append(
        add("mean_latest", deps=inputs, members=members, fy=fy, unit=goal["unit"])
    )
    add(
        "render",
        deps=tuple(visible),
        goal=goal,
        notes_etag=obs["notes_etag"],
        user_notes=obs["user_notes"],
    )
    add("publish", deps=("render",))
    return list(nodes.values()), additions


def _signature(node: dict, hashes: dict) -> str:
    spec = {k: v for k, v in node.items() if k not in ("generation", "input_hash")}
    upstream = {d: hashes[d] for d in node["deps"]}
    return digest({"schema": 1, "node": spec, "upstream": upstream})


def _reason(
    old: dict | None, node: dict, signature: str, removed: set[str]
) -> str | None:
    if old is None:
        return "ADDED"
    if node["params"].get("company") in removed:
        return "RECREATED"
    if old["input_hash"] == signature:
        return None
    if old["deps"] != node["deps"]:
        return "DEPENDENCY_CHANGED"
    if old["read_set"] != node["read_set"]:
        return "RESOURCE_CHANGED"
    if old["params"].get("grant") != node["params"].get("grant"):
        return "PERMISSION_CHANGED"
    if old["params"].get("notes_etag") != node["params"].get("notes_etag"):
        return "NOTES_CHANGED"
    return "INPUT_CHANGED"


def stamp(
    nodes: list[dict],
    previous: list[dict],
    generations: dict[str, int],
    removed: set[str],
) -> dict[str, str]:
    """Propagate identity changes in topological order, including uninstalled revisions."""
    active = {n["node_id"]: n for n in previous}
    reasons = {}
    hashes = {}
    for n in nodes:
        name = n["node_id"]
        old = active.pop(name, None)
        signature = _signature(n, hashes)
        if reason := _reason(old, n, signature, removed):
            reasons[name] = reason
            generations[name] = generations.get(name, 0) + 1
        n.update(generation=generations[name], input_hash=signature)
        hashes[name] = (signature, generations[name])
    return {**reasons, **dict.fromkeys(active, "REMOVED")}


def read_eligible(node: dict | None, attempt: dict) -> bool:
    """Check an already sent read against the current DAG, never authorize a callback."""
    return bool(
        node
        and node.get("effect_class") == "read"
        and all(
            attempt.get(k) == node[k]
            for k in ("node_id", "generation", "input_hash", "resource", "effect_class")
        )
        and attempt.get("resource_versions") == node["read_set"]
        and attempt.get("version") == node["read_set"][node["resource"]]
        and attempt.get("inputs") == {}
        and attempt.get("status", "SENT") in ("SENT", "CANCELLING")
    )


def validate_graph(nodes: list[dict]) -> None:
    """Validate even internal output before attempting an installation."""
    if not isinstance(nodes, list) or not 1 <= len(nodes) <= 128:
        raise ProposalError("GRAPH_LIMIT", "$.nodes", "候选图需要 1 到 128 个节点")
    by_name = {}
    for i, n in enumerate(nodes):
        path = f"$.nodes[{i}]"
        if (
            not isinstance(n, dict)
            or not isinstance(n.get("node_id"), str)
            or not n["node_id"]
            or n["node_id"] in by_name
            or not isinstance(n.get("deps"), list)
            or any(not isinstance(d, str) for d in n["deps"])
            or len(set(n["deps"])) != len(n["deps"])
        ):
            raise ProposalError("INVALID_NODE", path, "节点标识缺失、重复或依赖不合法")
        by_name[n["node_id"]] = n
    edges = {k: n["deps"] for k, n in by_name.items()}
    if any(d not in edges for deps in edges.values() for d in deps):
        raise ProposalError("DANGLING", "$.nodes", "依赖不存在")
    try:
        TopologicalSorter(edges).prepare()
    except CycleError as exc:
        raise ProposalError("CYCLE", "$.nodes", "依赖图存在环") from exc

    seen = set()
    published = False
    for i, n in enumerate(nodes):
        path = f"$.nodes[{i}]"
        if not set(n["deps"]) <= seen:
            raise ProposalError("TOPOLOGY", path, "必须先列出依赖")
        seen.add(n["node_id"])
        tool = n.get("tool")
        if tool not in (
            "fetch",
            "parse",
            "revenue",
            "margin",
            "yoy",
            "mean_latest",
            "render",
            "publish",
        ):
            raise ProposalError("UNKNOWN_TOOL", path, "工具未注册")
        effect = {"publish": "publish", "fetch": "read"}.get(tool, "compute")
        if n.get("effect_class") != effect or n.get("write_set") != (
            ["head"] if effect == "publish" else []
        ):
            raise ProposalError("WRITE_DENIED", path, "写入超出授权范围")
        if effect == "publish":
            if published:
                raise ProposalError(
                    "WRITE_CONFLICT", path, "当前版本只能由一个节点发布"
                )
            published = True
        if effect == "read":
            reads = n.get("read_set")
            if (
                not isinstance(reads, dict)
                or list(reads) != [n.get("resource")]
                or n["deps"]
            ):
                raise ProposalError("UNDECLARED_READ", path, "工具读取与声明不一致")
        else:
            reads = {k: v for d in n["deps"] for k, v in by_name[d]["read_set"].items()}
            if not reads or n.get("read_set") != reads:
                raise ProposalError("UNDECLARED_READ", path, "读取集与实际依赖不一致")
    if not published or nodes[-1]["tool"] != "publish":
        raise ProposalError(
            "INVALID_PUBLICATION", "$.nodes", "图必须以唯一发布节点结束"
        )
    hashes = {}
    for i, node in enumerate(nodes):
        if (
            type(node.get("generation")) is not int
            or node["generation"] < 1
            or node.get("input_hash") != _signature(node, hashes)
        ):
            raise ProposalError(
                "INVALID_FINGERPRINT", f"$.nodes[{i}]", "代次或指纹无效"
            )
        hashes[node["node_id"]] = (node["input_hash"], node["generation"])


def stamp_requirements(
    plan: Plan, previous: dict, generations: dict[str, int], invalid: set[str]
) -> tuple[Plan, dict]:
    """Stamp an offline adapter graph, leaving the financial tool allowlist intact."""
    nodes = {}
    ids = {}
    for step in plan.steps:
        spec = step.spec
        key = spec.node_id
        versions = dict(spec.read_set)
        if len(versions) != len(spec.read_set) or any(
            not name or not version for name, version in spec.read_set
        ):
            raise ValueError("missing or ambiguous resource version")
        # Keep the last invalidation across unrelated edits. A goal revision alone
        # is not part of the signature. Generations belong to the coordinator.
        barrier = previous.get(key, {}).get("barrier", 0) + int(key in invalid)
        nodes[key] = {
            "node_id": key,
            "requirement": step.requirement_id,
            "params": asdict(replace(spec, generation=1)),
            "authorized": step.authorized,
            "barrier": barrier,
            "deps": [ids[d] for d in spec.deps if d in ids],
            "read_set": versions,
            "effect_class": "compute",
        }
        ids[step.requirement_id] = key
    stamp(list(nodes.values()), list(previous.values()), generations, set())
    steps = tuple(
        replace(
            step, spec=replace(step.spec, generation=generations[step.spec.node_id])
        )
        for step in plan.steps
    )
    return replace(plan, steps=steps), nodes
