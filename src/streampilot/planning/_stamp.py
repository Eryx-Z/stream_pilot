"""Generation and dependency stamps for both online and report plans."""

from streampilot.core.journal import digest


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
