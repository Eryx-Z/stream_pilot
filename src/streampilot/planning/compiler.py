"""Build coordinator candidates without acquiring or consuming any permits."""

from streampilot.core.journal import digest

from .catalog import Catalog
from .goals import goal
from .graph import stamp, templates, validate_graph
from .proposals import patch, validate
from .validation import ProposalError, array, fields, parse_proposal


def _ordered(snapshot: dict, raw: dict) -> list[tuple[dict, int, str]]:
    accepted = snapshot["accepted_rev"]
    pending = list(range(snapshot["applied_rev"] + 1, accepted + 1))
    if [r["revision"] for r in snapshot["revisions"]] != pending:
        raise ProposalError("MISSING_REVISION", "$.revisions", "修订列表不连续")
    # A recovery or new observation may require revalidation without a new command.
    revisions = pending or [accepted]
    if "proposals" in raw:
        fields(raw, "$", {"proposals"})
        proposals = array(raw["proposals"], "$.proposals")
        if len(proposals) == len(revisions):
            return [
                (p, rev, f"$.proposals[{i}]")
                for i, (p, rev) in enumerate(zip(proposals, revisions))
            ]
    elif len(revisions) == 1 or raw.get("strategy") == "clarify":
        return [(raw, accepted, "$")]
    raise ProposalError(
        "MISSING_REVISION", "$.proposals", "必须按顺序覆盖每条未处理修订"
    )


def compile_plan(
    snapshot: dict,
    proposal: str | bytes | dict,
    fixture: dict,
    *,
    strategy: str | None = None,
) -> dict:
    """Validate all prefixes privately. Only the final graph is eligible for install."""
    catalog = Catalog(fixture)
    obs = snapshot["observation"]
    history = _check_sources(catalog, obs, snapshot["metadata"])
    note_history = dict(snapshot["metadata"].get("note_history", {}))
    if any(not isinstance(value, str) for value in obs["user_notes"].values()):
        raise ProposalError(
            "INVALID_TEXT", "$.observation.user_notes", "用户备注只能是文本"
        )
    seal = digest(obs["user_notes"])
    if note_history.setdefault(obs["notes_etag"], seal) != seal:
        raise ProposalError(
            "MUTABLE_NOTES", "$.observation.notes_etag", "同一备注版本不可变更内容"
        )
    target = snapshot["goal"]
    nodes = snapshot["nodes"]
    generations = dict(snapshot["metadata"].get("generations", {}))
    if any(generations.get(n["node_id"]) != n["generation"] for n in nodes):
        raise ProposalError(
            "MISSING_HISTORY", "$.metadata.generations", "缺少上次安装的代次记录"
        )
    changes = []
    count = 0
    for request, rev, path in _ordered(snapshot, parse_proposal(proposal)):
        kind = validate(request, snapshot["plan_version"], rev, path, strategy)
        if kind == "patch":
            target, removed = patch(
                target, request["changes"], catalog, path + ".changes"
            )
            count += len(request["changes"])
            if count > 32:
                raise ProposalError(
                    "CHANGE_LIMIT", path + ".changes", "合并后不能超过 32 个变更"
                )
        else:
            target = goal(request["goal"], catalog, path + ".goal")
            removed = set()
        prior = nodes
        nodes, added = templates(target, catalog, snapshot["observation"])
        reasons = stamp(nodes, prior, generations, removed)
        changes.extend(
            {"revision": rev, "node_id": k, "reason": v} for k, v in reasons.items()
        )
        validate_graph(nodes)
    return {
        "goal": target,
        "nodes": nodes,
        "metadata": {
            "dependency_added": added,
            "generations": generations,
            "source_history": history,
            "note_history": note_history,
            "invalidations": changes,
        },
    }


def _check_sources(catalog: Catalog, obs: dict, previous: dict) -> dict:
    history = {k: dict(v) for k, v in previous.get("source_history", {}).items()}
    seals = catalog.seals
    if "source_digests" in obs and obs["source_digests"] != seals:
        raise ProposalError("RESOURCE_CHANGED", "$.reports", "来源与观测快照不匹配")
    for key, version in catalog.versions.items():
        if obs["resource_versions"] and obs["resource_versions"].get(key) != version:
            raise ProposalError("RESOURCE_CHANGED", "$.reports", "来源与观测快照不匹配")
        if history.setdefault(key, {}).setdefault(version, seals[key]) != seals[key]:
            raise ProposalError(
                "MUTABLE_SOURCE", "$.reports", "同一来源版本不可变更内容"
            )
    return history
