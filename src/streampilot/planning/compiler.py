"""Build coordinator candidates without acquiring or consuming any permits."""

from streampilot.core.journal import digest

from .catalog import Catalog
from .goals import goal
from .graph import stamp, templates, validate_graph
from .intent import check_intent, rejection
from .proposals import patch, validate
from .validation import ProposalError, array, fields, parse_proposal


def _ordered(snapshot: dict, raw: dict) -> list[tuple[dict, int, str]]:
    accepted = snapshot["accepted_rev"]
    pending = list(range(snapshot["applied_rev"] + 1, accepted + 1))
    if [r["revision"] for r in snapshot["revisions"]] != pending:
        raise ProposalError("MISSING_REVISION", "$.revisions", "修订列表不连续")
    # A recovery or new observation may require revalidation without a new command.
    revisions = pending or [accepted]
    wrapped = "proposals" in raw
    if wrapped:
        fields(raw, "$", {"proposals"})
        proposals = array(raw["proposals"], "$.proposals")
    else:
        proposals = [raw]
    # Clarification belongs to the entire request. Never invoke it before
    # rejecting a mixed batch, even when its remaining entries are malformed.
    if any(isinstance(p, dict) and p.get("strategy") == "clarify" for p in proposals):
        if len(proposals) != 1:
            raise ProposalError("INVALID_PAYLOAD", "$.proposals", "澄清问题须单独提交")
        revisions = [accepted]
    if len(proposals) != len(revisions):
        raise ProposalError(
            "MISSING_REVISION", "$.proposals", "必须按顺序覆盖每条未处理修订"
        )
    return [
        (p, rev, f"$.proposals[{i}]" if wrapped else "$")
        for i, (p, rev) in enumerate(zip(proposals, revisions))
    ]


def compile_plan(
    snapshot: dict,
    proposal: str | bytes | dict,
    fixture: dict,
    *,
    strategy: str | None = None,
) -> dict:
    """Validate all prefixes privately. Only the final graph is eligible for install."""
    obs = snapshot["observation"]
    catalog = Catalog.observed(fixture, obs)
    history = _check_sources(catalog, snapshot["metadata"])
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
    unresolved = {}
    ordered = _ordered(snapshot, parse_proposal(proposal))
    for i, (request, rev, path) in enumerate(ordered):
        kind = validate(request, snapshot["plan_version"], rev, path, strategy)
        intermediate = target is not None and rev < snapshot["accepted_rev"]
        if kind == "patch":
            raw, removed = patch(target, request["changes"], catalog, path + ".changes")
            count += len(request["changes"])
            if count > 32:
                raise ProposalError(
                    "CHANGE_LIMIT", path + ".changes", "合并后不能超过 32 个变更"
                )
        else:
            raw = request["goal"]
            removed = set()
        path += ".goal" if kind == "replace" else ".changes"
        prior_goal = target
        target = goal(raw, catalog, path, intermediate=intermediate)
        if snapshot["revisions"]:
            check_intent(
                snapshot["revisions"][i].get("text"),
                prior_goal,
                target,
                removed,
                catalog,
                request,
                path,
                unresolved,
            )
            if unresolved and rev == snapshot["accepted_rev"]:
                raise rejection("AMBIGUOUS_SCOPE", next(iter(unresolved.values())))
        prior = nodes
        # A validated empty prefix only retires identities. Never produce an
        # executable graph for it or erase the generation ledger.
        nodes, added = (
            templates(target, catalog, obs) if target["entities"] else ([], [])
        )
        reasons = stamp(nodes, prior, generations, removed)
        changes.extend(
            {"revision": rev, "node_id": k, "reason": v} for k, v in reasons.items()
        )
        if nodes or not intermediate:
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


def _check_sources(catalog: Catalog, previous: dict) -> dict:
    history = {k: dict(v) for k, v in previous.get("source_history", {}).items()}
    seals = catalog.seals
    for key in seals:
        version = catalog.versions[key]
        if history.setdefault(key, {}).setdefault(version, seals[key]) != seals[key]:
            raise ProposalError(
                "MUTABLE_SOURCE", "$.reports", "同一来源版本不可变更内容"
            )
    return history
