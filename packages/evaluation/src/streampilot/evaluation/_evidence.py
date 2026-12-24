"""Comparisons of immutable JSON evidence, independent of the participant."""

import json
from hashlib import sha256


def digest(report: object) -> str:
    content = json.dumps(
        report, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )
    return sha256(content.encode()).hexdigest()


def same(left: dict, right: dict, keys: tuple[str, ...]) -> bool:
    return all(
        k in left
        and k in right
        and type(left[k]) is type(right[k])
        and left[k] == right[k]
        for k in keys
    )


class Provenance:
    """Shared facts of one trace. Service and read proofs are sequence-local."""

    def __init__(self):
        self.service: set[int] = set()
        self.reads: dict[int, str] = {}
        self.conflicts: set[str] = set()
        self.indexed = False

    def index(self, events: list[dict], state: dict) -> None:
        # Attribute all conflicting bindings, including the first claimant.
        # This global consistency check never decides if a trigger was reached.
        owners = {}
        bound = {}

        def claim(
            name: str, row: dict, attempt: str | None, content: str | None
        ) -> None:
            artifact = row.get("artifact_id")
            if not isinstance(artifact, str) or not artifact:
                return
            identity = digest([name, attempt, row.get("generation"), content])
            if owners.setdefault(artifact, identity) != identity:
                self.conflicts.add(artifact)

        for event in events:
            if event["type"] == "plan.installed":
                bound = event["bindings"]
                for name, row in bound.items():
                    claim(name, row, row.get("attempt_id"), row.get("digest"))
            elif event["type"] == "artifact.reused":
                name = event["node_id"]
                claim(
                    name,
                    event,
                    bound.get(name, {}).get("attempt_id"),
                    event.get("artifact_digest"),
                )
            elif event["type"] in ("publication.staged", "publication"):
                claim("publish", event, event.get("action_id"), event.get("sha256"))
        # A freshly computed artifact may have no earlier installation record.
        for name, row in state.get("verified_bindings", {}).items():
            claim(name, row, row.get("attempt_id"), row.get("digest"))
        self.indexed = True

    def unique(self, binding: dict) -> bool:
        artifact = binding.get("artifact_id")
        return (
            self.indexed
            and isinstance(artifact, str)
            and bool(artifact)
            and artifact not in self.conflicts
        )
