"""Select the fixed AsyncTool samples for the protocol and handoff trials."""

import json
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

DEFAULT = Path("reports/m6")


def cohort(public):
    return {
        p.name: {
            "tasks": sorted(p.domains),
            "mixed": len(set(p.domains.values())) > 1,
            "public_sha256": sha256(
                json.dumps(asdict(p), ensure_ascii=False, sort_keys=True).encode()
            ).hexdigest(),
        }
        for p in public
    }


def design(population, stage):
    """Read only the frozen case order and check the public task definitions."""
    if stage not in ("e1", "e2"):
        raise ValueError("unknown stage")
    sample = json.loads((DEFAULT / f"{stage}.json").read_bytes())
    cases = sample["cases"]
    order = [block["case"] for block in sample["blocks"]]
    if (
        len(population) != 180
        or len(order) != (20 if stage == "e1" else 180)
        or len(set(order)) != len(order)
        or set(order) != cases.keys()
        or any(population.get(k) != v for k, v in cases.items())
    ):
        raise ValueError("unexpected calculation cohort")
    return {"cases": cases, "blocks": [{"case": k} for k in order]}


def selected(plan, items):
    """Retain upstream input order for grading, independent of assignment order."""
    return [t for t in items if t["id"] in plan["cases"]]
