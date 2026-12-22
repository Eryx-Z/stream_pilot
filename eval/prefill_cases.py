"""Build the fixed prefill cases without executing tools or calling a model."""

import json
import runpy
import sys
from collections.abc import Callable
from contextlib import redirect_stdout
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

import architecture_repo_report as repo
from append_ablation import Context
from stream_audit import sealed_calls

from streampilot.agent import Receipt


def encoder(folder: Path) -> Callable[[list], list[int]]:
    """Check tokenizer files and archived token IDs before encoding requests."""
    replay = runpy.run_path("reports/kv-cache/replay.py")
    with redirect_stdout(sys.stderr):
        chat = replay["encoder"](folder.resolve())
    return lambda messages: replay["render"](chat, messages)


async def cases() -> list[dict]:
    """Return (file, line) pairs in historical adaptive pytest session order."""
    study = runpy.run_path("reports/incremental-prefill/opportunity.py")
    sources = study["source_files"]()
    result = []
    for row in study["rows"](study["ADAPTIVE"]):
        job = row["names"]
        if job["schedule"] != "adaptive" or job["check"] != "tests":
            continue
        symbol = row["case"]
        values = {c["name"]: c["value"] for c in row["calls"]}
        filename, line = values["locate"], values["definition"]
        source = sources[filename]
        if symbol.split(".")[-1] not in source.splitlines()[line - 1]:
            raise ValueError("wrong historical definition")
        prompts = []
        with patch.object(repo, "fingerprint", study["capturing"](prompts)):
            audit = await repo.audit(job, row, (filename, line))
        if not audit["strict"] or not audit["definition_during_check"]:
            raise ValueError("expected a verified overlapping read")
        first, second, last = prompts
        _, [(gap, accepted)] = study["windows"](row)
        ((call_id, (call, _)),) = sealed_calls(
            "m2", row["turns"][1], row["wire"][1], "stream"
        )
        if accepted != (call_id,) or call.name != "definition":
            raise ValueError("expected the definition to arrive first")

        for variant in ("file", "line"):
            renderer = Context("append")
            history = [renderer.render(first), renderer.render(second)]
            # Use only the accepted second-turn call and its value to warm.
            value = {"line": line, "source": source} if variant == "file" else line
            receipt = asdict(Receipt(call_id, call, value))
            # Keep system messages independent when adding measurement tags.
            probe = study["probe"](map(dict, history[-1]), [receipt])
            extension = study["probe"](map(dict, history[-1]), [receipt, {}])

            system, user = last
            state = json.loads(user["content"])
            if state["receipts"][-2] != dict(receipt, value=line):
                raise ValueError("final receipt differs from accepted call")
            state["receipts"][-2] = receipt
            content = json.dumps(state, ensure_ascii=False, sort_keys=True)
            final = renderer.render([system, dict(user, content=content)])
            result.append(
                {
                    "case": symbol,
                    "variant": variant,
                    "gap_ms": gap / 1e6,
                    "history": history,
                    "probe": probe,
                    "extension": extension,
                    "final": final,
                    "line": line,
                    "filename": filename,
                }
            )
    if len(result) != 24 or len({r["case"] for r in result}) != 12:
        raise ValueError("expected twelve unique file/line pairs")
    return result
