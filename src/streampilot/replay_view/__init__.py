"""Build a portable, read-only view of independently checked observations."""

import json
import sqlite3
from pathlib import Path

from streampilot.evaluation import _report_storage, archive, manifest

from .projection import project

__all__ = ["load_runs", "project", "render", "write"]


def load_runs(
    roots: list[Path],
    *,
    case: str | None = None,
    policy: str | None = None,
    repeat: int | None = None,
) -> list[dict]:
    """Read only sealed trials. Never start workers, restore stages or contact providers."""
    filters = {"case_id": case, "policy": policy, "repeat": repeat}
    output = []
    for root in roots:
        m = manifest.load(root / "manifest.json", analysis=True)
        entries = [
            row
            for row in m["runs"]
            if all(v is None or row[k] == v for k, v in filters.items())
        ]
        if not entries:
            raise ValueError(f"清单中找不到指定运行 {root}")
        for entry in entries:
            try:
                run = archive.read_run(root, m, entry)
                _report_storage.validate(run, m)
                output.append(project(run))
            except (
                KeyError,
                IndexError,
                AttributeError,
                TypeError,
                sqlite3.Error,
            ) as exc:
                raise ValueError(
                    f"运行证据不完整 {archive.run_path(root, entry)}"
                ) from exc
    return output


def render(runs: list[dict]) -> str:
    """Only the inert JSON element contains variable text. Keep HTML end tags inert."""
    if not runs:
        raise ValueError("至少需要一条可回放的运行")
    folder = Path(__file__).parent
    payload = json.dumps(
        runs, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    )
    escaped = payload.translate(
        str.maketrans({"<": r"\u003c", ">": r"\u003e", "&": r"\u0026"})
    )
    page = (folder / "index.html").read_text(encoding="utf-8")
    for asset in ("view.css", "view.js"):
        page = page.replace(
            f"<!--{asset}-->", (folder / asset).read_text(encoding="utf-8")
        )
    return page.replace("<!--records-->", escaped)


def write(path: Path, runs: list[dict]) -> None:
    html = render(runs)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as target:
        target.write(html)
