import json
from pathlib import Path


def page(folder: Path, runs, template, assets):
    if not runs:
        raise ValueError("至少需要一条可回放的运行")
    payload = json.dumps(
        runs, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    )
    escaped = payload.translate(
        str.maketrans({"<": r"\u003c", ">": r"\u003e", "&": r"\u0026"})
    )
    page = (folder / template).read_text(encoding="utf-8")
    for asset in assets:
        page = page.replace(
            f"<!--{asset}-->", (folder / asset).read_text(encoding="utf-8")
        )
    return page.replace("<!--records-->", escaped)
