"""Small offline comparison view. Keep prompts, arguments and results out of the page."""

import json
from pathlib import Path


def milliseconds(ns):
    return round(ns / 1_000_000, 3)


def project(row, facts):
    end = facts["elapsed_ns"]
    return {
        "id": row["index"] + 1,
        "strict": facts["strict"],
        "upstream": facts["upstream"],
        "miss": facts.get("upstream_miss", ""),
        "denied": facts.get("denied", 0),
        "subtasks": facts["subtasks"],
        "terminal": facts["terminal"],
        "time": milliseconds(end),
        "cost": milliseconds(facts["cost_ns"]),
        "overlap": milliseconds(facts["overlap_ns"]),
        "wire": [
            [
                milliseconds(w.get(k, w["end"]))
                for k in ("start", "first", "last", "end")
            ]
            for w in row["wire"]
        ],
        "calls": [
            [
                c["task"],
                c["text"].partition("(")[0],
                milliseconds(c["start"]),
                milliseconds(c.get("stop", end)),
            ]
            for c in row["calls"]
        ],
    }


def _script_json(value):
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).translate(str.maketrans({"<": r"\u003c", ">": r"\u003e", "&": r"\u0026"}))


def render(rows, pairs, *, summary=None):
    data = []
    for p, a, b in zip(pairs, rows[::2], rows[1::2], strict=True):
        view = {k: p[k] for k in ("case", "profile", "same_turns")}
        view["delays"] = a["names"]["delay_ms"]
        view["sensitive"] = p.get("seed_sensitive", False)
        for row in (a, b):
            arm = row["names"]["arm"]
            if row["case"] != p["case"] or arm in view:
                raise ValueError("mismatched case or arm")
            view[arm] = project(row, p[arm])
        data.append(view)
    test = None
    if summary and "skew" in summary:
        test = {k: summary["skew"][k] for k in ("p_two_sided", "stable")}
    return (
        Path(__file__)
        .with_suffix(".html")
        .read_text(encoding="utf-8")
        .replace("<!--test-->", _script_json(test))
        .replace("<!--records-->", _script_json(data))
    )
