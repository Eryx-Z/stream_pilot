"""The offline viewer consumes only validated, redacted Agent traces."""

import json
from pathlib import Path

import pytest

from streampilot.replay_view import render_agent


def traces(dataset="explicit"):
    path = Path(__file__).resolve().parents[1] / "reports" / "m3" / f"{dataset}.jsonl"
    return [json.loads(line)["trace"] for line in path.read_text().splitlines()]


def test_projection_preserves_time_sources_and_call_ids():
    runs = traces()
    left, right = sorted(
        runs[:2], key=lambda r: any(e["kind"] == "evidence.reused" for e in r["events"])
    )
    title = "</script><img src=x>"
    html = render_agent(
        {title: {"a": json.dumps(left), "b": json.dumps(right).encode()}}
    )
    assert title not in html and "<script src" not in html and "<link" not in html
    payload = json.loads(
        html.split('id="records" type="application/json">')[1].split("</script>")[0]
    )
    assert payload[0]["name"] == title
    for original, rendered in zip((left, right), payload[0]["runs"], strict=True):
        assert rendered["events"] == original["events"]
        for span in rendered["spans"]:
            start = original["events"][span["start"] - 1]
            end = original["events"][span["end"] - 1]
            assert start["at_ns"] <= end["at_ns"]
            if start["kind"] == "tool.started":
                assert start["source"] == end["source"]
                assert end["kind"] in ("tool.completed", "tool.discarded")
    assert [
        sum(s["lane"] == "tool" for s in run["spans"]) for run in payload[0]["runs"]
    ] == [4, 3]


def test_damaged_trace_and_empty_groups_are_rejected():
    trace = traces("write-final")[0]
    trace["events"].pop()
    for groups in ({}, {"a": {}}, {"a": {"b": json.dumps(trace)}}):
        with pytest.raises(ValueError):
            render_agent(groups)
