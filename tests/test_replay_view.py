"""Only public observations and verified heads may enter a standalone replay."""

import base64
import json
import re
from hashlib import sha256
from io import BytesIO

import pytest
from openpyxl import load_workbook

from streampilot import cli
from streampilot.evaluation import archive, cases, driver, experiments, manifest
from streampilot.replay_view import load_runs, project, render
from streampilot.replay_view.demo import conflict_run

B = "report-switch-01.B"
NOTE = '=SUM(2,3)</script><img src=x onerror="throw 1"> & 中文'
PRIVATE = "PRIVATE_VERIFIER_88"
DATA = r'<script type="application/json" id="records">(.+?)</script>'


def records(page):
    return json.loads(re.search(DATA, page, re.DOTALL)[1])


async def edited_run(root):
    fixture = cases.fixture(B)
    for row in fixture["reports"]:
        if row["company"] == "NVDA":
            row.update(company="WAVE", id=row["id"].replace("NVDA", "WAVE"))
    fixture["user_notes"] = {"WAVE/2025": NOTE}
    step = driver.report_switch()["steps"][0]
    step["text"] = "整理 WAVE 的年报。<script>alert(1)</script>"
    step["changes"][0]["entity"] = "WAVE"
    data = await driver.run_case(root, fixture, {"steps": [step]})
    assert data["state"]["status"] == "SUCCEEDED"
    data.update(case_id="custom", policy="patch_async", repeat=1)
    return data


async def test_projection_from_the_published_file_only(tmp_path):
    data = await edited_run(tmp_path)
    data["score"] = {
        "strict_success": False,
        "checks": [PRIVATE],
        "first_issue": {
            "code": "cell",
            "event_seq": 2,
            "actual": PRIVATE,
            "expected": PRIVATE,
        },
    }
    data["requests"] = [{"reasoning": PRIVATE}]
    for row in data["observations"]:
        row.update(hidden=PRIVATE)
        if row["type"] == "node.adopted":
            row["value"] = {"rows": PRIVATE}
    page = render([project(data)])
    assert (
        PRIVATE not in page and "<img src=x" not in page and "<script>alert" not in page
    )
    assert "innerHTML" not in page and "eval(" not in page
    assert "default-src 'none'" in page
    (case,) = records(page)
    events = case["events"]
    assert events[0]["text"] == data["schedule"][0]["text"]
    assert case["issue"] == {"code": "cell", "event_seq": 2}
    publications = [e for e in events if "book" in e]
    assert [e["type"] for e in publications] == ["publication"]
    (published,) = publications
    book = published["book"]
    assert NOTE not in json.dumps(events[: published["seq"] - 1], ensure_ascii=False)
    assert book["detail"][0]["company"] == "WAVE"
    assert book["detail"][0]["note"] == NOTE
    blob = base64.b64decode(book["file"], validate=True)
    assert sha256(blob).hexdigest() == book["sha256"]
    wb = load_workbook(BytesIO(blob))
    assert wb["detail"]["H2"].data_type == "s"
    assert wb["detail"]["H2"].value == NOTE
    assert wb["summary"]["C2"].value == book["summary"]["mean_revenue"]
    wb.close()


async def test_bad_publication_and_gap_fail_closed(tmp_path):
    data = await edited_run(tmp_path)
    before = data["state"]["head_id"]
    data["state"]["head_id"] = "other"
    with pytest.raises(ValueError, match="指针"):
        project(data)
    data["state"]["head_id"] = before
    pub = next(e for e in data["observations"] if e["type"] == "publication")
    (data["artifacts"] / pub["path"]).chmod(0o600)
    (data["artifacts"] / pub["path"]).write_bytes(b"broken")
    with pytest.raises(ValueError, match="摘要"):
        project(data)
    data["observations"] = data["observations"][:-1]
    with pytest.raises(ValueError, match="观察"):
        project(data)


async def test_two_orders_are_not_reconstructed_from_the_goal(tmp_path):
    roots = []
    for reverse in (False, True):
        m = manifest.build(case_ids=[B], policies=["patch_async"], reverse=reverse)
        root = tmp_path / str(reverse)
        await experiments.evaluate(root, m)
        roots.append(root)
    runs = load_runs(roots)
    assert len(runs) == 2
    for case, first in zip(runs, ("AMD-25", "NVDA-25"), strict=True):
        after = next(e["seq"] for e in case["events"] if e.get("accepted_rev") == 3)
        callbacks = [
            e["resource"]
            for e in case["events"]
            if e["seq"] > after
            and e["type"] == "callback.delivered"
            and e["resource"] in {"AMD-25", "NVDA-25"}
        ]
        assert callbacks[0] == first and len(callbacks) == 2
        assert case["strict"] is True
        book = next(e["book"] for e in case["events"] if e["type"] == "publication")
        assert book["summary"]["mean_revenue"] == 105
        assert book["sources"]["NVDA/2025/revenue_yoy"] == {
            "NVDA-25": "1",
            "NVDA-24": "1",
        }
        assert not any(row["company"] == "AMD" for row in book["detail"])
        assert not any(row["source_id"] == "NVDA-24" for row in book["detail"])


def test_cli_includes_no_denied_draft_or_verifier(tmp_path, capsys):
    root = tmp_path / "case"
    assert cli.main(["demo", "--case", "report-switch-01.C", "--out", str(root)]) == 0
    out = tmp_path / "现场.html"
    args = ["view", "--run-dir", str(root), "--out", str(out)]
    assert cli.main(args) == 0
    page = out.read_text()
    (run,) = records(page)
    assert any(e["type"] == "publication.denied" for e in run["events"])
    assert len([e for e in run["events"] if "book" in e]) == 1
    entry = {"case_id": "report-switch-01.C", "policy": "patch_async", "repeat": 1}
    folder = archive.run_path(root, entry)
    log = folder / "events.jsonl"
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    draft = next(e for e in rows if e["type"] == "publication.staged")
    actual = next(e for e in rows if e["type"] == "publication")
    assert draft["sha256"] != actual["sha256"] and draft["sha256"] not in page
    assert "required_events" not in page and "assertions" not in page
    assert cli.main(args) == 2 and out.read_text() == page
    log.unlink()
    out.unlink()
    assert cli.main(args) == 2 and not out.exists()
    assert "events.jsonl" in capsys.readouterr().err


async def test_unacknowledged_write_keeps_both_heads_and_user_value(tmp_path):
    raw = await conflict_run(tmp_path / "conflict")
    case = project(raw)
    assert case["status"] == "WAITING_USER" and case["strict"] is None
    events = case["events"]
    assert not any(e["type"] == "observation.error" for e in events)
    assert sum(e["type"] == "effect.applied" for e in events) == 1
    assert sum(e["type"] == "write.sent" for e in events) == 1
    assert any(e["type"] == "dispatch.denied" for e in events)
    a, b = [e["book"] for e in events if "book" in e]
    assert a["previous_head"] is None
    assert (
        b["previous_head"] == a["head_id"] and b["head_id"] == raw["state"]["head_id"]
    )
    assert a["summary"]["company_count"] == 1 and b["summary"]["company_count"] == 2
    conflict = next(e for e in events if e["type"] == "conflict.opened")
    assert conflict["reason"] == "USER_EDIT"
    assert len({conflict[k] for k in ("before", "current", "proposed")}) == 3
    assert conflict["current"] == raw["state"]["conflicts"][0]["current"]
