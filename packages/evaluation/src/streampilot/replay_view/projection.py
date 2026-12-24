"""Reduce an audited run to the fields the offline inspector actually displays."""

import base64
from io import BytesIO

from streampilot.execution import store

# In particular, don't copy permits, model requests, proposal bodies, computed
# values, draft digests, trial assertions or the raw error payloads.
_FIELDS = (
    "seq",
    "event_seq",
    "type",
    "plan_version",
    "epoch",
    "node_id",
    "generation",
    "attempt_id",
    "permit_plan_version",
    "accepted_rev",
    "through_rev",
    "reason",
    "resource",
    "version",
    "operation_id",
    "receipt_state",
    "server_commit_id",
    "error_code",
    "status",
    "adopted_into",
    "effect_class",
    "background",
)


def _book(run: dict, row: dict) -> dict:
    """Preview and download use the very same bytes, never a render node or a draft."""
    from openpyxl import load_workbook

    from streampilot.evaluation._workbook import DETAIL, SUMMARY

    if row["path"] != store.relative_path(row["sha256"]).as_posix():
        raise ValueError("已发布工作簿对象路径不符")
    data = store.read(run["artifacts"], row["sha256"])
    try:
        workbook = load_workbook(BytesIO(data), data_only=False, keep_links=False)
    except Exception as exc:
        raise ValueError("已发布的 XLSX 无法读取") from exc
    sheets = {}
    try:
        if sorted(workbook.sheetnames) != ["detail", "summary"]:
            raise ValueError("工作簿缺少明细或汇总")
        for title, columns in (("detail", DETAIL), ("summary", SUMMARY)):
            ws = workbook[title]
            if tuple(cell.value for cell in ws[1]) != columns:
                raise ValueError(f"{title} 工作表列名不符")
            if any(
                cell.data_type == "f" or cell.hyperlink for row in ws for cell in row
            ):
                raise ValueError("工作簿含公式或外部链接，不能导出离线回放")
            sheets[title] = [dict(zip(columns, row, strict=True)) for row in ws.values][
                1:
            ]
        if len(sheets["summary"]) != 1:
            raise ValueError("工作簿须有一条汇总记录")
    finally:
        workbook.close()
    return {
        **{
            key: row[key]
            for key in ("head_id", "previous_head", "sha256", "through_rev")
        },
        "detail": sheets["detail"],
        "summary": sheets["summary"][0],
        "sources": row["provenance"]["sources"],
        "reasons": row["provenance"]["reasons"],
        "file": base64.b64encode(data).decode("ascii"),
    }


def _scope(goal: dict) -> dict:
    return {
        company: {"years": item["display_years"], "metrics": item["metrics"]}
        for company, item in goal.get("entities", {}).items()
    }


def _difference(row: dict) -> dict:
    if row["resource"] == "goal":
        # Only the user-facing question and already accepted instructions.
        return {
            "before": _scope(row.get("before") or {}),
            "current": [r["text"] for r in row["current"]],
            "proposed": row["proposed"],
        }
    return {
        key: row.get(key)
        for key in ("before", "current", "proposed")
        if isinstance(row.get(key), (str, int, float, bool))
    }


def project(run: dict) -> dict:
    state, rows = run["state"], run["observations"]
    if not rows or rows[-1]["type"] != "observation.end":
        raise ValueError("缺少完整观察窗口，无法回放")
    messages = {
        s["accepted_seq"]: s["text"] for s in run["schedule"] if s["type"] == "accepted"
    }
    events = []
    previous = None
    journal = iter(run["events"])
    accepted = {}
    for index, row in enumerate(rows, 1):
        kind = row["type"]
        if row["seq"] != index or kind == "observation.error":
            raise ValueError(f"观察记录不完整，序号 {index}")
        if kind not in ("callback.delivered", "effect.applied", "observation.end"):
            source = next(journal, {})
            if source.get("seq") != row.get("event_seq") or source.get("type") != kind:
                raise ValueError(f"运行事件与观察记录不符，序号 {index}")
        event = {k: row[k] for k in _FIELDS if row.get(k) is not None}
        if kind == "control.accepted":
            event["text"] = messages[row["event_seq"]]
        elif kind == "plan.installed":
            event["scope"] = _scope(row["goal"])
            event["reads"] = {
                n["resource"]: n["read_set"][n["resource"]]
                for n in row["nodes"]
                if n["effect_class"] == "read"
            }
        elif kind in ("result.adopted", "artifact.reused"):
            key = row["node_id"], row["generation"], row["artifact_digest"]
            if kind == "result.adopted":
                accepted[key] = row["attempt_id"]
            elif key in accepted:
                event["producer"] = accepted[key]
        elif kind == "conflict.opened":
            event.update(_difference(row))
        elif kind == "publication":
            if row["previous_head"] != previous or any(
                row[k] != source[k]
                for k in ("previous_head", "head_id", "sha256", "artifact_id")
            ):
                raise ValueError("工作簿发布指针与事件不符")
            previous = row["head_id"]
            event["book"] = _book(run, row)
        events.append(event)
    if next(journal, None) is not None:
        raise ValueError("观察窗口未覆盖所有运行事件")
    if previous != state["head_id"]:
        raise ValueError("最终工作簿指针与发布历史不符")
    score = run.get("score", {})
    issue = score.get("first_issue")
    return {
        "case_id": run["case_id"],
        "run_id": state["run_id"],
        "policy": run["policy"],
        "repeat": run["repeat"],
        "status": state["status"],
        "strict": score.get("strict_success"),
        "issue": {k: issue[k] for k in ("code", "event_seq")} if issue else None,
        "events": events,
    }
