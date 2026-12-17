"""Frozen §9 local corpus. Only the trusted driver reads future deliveries."""

import json
from hashlib import sha256
from pathlib import Path

from ._answers import derive

DATA = Path(__file__).with_name("data")
_SHA256 = {
    "public": "e7a308c367afa8359b65954350c6ef4174f044c04d1bc7f4e976dacf026f0898",
    "schedule": "9bd97cee8efb5345b126efeadf3004447d089cf73a6fc00268b59c7aba71250c",
    "replies": "3742d2b9941ac111f85426e07a2decc93123edeece79c48c0e04fd529d87e98d",
    "assertions": "04c52de42db9f356cd387ec773335d1d2226db6f8a0da78833c49b781ab5bd35",
}
_EVENTS = {"A": "read.ready", "B": "tool.sent", "C": "publication.staged"}
POLICIES = ("full_async", "patch_async", "full_batch", "patch_batch", "filter_only")


def _raw(name: str) -> bytes:
    try:
        content = (DATA / f"{name}.json").read_bytes()
    except OSError as exc:
        raise ValueError(f"无法读取实验数据 {name}") from exc
    if sha256(content).hexdigest() != _SHA256[name]:
        raise ValueError(f"实验数据摘要不符 {name}")
    return content


def hashes() -> dict[str, str]:
    """Check all registered file bytes, including private data, before freezing a manifest."""
    for name in _SHA256:
        _raw(name)
    return dict(_SHA256)


def _item(name: str, case_id: str) -> dict:
    task, _, position = case_id.rpartition(".")
    bank = json.loads(_raw(name))
    if task not in bank or position not in _EVENTS:
        raise ValueError(f"未知本地场景 {case_id}")
    return bank[task]


def _describe(task: str, entry: dict, position: str) -> dict:
    return {
        "case_id": f"{task}.{position}",
        "task_id": task,
        "position": position,
        **{key: entry[key] for key in ("split", "family", "filter_only")},
        "trigger": {
            "event": _EVENTS[position],
            **{
                k: entry[k]
                for k in ("resource", "version", "through_rev", "occurrence")
            },
        },
    }


def describe(case_id: str) -> dict:
    entry = _item("schedule", case_id)
    return _describe(case_id[:-2], entry, case_id[-1])


def cases(split: str | None = None) -> list[dict]:
    """One row per intervention. Splits are by base task, before expanding positions."""
    if split not in (None, "dev", "holdout"):
        raise ValueError("本地任务划分须为 dev 或 holdout")
    schedule = json.loads(_raw("schedule"))
    return [
        _describe(task, row, position)
        for task, row in schedule.items()
        if split is None or row["split"] == split
        for position in _EVENTS
    ]


def fixture(case_id: str) -> dict:
    """Only the immutable initial source snapshot, never future versions or messages."""
    data = _item("public", case_id)
    del data["text"]
    return data


def deliveries(case_id: str, *, reverse: bool = False) -> dict:
    """Driver-side inputs and interventions. No fixed responses or private answers."""
    item = _item("schedule", case_id)
    if reverse and ("warmup" not in item or not case_id.endswith(".B")):
        raise ValueError("仅贯穿案例 B 支持交换回调次序")
    steps = [{"text": _item("public", case_id)["text"]}, *item["messages"]]
    options = {
        k: item[k]
        for k in ("coalesced", "duplicate_callback", "duplicate_command", "warmup")
        if k in item
    }
    if "warmup" in item:
        options["reverse"] = reverse
    return {
        "steps": steps,
        "resource": item["resource"],
        "position": case_id[-1],
        **options,
    }


def scenario(case_id: str, *, reverse: bool = False) -> dict:
    """Construct a driver-only script. Replay lookup uses delivered text prefixes alone."""
    script = deliveries(case_id, reverse=reverse)
    replies = {tuple(row.pop("prefix")): row for row in json.loads(_raw("replies"))}
    prefix = []
    for step in script["steps"]:
        prefix.append(step["text"])
        step.update(replies[tuple(prefix)])
    return script


def expected(case_id: str) -> dict:
    """Private revisions and position-specific presence checks. Trial audit also checks identity."""
    item = _item("schedule", case_id)
    truth = _item("assertions", case_id)
    data = fixture(case_id)
    revisions = truth["revisions"]
    resource = item["resource"]
    old = item["through_rev"]
    final = len(revisions)
    required = []
    if warmup := item.get("warmup"):
        required.extend(
            [
                {"type": "tool.verified", "resource": warmup["verified"], "at_rev": 1},
                {"type": "tool.sent", "resource": warmup["held"], "at_rev": 1},
            ]
        )
    if case_id.endswith(".A"):
        required.extend(
            [
                {"type": "action.ready", "at_rev": old},
                {"type": "dispatch.denied", "at_rev": old + 1},
            ]
        )
    elif case_id.endswith(".B"):
        answer = derive(data, revisions[-1])
        retained = answer.versions.get(resource) == item[
            "version"
        ] and resource not in revisions[-1]["advance"].get("new_identity", [])
        required.extend(
            [
                {
                    "type": "tool.sent",
                    "resource": resource,
                    "version": item["version"],
                    "at_rev": old,
                },
                {"type": "callback.delivered", "resource": resource, "at_rev": final},
                {
                    "type": "result.adopted" if retained else "result.quarantined",
                    "resource": resource,
                    "sent_rev": old,
                    "first_result_rev": final,
                    "at_rev": final,
                },
            ]
        )
        if warmup:
            required.append(
                {
                    "type": "result.adopted",
                    "resource": warmup["held"],
                    "sent_rev": 1,
                    "first_result_rev": final,
                    "at_rev": final,
                }
            )
    else:
        required.extend(
            [
                {"type": "publication.staged", "at_rev": old},
                {"type": "publication.denied", "at_rev": final},
            ]
        )
    if item.get("coalesced"):
        required.append(
            {
                "type": "plan.rejected",
                "through_rev": 2,
                "reason": "STALE_PLAN",
                "at_rev": 3,
            }
        )
    if resource := item.get("duplicate_callback"):
        required.append(
            {
                "type": "callback.delivered",
                "resource": resource,
                "at_rev": final,
                "duplicate": True,
            }
        )
    return {"fixture": data["fixture"], **truth, "required_events": required}
