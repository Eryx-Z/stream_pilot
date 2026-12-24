"""Offline only. Reproduce the two relevant 17da111e evaluator branches."""

import os
from collections.abc import Callable
from pathlib import Path

from .protocol import Task
from .site import EXPECTED
from .source import verified

PUNKT = {
    "abbrev_types.txt": "92a3e070f43d9b4c5534758ca40ad7343b04e7e29bfe0c2eb658a39445a4f779",
    "collocations.tab": "8e2da1225e4dd2cc9dba261ee231ccb134859e21b46006e7f472c5ee269af0cf",
    "ortho_context.tab": "4bbcca25ed3d3f06c02402abf8419b9f033b8adc06e7b482eca4e45f81a5dc4c",
    "sent_starters.txt": "f3f8535483e1dba487241b764945168123bca3209a9645e59acd1225dc76edac",
}
Tokenize = Callable[[str], list[str]]


def tokenizer() -> Tokenize:
    import nltk

    if nltk.__version__ != "3.9.2" or not os.getenv("NLTK_DATA"):
        raise ValueError("请指定 NLTK_DATA 并使用 nltk 3.9.2")
    root = Path(os.environ["NLTK_DATA"]).resolve()
    for name, digest in PUNKT.items():
        verified(root / "tokenizers/punkt_tab/english" / name, digest)
    nltk.data.path[:] = [str(root)]
    nltk.word_tokenize("ready")
    return nltk.word_tokenize


def _clean(text: str) -> str:
    if text[:1] in ("'", '"') and text.endswith(text[0]):
        text = text[1:-1]
    return text.lower()


def match(ref: dict, path: str, answer: str, tokenize: Tokenize) -> bool:
    if ref["eval_types"] == ["url_match"] and ref["url_note"] == "GOLD in PRED":
        urls = ref["reference_url"].split(" |OR| ")
        pred = ("__SHOPPING__" + path).removesuffix("/")
        return any(url.removesuffix("/") in pred for url in urls)
    if ref["eval_types"] != ["string_match"] or set(ref["reference_answers"]) != {
        "must_include"
    }:
        raise ValueError("不支持此评测规则")
    pred = _clean(answer)
    tokens = set(tokenize(pred))
    tokens.update(part for token in tuple(tokens) for part in token.split("/"))

    def includes(value: str) -> bool:
        word = _clean(value)
        return word in (tokens if len(tokenize(word)) == 1 else pred)

    return all(
        any(includes(v) for v in term.split(" |OR| "))
        for term in ref["reference_answers"]["must_include"]
    )


def _verify(
    task: Task, index: int, stage: dict, prev: dict | None, seen: set[str]
) -> None:
    actions = stage["actions"]
    observations = stage["observations"]
    reset = stage["reset"]
    if (
        stage["task_id"] != task.task_id
        or stage["old_task_id"] != task.old_task_id
        or stage["variant"] != task.variant
        or stage["stage"] != index
        or stage["num_actions"] != len(actions)
        or not 1 <= len(actions) <= 51
        or len(actions) != len(observations)
        or observations[0]["path"] != task.start
        or actions[-1]["action"] != "STOP"
        or any(a["action"] == "STOP" for a in actions[:-1])
        or reset["state"] != "Ready for duty!"
        or reset["before"] != EXPECTED
        or reset["after"] != EXPECTED
        or not reset["removed"]
        or reset["container_id"] in seen
    ):
        raise ValueError("阶段轨迹或重置证据无效")
    seen.add(reset["container_id"])
    updates = []
    k = None
    if index:
        if not prev or prev["status"] != "complete":
            raise ValueError("缺少已完成的前序轨迹")
        n = len(prev["actions"])
        start = prev["observed_at"] or 0
        k = start + (n - start) // 2 if len(task.updates) == 2 else int(0.6 * n)
        updates = [*prev["updates"], {"k": k, "update": task.updates[index - 1]}]
        if (
            actions[:k] != prev["actions"][:k]
            or stage["n_previous"] != n
            or observations[: k + 1] != prev["observations"][: k + 1]
        ):
            raise ValueError("重放前缀不匹配")
    if stage["updates"] != updates or stage["observed_at"] != k or stage["k"] != k:
        raise ValueError("改口历史或切点不匹配")


def report(tasks: list[Task], records: dict, refs: dict, tokenize: Tokenize) -> dict:
    seen = set()
    stages = []
    matches = triggered = finished = 0
    for task in tasks:
        for index in range(len(task.updates) + 1):
            record = records.get((task.task_id, index))
            row = {
                "task_id": task.task_id,
                "old_task_id": task.old_task_id,
                "variant": task.variant,
                "stage": index,
                "status": "missing",
                "nontrigger_reason": "missing" if index else None,
                "matches_final_reference": None,
            }
            stages.append(row)
            if not record:
                continue
            for key in (
                "status",
                "num_actions",
                "k",
                "n_previous",
                "observed_at",
                "budget",
                "extra_steps",
                "stop_reason",
                "nontrigger_reason",
                "error",
                "seconds",
            ):
                row[key] = record.get(key)
            row["reset_seconds"] = record["reset"].get("seconds")
            row["model_calls"] = len(record["calls"])
            if index and row["observed_at"] is not None:
                triggered += 1
            if row["status"] != "complete":
                continue
            _verify(task, index, record, records.get((task.task_id, index - 1)), seen)
            result = match(
                refs[task.task_id],
                record["observations"][-1]["path"],
                record["actions"][-1]["text"],
                tokenize,
            )
            row["matches_final_reference"] = result
            if index == len(task.updates):
                finished += 1
                matches += int(result)
    return {
        "label": "InterruptBench shopping local adaptation",
        "official": False,
        "planned_tasks": len(tasks),
        "planned_updates": len(stages) - len(tasks),
        "triggered": triggered,
        "completed_final": finished,
        "final_matches": matches,
        "stages": stages,
    }
