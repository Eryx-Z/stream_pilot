"""Collection never imports the evaluator or receives its judgments."""

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic

from .protocol import Participant, Task, play, stage_plan
from .site import Lab


def save(path: Path, data: dict) -> None:
    with path.open("x", encoding="utf-8") as file:
        json.dump(data, file, ensure_ascii=False, indent=2, allow_nan=False)
        file.write("\n")


def filename(task: Task, stage: int) -> str:
    return f"stage-{task.task_id:03}-{stage}.json"


def collect(
    tasks: list[Task],
    lab: Lab,
    browser: Callable,
    participant: Participant,
    out: Path,
    checkpoint: Callable = lambda: None,
) -> None:
    for task in tasks:
        previous = None
        for index in range(len(task.updates) + 1):
            checkpoint()
            path = out / filename(task, index)
            if path.exists():
                raise FileExistsError(path.name)
            record = stage_plan(task, index, previous)
            record.update(started=datetime.now(UTC).isoformat(), reset={}, browser={})
            started = monotonic()
            phase = "reset"
            print(path.name, "planned k", record["k"], flush=True)
            try:
                if record["status"] != "skipped":
                    with lab.reset(record["reset"]) as origin:
                        checkpoint()
                        phase = "login"
                        with browser(origin, task.start, record["browser"]) as page:
                            phase = "trajectory"
                            play(task, record, previous, page, participant)
                            phase = "teardown"
            except (Exception, KeyboardInterrupt) as error:
                interrupted = isinstance(error, KeyboardInterrupt)
                record.update(
                    status="interrupted" if interrupted else "failed",
                    error=type(error).__name__,
                    phase=phase,
                )
                if index and record["observed_at"] is None:
                    record["nontrigger_reason"] = (
                        "interrupted" if interrupted else phase
                    )
                if (
                    interrupted
                    or phase == "teardown"
                    or record["reset"].get("removed") is False
                ):
                    raise
            finally:
                record["seconds"] = round(monotonic() - started, 3)
                record["num_actions"] = len(record["actions"])
                save(path, record)
                print(
                    path.name,
                    record["status"],
                    "observed",
                    record["observed_at"],
                    "N",
                    record["num_actions"],
                    record.get("error", ""),
                    flush=True,
                )
            previous = record
