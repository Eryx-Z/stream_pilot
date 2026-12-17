"""Crash-safe single-writer archive. A durable seal precedes the final directory rename."""

import fcntl
import json
import os
import re
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from streampilot.core.journal import digest, encode

from . import _files, cases, diagnosis, playback

MAX_ATTEMPTS = 3
_STREAMS = ("events", "observations", "requests", "service")


def _safe(path: Path) -> Path:
    if path.resolve() != path.absolute():
        raise ValueError(f"归档目录越界 {path}")
    return path


def run_path(root: Path, entry: dict) -> Path:
    key, policy, repeat = entry["case_id"], entry["policy"], entry["repeat"]
    if (
        not re.fullmatch(r"[a-z0-9-]+\.[ABC]", key)
        or policy not in cases.POLICIES
        or type(repeat) is not int
        or repeat < 1
    ):
        raise ValueError("场景、策略或重复编号无效")
    return _safe(root.resolve() / "runs" / key / policy / str(repeat))


def prefix_path(root: Path, entry: dict) -> Path:
    return _safe(
        root.resolve() / "prefixes" / entry["case_id"] / f"{entry['repeat']}.json"
    )


def _attempts(root: Path, entry: dict) -> Path:
    relative = run_path(root, entry).relative_to(root.resolve() / "runs")
    return _safe(root.resolve() / ".attempts" / relative)


@contextmanager
def writer(root: Path, m: dict) -> Iterator[None]:
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    with _safe(root / ".writer").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("实验目录已有写入者") from exc
        path = root / "manifest.json"
        if path.exists():
            if digest(_files.read(path)) != digest(m):
                raise ValueError("目录已有不同清单，禁止混用或覆盖")
        else:
            if any(p.name != ".writer" for p in root.iterdir()):
                raise ValueError("非空目录缺少原清单，禁止覆盖")
            _files.put(path, m)
        yield


def _inventory(path: Path) -> dict:
    records = {}
    for file in path.rglob("*"):
        if file.is_symlink():
            raise ValueError("证据不能包含符号链接")
        if file.is_file():
            records[file.relative_to(path).as_posix()] = _files.checksum(file)
    return records


def _latest(root: Path, entry: dict) -> Path | None:
    parent = _attempts(root, entry)
    if not parent.exists():
        return None
    count = sum(1 for _ in parent.iterdir())
    for number in range(1, count + 1):
        if not _safe(parent / str(number)).is_dir():
            raise ValueError("启动记录缺失，禁止重试")
    return parent / str(count) if count else None


def begin(root: Path, m: dict, entry: dict) -> Path:
    last = _latest(root, entry)
    number = int(last.name) + 1 if last else 1
    if number > MAX_ATTEMPTS:
        raise ValueError(f"已达重试上限 {MAX_ATTEMPTS}，请检查中断原因并新建实验")
    path = _attempts(root, entry) / str(number)
    path.mkdir(parents=True)
    _files.put(
        path / "start.json",
        {
            "manifest_id": m["manifest_id"],
            **entry,
            "attempt": number,
            "retry_of": number - 1 if last else None,
            "started_utc": datetime.now(UTC).isoformat(),
        },
    )
    folder = path / "stage"
    folder.mkdir()
    _files.sync(path.parent)
    return folder


def _move(stage: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        raise ValueError("该运行已归档，禁止覆盖")
    stage.rename(target)
    _files.sync(target.parent)
    _files.sync(stage.parent)


def _check_seal(folder: Path, attempt: Path) -> None:
    seal = _files.read(attempt / "seal.json")
    files = _inventory(folder)
    if seal.get("files") != files or seal.get("start") != _files.checksum(
        attempt / "start.json"
    ):
        missing = sorted(
            k
            for k in set(files) | set(seal.get("files", {}))
            if files.get(k) != seal.get("files", {}).get(k)
        )
        raise ValueError(f"证据缺失或已改变 {folder} {' '.join(missing)}")


def restore(root: Path, m: dict, entry: dict) -> bool:
    target = run_path(root, entry)
    last = _latest(root, entry)
    if last and (last / "seal.json").exists() and not target.exists():
        stage = _safe(last / "stage")
        _check_seal(stage, last)
        _move(stage, target)
    if target.exists():
        return True
    if last:
        for number in range(1, int(last.name) + 1):
            path = last.parent / str(number)
            if (path / "seal.json").exists():
                raise ValueError("已封存的运行缺失，不得重新派发")
            if (path / "start.json").exists():
                start = _files.read(path / "start.json")
                if start.get("manifest_id") != m["manifest_id"]:
                    raise ValueError("中断的运行属于不同清单")
    return False


def _inputs(m: dict, entry: dict) -> dict:
    key = entry["case_id"]
    return {
        "fixture": cases.fixture(key),
        "schedule": cases.deliveries(key, reverse=m["reverse"]),
    }


def _header(m: dict, entry: dict) -> dict:
    return {
        **{k: v for k, v in m.items() if k not in ("cases", "runs", "policies")},
        **entry,
        "case": cases.describe(entry["case_id"]),
    }


def _identity(m: dict, entry: dict, result: dict) -> None:
    config = {
        **entry,
        **{k: m[k] for k in ("seed", "mode", "reverse", "timeout_s", "limits")},
    }
    if digest(config) != digest({k: result.get(k) for k in config}):
        raise ValueError("运行的模式、预算、种子或分配与清单不符")
    if result.get("preparation_error"):
        if result["mode"] != "same_state" or result["events"] or result["requests"]:
            raise ValueError("中立前缀失败记录不一致")
        return
    state = result["state"]
    if (
        not result["events"]
        or not re.fullmatch(r"[a-f0-9]{32}", state["run_id"])
        or state["policy"] != entry["policy"]
        or state["seq"] != len(result["events"])
        or any(
            e["seq"] != i or e["run_id"] != state["run_id"] or e["schema_version"] != 1
            for i, e in enumerate(result["events"], 1)
        )
    ):
        raise ValueError("事件、策略或状态版本不一致")
    if result["mode"] == "same_state" and result["prefix"] is None:
        if not result["missing"] or result["prefix_requests"] != len(
            result["requests"]
        ):
            raise ValueError("未完成中立前缀却存在待测模型调用")
    elif (result["mode"] == "same_state") != (result["prefix"] is not None):
        raise ValueError("前缀与运行模式不一致")


def _check_databases(folder: Path, data: dict) -> None:
    """Reconcile control bounds, independent sends and the original journal, read-only."""

    def connect(file: Path) -> sqlite3.Connection:
        return sqlite3.connect(file.as_uri() + "?mode=ro&immutable=1", uri=True)

    if data.get("preparation_error"):
        return
    state = data["state"]
    path = folder / "services" / state["run_id"] / "reads.sqlite3"
    with closing(connect(path)) as service:
        bounds = dict(service.execute("SELECT seq,upper_ns FROM control_times"))
        reads = [
            {**json.loads(body), "type": kind, "attempt_id": attempt, "mono_ns": at}
            for kind, attempt, at, body in service.execute(
                "SELECT event_type,attempt_id,mono_ns,data FROM activity ORDER BY rowid"
            )
        ]
        if digest(reads) != digest(data["service"]):
            raise ValueError("独立服务数据库与读取回执不符")
    with closing(connect(folder / "state.sqlite3")) as db:
        db.row_factory = sqlite3.Row
        actual = db.execute("""SELECT run_id,status,epoch,accepted_rev,applied_rev,plan_version,
                           head_id,seq,freeze_reason,policy FROM runs""").fetchall()
        if len(actual) != 1 or any(state[k] != v for k, v in dict(actual[0]).items()):
            raise ValueError("数据库终态与版本不符")
        events = []
        for event in db.execute("SELECT * FROM events ORDER BY seq"):
            header = dict(event)
            payload = json.loads(header.pop("payload"))
            if header["seq"] in bounds:
                header["t_accept_upper"] = bounds[header["seq"]]
            events.append({**payload, **header, "schema_version": 1})
        if digest(events) != digest(data["events"]):
            raise ValueError("数据库事件或控制回执与导出记录不符")


def finish(root: Path, m: dict, entry: dict, folder: Path, result: dict) -> dict:
    _identity(m, entry, result)
    attempt = folder.parent
    meta = {
        k: v
        for k, v in result.items()
        if k not in (*_STREAMS, "prefix", "score", "artifacts")
    }
    meta["attempt"] = int(attempt.name)
    if m["mode"] == "same_state":
        meta["prefix_sha256"] = _files.checksum(prefix_path(root, entry))
        meta["prefix_restored"] = result["prefix"] is not None
        if meta["prefix_restored"] and digest(result["prefix"]) != digest(
            read_prefix(root, m, entry)["prefix"]
        ):
            raise ValueError("重建的中立前缀与该配对不符")
    _files.put(folder / "manifest.json", _header(m, entry))
    _files.put(folder / "run.json", meta)
    _files.put(folder / "artifacts" / "inputs.json", _inputs(m, entry))
    _files.put(folder / "artifacts" / "normalized.json", playback.digests(result))
    score = diagnosis.score(result, diagnosis.replay_command(entry))
    _files.put(folder / "scores.json", score)
    for stream in _STREAMS:
        with (folder / f"{stream}.jsonl").open("x", encoding="utf-8") as f:
            for row in result[stream]:
                f.write(encode(row) + "\n")
            f.flush()
            os.fsync(f.fileno())
    _files.sync(folder)
    _files.put(
        attempt / "seal.json",
        {"files": _inventory(folder), "start": _files.checksum(attempt / "start.json")},
    )
    _move(folder, run_path(root, entry))
    return score


def read_prefix(root: Path, m: dict, entry: dict) -> dict:
    data = _files.read(prefix_path(root, entry))
    if (
        data["manifest_id"] != m["manifest_id"]
        or data["case_id"] != entry["case_id"]
        or data["repeat"] != entry["repeat"]
    ):
        raise ValueError("中立前缀属于其他实验")
    p = data["prefix"]
    if p is not None and digest(p["state"]) != p["digest"]:
        raise ValueError("中立前缀内容已改变")
    return data


def read_run(root: Path, m: dict, entry: dict) -> dict:
    """Validate bytes and attribution; reopen actual workbooks and rerun the oracle."""
    folder = run_path(root, entry)
    try:
        attempt = _latest(root, entry)
        if not attempt or not folder.is_dir() or entry not in m["runs"]:
            raise ValueError(f"清单中的运行不存在或尚未完成 {folder}")
        _check_seal(folder, attempt)
        if digest(_files.read(folder / "manifest.json")) != digest(_header(m, entry)):
            raise ValueError("运行清单不符")
        data = _files.read(folder / "run.json")
        if data["attempt"] != int(attempt.name):
            raise ValueError("运行启动编号不一致")
        data["prefix"] = None
        if m["mode"] == "same_state":
            if data["prefix_sha256"] != _files.checksum(prefix_path(root, entry)):
                raise ValueError("配对的中立前缀已改变")
            prepared = read_prefix(root, m, entry)
            data["prefix"] = prepared["prefix"] if data["prefix_restored"] else None
            data["preparation_ns"] = prepared["preparation_ns"]
        for stream in _STREAMS:
            with (folder / f"{stream}.jsonl").open(encoding="utf-8") as f:
                data[stream] = [json.loads(line) for line in f]
        _identity(m, entry, data)
        _check_databases(folder, data)
        artifacts = folder / "artifacts"
        data["artifacts"] = _safe(artifacts / data["state"].get("run_id", ""))
        if digest(_files.read(artifacts / "inputs.json")) != digest(_inputs(m, entry)):
            raise ValueError("合成输入或日程不符")
        score = _files.read(folder / "scores.json")
        data["score"] = diagnosis.score(data, diagnosis.replay_command(entry))
        if digest(score) != digest(data["score"]):
            raise ValueError("归档评分与离线复评不一致")
        data["digests"] = playback.digests(data)
        if data["digests"] != _files.read(artifacts / "normalized.json"):
            raise ValueError("归档的事件或工作簿摘要不一致")
        return data
    except (
        KeyError,
        OSError,
        TypeError,
        AttributeError,
        IndexError,
        sqlite3.Error,
    ) as exc:
        raise ValueError(f"运行证据不完整 {folder}") from exc
