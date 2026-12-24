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
from streampilot.providers import receipts

from . import _files, _published_storage, _timing, cases, diagnosis, playback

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
            for p in root.iterdir():
                if p.name != ".writer" and (
                    not _files.pending(p, path) or digest(_files.read(p)) != digest(m)
                ):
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


def _start(m: dict, entry: dict, number: int, timestamp: str) -> dict:
    return {
        "manifest_id": m["manifest_id"],
        **entry,
        "attempt": number,
        "retry_of": number - 1 if number > 1 else None,
        "started_utc": timestamp,
    }


def _check_start(file: Path, m: dict, entry: dict, number: int) -> None:
    start = _files.read(file)
    stamp = start.get("started_utc")
    if (
        not isinstance(stamp, str)
        or datetime.fromisoformat(stamp).tzinfo != UTC
        or digest(start) != digest(_start(m, entry, number, stamp))
    ):
        raise ValueError("历史启动记录与清单或重试编号不符")


def _history(root: Path, m: dict, entry: dict) -> list[Path]:
    """Only a terminal pre-link directory can precede the durable start record."""
    parent = _attempts(root, entry)
    attempts = []
    if not parent.exists():
        return attempts
    count = sum(1 for _ in parent.iterdir())
    if count > MAX_ATTEMPTS:
        raise ValueError("启动记录数量超出重试上限")
    for number in range(1, count + 1):
        path = _safe(parent / str(number))
        if not path.is_dir():
            raise ValueError("启动编号不连续，禁止重试")
        start = path / "start.json"
        if number == count and not start.exists():
            for candidate in path.iterdir():
                if not _files.pending(candidate, start):
                    raise ValueError("中断目录已有暂存证据或未知文件，但缺少启动记录")
                _check_start(candidate, m, entry, number)
            break
        if number < count and (path / "seal.json").exists():
            raise ValueError("封存后又有启动记录，禁止重试")
        _check_start(start, m, entry, number)
        attempts.append(path)
    return attempts


def started(root: Path, m: dict, entry: dict) -> bool:
    """An unlinked temporary start record does not authorize a run."""
    return bool(_history(root, m, entry))


def _next_attempt(attempts: list[Path]) -> int:
    number = len(attempts) + 1
    if number > MAX_ATTEMPTS:
        raise ValueError(f"已达重试上限 {MAX_ATTEMPTS}，请检查中断原因并新建实验")
    return number


def begin(root: Path, m: dict, entry: dict) -> Path:
    number = _next_attempt(_history(root, m, entry))
    path = _attempts(root, entry) / str(number)
    path.mkdir(parents=True, exist_ok=True)
    _files.put(
        path / "start.json", _start(m, entry, number, datetime.now(UTC).isoformat())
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


def _seal(folder: Path, attempts: list[Path]) -> dict:
    return {
        "files": _inventory(folder),
        "start": _files.checksum(attempts[-1] / "start.json"),
        "prior_starts": [_files.checksum(a / "start.json") for a in attempts[:-1]],
    }


def _check_seal(folder: Path, attempts: list[Path]) -> None:
    seal = _files.read(attempts[-1] / "seal.json")
    expected = _seal(folder, attempts)
    if seal != expected:
        saved = seal.get("files")
        files = expected["files"]
        missing = (
            sorted(k for k in set(files) | set(saved) if files.get(k) != saved.get(k))
            if isinstance(saved, dict)
            else []
        )
        raise ValueError(f"证据或启动记录缺失或已改变 {folder} {' '.join(missing)}")


def restore(root: Path, m: dict, entry: dict, *, check_retry: bool = False) -> bool:
    target = run_path(root, entry)
    attempts = _history(root, m, entry)
    if attempts and (attempts[-1] / "seal.json").exists() and not target.exists():
        stage = _safe(attempts[-1] / "stage")
        _check_seal(stage, attempts)
        _move(stage, target)
    if target.exists():
        return True
    if check_retry:
        _next_attempt(attempts)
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


def _identity(
    m: dict, entry: dict, result: dict, *, replay_of: dict | None = None
) -> None:
    config = {
        **entry,
        **{k: m[k] for k in ("seed", "mode", "reverse", "timeout_s", "limits")},
    }
    if digest(config) != digest({k: result.get(k) for k in config}):
        raise ValueError("运行的模式、预算、种子或分配与清单不符")
    state = result["state"]
    receipts.check(m["profile"], result, replay_of=replay_of)
    if state["status"] == "NOT_STARTED":
        prefix_error = result.get("preparation_error")
        expected = diagnosis.absence(prefix_error)
        if (
            ("startup_error" in result) == ("preparation_error" in result)
            or (prefix_error and result["mode"] != "same_state")
            or digest(expected) != digest({k: result.get(k) for k in expected})
            or result.get("prefix_restored")
        ):
            raise ValueError("启动失败的原因、终态或空调用证据不完整")
        return
    if "startup_error" in result or "preparation_error" in result:
        raise ValueError("已启动的运行含错误的启动失败标记")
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

    if data["state"]["status"] == "NOT_STARTED":
        if (folder / "state.sqlite3").exists() or (folder / "services").exists():
            raise ValueError("启动失败却存在业务数据库")
        return
    state = data["state"]
    services = folder / "services" / state["run_id"]
    with closing(connect(services / "writes.sqlite3")) as writes:
        for table, column, event in (
            ("deliveries", "attempt_id", "write.sent"),
            ("commits", "server_commit_id", "effect.applied"),
        ):
            ids = [
                row[0]
                for row in writes.execute(
                    f"SELECT {column} FROM {table} ORDER BY rowid"
                )
            ]
            if ids != [o[column] for o in data["observations"] if o["type"] == event]:
                raise ValueError("独立写入数据库与观察记录不符")
    with closing(connect(services / "reads.sqlite3")) as service:
        bounds = dict(service.execute("SELECT seq,upper_ns FROM control_times"))
        if set(bounds) != {
            e["seq"] for e in data["events"] if e["type"] == "control.accepted"
        }:
            raise ValueError("数据库缺少匹配的控制回执")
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
        actual = [dict(row) for row in db.execute("SELECT * FROM runs")]
        if len(actual) != 1:
            raise ValueError("数据库终态与版本不符")
        row = actual[0]
        row["observation"] = json.loads(row["observation"])
        if digest(row) != digest({k: state[k] for k in row}):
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
        _published_storage.verify(db, data, folder / "artifacts" / state["run_id"])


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
    attempts = _history(root, m, entry)
    # Audit the actual bytes after all streams have been flushed. An invalid
    # stage remains unsealed, so it cannot be counted or delivered as complete.
    verified = _read_export(root, m, entry, folder, len(attempts))
    _files.put(attempt / "seal.json", _seal(folder, attempts))
    _move(folder, run_path(root, entry))
    return verified["score"]


def check_read_failure(
    m: dict,
    entry: dict,
    error: dict,
    proof: dict,
    *,
    folder: Path | None = None,
    replay_of: dict | None = None,
) -> None:
    """A failed shared preparation is an actual neutral run, never a measured arm."""
    try:
        state = proof["state"]
        code = state["freeze_reason"]
        failures = [e for e in proof["events"] if e["type"] == "run.failed"]
        identity = {
            "manifest_id": m["manifest_id"],
            "case_id": entry["case_id"],
            "repeat": entry["repeat"],
            "seed": m["seed"],
            "reverse": m["reverse"],
            "timeout_s": m["timeout_s"],
            "limits": m["limits"],
        }
        if (
            code not in {"READ_TIMEOUT", "RUN_TIMEOUT"}
            or error != {"code": code, "category": "budget"}
            or digest({k: proof[k] for k in identity}) != digest(identity)
            or proof["mode"] != m["mode"]
            or proof["mode"] != "same_state"
            or state["status"] != "FAILED"
            or state["inflight"]
            or state["head_id"]
            or state["dispatch_frozen"] is not True
            or state["bindings"]
            or len(failures) != 1
            or failures[0]["reason"] != code
            or failures[0]["epoch"] != state["epoch"]
            or state["policy"] != "full_async"
            or proof["prefix"] is not None
            or not proof["missing"]
            or len(proof["requests"]) != proof["prefix_requests"]
            or len(proof["events"]) != state["seq"]
            or any(
                e["run_id"] != state["run_id"]
                or e["seq"] != i
                or e["type"] in {"publication.staged", "publication"}
                for i, e in enumerate(proof["events"], 1)
            )
            or not any(
                e.get("effect_class") == "read"
                and (
                    e["type"] == "attempt.timed_out"
                    and e["reason"] == code
                    or code == "RUN_TIMEOUT"
                    and (
                        e["type"] == "cancel.completed"
                        or (e["type"] == "result.quarantined" and e["reason"] == code)
                        or (e["type"] == "dispatch.denied" and e["reason"] == "EXPIRED")
                    )
                )
                for e in proof["events"]
            )
        ):
            raise ValueError("中立前缀读取与运行预算、失败原因或尝试不符")
        if folder is not None:
            _check_databases(folder, proof)
        _timing.check(proof, replay_of=replay_of)
    except (KeyError, IndexError, TypeError, AttributeError, sqlite3.Error) as exc:
        raise ValueError("中立前缀读取证明不完整") from exc


def read_prefix(root: Path, m: dict, entry: dict) -> dict:
    data = _files.read(prefix_path(root, entry))
    if (
        data.get("manifest_id") != m["manifest_id"]
        or data.get("case_id") != entry["case_id"]
        or data.get("repeat") != entry["repeat"]
        or not {"prefix", "error", "preparation_ns"} <= data.keys()
    ):
        raise ValueError("中立前缀属于其他实验")
    p = data["prefix"]
    pair = {
        "case_id": entry["case_id"],
        "repeat": entry["repeat"],
        **{k: m[k] for k in ("seed", "reverse", "timeout_s")},
    }
    if (
        (p is None) != (data["error"] is not None)
        or type(data["preparation_ns"]) is not int
        or data["preparation_ns"] < 0
        or (
            p is not None
            and (
                not isinstance(p, dict)
                or p.get("schema_version") != 1
                or digest(p.get("pair")) != digest(pair)
                or not isinstance(p.get("state"), dict)
                or digest(p["state"]) != p.get("digest")
            )
        )
    ):
        raise ValueError("中立前缀内容已改变")
    if "read_failure" in data:
        check_read_failure(m, entry, data["error"], data["read_failure"])
    elif (data["error"] or {}).get("code") == "READ_TIMEOUT":
        raise ValueError("中立前缀缺少读取超时证明")
    return data


def verify_execution(
    folder: Path, m: dict, entry: dict, data: dict, *, replay_of: dict | None = None
) -> dict:
    """One audit for a freshly exported stage, a sealed run or offline re-execution."""
    try:
        _identity(m, entry, data, replay_of=replay_of)
        _check_databases(folder, data)
        if data["events"]:
            _timing.check(data, replay_of=replay_of)
        artifacts = _safe(folder / "artifacts" / data["state"].get("run_id", ""))
        data = {**data, "artifacts": artifacts}
        data["score"] = diagnosis.score(data, diagnosis.replay_command(entry))
        data["digests"] = playback.digests(data)
        return data
    except (
        KeyError,
        OSError,
        TypeError,
        AttributeError,
        IndexError,
        sqlite3.Error,
    ) as exc:
        raise ValueError("运行证据不完整或数据库损坏") from exc


def _read_export(root: Path, m: dict, entry: dict, folder: Path, attempt: int) -> dict:
    try:
        if digest(_files.read(folder / "manifest.json")) != digest(_header(m, entry)):
            raise ValueError("运行清单不符")
        data = _files.read(folder / "run.json")
        if data["attempt"] != attempt:
            raise ValueError("运行启动编号不一致")
        data["prefix"] = None
        if m["mode"] == "same_state":
            if data["prefix_sha256"] != _files.checksum(prefix_path(root, entry)):
                raise ValueError("配对的中立前缀已改变")
            prepared = read_prefix(root, m, entry)
            if prepared["error"] != data.get("preparation_error"):
                raise ValueError("中立前缀制备的失败证据不符")
            data["prefix"] = prepared["prefix"] if data["prefix_restored"] else None
            data["preparation_ns"] = prepared["preparation_ns"]
        for stream in _STREAMS:
            with (folder / f"{stream}.jsonl").open(encoding="utf-8") as f:
                data[stream] = [json.loads(line) for line in f]
        data = verify_execution(folder, m, entry, data)
        artifacts = folder / "artifacts"
        if digest(_files.read(artifacts / "inputs.json")) != digest(_inputs(m, entry)):
            raise ValueError("合成输入或日程不符")
        score = _files.read(folder / "scores.json")
        if digest(score) != digest(data["score"]):
            raise ValueError("归档评分与离线复评不一致")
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


def read_run(root: Path, m: dict, entry: dict) -> dict:
    """Validate bytes and attribution; reopen actual workbooks and rerun the oracle."""
    folder = run_path(root, entry)
    attempts = _history(root, m, entry)
    if not attempts or not folder.is_dir() or entry not in m["runs"]:
        raise ValueError(f"清单中的运行不存在或尚未完成 {folder}")
    _check_seal(folder, attempts)
    return _read_export(root, m, entry, folder, len(attempts))
