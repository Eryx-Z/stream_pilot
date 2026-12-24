"""Matched experiments. No participant is constructed during archive inspection."""

import asyncio
import sqlite3
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

from streampilot.core.journal import digest
from streampilot.execution.semantic import ProviderError
from streampilot.providers.spec import Provider

from . import _files, archive, diagnosis, driver, manifest, playback, trial


def _options(m: dict, entry: dict) -> dict:
    return {
        "repeat": entry["repeat"],
        "seed": m["seed"],
        "reverse": m["reverse"],
        "timeout_s": m["timeout_s"],
        **m["limits"],
    }


async def _prepare(m: dict, entry: dict, *, replay_of: dict | None = None) -> dict:
    started = time.monotonic_ns()
    prefix = error = None
    evidence = {}
    with TemporaryDirectory() as temp:
        try:
            prefix = await trial.prepare(
                Path(temp),
                entry["case_id"],
                barriers=playback._Timeline(replay_of) if replay_of else None,
                **_options(m, entry),
            )
        except (TimeoutError, driver._Missing) as exc:
            code = "RUN_TIMEOUT" if isinstance(exc, TimeoutError) else str(exc)
            with sqlite3.connect(Path(temp) / "state.sqlite3") as db:
                state = db.execute("SELECT freeze_reason FROM runs").fetchone()
            db.close()
            if state and state[0] in {
                "TOOL_BUDGET",
                "REQUEST_BUDGET",
                "RUN_TIMEOUT",
                "READ_TIMEOUT",
            }:
                code = state[0]
            error = {
                "code": code,
                "category": "budget"
                if code.endswith(("_BUDGET", "_TIMEOUT"))
                else "infrastructure",
            }
            if isinstance(exc, driver._PreparationReadFailure):
                proof = {
                    **exc.evidence,
                    "manifest_id": m["manifest_id"],
                    "case_id": entry["case_id"],
                    "repeat": entry["repeat"],
                    "seed": m["seed"],
                    "reverse": m["reverse"],
                }
                archive.check_read_failure(
                    m, entry, error, proof, folder=Path(temp), replay_of=replay_of
                )
                evidence["read_failure"] = proof
    return {
        "manifest_id": m["manifest_id"],
        "case_id": entry["case_id"],
        "repeat": entry["repeat"],
        "preparation_ns": time.monotonic_ns() - started,
        "prefix": prefix,
        "error": error,
        **evidence,
    }


def _not_started(
    m: dict, entry: dict, folder: Path, prefix_error: dict | None = None
) -> dict:
    # This arm belongs to the denominator but never obtained a runtime or a permit.
    result = {
        **entry,
        **{k: m[k] for k in ("mode", "seed", "reverse", "timeout_s", "limits")},
        **diagnosis.absence(prefix_error),
        "artifacts": folder / "artifacts",
    }
    result["score"] = trial.rescore(entry["case_id"], result, reverse=m["reverse"])
    return result


async def _execute(
    folder: Path,
    m: dict,
    entry: dict,
    provider: Provider | None,
    preparation: dict | None,
) -> dict:
    if preparation and preparation["error"]:
        return _not_started(m, entry, folder, preparation["error"])
    try:
        planner = provider.factory() if provider else None
    except (OSError, ProviderError) as exc:
        if isinstance(exc, ProviderError) and exc.code != "MODEL_UNAVAILABLE":
            raise ValueError("提供器初始化被拒绝，检查配置和模型身份") from None
        return _not_started(m, entry, folder)
    if provider and (
        planner is None
        or (
            "transport" in m["profile"]
            and getattr(planner, "profile_id", None) != digest(m["profile"])
        )
        or any(
            getattr(planner, key, None) != m["profile"][key]
            for key in ("provider", "model")
        )
    ):
        raise ValueError("提供器实例与冻结的模型标识不符")
    return await trial.run(
        folder,
        entry["case_id"],
        policy=entry["policy"],
        mode=m["mode"],
        planner=planner,
        prefix=preparation["prefix"] if preparation else None,
        **_options(m, entry),
    )


async def _parallel(
    root: Path,
    m: dict,
    provider: Provider,
    pending: list[int],
    account: Callable[[int, dict], None],
) -> None:
    """One session per slot. The parent owns the archive lock through shutdown."""
    prepared: dict[Path, dict] = {}
    prefixes = {}
    if m["mode"] == "same_state":
        # Prepare every pair before starting the first measured session.
        for index in pending:
            entry = m["runs"][index]
            path = archive.prefix_path(root, entry)
            if path not in prepared:
                if not path.exists():
                    _files.put(path, await _prepare(m, entry))
                prepared[path] = archive.read_prefix(root, m, entry)
            prefixes[index] = prepared[path]

    remaining = iter(pending)

    async def persist[T](operation: Callable[..., T], *args: object) -> T:
        write = io.submit(operation, *args)
        done = asyncio.wrap_future(write)
        try:
            return await asyncio.shield(done)
        except asyncio.CancelledError:
            # Withdraw queued admissions. Let started writes and completed
            # sessions' seals drain without blocking the event loop.
            if operation is archive.begin:
                write.cancel()
            await done
            raise

    async def worker() -> None:
        # No await between taking the next FIFO entry and submitting its start.
        for index in remaining:
            entry = m["runs"][index]
            stage = await persist(archive.begin, root, m, entry)
            result = await _execute(
                stage, m, entry, provider, deepcopy(prefixes.get(index))
            )
            score = await persist(archive.finish, root, m, entry, stage, result)
            account(index, score)

    # Serialize durable starts, audits and seals outside the sessions' event loop.
    # Join a write already in progress before the outer writer can release its lock.
    width = min(len(pending), m["execution"]["workers"])
    with ThreadPoolExecutor(max_workers=1) as io:
        tasks = [asyncio.create_task(worker()) for _ in range(width)]
        batch = asyncio.gather(*tasks)
        try:
            await asyncio.shield(batch)
        except BaseException:
            # Loop shutdown may already have cancelled the workers. Do not
            # interrupt their cleanup or queued seals with a second signal.
            for task in tasks:
                if not task.cancelling():
                    task.cancel()
            drain = asyncio.gather(batch, *tasks, return_exceptions=True)
            while not drain.done():
                try:
                    await asyncio.shield(drain)
                except asyncio.CancelledError:
                    continue
            raise


async def evaluate(
    root: Path,
    m: dict,
    *,
    provider: Provider | None = None,
    progress: Callable[[dict, dict], None] | None = None,
    preserve_interrupted: bool = False,
) -> dict:
    if type(preserve_interrupted) is not bool:
        raise ValueError("保留中断回合选项须为布尔值")
    manifest.validate(m)
    profile = provider.profile if provider else manifest.fixture_profile()
    identity = digest(m["profile"])
    if digest(profile) != identity or (provider and provider.profile_id != identity):
        raise ValueError("提供器、模型或配置版本与清单不符")
    parallel = m["execution"]["workers"] > 1
    if parallel:
        m = deepcopy(m)
    summary = {
        "planned": len(m["runs"]),
        "completed": 0,
        "skipped": 0,
        "triggered": 0,
        "strict_success": 0,
        "final_success": 0,
    }
    if preserve_interrupted:
        summary["interrupted"] = 0

    cursor = 0
    scores: dict[int, dict | None] = {}

    def account(index: int, score: dict | None) -> None:
        nonlocal cursor
        if score is not None:
            summary["completed"] += 1
            for key in ("triggered", "strict_success", "final_success"):
                summary[key] += int(score[key])
        if not progress:
            return
        if not parallel:
            if score is not None:
                progress(m["runs"][index], score)
            return
        # Only progress waits for earlier entries. Seals and refill never do.
        scores[index] = score
        while cursor in scores:
            ready = scores.pop(cursor)
            if ready is not None:
                progress(m["runs"][cursor].copy(), ready)
            cursor += 1

    with archive.writer(root, m):
        pending = []
        # Validate every existing archive before making even the first new call.
        for index, entry in enumerate(m["runs"]):
            if archive.restore(
                root, m, entry, check_retry=parallel and not preserve_interrupted
            ):
                account(index, archive.read_run(root, m, entry)["score"])
                summary["skipped"] += 1
            elif preserve_interrupted and archive.started(root, m, entry):
                summary["interrupted"] += 1
                account(index, None)
            else:
                pending.append(index)
        if parallel and provider:
            await _parallel(root, m, provider, pending, account)
            return summary
        for index in pending:
            entry = m["runs"][index]
            preparation = None
            if m["mode"] == "same_state":
                path = archive.prefix_path(root, entry)
                if not path.exists():
                    _files.put(path, await _prepare(m, entry))
                preparation = archive.read_prefix(root, m, entry)
            stage = archive.begin(root, m, entry)
            result = await _execute(stage, m, entry, provider, preparation)
            account(index, archive.finish(root, m, entry, stage, result))
    return summary


async def replay(root: Path, entry: dict) -> dict:
    """Unconditionally offline. Recreate active state, then compare every evidence stream."""
    m = manifest.load(root / "manifest.json", analysis=True)
    code = manifest.code_identity()
    if any(code[k] != m["code"].get(k) for k in ("sha256", "version")):
        raise ValueError("重放需要与原实验完全相同的代码和软件版本")
    changes = [
        k
        for k, v in (("code", code), ("environment", manifest.environment()))
        if m[k] != v
    ]
    if entry not in m["runs"]:
        raise ValueError("清单中没有该场景、策略与重复编号")
    previous = archive.read_run(root, m, entry)
    with TemporaryDirectory() as tmp:
        if previous.get("preparation_error"):
            proof = archive.read_prefix(root, m, entry).get("read_failure")
            prep = await _prepare(m, entry, replay_of=proof)
            if prep["error"] != previous["preparation_error"]:
                raise ValueError("重放与原中立前缀失败记录不一致")
            if (proof is None) != ("read_failure" not in prep) or (
                proof
                and playback.preparation_digest(proof)
                != playback.preparation_digest(prep["read_failure"])
            ):
                raise ValueError("重放的中立前缀读取与原始证据不符")
            current = _not_started(m, entry, Path(tmp), prep["error"])
        elif previous.get("startup_error"):
            # Reconstruct the recorded pre-call failure, never retry a live factory.
            current = _not_started(m, entry, Path(tmp))
        else:
            planner = playback.Playback(previous)
            current = await trial.run(
                Path(tmp),
                entry["case_id"],
                policy=entry["policy"],
                mode=m["mode"],
                planner=planner,
                barriers=planner.timeline,
                prefix=(
                    archive.read_prefix(root, m, entry)["prefix"]
                    if m["mode"] == "same_state"
                    else None
                ),
                **_options(m, entry),
            )
            if planner.remaining:
                raise ValueError("重放未消费全部模型调用记录")
        try:
            current = archive.verify_execution(
                Path(tmp), m, entry, current, replay_of=previous
            )
        except ValueError as exc:
            raise ValueError(f"重放证据无效，{exc}") from exc
        digests = current["digests"]
        different = [k for k in digests if digests[k] != previous["digests"][k]]
        if different:
            raise ValueError(f"重放证据不一致 {', '.join(different)}")
    return {
        "digests": digests,
        "strict_success": current["score"]["strict_success"],
        "first_issue": previous["score"]["first_issue"],
        "identity_changes": changes,
    }
