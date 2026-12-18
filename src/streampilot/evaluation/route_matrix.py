"""Preregister and run exploratory H3. All three arms share one FIFO."""

import asyncio
import random
import time
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, suppress
from pathlib import Path

from streampilot.core.journal import digest
from streampilot.providers import profiles
from streampilot.providers.spec import Provider

from . import _files, archive, experiments, manifest, report

_ARMS = ("small", "main", "routed")
_SEED = 20261218


def _check_providers(studies: dict, providers: dict[str, Provider]) -> None:
    for arm, provider in providers.items():
        if not (
            provider.profile_id
            == digest(provider.profile)
            == digest(studies[arm]["profile"])
        ):
            raise ValueError(f"H3 {arm} 提供器与冻结模型不符")


def _schedule(studies: dict) -> dict:
    """Reconstruct the protocol even when reading an archive on another host."""
    m = studies["main"]
    workers = m["execution"]["workers"]
    if (
        workers not in (1, 6)
        or m["split"] == "holdout"
        and (workers != 6 or m["diagnostic"])
        or m["seed"] != _SEED
        or m["repeats"] != 1
        or m["policies"] != ["patch_async"]
        or m["reverse"]
        or m["timeout_s"] != 180
        or m["limits"]
        != {
            "max_requests": 12,
            "max_tools": 40,
            "model_timeout_s": 30,
            "read_timeout_s": 15,
        }
    ):
        raise ValueError("H3 须使用固定预算与单轮分配，留出须为完整六槽实验")
    common = {
        digest({k: v for k, v in study.items() if k not in ("manifest_id", "profile")})
        for study in studies.values()
    }
    if len(common) != 1:
        raise ValueError("H3 三组的场景、配置、环境或代码不一致")
    route = studies["routed"]["profile"]
    if route["provider"] != "llama.cpp-route" or route["model"] != "H3":
        raise ValueError("混合组须使用登记的 H3 路由")
    for arm, model in (("small", profiles.SMALL), ("main", profiles.QWEN4)):
        profile = studies[arm]["profile"]
        if (
            profile["provider"] != profiles.LOCAL
            or profile["model"] != model
            or profile.get("endpoint_hash") != digest(profiles.default_endpoint(model))
            or profile.get("max_output_tokens") != 1024
            or digest(route.get(arm)) != digest(profile)
        ):
            raise ValueError(f"H3 {arm} 与登记的本机模型或路由子配置不符")

    # Match the ordinary one-policy manifest's pair order, then continue the
    # same random stream for the three labels. Policy always stays patch_async.
    rng = random.Random(_SEED)
    pairs = list(m["cases"])
    rng.shuffle(pairs)
    runs = []
    for pair, entry in zip(pairs, m["runs"], strict=True):
        if pair["case_id"] != entry["case_id"]:
            raise ValueError("H3 配对顺序与单组清单不符")
        arms = list(_ARMS)
        rng.shuffle(arms)
        for arm in arms:
            runs.append(
                {
                    "ordinal": len(runs) + 1,
                    "arm": arm,
                    "task_id": pair["task_id"],
                    "position": pair["position"],
                    **entry,
                }
            )
    plan = {
        "schema_version": 1,
        "hypothesis": "H3",
        "split": m["split"],
        "mode": m["mode"],
        "seed": _SEED,
        "workers": workers,
        "scheduling": "fifo-refill-v1",
        "manifest_ids": {arm: study["manifest_id"] for arm, study in studies.items()},
        "runs": runs,
    }
    return {**plan, "schedule_id": digest(plan)}


def register(
    root: Path,
    *,
    small: Provider,
    main: Provider,
    routed: Provider,
    split: str = "holdout",
    mode: str = "same_state",
    workers: int = 6,
    case_ids: Sequence[str] | None = None,
) -> dict:
    """Freeze one mode in a fresh directory without constructing planners."""
    providers = {"small": small, "main": main, "routed": routed}
    studies = {
        arm: manifest.build(
            profile=provider.profile,
            split=split,
            policies=["patch_async"],
            mode=mode,
            seed=_SEED,
            case_ids=case_ids,
        )
        for arm, provider in providers.items()
    }
    _check_providers(studies, providers)
    plan = _schedule(studies)
    if type(workers) is not int or workers != plan["workers"]:
        raise ValueError("共享并发数须与三组登记槽数一致")
    try:
        root.mkdir(parents=True)
    except FileExistsError:
        raise ValueError("H3 登记须使用不存在的新目录") from None
    with ExitStack() as locks:
        for arm, study in studies.items():
            locks.enter_context(archive.writer(root / arm, study))
        _files.put(root / "schedule.json", plan)
    return plan


@contextmanager
def _open(root: Path, *, writing: bool) -> Iterator[tuple[dict, dict]]:
    with ExitStack() as locks:
        studies = {}
        for arm in _ARMS:
            folder = archive._safe(root.resolve() / arm)
            m = manifest.load(folder / "manifest.json", analysis=not writing)
            lock = archive.writer(folder, m) if writing else report._reader(folder)
            locks.enter_context(lock)
            studies[arm] = m
        plan = _schedule(studies)
        if digest(_files.read(root / "schedule.json")) != digest(plan):
            raise ValueError("H3 调度登记与三组清单或预定顺序不符")
        yield plan, studies


async def _prefixes(root: Path, studies: dict) -> dict:
    main = studies["main"]
    prepared = {}
    if main["mode"] == "same_state":
        for index, entry in enumerate(main["runs"]):
            neutral = await experiments._prepare(main, entry)
            for arm, m in studies.items():
                data = {**neutral, "manifest_id": m["manifest_id"]}
                if "read_failure" in data:
                    data["read_failure"] = {
                        **data["read_failure"],
                        "manifest_id": m["manifest_id"],
                    }
                _files.put(archive.prefix_path(root / arm, entry), data)
                # Reopen each copy independently, including failed preparation.
                prepared[arm, index] = archive.read_prefix(root / arm, m, entry)
    return prepared


def _admit(
    root: Path,
    plan: dict,
    slot: dict,
    worker: int,
    previous: Path | None,
    m: dict,
    entry: dict,
) -> Path:
    stage = archive.begin(root / slot["arm"], m, entry)
    start = stage.parent / "start.json"
    _files.put(
        root / "admissions" / f"{slot['ordinal']:04}.json",
        {
            **slot,
            "schedule_id": plan["schedule_id"],
            "worker": worker,
            "previous_seal": _files.checksum(previous) if previous else None,
            "admitted_ns": time.monotonic_ns(),
            "started_utc": _files.read(start)["started_utc"],
            "start_sha256": _files.checksum(start),
        },
    )
    return stage


async def evaluate(
    root: Path,
    *,
    small: Provider,
    main: Provider,
    routed: Provider,
    progress: Callable[[dict, dict], None] | None = None,
) -> dict:
    """Admit exactly once. An interrupted matrix remains available for audit."""
    providers = {"small": small, "main": main, "routed": routed}
    with _open(root, writing=True) as (plan, studies):
        _check_providers(studies, providers)
        if (root / "admissions").exists() or any(
            path.name not in (".writer", "manifest.json")
            for arm in _ARMS
            for path in (root / arm).iterdir()
        ):
            raise ValueError("H3 已执行或中断，禁止重复启动，请保留证据并新建实验")
        (root / "admissions").mkdir()
        _files.sync(root)
        prepared = await _prefixes(root, studies)
        pending = iter(plan["runs"])
        summary = {
            "planned": len(plan["runs"]),
            "completed": 0,
            "triggered": 0,
            "strict_success": 0,
            "final_success": 0,
        }

        workers: list[asyncio.Task[None]] = []

        async def worker(number: int) -> None:
            previous = None
            write: asyncio.Future | None = None

            async def persist[T](operation: Callable[..., T], *args: object) -> T:
                nonlocal write
                write = asyncio.wrap_future(io.submit(operation, *args))
                return await asyncio.shield(write)

            try:
                for slot in pending:
                    # Also catch cancellation before a sibling's first turn.
                    if any(task.cancelling() for task in workers):
                        raise asyncio.CancelledError
                    # No await between taking a slot and queuing the durable start.
                    arm = slot["arm"]
                    m = studies[arm]
                    index = (slot["ordinal"] - 1) // len(_ARMS)
                    entry = m["runs"][index]
                    stage = await persist(
                        _admit, root, plan, slot, number, previous, m, entry
                    )
                    result = await experiments._execute(
                        stage, m, entry, providers[arm], prepared.get((arm, index))
                    )
                    score = await persist(
                        archive.finish, root / arm, m, entry, stage, result
                    )
                    previous = stage.parent / "seal.json"
                    summary["completed"] += 1
                    for field in ("triggered", "strict_success", "final_success"):
                        summary[field] += int(score[field])
                    if progress:
                        progress(slot.copy(), score)
            except asyncio.CancelledError:
                # TaskGroup alone lets siblings continue after a child cancellation.
                for task in workers:
                    if task is not asyncio.current_task() and not task.cancelling():
                        task.cancel()
                # Never withdraw an assigned ordinal. Drain starts and seals
                # under the archive locks, even after repeated cancellation.
                while write is not None and not write.done():
                    with suppress(asyncio.CancelledError):
                        await asyncio.shield(write)
                raise

        with ThreadPoolExecutor(max_workers=1) as io:
            async with asyncio.TaskGroup() as group:
                for number in range(1, plan["workers"] + 1):
                    workers.append(group.create_task(worker(number)))
        if summary["completed"] != summary["planned"]:
            # TaskGroup treats an independently cancelled child as successful.
            raise asyncio.CancelledError("H3 会话中断，已保留原始证据")
        return summary


def analyze(root: Path) -> dict:
    """Verify the three ordinary archives and compare paired final revisions offline."""
    from ._route_matrix_report import analyze as compare

    with _open(root, writing=False) as (plan, studies):
        return compare(root, plan, studies)
