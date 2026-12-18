"""Paired H3 planning requests. Never run participant actions or retry an input."""

import asyncio
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

from streampilot.core.journal import digest
from streampilot.providers import profiles
from streampilot.providers.spec import Provider

from . import _files, archive, cases, driver, experiments, manifest
from ._route_diag_call import Sample, capture, check_receipt, sample
from ._route_diag_scores import summarize

_ARMS = {"small": profiles.SMALL, "main": profiles.QWEN4}


def _identity(provider: Provider, profile: dict) -> None:
    if digest(provider.profile) != digest(profile) or provider.profile_id != digest(
        profile
    ):
        raise ValueError("提供器身份与冻结的模型配置不符")


def _check(plan: dict, main: dict) -> None:
    split = plan["split"]
    width = plan["execution"]["workers"]
    if (
        plan["policies"] != ["patch_async"]
        or plan["mode"] != "same_state"
        or plan["seed"] != 20261218
        or plan["repeats"] != 1
        or plan["reverse"]
        or plan["timeout_s"] != 180
        or plan["limits"]
        != {
            "max_requests": 12,
            "max_tools": 40,
            "model_timeout_s": 30,
            "read_timeout_s": 15,
        }
        or width not in (1, 6)
        or split == "holdout"
        and (width != 6 or plan["diagnostic"])
    ):
        raise ValueError("H3 诊断须使用冻结的清单、预算和并发数")
    for arm, p in (("small", plan["profile"]), ("main", main)):
        profiles.validate(p)
        if (
            p["provider"] != profiles.LOCAL
            or p["model"] != _ARMS[arm]
            or p["max_output_tokens"] != 1024
            or p["declared_lab"]["slots"] != width
            or split == "holdout"
            and (not profiles.measured(p) or p["declared_lab"]["arch"] != "aarch64")
        ):
            raise ValueError("H3 诊断仅支持登记的本机小模型和主模型")


def _envelope(plan: dict, main: dict) -> dict:
    _check(plan, main)
    data = {"protocol": "h3-paired-v1", "plan": plan, "main": main}
    return {**data, "manifest_id": digest(data)}


async def _freeze(root: Path, plan: dict, entry: dict) -> dict:
    """Replay controls, not a model estimate of the outstanding requests or budget."""
    path = archive.prefix_path(root, entry)
    if not path.exists():
        _files.put(path, await experiments._prepare(plan, entry))
    record = archive.read_prefix(root, plan, entry)
    key = entry["case_id"]
    row = {
        "case_id": key,
        "prefix_hash": digest(record),
        "request": None,
        "error": None,
        "replay_calls": 0,
    }
    if record["error"]:
        return {**row, "error": record["error"]["code"]}
    with TemporaryDirectory() as temp:
        replay = await driver.run_case(
            Path(temp),
            cases.fixture(key),
            cases.scenario(key),
            mode="same_state",
            prefix=record["prefix"],
            policy="patch_async",
            timeout_s=plan["timeout_s"],
            **plan["limits"],
        )
    # For coalesced commands the first reply is held. Its logical reservation
    # belongs to the replay, not to either participant's measured usage.
    tail = replay["public_inputs"][replay["prefix_requests"] :]
    if len(tail) != 1 + int(bool(cases.deliveries(key).get("coalesced"))):
        return {**row, "error": "INPUT_UNAVAILABLE"}
    return {
        **row,
        "request": tail[-1],
        "replay_calls": len(replay["public_inputs"]) - 1,
    }


def _inputs(root: Path, m: dict) -> tuple[dict, list[Sample]]:
    plan = m["plan"]
    record = _files.read(root / "inputs.json")
    rows = record.get("rows")
    if (
        not isinstance(rows, list)
        or len(rows) != len(plan["runs"])
        or record.get("inputs_id") != digest([m["manifest_id"], rows])
    ):
        raise ValueError("冻结的公开输入或清单摘要不一致")
    samples = []
    for row, entry in zip(rows, plan["runs"], strict=True):
        prefix = archive.read_prefix(root, plan, entry)
        if row["case_id"] != entry["case_id"] or row["prefix_hash"] != digest(prefix):
            raise ValueError("冻结的场景顺序或中立前缀不一致")
        samples.append(sample(row, prefix))
    return {
        "manifest_id": m["manifest_id"],
        "inputs_id": record["inputs_id"],
        "planned": len(samples),
        "missing": sum(s.request is None for s in samples),
    }, samples


async def prepare(
    root: Path,
    small: Provider,
    main: Provider,
    *,
    split: str = "holdout",
    case_ids: Sequence[str] | None = None,
) -> dict:
    """Freeze both local profiles and every input before touching either factory."""
    plan = manifest.build(
        split=split,
        policies=["patch_async"],
        mode="same_state",
        profile=small.profile,
        case_ids=case_ids,
    )
    m = _envelope(plan, deepcopy(main.profile))
    _identity(small, plan["profile"])
    _identity(main, m["main"])
    with archive.writer(root, m):
        path = root / "inputs.json"
        if not path.exists():
            rows = [await _freeze(root, plan, entry) for entry in plan["runs"]]
            _files.put(
                path, {"rows": rows, "inputs_id": digest([m["manifest_id"], rows])}
            )
        return _inputs(root, m)[0]


def _load(root: Path, *, analysis: bool) -> dict:
    m = _files.read(root / "manifest.json")
    try:
        plan = m["plan"]
        manifest.validate(plan, analysis=analysis)
        if (
            digest(m) != digest(_envelope(plan, m["main"]))
            or plan["code"]["sha256"] != manifest.code_identity()["sha256"]
        ):
            raise ValueError("请使用与冻结诊断相同的代码和配置")
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("诊断清单字段无效") from exc
    return m


def _profile(m: dict, arm: str) -> dict:
    if arm not in _ARMS:
        raise ValueError("诊断组须为 small 或 main")
    return m["plan"]["profile"] if arm == "small" else m["main"]


def _records(
    folder: Path,
    profile: dict,
    batch: dict,
    samples: list[Sample],
    *,
    resume: bool = False,
) -> list[dict]:
    """Read a contiguous prefix. Monotonic clocks are local to one invocation."""
    if folder.is_symlink():
        raise ValueError("诊断目录不能是符号链接")
    records = []
    first = latest = 0
    for i, item in enumerate(samples):
        start = folder / f"{i}.start.json"
        result = folder / f"{i}.json"
        if resume and not start.exists() and not result.exists():
            continue
        marker = _files.read(start)
        boundary = marker.get("batch_start")
        if i != len(records) or type(boundary) is not int or boundary not in (first, i):
            raise ValueError("诊断启动索引或批次不连续")
        if boundary == i:
            first, latest = i, 0
        expected = digest({**batch, "index": i, "batch_start": first})
        if digest(marker) != expected:
            raise ValueError("诊断启动凭证与组别、输入或次序不一致")
        if resume and not result.exists():
            _files.put(result, {"start_id": expected, "error_code": "INTERRUPTED"})
        row = _files.read(result)
        if row.get("start_id") != expected:
            raise ValueError("已有答复与冻结输入不符")
        check_receipt(profile, item, row)
        if "invoked_ns" in row:
            if row["invoked_ns"] < latest:
                raise ValueError("诊断调用与冻结顺序不符")
            latest = row["invoked_ns"]
        records.append(row)
    return records


def _read_arm(
    folder: Path,
    profile: dict,
    batch: dict,
    samples: list[Sample],
    *,
    seal: bool = False,
) -> tuple[dict, list[dict]]:
    records = _records(folder, profile, batch, samples)
    proof = {**batch, "records": [digest(row) for row in records]}
    target = folder / "seal.json"
    if seal:
        _files.put(target, proof)
    if digest(_files.read(target)) != digest(proof):
        raise ValueError("诊断封签与原始记录不一致")
    return proof, records


async def measure(root: Path, arm: str, provider: Provider) -> dict:
    """Run one arm in FIFO order. Started requests can never be resubmitted."""
    m = _load(root, analysis=False)
    profile = _profile(m, arm)
    _identity(provider, profile)
    with archive.writer(root, m):
        meta, samples = _inputs(root, m)
        batch = {**meta, "arm": arm}
        if arm == "main":
            proof, _ = _read_arm(
                root / "small", _profile(m, "small"), {**meta, "arm": "small"}, samples
            )
            batch["small_seal"] = digest(proof)
        folder = root / arm
        main = root / "main"
        if main.is_symlink():
            raise ValueError("诊断目录不能是符号链接")
        downstream = arm == "small" and main.exists()
        sealed = (folder / "seal.json").exists()
        if downstream and not sealed:
            raise ValueError("已存在主模型归档，禁止重建小模型封签或重发请求")
        if not sealed:
            first = len(_records(folder, profile, batch, samples, resume=True))
            queue = iter(range(first, len(samples)))
            loop = asyncio.get_running_loop()

            async def worker() -> None:
                for i in queue:
                    start = folder / f"{i}.start.json"
                    result = folder / f"{i}.json"
                    item = samples[i]
                    marker = {**batch, "index": i, "batch_start": first}
                    await loop.run_in_executor(io, _files.put, start, marker)
                    record = await capture(provider, profile, item)
                    row = {"start_id": digest(marker), **record}
                    check_receipt(profile, item, row)
                    await loop.run_in_executor(io, _files.put, result, row)

            # The executor drains durable writes before the writer lock is released.
            with ThreadPoolExecutor(max_workers=1) as io:
                async with asyncio.TaskGroup() as group:
                    for _ in range(
                        min(len(samples) - first, m["plan"]["execution"]["workers"])
                    ):
                        group.create_task(worker())
        proof, _ = _read_arm(folder, profile, batch, samples, seal=not sealed)
        seal = digest(proof)
        if downstream:
            # Even a partial main arm binds the exact small seal from its first start.
            main_seal = main / "seal.json"
            if _files.read(main / "0.start.json").get("small_seal") != seal or (
                main_seal.exists() and _files.read(main_seal).get("small_seal") != seal
            ):
                raise ValueError("小模型封签与主模型归档不符")
        return {**batch, "seal": seal}


def rescore(
    root: Path,
    *,
    choose: Callable[[dict, list[dict]], tuple[str, str]] | None = None,
    approve: Callable[[dict, list[dict], dict], tuple[bool, str]] | None = None,
    recoverable: Callable[..., bool] | None = None,
) -> dict:
    """Verify both seals, then evaluate the route and private truth offline."""
    m = _load(root, analysis=True)
    if m["plan"]["split"] == "holdout" and any(
        fn is not None for fn in (choose, approve, recoverable)
    ):
        raise ValueError("留出集须按冻结代码的路由规则复评")
    meta, samples = _inputs(root, m)
    seals, records = {}, {}
    for arm in _ARMS:
        proof, records[arm] = _read_arm(
            root / arm, _profile(m, arm), {**meta, **seals, "arm": arm}, samples
        )
        seals[f"{arm}_seal"] = digest(proof)
    if choose is None or approve is None or recoverable is None:
        from streampilot.providers import routing

        choose = choose or routing.choose
        approve = approve or routing.approve
        recoverable = recoverable or routing.recoverable
    return {
        **meta,
        **seals,
        "split": m["plan"]["split"],
        **summarize(samples, records, choose, approve, recoverable),
    }
