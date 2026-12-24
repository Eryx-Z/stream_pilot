"""One independent measured run, or its shared neutral preparation."""

from pathlib import Path

from streampilot.execution.semantic import Planner

from . import cases, driver
from ._intervention import Intervention
from .oracle import evaluate


def _pair(
    case_id: str, seed: int, repeat: int, reverse: bool, timeout_s: float
) -> dict:
    if type(seed) is not int or type(repeat) is not int or repeat < 1:
        raise ValueError("种子须为整数，重复编号须从 1 开始")
    return {
        "case_id": case_id,
        "seed": seed,
        "repeat": repeat,
        "reverse": reverse,
        "timeout_s": timeout_s,
    }


async def prepare(
    root: Path,
    case_id: str,
    *,
    seed: int = 20261218,
    repeat: int = 1,
    reverse: bool = False,
    timeout_s: float = 180,
    barriers: driver.Barriers | None = None,
    **limits: float,
) -> dict:
    """Run once per (case, seed, repeat), before assigning measured policies."""
    pair = _pair(case_id, seed, repeat, reverse, timeout_s)
    prefix = await driver.prepare_prefix(
        root,
        cases.fixture(case_id),
        cases.scenario(case_id, reverse=reverse),
        timeout_s=timeout_s,
        barriers=barriers,
        **limits,
    )
    return {**prefix, "pair": pair}


async def run(
    root: Path,
    case_id: str,
    *,
    policy: str = "patch_async",
    seed: int = 20261218,
    repeat: int = 1,
    mode: str = "end_to_end",
    planner: Planner | None = None,
    prefix: dict | None = None,
    barriers: driver.Barriers | None = None,
    reverse: bool = False,
    timeout_s: float = 180,
    **limits: float,
) -> dict:
    """Use the measured planner only after checking the restored state, if supplied."""
    pair = _pair(case_id, seed, repeat, reverse, timeout_s)
    row = cases.describe(case_id)
    if policy not in cases.POLICIES or (
        policy == "filter_only" and not row["filter_only"]
    ):
        raise ValueError(f"此场景不适用策略 {policy}")
    if prefix is not None and (
        not isinstance(prefix, dict) or prefix.get("pair") != pair
    ):
        raise ValueError("中立前缀与当前场景、种子、重复编号或时限不符")
    script = (
        cases.scenario if planner is None or prefix is not None else cases.deliveries
    )
    result = await driver.run_case(
        root,
        cases.fixture(case_id),
        script(case_id, reverse=reverse),
        policy=policy,
        mode=mode,
        planner=planner,
        prefix=prefix,
        barriers=barriers,
        timeout_s=timeout_s,
        **limits,
    )
    if result["prefix"] is not None:
        result["prefix"]["pair"] = pair
    result.update(**pair, policy=policy)
    result["score"] = rescore(case_id, result, reverse=reverse)
    return result


def rescore(case_id: str, result: dict, *, reverse: bool = False) -> dict:
    """Reopen the immutable objects. Never take the recorded score as evidence."""
    data = cases.fixture(case_id)
    truth = cases.expected(case_id)
    path = result.get("artifacts")
    artifacts = Path(path) if isinstance(path, (str, Path)) and path else None
    score = evaluate(data, truth, result["observations"], artifacts, controlled=True)
    return Intervention(
        data,
        truth,
        cases.describe(case_id),
        cases.deliveries(case_id, reverse=reverse),
        {**result, "artifacts": artifacts},
    ).supplement(score)
