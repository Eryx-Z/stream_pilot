"""Frozen H3 planning conditions shared by enrollment and offline verification."""

SEED = 20261218


def matches_budget(
    policies: list[str], seed: int, timeout_s: float, limits: dict
) -> bool:
    # Keep the registered values independent of future changes to runtime defaults.
    return (
        policies == ["patch_async"]
        and seed == SEED
        and timeout_s == 180
        and limits
        == {
            "max_requests": 12,
            "max_tools": 40,
            "model_timeout_s": 30,
            "read_timeout_s": 15,
        }
    )


def check_study(plan: dict) -> None:
    workers = plan["execution"]["workers"]
    if (
        type(workers) is not int
        or workers not in (1, 6)
        or plan["split"] == "holdout"
        and (workers != 6 or plan["diagnostic"])
        or plan["repeats"] != 1
        or plan["reverse"]
        or not matches_budget(
            plan["policies"], plan["seed"], plan["timeout_s"], plan["limits"]
        )
    ):
        raise ValueError("H3 须使用固定预算与单轮分配，留出须为完整六槽实验")
