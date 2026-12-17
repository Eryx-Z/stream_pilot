"""Full offline corpus proof. Run from source with uv run --frozen python eval/check_matrix.py."""

import asyncio
import random
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from streampilot.evaluation import cases, trial


async def main() -> None:
    print("校验数据", cases.hashes(), flush=True)
    seed = 20261218
    rng = random.Random(seed)
    passed = Counter()
    failures = []
    for split in ("dev", "holdout"):
        rows = cases.cases(split)
        rng.shuffle(rows)
        for row in rows:
            key = row["case_id"]
            policies = [
                p for p in cases.POLICIES if p != "filter_only" or row["filter_only"]
            ]
            with TemporaryDirectory(prefix="财报 证据 ") as folder:
                root = Path(folder)
                prefix = await trial.prepare(root / "reference", key, seed=seed)
                for mode in ("end_to_end", "same_state"):
                    rng.shuffle(policies)
                    for policy in policies:
                        r = await trial.run(
                            root / mode / policy,
                            key,
                            policy=policy,
                            seed=seed,
                            mode=mode,
                            prefix=prefix if mode == "same_state" else None,
                        )
                        score = r["score"]
                        if (
                            score["strict_success"]
                            and score["triggered"]
                            and not r["missing"]
                        ):
                            passed[split, mode, policy] += 1
                        else:
                            failure = (
                                key,
                                mode,
                                policy,
                                r["missing"],
                                score["first_failure"],
                            )
                            print("偏差", failure, flush=True)
                            failures.append(failure)
        for group, n in sorted(passed.items()):
            if group[0] == split:
                print(*group, n, flush=True)
    if failures or passed.total() != 750:
        raise SystemExit(f"严格通过 {passed.total()} / 750，偏差 {len(failures)}")
    print("严格通过 750 / 750")


if __name__ == "__main__":
    asyncio.run(main())
