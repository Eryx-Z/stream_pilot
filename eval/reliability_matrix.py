"""Re-execute both offline matrices and compare all measurements with the report."""

import argparse
import asyncio
import json
from pathlib import Path

from session_faults import run_states
from write_faults import run_writes

REPORT = (
    Path(__file__).resolve().parents[1] / "reports/final-benchmark/reliability.json"
)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out", type=Path, help="write a new report instead of checking it"
    )
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("checks require assertions")
    report = {"write": await run_writes(), "state": await run_states()}
    if args.out:
        with args.out.open("x") as f:
            json.dump(report, f, indent=2)
            f.write("\n")
    elif report != json.loads(REPORT.read_bytes()):
        raise ValueError("offline measurements differ from published results")
    print(
        "Verified",
        len(report["write"]),
        "write and",
        len(report["state"]),
        "state cases",
    )


if __name__ == "__main__":
    asyncio.run(main())
