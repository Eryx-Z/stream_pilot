"""Check session isolation, read ordering and write recovery offline."""

import argparse
import asyncio
import json
from pathlib import Path

from session_faults import run_states
from write_faults import run_writes


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, help="write results to a new file")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("checks require assertions")
    report = {"write": await run_writes(), "state": await run_states()}
    if args.out:
        with args.out.open("x") as f:
            json.dump(report, f, indent=2)
            f.write("\n")
    print(
        "Verified",
        len(report["write"]),
        "write and",
        len(report["state"]),
        "state cases",
    )


if __name__ == "__main__":
    asyncio.run(main())
