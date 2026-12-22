"""Guard the paired experiment against accepting a model's finish claim alone."""

import subprocess
import sys
from pathlib import Path


def test_references_replay_from_the_goal():
    # The evidence includes source digests and, for prefix, exact source line numbers.
    subprocess.run(
        [
            "bash",
            "scripts/replay_pre_progress.sh",
            sys.executable,
            "-P",
            "eval/reference_report.py",
            "--verify",
        ],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
    )
