"""Offline verification of M6-load, repository and single-client evidence."""

import argparse
import gzip
import json
import os
import shutil
import subprocess
import sys
from itertools import pairwise
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "reports/m6-full"
M6 = (
    "runs/benchmarks/asynctool/.venv/bin/python",
    "eval/architecture_load.py",
    ("backend.json", "grades.json", "sessions.csv"),
)
STUDIES = {
    "repo": (
        ".venv/bin/python",
        "eval/architecture_repo_report.py",
        ("service.jsonl.gz", "sessions.json"),
    ),
    "e2": M6,
    "single": M6,
}


def check_windows(root):
    """Compare the model, build, context limit and order of the three samplers."""
    files = ("analysis.json", "repo/summary.json", "single/comparison.json")
    stats = [json.loads((root / f).read_bytes())["service"] for f in files]
    if any(s["server"] != stats[0]["server"] for s in stats):
        raise ValueError("different server metadata")
    times = [s[k] for s in stats for k in ("start", "end")]
    if not all(a < b for a, b in pairwise(times)):
        raise ValueError("overlapping or reversed service windows")


def stage_repo(target):
    """Recreate the M6 source set before the auditor checks every recorded hash.

    The workload scans all Python files. Modules added later must not become
    inputs to a replay of the old repository.
    """
    sources = json.loads((REPORT / "repo/manifest.json").read_bytes())["sources"]
    for path in (ROOT / "src/streampilot").rglob("*"):
        relative = path.relative_to(ROOT)
        if not path.is_file() or "__pycache__" in relative.parts:
            continue
        if path.suffix != ".py" or str(relative) in sources:
            (target / relative).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target / relative)
    for name in ("eval", "scripts", "tests", "reports", "pyproject.toml", "uv.lock"):
        (target / name).symlink_to(ROOT / name)


def verify(study):
    python, auditor, extra = STUDIES[study]
    environment = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(("src", "eval")),
        "PYTHONHASHSEED": "10",
        "PYTHONNOUSERSITE": "1",
        "PYTHON_DOTENV_DISABLED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "OPENBLAS_NUM_THREADS": "1",
        "OMP_NUM_THREADS": "1",
    }

    def run(*args, cwd=ROOT):
        subprocess.run(
            [ROOT / python, "-P", *args], cwd=cwd, env=environment, check=True
        )

    folder = REPORT / study
    print(f"Checking {study} in a temporary directory", flush=True)
    with TemporaryDirectory() as tmp:
        for name in ("manifest.json", "summary.json", *extra):
            shutil.copyfile(folder / name, Path(tmp, name))
        with (
            gzip.open(folder / "trials.jsonl.gz") as f,
            Path(tmp, "trials.jsonl").open("xb") as out,
        ):
            shutil.copyfileobj(f, out)
        if study == "repo":
            stage_repo(Path(tmp))
            run(auditor, "--verify", "--root", tmp, cwd=tmp)
        else:
            run(auditor, "--verify", "--root", tmp)
    if study == "e2":
        run("eval/architecture_overlap.py", "--root", folder)
        run(REPORT / "analysis.py")
        run(REPORT / "analysis.py", "--failures")
    elif study == "single":
        run(REPORT / "analysis.py", "--single")


if __name__ == "__main__":
    # All three frozen manifests predate the task progress extension.
    if (ROOT / "src/streampilot/agent/progress.py").exists():
        os.execvp(
            "bash",
            [
                "bash",
                str(ROOT / "scripts/replay_pre_progress.sh"),
                sys.executable,
                "scripts/verify_m6_full.py",
                *sys.argv[1:],
            ],
        )
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", choices=STUDIES, help="default: verify all")
    args = parser.parse_args()
    for study in [args.study] if args.study else STUDIES:
        verify(study)
    if not args.study:
        check_windows(REPORT)
        print("Checked server metadata and all three sampling windows")
