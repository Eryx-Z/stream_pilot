"""Prepare repository snapshots and grade Pi patches without showing the oracle to Pi."""

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]

# Keep stderr for bounded diagnostics. An early exit, even with code zero, does
# not count as running the grader. No candidate-dependent data enters argv.
RUN_TESTS = """
import resource, sys, unittest
resource.setrlimit(resource.RLIMIT_NPROC, (1, 1))
sys.path.insert(0, ".")
print("judge started", file=sys.stderr, flush=True)
import test_task
suite = unittest.defaultTestLoader.loadTestsFromModule(test_task)
result = unittest.TextTestRunner(verbosity=0).run(suite)
if result.testsRun and not result.skipped:
    print("passed" if result.wasSuccessful() else "tests_failed", file=sys.stderr)
"""


def digest(changes):
    raw = json.dumps(changes, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def validate_path(name):
    if (
        not isinstance(name, str)
        or not re.fullmatch(r"[a-zA-Z0-9_./-]+", name)
        or any(part in {"", ".", ".."} for part in name.split("/"))
        or name == "test_task.py"
    ):
        raise ValueError(f"invalid case path {name!r}")


def sandbox(files, tests):
    """Linux only. Do not silently downgrade if user namespaces are disabled."""
    with TemporaryDirectory() as work, TemporaryFile() as log:
        for name, body in files.items():
            validate_path(name)
            file = Path(work, name)
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(body.encode())
        Path(work, "test_task.py").write_bytes(tests.encode())
        command = [
            "/usr/bin/prlimit",
            "--cpu=3",
            "--as=536870912",
            "--fsize=1048576",
            "--core=0",
            "--nofile=64",
            "--",
            "/usr/bin/bwrap",
            "--unshare-all",
            "--unshare-user",
            "--disable-userns",
            "--die-with-parent",
            "--new-session",
            "--cap-drop",
            "ALL",
            "--ro-bind",
            "/usr/lib",
            "/usr/lib",
            "--ro-bind",
            "/usr/lib64",
            "/usr/lib64",
            "--symlink",
            "usr/lib",
            "/lib",
            "--symlink",
            "usr/lib64",
            "/lib64",
            "--ro-bind",
            "/usr/bin/python3",
            "/usr/bin/python3",
            "--size",
            "16777216",
            "--tmpfs",
            "/tmp",
            "--ro-bind",
            work,
            "/task",
            "--remount-ro",
            "/",
            "--chdir",
            "/task",
            "--clearenv",
            "/usr/bin/python3",
            "-ISB",
            "-c",
            RUN_TESTS,
        ]
        try:
            proc = subprocess.run(
                command,
                env={},
                check=False,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=log,
                timeout=6,
            )
        except subprocess.TimeoutExpired:
            return "timeout", ""
        log.seek(0)
        lines = log.read(1048576).decode(errors="replace").splitlines()
        if not lines or lines[0] != "judge started":
            raise RuntimeError(f"grader startup failed: {lines[:3]}")
        status = lines[-1]
        if proc.returncode or status not in {"passed", "tests_failed"}:
            status = "incomplete"
        return status, "\n".join(lines[-15:])


def load_cases():
    cases = {}
    for path in sorted((HERE / "cases").glob("*/*.json")):
        raw = path.read_bytes()
        case = json.loads(raw)
        key = case["id"]
        if key in cases or not re.fullmatch(r"[a-zA-Z0-9._-]+", key):
            raise ValueError(f"invalid or duplicate case {key}")
        for local, source in case["files"].items():
            validate_path(local)
            validate_path(source)
        if not case["writable"] or not set(case["writable"]) <= case["files"].keys():
            raise ValueError(f"{key}: writable paths must exist")
        case["caseHash"] = hashlib.sha256(raw).hexdigest()
        cases[key] = case
    if not cases:
        raise ValueError("no tasks")
    return cases


def snapshot(repo, commit, paths):
    if not re.fullmatch("[0-9a-f]{40}", commit):
        raise ValueError("full Git commit required")
    return {
        name: subprocess.check_output(
            ["git", "-C", repo, "cat-file", "blob", f"{commit}:{path}"]
        ).decode()
        for name, path in paths.items()
    }


def prepare(cases, boltons):
    jobs = []
    for key, case in cases.items():
        repo = boltons if case.get("repo") else ROOT
        files = snapshot(repo, case["before"], case["files"])
        # Fixes must work on exactly the original context available to Pi.
        writable = {p: case["files"][p] for p in case["writable"]}
        fixed = files | snapshot(repo, case["after"], writable)
        for label, src, want in [
            ("before", files, "tests_failed"),
            ("after", fixed, "passed"),
        ]:
            status, details = sandbox(src, case["tests"])
            if status != want:
                raise ValueError(f"{key} {label}: {status}, expected {want}\n{details}")
        print(f"{key}: before failed, after passed")
        job = {k: case[k] for k in ("id", "prompt", "writable", "caseHash")}
        jobs.append(dict(job, files=files, baseHash=digest(files)))
    return jobs


def score(cases, jobs, trials):
    by_id = {}
    for job in jobs:
        key = job["id"]
        case = cases[key]
        if (
            key in by_id
            or any(job[k] != case[k] for k in ("prompt", "writable", "caseHash"))
            or job["files"].keys() != case["files"].keys()
            or digest(job["files"]) != job["baseHash"]
        ):
            raise ValueError(f"invalid job {key}")
        by_id[key] = job
    seen = set()
    for trial in trials:
        key = trial["id"]
        job = by_id[key]
        identity = key, trial["round"], trial["arm"]
        if identity in seen or any(
            k in trial and trial[k] != job[k] for k in ("baseHash", "caseHash")
        ):
            raise ValueError(f"invalid trial {identity}")
        seen.add(identity)
        changes = trial["changes"]
        if (
            not isinstance(changes, dict)
            or not changes.keys() <= set(job["writable"])
            or any(not isinstance(text, str) for text in changes.values())
        ):
            raise ValueError(f"invalid changes {identity}")
        files = job["files"]
        delta = {name: text for name, text in changes.items() if files[name] != text}
        status = "unchanged"
        if delta:
            status, _ = sandbox(files | delta, cases[key]["tests"])
        grade = {
            "changed": sorted(delta),
            "hash": digest(delta),
            "status": status,
            "passed": status == "passed",
        }
        row = {k: v for k, v in trial.items() if k != "changes"}
        yield dict(row, grade=grade)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    prep = modes.add_parser("prepare")
    prep.add_argument("--boltons", type=Path, required=True)
    grade = modes.add_parser("score")
    grade.add_argument("--jobs", type=Path, required=True)
    grade.add_argument("--trials", type=Path, required=True)
    for mode in [prep, grade]:
        mode.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    cases = load_cases()
    if args.action == "prepare":
        output = json.dumps(prepare(cases, args.boltons)) + "\n"
    else:
        jobs = json.loads(args.jobs.read_bytes())
        with args.trials.open() as f:
            rows = list(score(cases, jobs, (json.loads(line) for line in f)))
        if not rows:
            raise ValueError("no trials")
        print(f"{sum(r['grade']['passed'] for r in rows)}/{len(rows)} pass tests")
        output = "".join(json.dumps(row) + "\n" for row in rows)
    with args.out.open("x") as f:
        f.write(output)


if __name__ == "__main__":
    main()
