"""Post-hoc check of boltons patches using the fixed commits' own pytest files."""

import argparse
import json
import shlex
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile

sys.path.insert(0, str(Path(__file__).resolve().parent))
import judge

# Same mount and resource limits as judge.py. Only the pathutils test needs
# a child interpreter. No host configuration, repository or full venv mounts.
ISOLATE = shlex.split("""
/usr/bin/prlimit --cpu=3 --as=536870912 --fsize=1048576 --core=0 --nofile=64 --
/usr/bin/bwrap --unshare-all --unshare-user --disable-userns --die-with-parent
--new-session --cap-drop ALL --ro-bind /usr/lib /usr/lib --ro-bind /usr/lib64 /usr/lib64
--symlink usr/lib /lib --symlink usr/lib64 /lib64 --ro-bind /usr/bin/python3 /usr/bin/python3
--size 16777216 --tmpfs /tmp --clearenv --setenv HOME /tmp/home
--setenv PYTEST_DISABLE_PLUGIN_AUTOLOAD 1 --chdir /task
""")
RUN = """
import json, resource, sys
limit = 3 if 'tests/test_pathutils.py' in sys.argv[1:] else 1
resource.setrlimit(resource.RLIMIT_NPROC, (limit, limit))
sys.path.insert(0, '/deps')
import pytest
sys.path.insert(0, '/task')
print('ready', file=sys.stderr, flush=True)
class Results:
    def __init__(self):
        self.items, self.passed, self.failed = [], [], []
    def pytest_collection_finish(self, session):
        self.items = [t.nodeid for t in session.items]
    def pytest_runtest_logreport(self, report):
        if report.when == "call" and report.failed:
            self.failed.append(report.nodeid)
        elif report.when == "call" and report.passed:
            self.passed.append(report.nodeid)

results = Results()
status = pytest.main(['-s', '-q', '-p', 'no:cacheprovider', '-p', 'no:logging', '--basetemp=/tmp/work',
                      *sys.argv[1:]], plugins=[results])
print('\\n' + json.dumps(dict(code=int(status), python=sys.version.split()[0],
      pytest=pytest.__version__, **vars(results))), file=sys.stderr)
"""


def pytest_command():
    (site,) = (judge.ROOT / ".venv/lib").glob("python*/site-packages")
    cmd = ISOLATE.copy()
    for package in [
        "_pytest",
        "pytest",
        "pluggy",
        "iniconfig",
        "packaging",
        "pygments",
        "py.py",
    ]:
        cmd.extend(["--ro-bind", site / package, f"/deps/{package}"])
    return cmd


def check(files, tests):
    with TemporaryDirectory() as root, TemporaryFile() as log:
        for name, content in files.items():
            judge.validate_path(name)
            path = Path(root, name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content.encode())
        cmd = pytest_command() + [
            "--ro-bind",
            root,
            "/task",
            "--remount-ro",
            "/",
            "/usr/bin/python3",
            "-ISB",
            "-c",
            RUN,
            *tests,
        ]
        try:
            proc = subprocess.run(
                cmd,
                check=False,
                env={},
                stdin=subprocess.DEVNULL,
                stderr=log,
                stdout=subprocess.DEVNULL,
                timeout=6,
            )
        except subprocess.TimeoutExpired:
            return {"status": "timeout"}
        log.seek(0)
        lines = log.read(1048576).decode(errors="replace").splitlines()
        if not lines or lines[0] != "ready":
            raise RuntimeError(f"pytest startup failed: {lines[:10]}")
        if proc.returncode or not lines[-1].startswith("{"):
            return {"status": "incomplete"}
        result = json.loads(lines[-1])
        count = len(result["items"])
        status = "incomplete"
        if count and not result["code"] and result["items"] == result["passed"]:
            status = "passed"
        elif (
            count
            and result["code"] == 1
            and result["failed"]
            and sorted(result["items"]) == sorted(result["passed"] + result["failed"])
        ):
            status = "tests_failed"
        return {
            "status": status,
            "collected": count,
            "passed": len(result["passed"]),
            "failed": result["failed"],
            "suite": judge.digest(result["items"]),
            "python": result["python"],
            "pytest": result["pytest"],
        }


def prepare(repo, cases):
    ready = {}
    controls = {}
    for key, case in cases.items():
        original = judge.snapshot(repo, case["before"], case["files"])
        modules = {k: case["files"][k] for k in case["writable"]}
        tests = sorted(p for p in case["files"].values() if p.startswith("tests/"))
        support = ["boltons/__init__.py"]
        if key == "boltons-slices":
            support.append("boltons/typeutils.py")
        fixtures = tests + ["tests/conftest.py"]
        if key == "boltons-lines":
            fixtures.extend(
                ["tests/newlines_test_data.txt", "tests/jsonl_test_data.txt"]
            )
        base = judge.snapshot(repo, case["before"], {p: p for p in support})
        base.update(judge.snapshot(repo, case["after"], {p: p for p in fixtures}))
        base.update({path: original[k] for k, path in modules.items()})
        fixed = judge.snapshot(repo, case["after"], {p: p for p in modules.values()})
        before = check(base, tests)
        after = check(base | fixed, tests)
        if (
            before["status"] != "tests_failed"
            or after["status"] != "passed"
            or before["suite"] != after["suite"]
        ):
            raise ValueError(f"{key}: controls failed {before} {after}")
        print(key, before["passed"], "->", after["passed"], "/", after["collected"])
        controls[key] = {
            "tests": tests,
            "before": before,
            "after": after,
            "caseHash": case["caseHash"],
            "baseHash": judge.digest(original),
        }
        ready[key] = base, tests, modules
    return ready, controls


def evaluate(raw, ready, controls):
    seen = set()
    for line in raw:
        trial = json.loads(line)
        key = trial["id"]
        if key not in ready:
            continue
        base, tests, modules = ready[key]
        control = controls[key]
        changes = trial["changes"]
        identity = key, trial["round"], trial["arm"]
        if (
            identity in seen
            or any(trial[k] != control[k] for k in ("caseHash", "baseHash"))
            or not changes.keys() <= modules.keys()
            or any(not isinstance(s, str) for s in changes.values())
        ):
            raise ValueError(f"invalid trial {identity}")
        seen.add(identity)
        delta = {k: v for k, v in changes.items() if base[modules[k]] != v}
        files = base | {modules[k]: v for k, v in delta.items()}
        result = check(files, tests)
        if (
            result.get("suite") != control["after"]["suite"]
            or result["status"] == "incomplete"
        ):
            result = {
                "status": "incomplete" if result["status"] != "timeout" else "timeout"
            }
        yield {
            "id": key,
            "arm": trial["arm"],
            "round": trial["round"],
            "hash": judge.digest(delta),
            "passed": bool(delta) and result["status"] == "passed",
            "result": result,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--boltons", type=Path, required=True)
    parser.add_argument("--trials", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    cases = {k: v for k, v in judge.load_cases().items() if v.get("repo")}
    ready, controls = prepare(args.boltons, cases)
    results = []
    if args.trials:
        with args.trials.open() as raw:
            results = list(evaluate(raw, ready, controls))
        if not results:
            raise ValueError("no boltons trials")
        print(f"{sum(r['passed'] for r in results)}/{len(results)} pass upstream tests")
    with args.out.open("x") as f:
        json.dump({"controls": controls, "trials": results}, f, indent=2)
        f.write("\n")


if __name__ == "__main__":
    main()
