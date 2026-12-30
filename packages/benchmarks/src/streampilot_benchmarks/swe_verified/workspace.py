"""One private working tree per prediction. Test commands see only disposable copies."""

import json
import re
import subprocess
from pathlib import PurePosixPath
from uuid import uuid4

_IMAGE = re.compile(r"swebench/sweb\.eval\.x86_64\.[a-z0-9._-]+:latest")
_MAX_PATCH = 80_000
_TEST_TIMEOUT = 35
_ACTIVATE = "source /opt/miniconda3/bin/activate testbed || exit 1; "

# Inspect the interpreter and tracked filenames only. Never import project code,
# load site hooks or run a repository command to discover test entry points.
_PROBE = r"""
import json, re, shutil, subprocess, sys, sysconfig
from importlib.machinery import PathFinder

paths = subprocess.check_output(["git", "ls-files", "-z"]).split(b"\0")
runner = re.compile(rb"(?:(?:tests?|scripts?|tools?|bin)/)?(?:run_?tests?|test)(?:\.py)?")
print(json.dumps({
    "python": "%s.%s" % sys.version_info[:2],
    "pytest": PathFinder.find_spec("pytest", [sysconfig.get_path("purelib")]) is not None,
    "pytest_cli": shutil.which("pytest") is not None,
    "runners": [p.decode("ascii") for p in paths if runner.fullmatch(p)][:8],
    "configs": [p.decode("ascii") for p in paths if p in (b"pytest.ini", b"tox.ini", b"pyproject.toml")],
}))
"""

# Run trusted helpers with isolated Python, never importing from the repository.
# Model arguments are data on stdin. The primary container never runs model code.
_FILE = r"""
import json, subprocess, sys
from pathlib import Path

def reject(message):
    print(message)
    sys.exit(3)

def git(*args):
    return subprocess.check_output(["git", "--literal-pathspecs", *args])

args = json.load(sys.stdin)
path = Path(args["path"]).absolute()
if path.resolve() != path or (path.exists() and not path.is_file()):
    reject("Expected a regular file, no symlinks")
if path.exists() and path.stat().st_size > 4_000_000:
    reject("File too large")
try:
    original = path.read_bytes() if path.exists() else None
    text = original.decode() if original is not None else ""
    if "start" in args:
        if original is None:
            reject("File not found")
        start, end = args["start"], args["end"]
        rows = text.splitlines()[start-1:end]
        print("\n".join(f"{i}: {s}" for i, s in enumerate(rows, start))[:5500])
    else:
        old, new = args["old"], args["new"]
        name = args["path"]
        if not old:
            if original is not None:
                reject("File exists. Specify the exact old text")
            path.parent.mkdir(parents=True, exist_ok=True)
        elif original is None or not git("ls-files", "--", name):
            reject("Tracked file not found")
        elif text.count(old) != 1:
            reject(f"Expected one exact match, got {text.count(old)}")
        try:
            path.write_bytes((text.replace(old, new, 1) if old else new).encode())
            if not old:
                git("add", "-Nf", "--", name)
            if len(git("diff", "HEAD")) > args["limit"]:
                reject("Patch size limit exceeded")
        except BaseException:
            if original is not None:
                path.write_bytes(original)
            else:
                path.unlink(missing_ok=True)
                git("reset", "-q", "--", name)
            raise
        print("Applied edit to " + name)
except (UnicodeError, OSError) as exc:
    reject(str(exc))
"""


def _text(value: str, *, empty=False) -> str:
    if (
        not isinstance(value, str)
        or ("\x00" in value)
        or (not value and not empty)
        or len(value.encode()) > 65536
    ):
        raise ValueError("Invalid text argument")
    return value


def _path(path: str) -> str:
    p = PurePosixPath(_text(path))
    if p.is_absolute() or {".git", ".."}.intersection(p.parts):
        raise ValueError("Use a relative repository path without '..' or '.git'")
    return str(p)


def _docker(*args, data=b"", timeout=20) -> str:
    try:
        result = subprocess.run(
            ["docker", *args],
            input=data,
            capture_output=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError("Docker command timed out") from exc
    if result.returncode == 3:
        raise ValueError(result.stdout.decode(errors="replace")[:5500])
    if result.returncode:
        raise RuntimeError(result.stderr.decode(errors="replace")[-1200:])
    return result.stdout.decode(errors="replace")


class Workspace:
    def __init__(self, image: str):
        if not _IMAGE.fullmatch(image):
            raise ValueError("Expected a SWE-bench Verified image")
        self.image = image
        self.name = f"sp-verified-{uuid4().hex}"

    def _start(self, name):
        _docker(
            "run",
            "--pull=never",
            "--network=none",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--pids-limit=256",
            "--cpus=2",
            "--memory=2g",
            "--ulimit=fsize=134217728",
            "--workdir=/testbed",
            "--name",
            name,
            "--entrypoint=sleep",
            "-d",
            self.image_id,
            "infinity",
        )

    def __enter__(self):
        self.image_id = _docker(
            "image", "inspect", "--format", "{{.Id}}", self.image
        ).strip()
        self._start(self.name)
        return self

    def __exit__(self, *_):
        _docker("rm", "-f", self.name)

    def _file(self, path, **args):
        return _docker(
            "exec",
            "-i",
            self.name,
            "/opt/miniconda3/bin/python",
            "-IS",
            "-c",
            _FILE,
            data=json.dumps(dict(path=_path(path), **args)).encode(),
        ).rstrip("\n")

    def read(self, path: str, start: int = 1, end: int = 120) -> str:
        if type(start) is not int or type(end) is not int or start < 1 or end < start:
            raise ValueError("Expected 1-based inclusive line numbers")
        return self._file(path, start=start, end=end)

    def search(self, query: str, path: str = ".") -> str:
        return _docker(
            "exec",
            self.name,
            "bash",
            "-c",
            'git --literal-pathspecs grep --threads=2 -nIF -e "$1" -- "$2" | head -c 5500',
            "_",
            _text(query),
            _path(path),
        )

    def files(self, pattern: str = "") -> str:
        return _docker(
            "exec",
            self.name,
            "bash",
            "-c",
            'git ls-files | grep -F -e "$1" | head -c 5500',
            "_",
            _text(pattern, empty=True),
        )

    def replace(self, path: str, old: str, new: str) -> str:
        if old == new:
            raise ValueError("Edit has no effect")
        return self._file(
            path,
            old=_text(old, empty=True),
            new=_text(new, empty=True),
            limit=_MAX_PATCH,
        )

    def diff(self) -> str:
        patch = _docker("exec", self.name, "git", "diff", "HEAD")
        if len(patch.encode()) > _MAX_PATCH:
            raise ValueError("Patch size limit exceeded")
        return patch

    def test_environment(self):
        return json.loads(
            _docker(
                "exec",
                self.name,
                "bash",
                "-c",
                _ACTIVATE + 'exec python -IS -c "$1"',
                "_",
                _PROBE,
            )
        )

    def test(self, command: str) -> str:
        """Any command effects stay in a fresh container at the current revision."""
        _text(command)
        patch = self.diff()
        name = f"sp-test-{uuid4().hex}"
        self._start(name)
        try:
            if patch:
                _docker("exec", "-i", name, "git", "apply", "-", data=patch.encode())
            try:
                return _docker(
                    "exec",
                    name,
                    "bash",
                    "-c",
                    _ACTIVATE
                    + 'bash -o pipefail -c "$1" 2>&1 | tail -c 5450; printf "\\nexit %s\\n" "${PIPESTATUS[0]}"',
                    "_",
                    command,
                    timeout=_TEST_TIMEOUT,
                )
            except TimeoutError:
                return f"timeout after {_TEST_TIMEOUT}s"
        finally:
            _docker("rm", "-f", name)
