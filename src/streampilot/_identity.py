"""Fingerprint the StreamPilot modules visible to an experiment."""

import os
import subprocess
import tomllib
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path

import streampilot

from .core.journal import digest


def _git(project: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", project, *args],
        check=True,
        env={"PATH": os.environ.get("PATH", os.defpath), "GIT_OPTIONAL_LOCKS": "0"},
        text=True,
        capture_output=True,
        timeout=5,
    ).stdout.strip()


def _checksum(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def code_identity() -> dict:
    """Use the same module names for separate editable roots and merged wheels."""
    # pkgutil.extend_path keeps the SDK first, followed by any installed extensions.
    roots = list(dict.fromkeys(Path(p).resolve() for p in streampilot.__path__))
    files = {}
    for root in roots:
        for path in root.rglob("*"):
            if "__pycache__" in path.parts or path.suffix in (".pyc", ".pyo"):
                continue
            if path.is_file():
                name = path.relative_to(root).as_posix()
                if name in files:
                    raise ValueError(f"StreamPilot 包文件路径重复 {name}")
                files[name] = _checksum(path)

    sdk = roots[0]
    project = sdk.parents[1]
    metadata = project / "pyproject.toml"
    source = sdk.parent.name == "src" and metadata.is_file()
    identity = {
        "version": tomllib.loads(metadata.read_text())["project"]["version"]
        if source
        else version("streampilot"),
        "origin": "source" if source else "installed",
        "commit": None,
        "dirty": None,
        "sha256": digest(files),
    }
    if not source:
        return identity

    # Only source roots from this checkout share its Git and workspace metadata.
    sources = [
        root
        for root in roots
        if root.parent.name == "src" and root.is_relative_to(project)
    ]
    manifests = [root.parents[1] / "pyproject.toml" for root in sources]
    lock = project / "uv.lock"
    configs = project / "configs"
    identity["config_sha256"] = digest(
        {
            p.relative_to(project).as_posix(): _checksum(p)
            for p in [*manifests, lock, *configs.rglob("*")]
            if p.is_file()
        }
    )
    if (project / ".git").exists():
        try:
            commit = _git(project, "rev-parse", "--verify", "HEAD")
            changed = _git(
                project,
                "status",
                "--porcelain",
                "--untracked-files=all",
                "--",
                *(
                    str(p.relative_to(project))
                    for p in [*sources, *manifests, lock, configs]
                ),
            )
        except (subprocess.SubprocessError, OSError):
            pass
        else:
            identity.update(commit=commit, dirty=bool(changed))
    return identity
