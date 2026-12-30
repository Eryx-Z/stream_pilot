"""Fingerprint the StreamPilot modules visible to an experiment."""

import os
import subprocess
import tomllib
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path

import streampilot

import streampilot_benchmarks

from ._json import digest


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


def _fingerprint(root: Path) -> str:
    return digest(
        {
            path.relative_to(root).as_posix(): _checksum(path)
            for path in root.rglob("*")
            if "__pycache__" not in path.parts
            and path.suffix not in {".pyc", ".pyo"}
            and path.is_file()
        }
    )


def code_identity() -> dict:
    """Pin both distributions, regardless of how they were installed."""
    sdk = Path(streampilot.__file__).resolve().parent
    benchmarks = Path(streampilot_benchmarks.__file__).resolve().parent
    components = {
        "streampilot": _fingerprint(sdk),
        "streampilot_benchmarks": _fingerprint(benchmarks),
    }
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
        "components": components,
        "sha256": digest(components),
    }
    if not source:
        return identity

    # Only source roots in this checkout share its Git revision.
    sources = [
        root
        for root in (sdk, benchmarks)
        if root.parent.name == "src" and root.is_relative_to(project)
    ]
    manifests = [
        root.parents[1] / name
        for root in sources
        for name in ("pyproject.toml", "uv.lock")
    ]
    configs = project / "configs"
    identity["config_sha256"] = digest(
        {
            p.relative_to(project).as_posix(): _checksum(p)
            for p in [*manifests, *configs.rglob("*")]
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
                *(str(p.relative_to(project)) for p in [*sources, *manifests, configs]),
            )
        except (subprocess.SubprocessError, OSError):
            pass
        else:
            identity.update(commit=commit, dirty=bool(changed))
    return identity
