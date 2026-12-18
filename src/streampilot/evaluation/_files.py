"""Small canonical JSON records, installed once without replacing earlier work."""

import json
import os
import re
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

from streampilot.core.journal import encode


def checksum(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def sync(directory: Path) -> None:
    fd = os.open(directory, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _temporary_prefix(path: Path, content_digest: str) -> str:
    return f".streampilot-{path.name}-{content_digest}-"


def pending(file: Path, target: Path) -> bool:
    """Identify a complete, private pre-link file without deleting it."""
    return (
        file.parent == target.parent
        and file.name.startswith(f".streampilot-{target.name}-")
        and not file.is_symlink()
        and file.is_file()
        and file.stat().st_nlink == 1
        and re.fullmatch(
            re.escape(_temporary_prefix(target, checksum(file))) + r"[a-z0-9_]{8}",
            file.name,
        )
        is not None
    )


def put(path: Path, record: dict) -> None:
    content = (encode(record) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    prefix = (
        _temporary_prefix(path, sha256(content).hexdigest())
        if path.name in {"start.json", "manifest.json"}
        else ".streampilot-"
    )
    with NamedTemporaryFile(dir=path.parent, prefix=prefix, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            try:
                os.link(temporary, path)
            except FileExistsError as exc:
                raise ValueError(f"文件已存在，请使用新路径 {path}") from exc
        finally:
            temporary.unlink(missing_ok=True)
    sync(path.parent)


def _unique(items: list[tuple]) -> dict:
    if len(items) != len(dict(items)):
        raise ValueError("JSON 字段重复")
    return dict(items)


def read(path: Path) -> dict:
    try:
        if path.is_symlink():
            raise ValueError("证据不能是符号链接")
        obj = json.loads(path.read_bytes(), object_pairs_hook=_unique)
        if not isinstance(obj, dict):
            raise TypeError("应为 JSON 对象")
        return obj
    except (OSError, ValueError, TypeError, RecursionError) as exc:
        raise ValueError(f"文件缺失或格式无效 {path}") from exc
