"""Small canonical JSON records, installed once without replacing earlier work."""

import json
import os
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


def put(path: Path, record: dict) -> None:
    content = (encode(record) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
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
    except (OSError, ValueError, TypeError) as exc:
        raise ValueError(f"文件缺失或格式无效 {path}") from exc
