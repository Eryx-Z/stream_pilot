"""Run-private, immutable content objects. Only committed heads are user-visible."""

import os
import re
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile


def _sync(directory: Path) -> None:
    fd = os.open(directory, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def relative_path(checksum: str) -> Path:
    if not isinstance(checksum, str) or not re.fullmatch("[a-f0-9]{64}", checksum):
        raise ValueError("无效的对象摘要")
    return Path("objects", checksum, "report.xlsx")


def read(root: Path, checksum: str) -> bytes:
    path = root / relative_path(checksum)
    if path.resolve() != path.absolute():
        raise ValueError("对象路径越界")
    data = path.read_bytes()
    if sha256(data).hexdigest() != checksum:
        raise ValueError("文件摘要不符")
    return data


def put(root: Path, content: bytes) -> str:
    checksum = sha256(content).hexdigest()
    path = root / relative_path(checksum)
    if path.resolve() != path.absolute():
        raise ValueError("对象路径越界")
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(content)
            stream.flush()
            os.fchmod(stream.fileno(), 0o400)
            os.fsync(stream.fileno())
            stream.close()
            # Never replace an existing object. A torn write can only leave a
            # private temporary file, never the final digest path.
            try:
                os.link(temp, path)
            except FileExistsError:
                read(root, checksum)
        finally:
            temp.unlink(missing_ok=True)
    for folder in (
        path.parent,
        path.parent.parent,
        root,
        root.parent,
        root.parent.parent,
    ):
        _sync(folder)
    return checksum
