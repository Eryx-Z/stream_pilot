"""Freeze a reproducible SWE-bench Verified sample without evaluator fields."""

import argparse
import re
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from urllib.request import urlopen

from streampilot_benchmarks._json import encode, load_object

REVISION = "78f471bf655a3137b2e8a75af1501690ec009ec3"
URL = (
    "https://huggingface.co/datasets/SWE-bench/SWE-bench_Verified/"
    f"resolve/{REVISION}/data/test-00000-of-00001.parquet"
)
PARQUET_SHA256 = "030cfd7f2a704c4c0226e7f104c725a3b41230b1d3517f9c915ad7ea5be3fa25"
DATA_SHA256 = "1939f0b7e4fca575369dad9bca3a843c48d745750ccc866999728c54d3dafd04"
SEED = 20261230
FIELDS = ("instance_id", "repo", "version", "base_commit", "problem_statement", "image")


def _read(path: Path) -> list[dict]:
    with path.open("rb") as stream:
        return [load_object(line) for line in stream]


def _jsonl(rows: list[dict]) -> bytes:
    return "".join(encode(row) + "\n" for row in rows).encode()


def _verify(rows: list[dict]) -> list[dict]:
    # Pin the complete source including evaluation scripts, allowing JSON
    # whitespace, field order and row order to vary on local copies.
    ordered = sorted(rows, key=lambda row: str(row.get("instance_id")))
    if len(ordered) != 500 or sha256(_jsonl(ordered)).hexdigest() != DATA_SHA256:
        raise ValueError(f"SWE-bench Verified 数据与固定版本 {REVISION} 不符")
    return ordered


def load(path: Path) -> list[dict]:
    """Load the entire private dataset for sampling or grading only."""
    return _verify(_read(path))


def _public(rows: list[dict]) -> list[dict]:
    seen = set()
    for row in rows:
        if row.keys() != set(FIELDS) or not all(
            isinstance(v, str) and v.strip() for v in row.values()
        ):
            raise ValueError("公开任务字段不符")
        key = row["instance_id"]
        slug = key.replace("__", "_1776_")
        if (
            key in seen
            or not re.fullmatch(r"[a-z0-9][a-z0-9-]*__[a-z0-9][a-z0-9-]*-[0-9]+", key)
            or row["repo"] != key.rsplit("-", 1)[0].replace("__", "/")
            or not re.fullmatch(r"[0-9a-f]{40}", row["base_commit"])
            or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)*", row["version"])
            or row["image"] != f"swebench/sweb.eval.x86_64.{slug}:latest"
        ):
            raise ValueError("公开任务标识、版本或镜像不符")
        seen.add(key)
    if not seen:
        raise ValueError("公开任务为空")
    return rows


def load_sample(path: Path) -> list[dict]:
    """Read only the public manifest, refusing hidden fields in runner input."""
    return _public(_read(path))


def sample(rows: list[dict], count: int = 20, seed: int = SEED) -> list[dict]:
    """Rank by a seeded hash of the ID alone, without inspecting solutions."""
    if not 1 <= count <= len(rows):
        raise ValueError("抽样数量超出范围")

    def rank(row):
        return sha256(f"{seed}:{row['instance_id']}".encode()).digest()

    selected = sorted(rows, key=rank)[:count]
    return _public([{k: row.get(k) for k in FIELDS} for row in selected])


def download() -> list[dict]:
    """Only conversion of the pinned Parquet source requires PyArrow."""
    import pyarrow.parquet as pq

    with urlopen(URL, timeout=90) as response:
        data = response.read()
    if sha256(data).hexdigest() != PARQUET_SHA256:
        raise ValueError("SWE-bench Verified Parquet SHA-256 不符")
    return _verify(pq.read_table(BytesIO(data)).to_pylist())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--sample", type=Path, required=True)
    parser.add_argument("--download", action="store_true")
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--seed", type=int, default=SEED)
    args = parser.parse_args(argv)
    rows = download() if args.download else load(args.data)
    manifest = _jsonl(sample(rows, args.count, args.seed))
    if args.download:
        args.data.parent.mkdir(parents=True, exist_ok=True)
        with args.data.open("xb") as stream:
            stream.write(_jsonl(rows))
    args.sample.parent.mkdir(parents=True, exist_ok=True)
    with args.sample.open("xb") as stream:
        stream.write(manifest)
    print(sha256(manifest).hexdigest(), args.sample)


if __name__ == "__main__":
    main()
