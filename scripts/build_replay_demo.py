"""Regenerate all three local examples and export the first published report verbatim."""

import argparse
import asyncio
import base64
from pathlib import Path

from streampilot.replay_view import write
from streampilot.replay_view.demo import sample_runs


def main() -> None:
    parser = argparse.ArgumentParser(
        description="录制三条本地运行，生成离线回放和已发布 XLSX"
    )
    parser.add_argument("--runs", type=Path, required=True, help="新的实验目录")
    parser.add_argument("--out", type=Path, required=True, help="新的演示目录")
    args = parser.parse_args()
    try:
        if args.out.exists():
            parser.error("演示目录已存在，请更换 --out")
        runs = asyncio.run(sample_runs(args.runs))
        published = [e["book"] for e in runs[0]["events"] if "book" in e]
        if len(published) != 1:
            raise ValueError("首个贯穿案例应有一份已发布工作簿")
        book = published[0]
        args.out.mkdir(parents=True)
        write(args.out / "replay.html", runs)
        with (args.out / "report.xlsx").open("xb") as sheet:
            sheet.write(base64.b64decode(book["file"], validate=True))
    except (OSError, ValueError) as exc:
        parser.error(f"生成演示失败　{exc}")
    print(f"离线回放　{(args.out / 'replay.html').resolve()}")
    print(f"工作簿　{(args.out / 'report.xlsx').resolve()}　SHA-256 {book['sha256']}")


if __name__ == "__main__":
    main()
