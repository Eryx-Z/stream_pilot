"""Capture a silent, local walkthrough of the published demo, in observation order."""

import argparse
import re
from pathlib import Path
from tempfile import TemporaryDirectory

from playwright.sync_api import Page, sync_playwright


def walkthrough(page: Page) -> None:
    def show(seconds: float) -> None:
        # Reading time for the viewer only. Never used to synchronize with an event.
        page.mouse.move(2, 2)
        page.wait_for_timeout(seconds * 1000)

    def click(name: str, seconds: float) -> None:
        page.get_by_role("button", name=name, exact=True).click()
        show(seconds)

    def switch(text: str) -> None:
        case = page.get_by_role("combobox", name="案例")
        label = next(s for s in case.locator("option").all_text_contents() if text in s)
        case.select_option(label=label)

    def advance_to(label: str) -> None:
        # Scheduling can change the number of intermediate checks. Use the recorded
        # state displayed by the viewer, never fixed sequence numbers or timestamps.
        while not page.get_by_role("button", name=re.compile(label)).count():
            step = page.get_by_role("button", name="下一步")
            if step.is_disabled():
                raise ValueError(f"本条运行缺少可展示的步骤 {label}")
            step.click()

    click("U1", 2)
    click("U2", 2)
    click("U3", 3)
    advance_to("AMD-25 .*已隔离")
    show(3)
    advance_to("NVDA-25 .*重验接纳")
    show(3)
    click("发布 1", 3)
    page.get_by_role("button", name="计算来源与版本").click()
    show(4)
    page.keyboard.press("Escape")
    switch("NVDA-25 先返回")
    click("U3", 2)
    advance_to("NVDA-25 .*重验接纳")
    show(3)
    click("发布 1", 3)
    switch("审批冲突")
    click("发布 1", 3)
    click("U2", 2)
    click("发布 2", 3)
    click("U3", 2)
    click("拒绝重发", 3)
    click("等待用户", 3)
    click("下一步", 3)


def record(source: Path, directory: Path) -> None:
    url = source.resolve(strict=True).as_uri()
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / "replay.webm"
    if target.exists():
        raise ValueError(f"录像已存在，请指定新目录 {directory}")
    size = {"width": 1440, "height": 900}
    with TemporaryDirectory(dir=directory) as staging, sync_playwright() as pw:
        browser = pw.chromium.launch(
            args=["--disable-gpu", "--disable-background-networking"]
        )
        context = browser.new_context(
            offline=True,
            locale="zh-CN",
            service_workers="block",
            viewport=size,
            record_video_dir=staging,
            record_video_size=size,
            reduced_motion="reduce",
        )
        context.route(
            "**/*",
            lambda route: (
                route.continue_() if route.request.url == url else route.abort()
            ),
        )
        page = context.new_page()
        page.set_default_timeout(5000)
        page.goto(url)
        walkthrough(page)
        context.close()
        page.video.save_as(target)
        browser.close()
    print(f"演示录像　{target.resolve()}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="仅录制本地三案例演示页")
    parser.add_argument("html", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    record(args.html, args.out)
