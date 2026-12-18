"""Optional offline acceptance in a real browser. See docs/replay-view.md."""

import argparse
import json
from hashlib import sha256
from io import BytesIO
from pathlib import Path

from openpyxl import load_workbook
from playwright.sync_api import Browser, Page, expect, sync_playwright


def download(page: Page, book: dict, standalone: Path | None = None) -> None:
    with page.expect_download() as pending:
        page.get_by_role("link", name="下载 XLSX").click()
    content = pending.value.path().read_bytes()
    assert sha256(content).hexdigest() == book["sha256"]
    if standalone:
        assert content == standalone.read_bytes()
    workbook = load_workbook(BytesIO(content), data_only=False)
    try:
        for sheet in workbook:
            header, *rows = sheet.values
            expected = book["detail"] if sheet.title == "detail" else [book["summary"]]
            assert [dict(zip(header, row, strict=True)) for row in rows] == expected
    finally:
        workbook.close()


def check(browser: Browser, demo: Path, width: int, height: int) -> None:
    mobile = width < 500
    ctx = browser.new_context(
        viewport={"width": width, "height": height},
        offline=True,
        is_mobile=mobile,
        has_touch=mobile,
        reduced_motion="reduce",
        locale="zh-CN",
        service_workers="block",
    )
    page = ctx.new_page()
    uri = (demo / "replay.html").resolve().as_uri()
    errors, urls = [], []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on(
        "console", lambda msg: errors.append(msg.text) if msg.type == "error" else None
    )
    page.on("request", lambda req: urls.append(req.url))
    ctx.route(
        "**/*",
        lambda route: route.continue_() if route.request.url == uri else route.abort(),
    )
    page.goto(uri)
    page.set_default_timeout(3000)
    records = json.loads(page.locator("#records").text_content())
    forward, reverse, conflict = records
    switch = page.get_by_role("combobox", name="案例")
    seek = page.get_by_role("slider")
    button = lambda name: page.get_by_role("button", name=name, exact=True)
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    publication = next(e for e in forward["events"] if "book" in e)
    download(page, publication["book"], demo / "report.xlsx")
    if mobile:
        table = page.get_by_role("region", name="已发布工作簿")
        table.evaluate("e => e.scrollLeft = e.scrollWidth")
        assert table.evaluate("e => e.scrollLeft > 0")
    read = page.get_by_role("button", name="NVDA-25")
    read.focus()
    page.keyboard.press("Enter")
    expect(page.get_by_role("dialog")).to_contain_text("MATCH")
    page.keyboard.press("Escape")
    expect(read).to_be_focused()
    button("完整事件记录").click()
    expect(page.get_by_role("dialog").get_by_role("listitem")).to_have_count(
        len(forward["events"])
    )
    page.keyboard.press("Escape")
    page.get_by_role("button", name="计算来源与版本").click()
    expect(page.get_by_role("dialog")).to_contain_text(publication["book"]["sha256"])
    page.keyboard.press("Escape")
    button("发布 1").click()
    seek.focus()
    page.keyboard.press("ArrowLeft")
    expect(seek).to_have_value(str(publication["seq"] - 1))
    assert not page.locator("a[download], #table table").count()
    assert "保留我的备注" not in page.locator("body").inner_text()
    page.keyboard.press("ArrowRight")
    expect(page.get_by_role("link", name="下载 XLSX")).to_be_visible()
    page.keyboard.press("Home")
    expect(seek).to_be_focused()
    assert not page.locator("a[download], #table table").count()
    button("播放").press("Enter")
    expect(button("暂停")).to_be_focused()
    page.keyboard.press("Enter")
    expect(button("播放")).to_be_focused()
    for index, (case, first) in enumerate(((forward, "AMD-25"), (reverse, "NVDA-25"))):
        switch.select_option(index=index)
        button("U3").click()
        assert not page.locator("a[download], #table table").count()
        button("下一步").press("Enter")
        expect(button("下一步")).to_be_focused()
        expect(page.locator("#facts")).to_contain_text(first)
        button("发布 1").click()
        expect(page.locator("#facts")).to_contain_text("AMD-25 · 已隔离")
        expect(page.locator("#facts")).to_contain_text("NVDA-25 · 重验接纳")
        expect(page.locator("#evidence")).to_contain_text("NVDA-24")
        assert case["strict"]
    switch.select_option(index=2)
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    expect(page.locator("#facts")).to_contain_text("暂缓，待补充附件")
    old, new = [e["book"] for e in conflict["events"] if "book" in e]
    version = page.get_by_role("combobox", name="工作簿发布版本")
    download(page, new)
    version.select_option(index=0)
    expect(page.locator("#sheet-title")).to_contain_text("只读")
    download(page, old)
    button("拒绝重发").click()
    expect(page.locator("#facts")).to_contain_text("RECONCILE_REQUIRED")
    button("等待用户").click()
    expect(page.locator("#facts")).to_contain_text("USER_EDIT")
    assert not errors and urls == [uri], (errors, urls)
    print(width, height, "PASS · 仅加载本地 HTML，3 份 XLSX、回放、焦点与冲突均通过")
    ctx.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("demo", type=Path)
    args = parser.parse_args()
    with sync_playwright() as pw:
        browser = pw.chromium.launch(
            args=["--disable-gpu", "--disable-background-networking"]
        )
        for w, h in ((1440, 900), (390, 844)):
            check(browser, args.demo, w, h)
        browser.close()
