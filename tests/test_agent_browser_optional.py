"""Inspect the saved Agent comparison with no browser network access."""

from pathlib import Path

import pytest


def test_offline_comparisons_and_narrow_event_details():
    playwright = pytest.importorskip("playwright.sync_api")
    path = Path(__file__).resolve().parents[1] / "reports" / "m3" / "replay.html"
    errors, requests = [], []
    with playwright.sync_playwright() as api:
        browser = api.chromium.launch(headless=True, args=["--disable-gpu"])
        for width in (1024, 320):
            page = browser.new_page(
                offline=True,
                viewport={"width": width, "height": 940},
                color_scheme="dark" if width == 320 else "light",
            )
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.on("request", lambda req: requests.append(req.url))
            page.goto(path.as_uri())
            assert page.locator("#group option").count() == 43
            assert page.locator("section").count() == 2
            assert page.locator("#edit").get_attribute("aria-pressed") == "true"
            assert "已复用" in page.locator(".info").last.inner_text()
            page.click("#start")
            assert page.locator("#start").get_attribute("aria-pressed") == "true"
            page.click("#edit")
            first = page.locator("section").first
            first.locator(".bar.tool").first.click()
            first.locator("summary").click()
            assert "tool.completed" in first.locator(".inspector").inner_text()
            assert first.locator("tbody tr.active").count() == 2
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            page.select_option("#group", label="写入 · 提交后丢失回执")
            assert page.locator("section").count() == 3
            assert "JSON 条件更新" in page.locator("section").last.inner_text()
            assert page.locator("#edit").is_disabled()
            assert "WRITE_ALREADY_REQUESTED" in first.inner_text()
            assert "APPLIED" in first.inner_text()
            assert "VERIFIED" in page.locator("section").last.inner_text()
            page.click("#next")
            assert "UNKNOWN" in first.inner_text()
            page.close()
        browser.close()
    assert requests == [path.as_uri()] * 2
    assert not errors
