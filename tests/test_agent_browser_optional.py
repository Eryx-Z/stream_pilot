"""Inspect the saved Agent comparison with no browser network access."""

import asyncio

import pytest
from test_agent_timeline import edited_trace
from test_agent_trace import v1_trace

from streampilot.replay_view import render_agent


def test_offline_comparisons_and_narrow_event_details(tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    path = tmp_path / "replay.html"
    writes = [
        ("user.message", "user", ""),
        ("inference.started", "m1", "1"),
        ("write.proposed", "m1.t1", ""),
        ("inference.completed", "m1", ""),
        ("write.checking", "m1.t1", ""),
    ]
    confirmed = v1_trace(
        [
            *writes,
            ("write.resolved", "m1.t1", "APPLIED"),
            ("inference.started", "m2", "6"),
            ("finish.proposed", "m2", ""),
            ("inference.completed", "m2", ""),
            ("run.completed", "", "VERIFIED"),
        ]
    )
    unknown = v1_trace(
        [
            *writes,
            ("write.resolved", "m1.t1", "UNKNOWN"),
            ("run.blocked", "", "WRITE_UNCONFIRMED"),
        ]
    )
    groups = {
        "改口": {key: asyncio.run(edited_trace(key)) for key in ("amend", "revise")},
        "写入": {"JSON 条件更新": confirmed},
        "超时": {"写入": unknown},
    }
    path.write_text(render_agent(groups))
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
            assert page.locator("#group option").count() == 3
            assert page.locator("section").count() == 2
            assert page.locator("#edit").get_attribute("aria-pressed") == "true"
            page.click("#start")
            assert page.locator("#start").get_attribute("aria-pressed") == "true"
            page.click("#edit")
            first = page.locator("section").first
            first.locator(".bar.tool").first.click()
            first.locator("summary").click()
            assert "tool.completed" in first.locator(".inspector").inner_text()
            assert first.locator("tbody tr.active").count() == 2
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            page.select_option("#group", label="写入")
            assert page.locator("section").count() == 1
            assert "JSON 条件更新" in page.locator("section").last.inner_text()
            assert page.locator("#edit").is_disabled()
            assert "APPLIED" in first.inner_text()
            assert "VERIFIED" in page.locator("section").last.inner_text()
            page.click("#next")
            assert "UNKNOWN" in first.inner_text()
            page.close()
        browser.close()
    assert requests == [path.as_uri()] * 2
    assert not errors
