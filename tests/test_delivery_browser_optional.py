"""Check that the independent ledger exposes unwitnessed commits in the offline UI."""

import pytest

from streampilot.evaluation.delivery import run_case
from streampilot.evaluation.delivery_order import audit
from streampilot.replay_view import render_delivery


def test_t17_duplicate_commit_is_visible_without_a_witness(tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    record = run_case(tmp_path / "late", "late", "a" * 64, "config")
    record["commits"].append(
        {**record["commits"][0], "server_commit_id": "unwitnessed"}
    )
    record["verdict"] = audit(record)
    page_path = tmp_path / "negative.html"
    page_path.write_text(render_delivery([record]), encoding="utf-8")
    with playwright.sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, args=["--disable-gpu"])
        page = browser.new_page(offline=True)
        page.goto(page_path.as_uri())
        assert page.locator("#outcome").inner_text() == "DUPLICATE_EFFECT"
        rows = page.locator("#ledger details")
        assert rows.count() == 3
        assert "无屏障" in rows.last.locator("summary").inner_text()
        rows.last.locator("summary").click()
        assert "unwitnessed" in rows.last.locator("pre").inner_text()
        browser.close()
