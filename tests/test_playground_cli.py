"""Exercise the installed playground from an empty working directory."""

import os
import re
import select
import socket
import subprocess
import sys

import httpx
import pytest

from streampilot.cli import main


def test_playground_only_accepts_a_local_port(capsys):
    for port in ("-1", "65536"):
        assert main(["playground", "--port", port]) == 2
        assert "65535" in capsys.readouterr().err
    with pytest.raises(SystemExit, match="2"):
        main(["playground", "--host", "0.0.0.0"])
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        assert main(["playground", "--port", str(listener.getsockname()[1])]) == 2
        assert "--port 0" in capsys.readouterr().err


@pytest.fixture(scope="module")
def playground(tmp_path_factory):
    work = tmp_path_factory.mktemp("playground")
    process = subprocess.Popen(
        [sys.executable, "-I", "-m", "streampilot", "playground", "--port", "0"],
        cwd=work,
        env={
            "PATH": os.defpath,
            "FASTAPI_OTEL_AUTO_CONFIGURE": "true",
            "OTEL_EXPORTER_OTLP_ENDPOINT": "invalid",
        },
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert select.select([process.stdout], [], [], 15)[0], "No playground URL"
        match = re.search(r"http://127\.0\.0\.1:[1-9]\d*/", process.stdout.readline())
        assert match
        yield match[0]
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            _, log = process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            pytest.fail("Playground did not shut down")
        assert "Traceback" not in log and "Application shutdown complete" in log, log
        assert not list(work.iterdir())


def test_playground_serves_bundled_assets_and_stops_with_a_pending_run(playground):
    with httpx.Client(base_url=playground, trust_env=False) as client:
        home = client.get("/")
        assert home.status_code == 200 and "开始并行读取" in home.text
        for path in ("playground.js", "playground.css", "mark.svg"):
            assert path in home.text
            assert client.get(path).raise_for_status().content
        assert client.post("/api/runs").status_code == 201


def test_playground_browser_both_choices_and_narrow_trace(playground):
    playwright = pytest.importorskip("playwright.sync_api")
    errors, requests = [], []
    with playwright.sync_playwright() as api:
        browser = api.chromium.launch(headless=True, args=["--disable-gpu"])
        page = browser.new_page(viewport={"width": 1280, "height": 840})
        page.set_default_timeout(10000)
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.on("request", lambda req: requests.append(req.url))
        page.goto(playground)
        page.get_by_label("第一家公司").select_option("Intel")
        assert page.get_by_label("备选公司").input_value() == "NVDA"
        page.get_by_label("第一家公司").select_option("NVDA")
        page.get_by_role("button", name="开始并行读取").press("Enter")
        page.locator("#amend").wait_for()
        assert "已返回" in page.locator("#first").inner_text()
        assert "读取中" in page.locator("#second").inner_text()
        page.get_by_role("button", name="把 AMD 换成 Intel").click()
        page.locator("#answer").wait_for()
        assert "105 U" in page.locator("#answer").inner_text()
        assert "已返回" in page.locator("#first").inner_text()
        assert "已隔离" in page.locator("#second").inner_text()
        assert "90 U" in page.locator("#replacement").inner_text()
        page.get_by_role("button", name="查看会话事件").click()
        page.get_by_label("显示全部事件").check()
        trace = page.locator("#events").inner_text()
        assert "tool.discarded" in trace and "evidence.reused" not in trace
        assert page.locator("#events li").count() == int(
            page.locator("#count").inner_text()
        )
        page.set_viewport_size({"width": 320, "height": 800})
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        page.get_by_role("button", name="重新开始").click()
        page.get_by_role("button", name="按原目标完成").click()
        page.locator("#answer").wait_for()
        assert "100 U" in page.locator("#answer").inner_text()
        assert "未启用" in page.locator("#replacement").inner_text()
        assert "user.amendment" not in page.locator("#events").inner_text()
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        page.close()
        browser.close()
    assert requests and all(url.startswith(playground) for url in requests)
    assert not errors


def test_playground_browser_refreshes_after_a_stale_choice(playground):
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as api:
        browser = api.chromium.launch(headless=True, args=["--disable-gpu"])
        page = browser.new_page()
        page.set_default_timeout(10000)
        page.goto(playground)
        page.locator("#start").click()

        # Advance the real session after the user clicks but before the POST
        # reaches the server. A stale decision must not replace the final trace.
        def finish_first(route):
            path = route.request.url.split("?")[0].removesuffix("/amend")
            assert page.request.post(path + "/continue").ok
            route.continue_()

        page.route("**/amend?*", finish_first)
        with page.expect_response("**/amend?*") as response:
            page.locator("#amend").click()
        assert response.value.status == 409
        page.locator("#answer").wait_for()
        assert "100 U" in page.locator("#answer").inner_text()
        page.locator("#trace summary").click()
        assert "run.completed" in page.locator("#events").inner_text()
        assert "user.amendment" not in page.locator("#events").inner_text()
        page.close()
        browser.close()
