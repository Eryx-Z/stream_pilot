"""Explicit Chromium smoke test. No requests leave the browser."""

import pytest


def test_local_synthetic_ui_controls_and_filtered_observations():
    from streampilot_benchmarks.ib_shopping.browser import Shopping

    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, args=["--disable-gpu"])
        ctx = browser.new_context(service_workers="block")
        home = """
            <input id="search">
            <a href="/customer/account/">My Account</a>
            <a href="/checkout/">Checkout</a>
            <div class="navigation"><ul><li><a href="/cats.html">Cats</a></li></ul></div>
            <div class="products-grid"><div class="product-item-info">
              <a class="product-item-link" href="/toy.html">Mouse toy</a>
              <span class="price">$12.13</span>
              <a href="/wishlist/index/add/">Add to wishlist</a>
            </div></div>"""
        account = """
            <h1>My Account</h1>private data private@example.org
            <table id="my-orders-table"><tbody><tr>
              <td class="id">000000229</td><td class="date">2/14/22</td>
              <td class="total">$20</td><td class="status">Closed</td>
              <td><a href="/sales/order/view/order_id/229/">View Order</a></td>
            </tr></tbody></table>"""
        origin = "http://172.19.0.1"
        ctx.route(
            "**/*",
            lambda route: route.fulfill(
                content_type="text/html",
                body=home if route.request.url == origin + "/" else account,
            ),
        )
        page = ctx.new_page()
        page.goto(origin + "/")
        ui = Shopping(page, origin)
        first = ui.observe()
        assert "SEARCH" in first["controls"] and "My Account" in first["controls"]
        assert "Mouse toy" in repr(first) and "$12.13" in repr(first)
        assert "Checkout" not in repr(first) and "wishlist" not in repr(first)
        with pytest.raises(ValueError):
            ui.act({"action": "Checkout", "text": ""})
        ui.act({"action": "My Account", "text": ""})
        second = ui.observe()
        assert second["path"] == "/customer/account/"
        assert "private" not in repr(second)
        assert "000000229" in repr(second) and "Closed" in repr(second)
        browser.close()


def test_delayed_sidebar_does_not_supply_an_order_history_control():
    from streampilot_benchmarks.ib_shopping.browser import Shopping

    playwright = pytest.importorskip("playwright.sync_api")
    origin = "http://192.0.2.1"
    with playwright.sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, args=["--disable-gpu"])
        page = browser.new_page(service_workers="block")
        page.route(
            "**/*",
            lambda route: route.fulfill(
                content_type="text/html",
                body="<h1>Products</h1><aside></aside><main></main>",
            ),
        )
        page.goto(origin + "/")
        ui = Shopping(page, origin)
        initial = ui.observe()
        page.locator("aside").evaluate(
            """el => el.innerHTML = '<a href="/wishlist/">View All</a>' +
            '<a href="http://example.invalid/sales/order/history/">View All</a>'"""
        )
        assert ui.observe() == initial
        page.locator("main").evaluate(
            """el => el.innerHTML = '<a hidden href="/sales/order/history/">View All</a>'"""
        )
        assert ui.observe() == initial
        page.locator("main").evaluate(
            """el => {
                el.className = "page-wrapper";
                el.insertAdjacentHTML("beforeend", '<div class="loading-mask">Loading</div>');
                window.jQuery = selector => {
                    const matches = document.querySelectorAll(
                        selector.replace(':visible', ':not([hidden])'));
                    if (selector === '.loading-mask:visible' && matches.length) {
                        requestAnimationFrame(() => {
                            el.querySelector('.loading-mask').hidden = true;
                            el.querySelector('a').hidden = false;
                        });
                    }
                    return matches;
                };
            }"""
        )
        ui.ready()
        assert "View All" in ui.observe()["controls"]
        page.locator("aside").evaluate("el => el.remove()")
        ui.act({"action": "View All", "text": ""})
        assert page.url == origin + "/sales/order/history/"
        browser.close()


def test_session_waits_for_active_handler_with_default_deny_during_drain(monkeypatch):
    from streampilot_benchmarks.ib_shopping import browser

    pytest.importorskip("playwright.sync_api")
    origin = "http://192.0.2.1"
    trace = []

    def synthetic(route, site, login, log):
        path = route.request.url.removeprefix(site)
        if path == "/customer/account/login/":
            body = """<script>window.jQuery = {}</script>
                <form id="login-form" method="post" action="/customer/account/loginPost/">
                <input type="hidden" name="form_key" value="test">
                <label>Email<input></label><label>Password<input type="password"></label>
                <button>Sign In</button></form>"""
        elif path == "/pending":
            trace.append("pending")
            page = route.request.frame.page
            page.wait_for_function("() => window.released", timeout=3000)
            route.fulfill(body="ok")
            trace.append("finished")
            return
        elif path == "/active":
            page = route.request.frame.page
            route.fulfill(body="ok")
            trace.append("fulfilled")
            page.wait_for_function("() => window.closing", timeout=3000)
            # A new request during the drain must still be blocked.
            blocked = page.evaluate(
                "() => fetch('/late', {method:'POST'}).then(() => false, () => true)"
            )
            trace.append("blocked" if blocked else "allowed")
            page.evaluate("() => requestAnimationFrame(() => window.released = true)")
            return
        else:
            if path == "/late":
                trace.append("forwarded")
            body = "<h1>My Account</h1>"
        route.fulfill(content_type="text/html", body=body)

    monkeypatch.setattr(browser, "guard", synthetic)
    log = {}
    closing = False
    with browser.session(
        origin, "/", log, account={"username": "test", "password": "test"}
    ) as ui:
        ui.page.expose_function("isClosing", lambda: closing)
        ui.page.evaluate("""() => {
            void fetch('/pending');
            requestAnimationFrame(async function check() {
                if (await window.isClosing()) window.closing = true;
                else requestAnimationFrame(check);
            });
        }""")
        assert ui.page.evaluate("() => fetch('/active').then(r => r.text())") == "ok"
        closing = True
    assert trace == ["pending", "fulfilled", "blocked", "finished"]
    assert log["blocked"] >= 1
