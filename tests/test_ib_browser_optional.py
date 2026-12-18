"""Explicit Chromium smoke test. No requests leave the browser."""

import pytest


def test_local_synthetic_ui_controls_and_filtered_observations():
    from streampilot.ib_shopping.browser import Shopping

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
