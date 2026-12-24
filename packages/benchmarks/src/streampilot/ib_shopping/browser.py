"""Filtered, read-only controls for the isolated shopping fixture."""

import os
import re
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from time import monotonic
from urllib.parse import urljoin, urlsplit


def allowed(origin: str, url: str, method: str, login: bool) -> bool:
    if not url.startswith(origin + "/"):
        return False
    path = urlsplit(url).path
    if method in ("GET", "HEAD"):
        return True
    return (
        method == "POST" and login and path.startswith("/customer/account/loginPost/")
    )


def clean(value: str, limit: int = 180) -> str:
    value = re.sub(r"\S*@\S*|\+?\d[\d ().-]{7,}\d|https?://\S+", "[redacted]", value)
    return " ".join(value.split())[:limit]


class Shopping:
    def __init__(self, page, origin: str):
        self.page, self.origin = page, origin
        self.targets: dict[str, tuple] = {}

    def _path(self) -> str:
        if not self.page.url.startswith(self.origin + "/"):
            raise RuntimeError("浏览器偏离购物站")
        raw = self.page.url.removeprefix(self.origin)
        if re.search(
            r"(?i)form_key|session|uenc|referer|password|@|%40|(?:\?|&)sid=", raw
        ):
            raise ValueError("地址包含不允许公开的字段")
        return raw

    def observe(self) -> dict:
        page = self.page
        view = {"path": self._path()}
        self.targets.clear()

        def text(selector: str, root=page, limit: int = 180) -> str:
            return clean(" ".join(root.locator(selector).all_inner_texts()), limit)

        def add(name: str, locator, kind="click", value=None):
            if name and name not in self.targets:
                self.targets[name] = (locator, kind, value)

        view["title"] = text("h1:visible")
        search = page.locator("#search:visible").first
        if search.count():
            add("SEARCH", search, "search")
        for link in ("My Account", "My Orders"):
            target = page.get_by_role("link", name=link, exact=True).first
            if target.count():
                add(link, target)
        # Sidebar widgets load independently and reuse the "View All" label.
        # Only the visible order-history link is an account navigation control.
        orders = page.locator('a[href*="sales/order/history"]:visible')
        links = page.get_by_role("link", name="View All", exact=True).and_(orders)
        # Keep the validated node if an unrelated widget is removed later.
        for link in links.element_handles():
            url = link.evaluate("a => a.href")
            if allowed(self.origin, url, "GET", False) and (
                urlsplit(url).path.rstrip("/") == "/sales/order/history"
            ):
                add("View All", link)
                break
        # Only visible navigation entries. Hover exposes one submenu at a time.
        nav = page.locator(".navigation li > a:visible")
        entries = nav.evaluate_all(
            """els => els.map(e => [e.innerText, !!e.parentElement.querySelector('ul')])"""
        )
        for i, (label, submenu) in enumerate(entries[:55]):
            name = clean(label, 60)
            if submenu:
                add("Show menu " + name, nav.nth(i), "hover")
            else:
                add("Category " + name, nav.nth(i))

        for selector, prefix in (
            ("select.sorter-options", "Sort by "),
            ("select#limiter", "Show per page "),
        ):
            menu = page.locator(selector + ":visible").first
            if menu.count():
                for option in menu.locator("option").all():
                    name = clean(option.inner_text())
                    if option.evaluate("o => o.selected"):
                        view[prefix.strip()] = name
                    else:
                        add(
                            prefix + name, menu, "select", option.get_attribute("value")
                        )
        direction = page.locator(".sorter-action:visible").first
        if direction.count():
            add(clean(direction.get_attribute("title") or ""), direction)

        for i, item in enumerate(
            page.locator(".products-grid .product-item-info:visible").all()[:16], 1
        ):
            name = text(".product-item-link", item)
            if name:
                key = f"Product {i}"
                add(key, item.locator(".product-item-link").first)
                view.setdefault("products", []).append(
                    [key, name, text(".price", item)]
                )
        details = text(
            ".product-info-main .price, .product-info-main .stock, "
            ".product.attribute.overview, #description:visible",
            limit=1200,
        )
        if details:
            view["details"] = details
        for row in page.locator("#my-orders-table tbody tr:visible").all()[:50]:
            number = "".join(row.locator("td.id").all_inner_texts()).strip()
            if re.fullmatch(r"\d{1,16}", number):
                key = "View Order " + number
                view.setdefault("orders", []).append(
                    [
                        key,
                        text("td.date", row),
                        text("td.total", row),
                        text("td.status", row),
                    ]
                )
                target = row.get_by_role("link", name="View Order", exact=True).first
                if target.count():
                    add(key, target)

        review = page.locator("#tab-label-reviews-title:visible")
        if review.count() and not page.locator(".review-item:visible").count():
            add("Reviews", review.first, "reviews")
        for item in page.locator(".review-item:visible").all()[:10]:
            rating = item.locator(".rating-result").first
            score = rating.get_attribute("title") if rating.count() else None
            view.setdefault("reviews", []).append(
                {
                    "author": text("[itemprop=author]", item, 52),
                    "date": text("[itemprop=datePublished]", item),
                    "rating": clean(score or ""),
                    "text": text(".review-title, .review-content", item, 290),
                }
            )
        for selector, label in (
            ("a.next", "Next page"),
            ("a.previous", "Previous page"),
        ):
            link = page.locator(selector + ":visible").first
            if link.count():
                add(label, link, "paginate" if view.get("reviews") else "click")
        view["controls"] = [*self.targets, "STOP"]
        return view

    def act(self, action: dict) -> None:
        if action["action"] not in self.targets:
            raise ValueError("当前页面没有该控件")
        target, kind, value = self.targets[action["action"]]
        page = self.page
        if kind == "hover":
            target.hover()
            target.locator("..").locator("ul a:visible").first.wait_for()
        elif kind == "reviews":
            target.click()
            page.locator(".review-item:visible").first.wait_for()
        elif kind == "paginate":
            old = page.locator(".review-item:visible").all_inner_texts()
            target.click()
            page.wait_for_function(
                """before => {
              const rows = [...document.querySelectorAll('.review-item')].map(e=>e.innerText);
              return rows.length && JSON.stringify(rows) !== JSON.stringify(before)
            }""",
                arg=old,
            )
        else:
            with page.expect_navigation(wait_until="load") as response:
                if kind == "select":
                    target.select_option(value=value)
                elif kind == "search":
                    target.fill(action["text"])
                    target.press("Enter")
                else:
                    target.click()
            if not response.value or response.value.status != 200:
                raise RuntimeError("控件未完成导航")
            self._path()
            self.ready()

    def ready(self) -> None:
        self.page.wait_for_function("""() => {
            const $ = window.jQuery;
            if (!document.querySelector('.page-wrapper')) return true;
            return $ && !$('.loading-mask:visible').length
              && (!$('.navigation ul').length || $('.navigation ul').first().data('mageMenu'))
              && (!$('select.sorter-options').length ||
                  $('.toolbar-products').first().data('mageProductListToolbarForm'))
        }""")


def guard(route, origin: str, login: bool, log: dict) -> None:
    req = route.request
    if allowed(origin, req.url, req.method, login):
        response = route.fetch(max_redirects=0, timeout=30000)
        try:
            target = response.headers.get("location")
            if not target or allowed(origin, urljoin(req.url, target), "GET", False):
                route.fulfill(response=response)
                return
        finally:
            response.dispose()
    _block(route, log)


def _block(route, log: dict) -> None:
    log["blocked"] += 1
    route.abort()


@contextmanager
def session(origin: str, start: str, log: dict, *, account: dict) -> Iterator[Shopping]:
    from playwright.sync_api import sync_playwright

    started = monotonic()
    ip = urlsplit(origin).hostname
    with sync_playwright() as pw:
        # Drop implicit localhost bypasses. Block DNS and background connections
        # even where Chromium does not present a request to Playwright routing.
        browser = pw.chromium.launch(
            headless=True,
            args=[
                "--disable-gpu",
                "--disable-sync",
                "--disable-background-networking",
                "--proxy-server=http://127.0.0.1:0",
                f"--proxy-bypass-list=<-loopback>;{ip}:80",
                f"--host-resolver-rules=MAP * ~NOTFOUND,EXCLUDE {ip}",
            ],
            env={
                key: os.environ[key]
                for key in ("PATH", "LANG", "TMPDIR")
                if key in os.environ
            },
        )
        with ExitStack() as cleanup:
            cleanup.callback(browser.close)
            log.update(version=browser.version, blocked=0)
            context = browser.new_context(
                viewport={"width": 1280, "height": 720}, service_workers="block"
            )
            cleanup.callback(context.close)
            # Page handlers take precedence. Block popups by default.
            context.route("**/*", lambda route: _block(route, log))
            context.route_web_socket("**/*", lambda ws: ws.close())
            page = context.new_page()
            cleanup.callback(page.close)
            login = True
            closing = False
            active = 0

            def handle(route):
                nonlocal active
                active += 1
                try:
                    if closing:
                        _block(route, log)
                    else:
                        guard(route, origin, login, log)
                finally:
                    active -= 1

            def drain():
                nonlocal closing
                closing = True
                # Unrouting can release a second pending route as soon as the
                # first finishes. Keep interception installed and pump events
                # until every fetch, fulfill and dispose callback has returned.
                while active:
                    page.wait_for_timeout(10)

            page.route("**/*", handle)
            cleanup.callback(drain)
            page.set_default_timeout(20000)
            page.goto(origin + "/customer/account/login/")
            page.wait_for_function("""() => !!window.jQuery &&
                !!document.querySelector('#login-form input[name=form_key]')?.value""")
            page.get_by_label("Email", exact=True).fill(account["username"])
            page.get_by_label("Password", exact=True).fill(account["password"])
            with page.expect_navigation(wait_until="load"):
                page.get_by_role("button", name="Sign In").click()
            login = False
            page.goto(origin + "/customer/account/")
            if page.locator("h1").inner_text().strip() != "My Account":
                raise RuntimeError("公开测试账号未登录")
            response = page.goto(origin + start)
            ui = Shopping(page, origin)
            if response.status != 200 or ui._path() != start:
                raise RuntimeError("起始页面不匹配")
            ui.ready()
            log["login_and_start_seconds"] = round(monotonic() - started, 3)
            yield ui
