"""Headless rendering for JavaScript-built pages (Playwright, driving the system Chromium).

Used only for sites that ask for it (`--render` or `render = true` in sites/<host>.toml). Every request the
page makes (document, XHR, scripts) goes through the same URL normalisation and SSRF check as the crawler;
anything refused is aborted. Images, media and fonts are not downloaded.

Limit: Chromium resolves names itself, so the SSRF check here is check-then-connect (a DNS-rebinding race
remains). The plain crawler pins the checked address; prefer it when a site works without JavaScript.
"""
import os
import shutil
import threading
from urllib.parse import urlsplit

import safety

CHROMIUM = os.environ.get("SPIDER_CHROMIUM") or shutil.which("chromium") or shutil.which("chromium-browser")
_local = threading.local()


class RenderUnavailable(Exception):
    pass


def _browser():
    """One browser per worker thread: Playwright's sync API is not thread-safe."""
    if getattr(_local, "browser", None) is None:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            raise RenderUnavailable("playwright is not installed (pip install playwright)") from None
        pw = sync_playwright().start()
        kw = {"executable_path": CHROMIUM} if CHROMIUM else {}
        _local.pw, _local.browser = pw, pw.chromium.launch(headless=True, **kw)
    return _local.browser


def close():
    if getattr(_local, "browser", None) is not None:
        _local.browser.close()
        _local.pw.stop()
        _local.browser = None


def render(url, *, user_agent, timeout, ip_blocked, extra_headers=None, wait_until="networkidle"):
    """Returns {url, status, headers, body (UTF-8 HTML bytes), blocked: [reasons]}."""
    blocked = []

    def guard(route):
        req = route.request
        if req.resource_type in ("image", "media", "font"):
            return route.abort()
        try:
            u = safety.normalize(req.url)
            p = urlsplit(u)
            safety.resolve(p.hostname, p.port or (443 if p.scheme == "https" else 80), ip_blocked)
        except (safety.Blocked, OSError) as e:
            blocked.append(f"{getattr(e, 'reason', type(e).__name__)}: {req.url[:200]}")
            return route.abort()
        return route.continue_()

    ctx = _browser().new_context(user_agent=user_agent, java_script_enabled=True, accept_downloads=False,
                                 extra_http_headers=extra_headers or {})
    try:
        page = ctx.new_page()
        page.route("**/*", guard)
        resp = page.goto(url, wait_until=wait_until, timeout=timeout * 1000)
        html = page.content()
        return {"url": safety.normalize(page.url), "status": resp.status if resp else 0,
                "headers": {k.lower(): v for k, v in (resp.headers if resp else {}).items()} |
                           {"content-type": "text/html; charset=utf-8"},
                "body": html.encode("utf-8"), "blocked": blocked}
    finally:
        ctx.close()
