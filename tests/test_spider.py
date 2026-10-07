import http.client
import json
import os
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import monitor  # noqa: E402
import safety  # noqa: E402
import spider  # noqa: E402

PAGE = "<html><head><title>{t}</title></head><body><h1>{t}</h1>{body}</body></html>"


# ---------- a tiny scripted web server ----------
class Site:
    def __init__(self):
        self.routes, self.hits, self.on_hit = {}, [], None
        site = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, *a):
                pass

            def do_GET(self):
                site.hits.append((self.path, time.monotonic()))
                if site.on_hit:
                    site.on_hit(self.path)
                r = site.routes.get(self.path, (404, {}, b"nope"))
                if callable(r):
                    r = r()
                status, headers, body = r
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def page(self, path, title, links=(), extra="", status=200):
        body = "".join(f'<a href="{href}">x</a>' for href in links) + extra
        self.routes[path] = (status, {"Content-Type": "text/html; charset=utf-8"},
                             PAGE.format(t=title, body=body).encode())

    def count(self, path):
        return sum(1 for p, _ in self.hits if p == path)


@pytest.fixture
def site():
    s = Site()
    s.routes["/robots.txt"] = (200, {"Content-Type": "text/plain"}, b"User-agent: *\nDisallow: /private\n")
    yield s
    s.server.shutdown()


def make(site, tmp_path, **kw):
    cfg = spider.Config(start_url=site.base + "/", **{"delay": 0.01, "retry_delay": 0.01, **kw})
    sp = spider.Spider(cfg, data_dir=tmp_path, live=False)
    # the test server is on loopback; allow exactly 127.0.0.1 and nothing else private
    sp.ip_blocked = lambda ip: None if ip == "127.0.0.1" else safety.ip_blocked(ip)
    return sp


# ---------- normalisation and SSRF (pure functions) ----------
@pytest.mark.parametrize("raw,want", [
    ("HTTP://Example.COM", "http://example.com/"),
    ("http://example.com:80/a#frag", "http://example.com/a"),
    ("https://example.com:443/a/./b/../c", "https://example.com/a/c"),
    ("http://example.com/%7euser/%2f?q=%2a", "http://example.com/~user/%2F?q=%2A"),
    ("http://example.com/a b", "http://example.com/a%20b"),
    ("http://example.com/a/", "http://example.com/a/"),  # non-root trailing slash is kept: may differ
    ("http://example.com/?b=2&a=1", "http://example.com/?b=2&a=1"),  # query order is kept
    ("http://bücher.example/", "http://xn--bcher-kva.example/"),
])
def test_normalize(raw, want):
    assert safety.normalize(raw) == want


def test_normalize_relative():
    assert safety.normalize("../x?y=1#z", "https://e.com/a/b/c") == "https://e.com/a/x?y=1"


@pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://e.com/x", "javascript:alert(1)",
                                 "data:text/html,hi", "gopher://e.com", "//", "http://user:pw@e.com/",
                                 "http://e.com:99999/"])
def test_blocked_schemes_and_urls(url):
    with pytest.raises(safety.Blocked):
        safety.normalize(url)


@pytest.mark.parametrize("ip", ["127.0.0.1", "127.9.9.9", "10.1.2.3", "172.16.0.1", "192.168.1.157",
                                "169.254.169.254", "100.100.100.200", "0.0.0.0", "224.0.0.1",
                                "255.255.255.255", "::1", "fe80::1", "fd00:ec2::254", "::ffff:127.0.0.1",
                                "::ffff:10.0.0.1", "2002:a00:1::", "ff02::1", "::"])
def test_ssrf_blocks_non_public(ip):
    assert safety.ip_blocked(ip)


@pytest.mark.parametrize("ip", ["93.184.215.14", "8.8.8.8", "2606:4700:4700::1111"])
def test_ssrf_allows_public(ip):
    assert safety.ip_blocked(ip) is None


@pytest.mark.parametrize("host", ["localhost", "foo.localhost", "metadata.google.internal", "printer.local"])
def test_ssrf_blocked_hostnames(host):
    with pytest.raises(safety.Blocked):
        safety.resolve(host, 80)


def test_ssrf_any_resolved_address_blocks(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: [
        (2, 1, 6, "", ("93.184.215.14", 80)), (2, 1, 6, "", ("10.0.0.5", 80))])
    with pytest.raises(safety.Blocked, match="ssrf:private"):
        safety.resolve("mixed.example", 80)


# ---------- crawling ----------
def test_basic_crawl_storage_and_extraction(site, tmp_path):
    site.page("/", "Home", ["/a", "/b", "mailto:x@y.z"],
              extra='<link rel="canonical" href="/"><meta name="description" content="desc">'
                    '<main><p>Main text here</p></main><script>var hidden=1</script>')
    site.page("/a", "A", ["/"])
    site.page("/b", "B")
    sp = make(site, tmp_path)
    assert sp.run() == "completed"
    assert sp.stats["saved"] == 3 and sp.stats["failed"] == 0
    raws = list((sp.site_dir / "raw").rglob("*.html"))
    assert len(raws) == 3
    home = json.loads(next(p for p in (sp.site_dir / "extracted").rglob("*.json")
                           if json.loads(p.read_text())["url"] == site.base + "/").read_text())
    assert home["title"] == "Home" and home["headings"] == [{"level": "h1", "text": "Home"}]
    assert home["meta"]["description"] == "desc" and home["canonical"] == site.base + "/"
    assert home["text"] == "Main text here" and "hidden" not in home["text"]
    assert home["status"] == 200 and home["content_type"].startswith("text/html") and home["retrieved_at"]
    raw = sp.site_dir / home["raw_file"]
    assert raw.read_bytes() == site.routes["/"][2]  # raw kept separately, byte for byte
    assert [site.base + "/", site.base + "/a"] in sp.edges
    assert sp.stats["blocked"] == 0  # mailto is skipped quietly


def test_duplicates_and_normalization(site, tmp_path):
    site.page("/", "Home", ["/a", "/a#top", "/./a", "/%61", "/x/../a", site.base.upper() + "/a"])
    site.page("/a", "A")
    sp = make(site, tmp_path)
    sp.run()
    assert site.count("/a") == 1 and sp.stats["duplicates"] == 5


def test_domain_scope_and_depth(site, tmp_path):
    site.page("/", "Home", ["http://other.example/", "https://evil.test/x", "/d1"])
    site.page("/d1", "D1", ["/d2"])
    site.page("/d2", "D2")
    sp = make(site, tmp_path, depth=1)
    sp.run()
    assert sp.stats["external"] == 2
    assert not any("other.example" in u or "evil.test" in u for u in sp.pages)
    assert site.count("/d1") == 1 and site.count("/d2") == 0


def test_javascript_link_is_reported_blocked(site, tmp_path):
    site.page("/", "Home", ["javascript:alert(1)", "file:///etc/passwd"])
    sp = make(site, tmp_path)
    sp.run()
    reasons = [b["detail"] for b in sp.blocked]
    assert any("scheme:javascript" in r for r in reasons) and any("scheme:file" in r for r in reasons)


def test_robots_disallow(site, tmp_path):
    site.page("/", "Home", ["/private/x", "/ok"])
    site.page("/ok", "OK")
    site.page("/private/x", "secret")
    sp = make(site, tmp_path)
    sp.run()
    assert site.count("/private/x") == 0
    assert sp.pages[site.base + "/private/x"]["reason"] == "robots.txt"


def test_robots_unreachable_disallows_all(site, tmp_path):
    site.routes["/robots.txt"] = (500, {}, b"")
    site.page("/", "Home")
    sp = make(site, tmp_path, retries=0)
    sp.run()
    assert site.count("/") == 0 and "disallow all" in sp.robots_status["127.0.0.1"]


def test_robots_missing_allows_all(site, tmp_path):
    del site.routes["/robots.txt"]
    site.page("/", "Home")
    sp = make(site, tmp_path)
    sp.run()
    assert site.count("/") == 1


# ---------- redirects ----------
def test_redirect_to_other_network_blocked(site, tmp_path):
    site.routes["/"] = (302, {"Location": "http://127.0.0.2:%d/" % site.server.server_port}, b"")
    sp = make(site, tmp_path)
    sp.run()
    assert sp.pages[site.base + "/"]["state"] == "blocked"


def test_redirect_to_file_scheme_blocked(site, tmp_path):
    site.routes["/"] = (301, {"Location": "file:///etc/passwd"}, b"")
    sp = make(site, tmp_path)
    sp.run()
    assert sp.pages[site.base + "/"]["reason"] == "scheme:file"


def test_redirect_dns_rebinding_blocked(site, tmp_path, monkeypatch):
    """Same host name, but the second lookup answers with a private address: must be refused."""
    port = site.server.server_port
    site.routes["/"] = (302, {"Location": f"http://rebind.test:{port}/next"}, b"")
    site.page("/next", "should not be fetched")
    answers = iter(["127.0.0.1", "127.0.0.1", "10.0.0.7"])  # robots, page, redirect hop
    real = socket.getaddrinfo
    monkeypatch.setattr(socket, "getaddrinfo", lambda h, p, *a, **k:
                        [(2, 1, 6, "", (next(answers), p))] if h == "rebind.test" else real(h, p, *a, **k))
    cfg = spider.Config(start_url=f"http://rebind.test:{port}/", delay=0.01, retry_delay=0.01)
    sp = spider.Spider(cfg, data_dir=tmp_path, live=False)
    sp.ip_blocked = lambda ip: None if ip == "127.0.0.1" else safety.ip_blocked(ip)
    sp.run()
    rec = sp.pages[f"http://rebind.test:{port}/"]
    assert rec["state"] == "blocked" and rec["reason"] == "ssrf:private"
    assert site.count("/next") == 0


def test_redirect_follow_and_dedupe(site, tmp_path):
    site.page("/", "Home", ["/old", "/new"])
    site.routes["/old"] = (301, {"Location": "/new"}, b"")
    site.page("/new", "New")
    sp = make(site, tmp_path)
    sp.run()
    assert site.count("/new") == 1


# ---------- response safety and content filtering ----------
def test_response_size_limit_with_and_without_length(site, tmp_path):
    big = b"<html>" + b"x" * 5000
    site.page("/", "Home", ["/len", "/nolen"])
    site.routes["/len"] = (200, {"Content-Type": "text/html", "Content-Length": str(len(big))}, big)
    site.routes["/nolen"] = (200, {"Content-Type": "text/html"}, big)
    sp = make(site, tmp_path, max_response=2000)
    sp.run()
    for p in ("/len", "/nolen"):
        assert sp.pages[site.base + p]["reason"] == "response-size-limit"
    assert any("response-size-limit" in b["detail"] for b in sp.blocked)


def test_total_bytes_limit_stops_crawl(site, tmp_path):
    site.page("/", "Home", ["/a", "/b"], extra="y" * 3000)
    site.page("/a", "A", extra="y" * 3000)
    site.page("/b", "B")
    sp = make(site, tmp_path, max_total=4000)
    assert sp.run() == "limit-reached"
    assert site.count("/b") == 0


def test_content_filtering(site, tmp_path):
    site.page("/", "Home", ["/pic", "/setup.exe", "/movie.MP4", "/archive.zip"])
    site.routes["/pic"] = (200, {"Content-Type": "image/png"}, b"\x89PNG")
    sp = make(site, tmp_path)
    sp.run()
    assert sp.pages[site.base + "/pic"]["reason"] == "content-type:image/png"
    for p in ("/setup.exe", "/movie.MP4", "/archive.zip"):
        assert site.count(p) == 0 and sp.pages[site.base + p]["reason"] == "binary-extension"


def test_max_pages(site, tmp_path):
    site.page("/", "Home", [f"/{i}" for i in range(10)])
    for i in range(10):
        site.page(f"/{i}", str(i))
    sp = make(site, tmp_path, max_pages=3)
    assert sp.run() == "limit-reached" and sp.stats["visited"] == 3


# ---------- rate limiting and retries ----------
def test_slow_drip_response_hits_deadline(site, tmp_path):
    import itertools
    site.page("/", "Home", ["/drip"])
    orig = site.server.RequestHandlerClass.do_GET
    def do_get(h):
        if h.path != "/drip":
            return orig(h)
        site.hits.append((h.path, time.monotonic()))
        h.send_response(200); h.send_header("Content-Type", "text/html"); h.end_headers()
        try:
            for _ in itertools.count():
                h.wfile.write(b"x"); h.wfile.flush(); time.sleep(0.2)
        except OSError:
            pass
    site.server.RequestHandlerClass.do_GET = do_get
    sp = make(site, tmp_path, timeout=0.5, retries=0)  # deadline = 4 x timeout = 2 s
    t0 = time.monotonic()
    sp.run()
    assert sp.pages[site.base + "/drip"]["state"] == "failed" and time.monotonic() - t0 < 6


def test_atomic_write_does_not_follow_planted_symlink(tmp_path):
    target, victim = tmp_path / "state.json", tmp_path / "victim"
    victim.write_text("keep")
    (tmp_path / f".state.json.{os.getpid()}.tmp").symlink_to(victim)  # the old predictable name
    spider.atomic_write(target, "new")
    assert target.read_text() == "new" and victim.read_text() == "keep"


def test_rate_limit_spacing(site, tmp_path):
    site.page("/", "Home", ["/a", "/b"])
    site.page("/a", "A")
    site.page("/b", "B")
    sp = make(site, tmp_path, delay=0.3)
    sp.run()
    times = [t for _, t in site.hits]  # robots.txt, the /sitemap.xml probe (v3), then 3 pages
    assert [p for p, _ in site.hits][:2] == ["/robots.txt", "/sitemap.xml"]
    assert len(times) == 5 and all(b - a >= 0.29 for a, b in zip(times, times[1:]))


def test_429_retry_after(site, tmp_path):
    replies = iter([(429, {"Retry-After": "1"}, b""), (200, {"Content-Type": "text/html"}, b"<title>ok</title>")])
    site.routes["/"] = lambda: next(replies)
    sp = make(site, tmp_path)
    t0 = time.monotonic()
    sp.run()
    assert sp.pages[site.base + "/"]["state"] == "completed"
    assert time.monotonic() - t0 >= 0.95  # Retry-After honoured
    assert any(e["kind"] == "RETRY" and "429" in e["detail"] for e in sp.events)


def test_5xx_retries_then_gives_up(site, tmp_path):
    site.routes["/"] = (503, {}, b"")
    sp = make(site, tmp_path, retries=2)
    sp.run()
    assert site.count("/") == 3 and sp.pages[site.base + "/"]["state"] == "failed"


def test_exponential_backoff():
    sp = spider.Spider.__new__(spider.Spider)
    sp.cfg = spider.Config(retry_delay=2, max_backoff=10)
    assert [sp.backoff(a) for a in range(4)] == [2, 4, 8, 10]
    assert sp.backoff(0, retry_after=7) == 7
    assert spider.parse_retry_after("5") == 5 and spider.parse_retry_after("junk") is None


# ---------- change detection, find, resume, export ----------
def test_change_detection_and_history(site, tmp_path):
    site.page("/", "Home", ["/a", "/gone"])
    site.page("/a", "A")
    site.page("/gone", "Soon gone")
    make(site, tmp_path).run()
    site.page("/a", "A changed")
    del site.routes["/gone"]
    time.sleep(1.1)  # snapshots are timestamped to the second
    sp = make(site, tmp_path)
    sp.run()
    assert sp.pages[site.base + "/"]["change"] == "UNCHANGED"
    assert sp.pages[site.base + "/a"]["change"] == "CHANGED"
    assert sp.stats["gone"] == 1
    snaps = list((sp.site_dir / "raw" / spider.url_key(site.base + "/a")).iterdir())
    assert len(snaps) == 2  # the old snapshot is kept


def test_find_mode(site, tmp_path):
    site.page("/", "Home", ["/a"], extra="<p>Insider Purchase and insider purchase</p>")
    site.page("/a", "A", extra="<p>nothing</p>")
    sp = make(site, tmp_path, find="insider purchase")
    sp.run()
    assert sp.matches == [{"url": site.base + "/", "title": "Home", "count": 2}]


def test_resume_after_stop(site, tmp_path):
    site.page("/", "Home", ["/a", "/b"])
    site.page("/a", "A")
    site.page("/b", "B")
    sp = make(site, tmp_path)
    site.on_hit = lambda p: sp.control_path.write_text("stop") if p == "/a" else None
    assert sp.run() == "stopped"
    site.on_hit = None
    state = json.loads(sp.state_path.read_text())
    assert state["queue"] == [site.base + "/b"]
    sp2 = spider.Spider(sp.cfg, data_dir=tmp_path, resume_state=state, live=False)
    sp2.ip_blocked = sp.ip_blocked
    assert sp2.crawl_id == sp.crawl_id and sp2.run() == "completed"
    assert site.count("/") == 1 and site.count("/a") == 1 and site.count("/b") == 1
    assert sp2.stats["saved"] == 3


def test_resume_requeues_active_page(site, tmp_path):
    site.page("/", "Home")
    sp = make(site, tmp_path)
    state = sp.snapshot()
    state["pages"][sp.start]["state"] = "active"
    state["queue"] = []
    sp2 = spider.Spider(sp.cfg, data_dir=tmp_path, resume_state=state, live=False)
    assert list(sp2.queue) == [sp.start] and sp2.pages[sp.start]["state"] == "queued"


def test_export(site, tmp_path):
    site.page("/", "Home", ["/a"])
    site.page("/a", "A")
    sp = make(site, tmp_path)
    sp.run()
    rows = json.loads(spider.export(sp.crawl_id, "json", tmp_path).read_text())
    assert {r["url"] for r in rows} == {site.base + "/", site.base + "/a"}
    assert set(rows[0]) >= {"url", "timestamp", "status", "content_type", "title", "hash", "size", "depth",
                            "source_url"}
    assert len(spider.export(sp.crawl_id, "jsonl", tmp_path).read_text().splitlines()) == 2
    assert spider.export(sp.crawl_id, "csv", tmp_path).read_text().startswith("url,timestamp")
    g = json.loads(spider.export(sp.crawl_id, "graph", tmp_path).read_text())
    assert {"source": site.base + "/", "target": site.base + "/a"} in g["edges"]
    with pytest.raises(SystemExit):
        spider.export("../../etc", "json", tmp_path)


# ---------- web monitor API ----------
@pytest.fixture
def mon(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor, "DATA_DIR", tmp_path)
    srv = monitor.start_background("127.0.0.1", 0)
    yield srv.server_port
    srv.shutdown()


def req(port, method, path, body=None, headers=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    c.request(method, path, body=body, headers={"Host": f"127.0.0.1:{port}", **(headers or {})})
    r = c.getresponse()
    return r.status, r.read()


def test_monitor_api(site, tmp_path, mon):
    site.page("/", "Home")
    sp = make(site, tmp_path)
    sp.run()
    status, body = req(mon, "GET", "/api/crawls")
    assert status == 200 and json.loads(body)[0]["crawl_id"] == sp.crawl_id
    status, body = req(mon, "GET", f"/api/crawl/{sp.crawl_id}")
    s = json.loads(body)
    assert s["status"] == "completed" and s["stats"]["saved"] == 1 and "security" in s
    status, body = req(mon, "GET", f"/api/crawl/{sp.crawl_id}/log?n=5")
    assert status == 200 and json.loads(body)[-1]["kind"] == "END"
    assert req(mon, "GET", "/")[0] == 200 and req(mon, "GET", "/app.js")[0] == 200
    assert req(mon, "GET", "/api/crawl/..%2F..%2Fetc")[0] == 404
    assert req(mon, "GET", "/static/../spider.py")[0] == 404


def test_monitor_rejects_foreign_host_header(mon):
    assert req(mon, "GET", "/api/crawls", headers={"Host": "evil.example:8765"})[0] == 403
    assert monitor.is_local("192.168.1.20") and not monitor.is_local("8.8.8.8")


def test_monitor_control_and_liveness(site, tmp_path, mon):
    site.page("/", "Home")
    sp = make(site, tmp_path)
    sp.status = "running"
    sp.save()
    path = f"/api/crawl/{sp.crawl_id}/control"
    ok = {"Content-Type": "application/json", "Origin": f"http://127.0.0.1:{mon}"}
    body = lambda action, token=monitor.TOKEN: json.dumps({"action": action, "token": token}).encode()
    assert req(mon, "POST", path, body("stop"), {**ok, "Content-Type": "text/plain"})[0] == 400  # CSRF guard
    assert req(mon, "POST", path, body("stop"), {**ok, "Origin": "http://evil.example"})[0] == 400
    assert req(mon, "POST", path, body("stop"), {"Content-Type": "application/json"})[0] == 400  # no Origin
    assert req(mon, "POST", path, body("stop", "wrong"), ok)[0] == 401
    assert req(mon, "POST", path, body("rm -rf"), ok)[0] == 400
    assert req(mon, "POST", path, b"x" * 2000, ok)[0] == 413
    assert not sp.control_path.exists()
    assert req(mon, "POST", path, body("pause"), ok)[0] == 200
    sp.poll_control()
    assert sp.paused and sp.status == "paused"
    # a crawl whose process died shows as dead, not running
    state = json.loads(sp.state_path.read_text())
    state["pid"] = 2 ** 22 + 12345
    sp.state_path.write_text(json.dumps(state))
    assert json.loads(req(mon, "GET", f"/api/crawl/{sp.crawl_id}")[1])["status"] == "dead"
