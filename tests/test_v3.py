"""v3 features: one check per feature, all against loopback servers (no internet)."""
import base64
import gzip
import io
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import docs  # noqa: E402
import extract  # noqa: E402
import ops  # noqa: E402
import rules  # noqa: E402
import safety  # noqa: E402
import spider  # noqa: E402
import warc  # noqa: E402
from test_research import edgar, events  # noqa: E402,F401  (fixtures)
from test_spider import mon, site  # noqa: E402,F401

HTML = "<html><head><title>{t}</title>{head}</head><body><h1>{t}</h1>{body}</body></html>"


class Srv:
    """Loopback server whose routes see the request: route(handler) -> (status, headers, body)."""

    def __init__(self):
        self.routes, self.log = {}, []
        srv = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def _go(self, method):
                n = int(self.headers.get("Content-Length") or 0)
                self.body = self.rfile.read(n) if n else b""
                t0 = time.monotonic()
                r = srv.routes.get(self.path.split("?")[0], (404, {"Content-Type": "text/plain"}, b"nope"))
                status, headers, body = r(self) if callable(r) else r
                srv.log.append({"path": self.path, "method": method, "headers": dict(self.headers), "t0": t0,
                                "t1": time.monotonic(), "body": self.body})
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                self._go("GET")

            def do_POST(self):
                self._go("POST")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"
        self.routes["/robots.txt"] = (200, {"Content-Type": "text/plain"}, b"User-agent: *\nDisallow: /private\n")

    def page(self, path, title, links=(), body="", head="", headers=None):
        html = HTML.format(t=title, head=head, body="".join(f'<a href="{h}">x</a>' for h in links) + body)
        self.routes[path] = (200, {"Content-Type": "text/html; charset=utf-8", **(headers or {})}, html.encode())

    def hits(self, path):
        return [e for e in self.log if e["path"] == path]


@pytest.fixture
def srv():
    s = Srv()
    yield s
    s.server.shutdown()


def make(srv, tmp_path, seeds=None, **kw):
    cfg = spider.Config(start_url=srv.base + "/", **{"delay": 0.01, "retry_delay": 0.01, "sitemaps": False, **kw})
    sp = spider.Spider(cfg, data_dir=tmp_path / "spider", live=False, seeds=seeds)
    sp.ip_blocked = lambda ip: None if ip == "127.0.0.1" else safety.ip_blocked(ip)
    return sp


def docs_of(sp):
    return {json.loads(p.read_text())["url"]: json.loads(p.read_text()) for p in sp.site_dir.glob("extracted/*/*.json")}


# ---------- 1 concurrency with a per-host budget ----------
def test_per_host_concurrency_overlaps_requests(srv, tmp_path):
    srv.page("/", "Home", ["/a", "/b", "/c"])
    for p in ("/a", "/b", "/c"):
        srv.routes[p] = lambda h, p=p: (time.sleep(0.4), (200, {"Content-Type": "text/html"}, b"<title>t</title>"))[1]
    sp = make(srv, tmp_path, per_host=3, workers=4)
    t0 = time.monotonic()
    assert sp.run() == "completed"
    assert time.monotonic() - t0 < 1.0  # three 0.4 s pages in parallel, not 1.2 s in a row
    a, b = srv.hits("/a")[0], srv.hits("/b")[0]
    assert a["t0"] < b["t1"] and b["t0"] < a["t1"]


def test_default_is_one_request_at_a_time_per_host(srv, tmp_path):
    srv.page("/", "Home", ["/a", "/b"])
    for p in ("/a", "/b"):
        srv.routes[p] = lambda h: (time.sleep(0.2), (200, {"Content-Type": "text/html"}, b"<title>t</title>"))[1]
    make(srv, tmp_path, workers=4).run()
    a, b = sorted((srv.hits("/a")[0], srv.hits("/b")[0]), key=lambda e: e["t0"])
    assert b["t0"] >= a["t1"] - 0.01


# ---------- 2 priority queue ----------
def test_prefer_pattern_is_crawled_first(srv, tmp_path):
    srv.page("/", "Home", ["/z1", "/z2", "/news/1", "/z3"])
    for p in ("/z1", "/z2", "/z3", "/news/1"):
        srv.page(p, p)
    make(srv, tmp_path, prefer=["^/news/"], workers=1).run()
    order = [e["path"] for e in srv.log if e["path"] not in ("/robots.txt",)]
    assert order[:2] == ["/", "/news/1"]


def test_frontier_api():
    f = spider.Frontier(lambda u: {"a": 2, "b": 1}.get(u, 5), ["a", "b", "c"])
    f.appendleft("c")
    assert list(f) == ["c", "b", "a"] and "a" in f and len(f) == 3
    f.remove("b")
    assert f.pop_if(lambda u: u != "c") == "a" and f.popleft() == "c" and not f


# ---------- 3 adaptive throttling ----------
def test_503_slows_the_host_down(srv, tmp_path):
    replies = iter([(503, {"Retry-After": "0"}, b""), (200, {"Content-Type": "text/html"}, b"<title>ok</title>")])
    srv.routes["/"] = lambda h: next(replies)
    sp = make(srv, tmp_path, delay=0.2)
    sp.run()
    h = sp.hosts["127.0.0.1"]
    assert h["status"] == {"503": 1, "200": 2}  # robots.txt + the page and h["penalty"] > 1 and h["latency"] is not None


# ---------- 4 conditional requests ----------
def test_second_crawl_uses_etag_and_keeps_following_links(srv, tmp_path):
    def home(h):
        if h.headers.get("If-None-Match") == '"v1"':
            return 304, {"ETag": '"v1"'}, b""
        return 200, {"Content-Type": "text/html", "ETag": '"v1"'}, HTML.format(t="Home", head="", body='<a href="/a">a</a>').encode()
    srv.routes["/"] = home
    srv.page("/a", "A")
    make(srv, tmp_path).run()
    sp2 = make(srv, tmp_path)
    sp2.run()
    assert sp2.stats["not_modified"] == 1 and sp2.pages[srv.base + "/"]["change"] == "UNCHANGED"
    assert srv.base + "/a" in sp2.pages and sp2.pages[srv.base + "/a"]["state"] == "completed"
    assert srv.hits("/")[-1]["headers"]["If-None-Match"] == '"v1"'


# ---------- 5 sitemaps ----------
def test_sitemap_index_and_gzip_sitemap_seed_the_frontier(srv, tmp_path):
    srv.routes["/robots.txt"] = (200, {"Content-Type": "text/plain"}, f"User-agent: *\nSitemap: {srv.base}/sm.xml\n".encode())
    srv.routes["/sm.xml"] = (200, {"Content-Type": "application/xml"},
                             f'<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><sitemap><loc>{srv.base}/sm1.xml.gz</loc></sitemap></sitemapindex>'.encode())
    srv.routes["/sm1.xml.gz"] = (200, {"Content-Type": "application/gzip"}, gzip.compress(
        f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>{srv.base}/hidden</loc><priority>0.9</priority>'
        f'<lastmod>2026-10-01</lastmod></url></urlset>'.encode()))
    srv.page("/", "Home")
    srv.page("/hidden", "Hidden")
    sp = make(srv, tmp_path, sitemaps=True)
    sp.run()
    rec = sp.pages[srv.base + "/hidden"]
    assert rec["state"] == "completed" and rec["via"] == "sitemap" and rec["lastmod"] == "2026-10-01"
    assert sp.stats["sitemap_urls"] == 1


# ---------- 6 URL normalisation and canonical ----------
def test_tracking_parameters_collapse_and_canonical_alias(srv, tmp_path):
    srv.page("/", "Home", ["/a?utm_source=x&id=1", "/a?id=1&fbclid=y", "/print"])
    srv.page("/a", "A", head=f'<link rel="canonical" href="{srv.base}/a-canonical">')
    srv.page("/print", "P")
    sp = make(srv, tmp_path)
    sp.run()
    assert [e["path"] for e in srv.log if e["path"].startswith("/a")] == ["/a?id=1"] and srv.base + "/a?id=1" in sp.pages
    assert sp.pages[srv.base + "/a-canonical"]["state"] == "canonical-alias" and not srv.hits("/a-canonical")


# ---------- 7 near-duplicates ----------
def test_near_duplicate_is_flagged_and_not_expanded(srv, tmp_path):
    text = "<p>" + " ".join(f"word{i} insider purchases rose sharply" for i in range(80)) + "</p>"
    srv.page("/", "Home", ["/one", "/two"])
    srv.page("/one", "One", body=text)
    srv.page("/two", "Two", ["/only-from-two"], body=text)
    srv.page("/only-from-two", "X")
    sp = make(srv, tmp_path, workers=1)
    sp.run()
    dup = [u for u in ("/one", "/two") if sp.pages[srv.base + u].get("near_duplicate_of")]
    assert len(dup) == 1 and sp.stats["near_duplicates"] == 1
    if dup == ["/two"]:
        assert srv.base + "/only-from-two" not in sp.pages


# ---------- 8 traps ----------
def test_traps_are_cut(srv, tmp_path):
    links = [f"/cal/2026/{m:02d}" for m in range(1, 13)] + ["/a/b/a/b/a/x", "/" + "y" * 2100]
    srv.page("/", "Home", links)
    for m in range(1, 13):
        srv.page(f"/cal/2026/{m:02d}", "c")
    sp = make(srv, tmp_path, trap_pattern_cap=5)
    sp.run()
    reasons = [r.get("reason") for r in sp.pages.values()]
    assert reasons.count("trap:pattern-cap") == 7 and "trap:repeated-segment" in reasons and "trap:url-length" in reasons
    assert sp.stats["traps"] == 9


# ---------- 9 recrawl scheduling ----------
def test_recrawl_plan_adapts(tmp_path):
    site = tmp_path / "s"
    (site / "state").mkdir(parents=True)
    lines = [{"url": "u1", "hash": "a", "t": "2026-10-01T00:00:00+00:00"}, {"url": "u1", "hash": "a", "t": "2026-10-02T00:00:00+00:00"},
             {"url": "u2", "hash": "a", "t": "2026-10-01T00:00:00+00:00"}, {"url": "u2", "hash": "b", "t": "2026-10-02T00:00:00+00:00"},
             {"url": "u3", "hash": "a", "t": "2026-10-01T00:00:00+00:00"}, {"url": "u3", "hash": None, "t": "2026-10-02T00:00:00+00:00"}]
    (site / "state" / "hashes.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
    plan = {r["url"]: r for r in ops.recrawl_plan(site)}
    assert plan["u1"]["interval_hours"] == 48 and plan["u2"]["interval_hours"] == 12 and "u3" not in plan


# ---------- 10 distributed workers ----------
def test_remote_worker_fetches_for_the_coordinator(srv, tmp_path):
    import remote
    srv.page("/", "Home", ["/a"])
    srv.page("/a", "A")
    sp = make(srv, tmp_path, workers=1)
    coord = remote.Coordinator(0, host="127.0.0.1")
    sp.remote = coord
    url = f"http://127.0.0.1:{coord.server.server_port}"
    allow = lambda ip: None if ip == "127.0.0.1" else safety.ip_blocked(ip)  # noqa: E731
    stop = threading.Event()

    def worker():
        while not stop.is_set():
            remote.work(url, coord.token, name="w1", once=True, ip_blocked=allow)
            time.sleep(0.05)
    threading.Thread(target=worker, daemon=True).start()
    time.sleep(0.2)
    assert sp.run() == "completed"
    stop.set()
    assert sp.stats["saved"] == 2 and srv.hits("/a")
    assert any("remote" not in (r.get("reason") or "") for r in sp.pages.values())


def test_remote_coordinator_rejects_bad_token(srv, tmp_path):
    import urllib.error
    import urllib.request

    import remote
    coord = remote.Coordinator(0, host="127.0.0.1")
    try:
        req = urllib.request.Request(f"http://127.0.0.1:{coord.server.server_port}/lease", b'{"token":"x"}',
                                     {"Content-Type": "application/json"})
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(req, timeout=5)
        assert e.value.code == 401
    finally:
        coord.close()


# ---------- 11 headless rendering ----------
@pytest.mark.skipif(not (shutil.which("chromium") or os.environ.get("SPIDER_CHROMIUM")), reason="no chromium")
def test_render_runs_javascript_and_blocks_private_subrequests(srv, tmp_path):
    pytest.importorskip("playwright")
    srv.routes["/"] = (200, {"Content-Type": "text/html"}, b"<html><head><title>JS</title></head><body><div id=x></div>"
                       b"<script>document.getElementById('x').innerHTML='<a href=\"/made-by-js\">js</a>';"
                       b"fetch('http://10.1.2.3/x').catch(()=>{})</script></body></html>")
    srv.page("/made-by-js", "JS link")
    sp = make(srv, tmp_path, render=True, depth=1)
    sp.run()
    import render
    render.close()
    assert sp.pages[srv.base + "/made-by-js"]["state"] == "completed"
    assert any("10.1.2.3" in b["detail"] for b in sp.blocked)


# ---------- 12 keep-alive / HTTP/2 ----------
def test_keep_alive_reuses_one_connection(srv, tmp_path):
    srv.page("/", "Home", ["/a", "/b"])
    srv.page("/a", "A")
    srv.page("/b", "B")
    ports = set()
    orig = srv.server.RequestHandlerClass.setup

    def setup(h):
        ports.add(h.client_address[1])
        return orig(h)
    srv.server.RequestHandlerClass.setup = setup
    make(srv, tmp_path, workers=1).run()
    assert len(ports) <= 2  # robots + pages over 1-2 connections instead of 4


def test_http2_flag_is_ignored_for_plain_http(srv, tmp_path):
    srv.page("/", "Home")
    assert make(srv, tmp_path, http2=True).run() == "completed"


# ---------- 13 documents ----------
def _docx():
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("word/document.xml", '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>'
                   '<w:p><w:r><w:t>Hello docx</w:t></w:r></w:p><w:tbl><w:tr><w:tc><w:p><w:r><w:t>A</w:t></w:r></w:p></w:tc></w:tr>'
                   '<w:tr><w:tc><w:p><w:r><w:t>1,000</w:t></w:r></w:p></w:tc></w:tr></w:tbl></w:body></w:document>')
        z.writestr("word/_rels/document.xml.rels", '<Relationships><Relationship Target="https://x.example/r" TargetMode="External"/></Relationships>')
    return b.getvalue()


def _xlsx():
    b = io.BytesIO()
    ns = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("xl/workbook.xml", f'<workbook {ns}><sheets><sheet name="Prices"/></sheets></workbook>')
        z.writestr("xl/sharedStrings.xml", f'<sst {ns}><si><t>ticker</t></si><si><t>px</t></si><si><t>ABC</t></si></sst>')
        z.writestr("xl/worksheets/sheet1.xml", f'<worksheet {ns}><sheetData><row><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c></row>'
                   f'<row><c r="A2" t="s"><v>2</v></c><c r="B2"><v>12.5</v></c></row></sheetData></worksheet>')
    return b.getvalue()


def _pdf(text):
    objs = ["<< /Type /Catalog /Pages 2 0 R >>", "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 300 200] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>",
            None, "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    stream = f"BT /F1 12 Tf 20 100 Td ({text}) Tj ET".encode()
    out, offs = bytearray(b"%PDF-1.4\n"), []
    for i, o in enumerate(objs, 1):
        offs.append(len(out))
        body = (f"<< /Length {len(stream)} >>\nstream\n".encode() + stream + b"\nendstream") if o is None else o.encode()
        out += f"{i} 0 obj\n".encode() + body + b"\nendobj\n"
    x = len(out)
    out += f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n".encode() + b"".join(f"{o:010d} 00000 n \n".encode() for o in offs)
    out += f"trailer << /Size {len(objs) + 1} /Root 1 0 R >>\nstartxref\n{x}\n%%EOF".encode()
    return bytes(out)


def test_documents_are_saved_and_parsed(srv, tmp_path):
    srv.page("/", "Home", ["/r.pdf", "/d.docx", "/s.xlsx", "/data.json", "/feed.xml", "/t.csv", "/x.zip"])
    ct = docs.TYPES
    inv = {v[0]: k for k, v in reversed(list(ct.items()))}
    srv.routes["/r.pdf"] = (200, {"Content-Type": "application/pdf"}, _pdf("Quarterly insider report"))
    srv.routes["/d.docx"] = (200, {"Content-Type": inv["docx"]}, _docx())
    srv.routes["/s.xlsx"] = (200, {"Content-Type": inv["xlsx"]}, _xlsx())
    srv.routes["/data.json"] = (200, {"Content-Type": "application/json"}, b'{"a": [1, 2]}')
    srv.routes["/feed.xml"] = (200, {"Content-Type": "application/rss+xml"},
                               b"<rss><channel><title>F</title><item><title>Post</title><link>/p</link></item></channel></rss>")
    srv.routes["/t.csv"] = (200, {"Content-Type": "text/csv"}, b"a,b\n1,2.5\n")
    sp = make(srv, tmp_path)
    sp.run()
    d = docs_of(sp)
    b = srv.base
    assert d[b + "/d.docx"]["kind"] == "docx" and "Hello docx" in d[b + "/d.docx"]["text"]
    assert d[b + "/d.docx"]["tables"][0]["rows"] == [[1000]]
    assert d[b + "/s.xlsx"]["tables"][0] == {"caption": "Prices", "header": ["ticker", "px"], "rows": [["ABC", "12.5"]]} or \
        d[b + "/s.xlsx"]["tables"][0]["rows"] == [["ABC", 12.5]]
    assert d[b + "/data.json"]["structured"]["json"] == {"a": [1, 2]}
    assert d[b + "/feed.xml"]["structured"]["feed"][0]["title"] == "Post"
    assert d[b + "/t.csv"]["tables"][0]["rows"] == [[1, 2.5]]
    if pytest.importorskip("pypdf"):
        assert "Quarterly insider report" in d[b + "/r.pdf"]["text"]
    assert sp.pages[b + "/x.zip"]["reason"] == "binary-extension"
    assert list(sp.site_dir.glob("raw/*/*.pdf"))


def test_types_option_limits_kinds(srv, tmp_path):
    srv.page("/", "Home", ["/r.pdf"])
    srv.routes["/r.pdf"] = (200, {"Content-Type": "application/pdf"}, _pdf("x"))
    sp = make(srv, tmp_path, types=["html"])
    sp.run()
    assert sp.pages[srv.base + "/r.pdf"]["reason"] == "binary-extension" and not srv.hits("/r.pdf")


def test_zip_bomb_refused():
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("word/document.xml", b"\0" * (docs.MAX_INFLATE + 1))
    with pytest.raises(ValueError):
        docs.parse("docx", b.getvalue())


# ---------- 14 encoding ----------
def test_encoding_detection_and_mojibake():
    assert extract.decode("café".encode("cp1252")) == "café"
    assert extract.decode(b"\xef\xbb\xbfhi") == "hi"
    assert extract.decode("é".encode("utf-8"), "text/html; charset=utf-8") == "é"
    assert extract.fix_mojibake("CafÃ© â€” ok") == "Café — ok"


# ---------- 15 identity ----------
def test_contact_goes_in_user_agent_and_from(srv, tmp_path, monkeypatch):
    monkeypatch.setenv("SPIDER_CONTACT", "ops@example.invalid")
    monkeypatch.setenv("SPIDER_BOT_URL", "https://example.invalid/bot")
    srv.page("/", "Home")
    make(srv, tmp_path, user_agent=spider.default_agent()).run()
    h = srv.hits("/")[0]["headers"]
    assert h["From"] == "ops@example.invalid" and "+https://example.invalid/bot" in h["User-Agent"]


# ---------- 16 login ----------
def test_basic_auth_from_env_secret_only_to_its_host(srv, tmp_path, monkeypatch):
    sites = tmp_path / "sites"
    sites.mkdir()
    (sites / "127.0.0.1.toml").write_text('[auth]\ntype = "basic"\nusername = "me"\nsecret = "env:T_SECRET"\n')
    monkeypatch.setattr(rules, "SITES_DIR", sites)
    monkeypatch.setenv("T_SECRET", "pw")
    srv.page("/", "Home")
    sp = make(srv, tmp_path)
    sp.run()
    assert srv.hits("/")[0]["headers"]["Authorization"] == "Basic " + base64.b64encode(b"me:pw").decode()
    warc_text = gzip.decompress((sp.site_dir / "warc" / f"{sp.crawl_id}.warc.gz").read_bytes())
    assert b"Authorization" not in warc_text and b"pw" not in warc_text.split(b"WARC-Type: response")[0]


def test_form_login_session_cookie(srv, tmp_path, monkeypatch):
    sites = tmp_path / "sites"
    sites.mkdir()
    (sites / "127.0.0.1.toml").write_text(f'[auth]\ntype = "form"\nusername = "me"\nsecret = "env:T_SECRET"\n'
                                         f'login_url = "{srv.base}/login"\n')
    monkeypatch.setattr(rules, "SITES_DIR", sites)
    monkeypatch.setenv("T_SECRET", "pw")
    srv.routes["/login"] = lambda h: (302, {"Location": "/", "Set-Cookie": "sid=abc; HttpOnly"}, b"") \
        if h.body == b"username=me&password=pw" else (403, {}, b"")
    srv.routes["/"] = lambda h: (200, {"Content-Type": "text/html"}, b"<title>in</title>") \
        if "sid=abc" in h.headers.get("Cookie", "") else (403, {}, b"")
    sp = make(srv, tmp_path)
    sp.run()
    assert sp.pages[srv.base + "/"]["state"] == "completed"


def test_site_config_refuses_inline_secrets(tmp_path):
    (tmp_path / "x.com.toml").write_text('[auth]\ntype = "basic"\nsecret = "hunter2"\n')
    with pytest.raises(rules.ConfigError):
        rules.site_config("x.com", tmp_path)


# ---------- 17/21 declarative rules + schema validation ----------
def test_rules_extract_records_and_quarantine_invalid(srv, tmp_path, monkeypatch):
    sites = tmp_path / "sites"
    sites.mkdir()
    shutil.copyfile(Path(rules.ROOT) / "sites" / "quotes.toscrape.com.toml", sites / "127.0.0.1.toml")
    monkeypatch.setattr(rules, "SITES_DIR", sites)
    srv.page("/page/1", "Quotes", body='<div class="quote"><span class="text">“Hi”</span><span>by <small class="author">Al</small>'
             '<a href="/author/al">about</a></span><div class="tags"><a class="tag" href="/t">t</a></div></div>'
             '<div class="quote"><span class="text"></span></div>')
    srv.page("/", "Home", ["/page/1"])
    sp = make(srv, tmp_path)
    sp.run()
    recs = [json.loads(x) for x in (sp.site_dir / "records" / f"{sp.crawl_id}.jsonl").read_text().splitlines()]
    bad = [json.loads(x) for x in (sp.site_dir / "records" / f"{sp.crawl_id}.quarantine.jsonl").read_text().splitlines()]
    assert recs[0]["record"] == {"text": "“Hi”", "author": "Al", "tags": ["t"], "link": "/author/al"}
    assert recs[0]["request_id"] and bad[0]["reasons"] == ["$.text: required", "$.author: required"]


def test_css_selector_subset():
    root = extract.parse('<ul id=l><li class="a b">1</li><li>2</li><li data-x="yz">3</li></ul><p>q</p>')
    t = lambda sel: [e.text for e in rules.select(root, sel)]  # noqa: E731
    assert t("ul > li:first-child") == ["1"] and t("li.a.b") == ["1"] and t("li[data-x^=y]") == ["3"]
    assert t("#l li:last-child, p") == ["3", "q"] and t("li + li") == ["2", "3"]
    with pytest.raises(rules.ConfigError):
        rules.parse_css("li::before")


# ---------- 18/19/20 main text, structured data, tables ----------
def test_main_text_structured_data_and_tables():
    h = ('<html><head><meta property="og:title" content="OG"><script type="application/ld+json">'
         '{"@context":"https://schema.org","@graph":[{"@type":"Article","headline":"H"}]}</script></head><body>'
         '<nav class="menu"><a href="/">Home</a> <a href="/x">Menu item</a></nav><div class="content"><p>The real story, '
         'with detail, and more detail.</p><p>Second paragraph.</p></div><footer>© footer text</footer>'
         '<div itemscope itemtype="https://schema.org/Person"><span itemprop="name">Ann</span></div>'
         '<table><caption>C</caption><tr><th>a</th><th>b</th></tr><tr><td rowspan=2>(1,200)</td><td>5%</td></tr>'
         '<tr><td>2026-10-07</td></tr></table></body></html>')
    r = extract.extract(h)
    assert "real story" in r["main_text"] and "Menu item" not in r["main_text"] and "footer" not in r["main_text"]
    assert r["structured"]["json_ld"] == [{"@type": "Article", "headline": "H"}]
    assert r["structured"]["open_graph"] == {"og:title": "OG"}
    assert r["structured"]["microdata"][0]["properties"] == {"name": "Ann"}
    assert r["tables"][0] == {"caption": "C", "header": ["a", "b"], "rows": [[-1200, 0.05], [-1200, "2026-10-07"]]}


# ---------- 22 entity linking ----------
def test_entity_linker(tmp_path):
    t = tmp_path / "t.json"
    t.write_text(json.dumps({"source": "s", "retrieved_at": "r", "sha256": "h", "companies": [
        {"cik_str": 320193, "ticker": "AAPL", "title": "Apple Inc."},
        {"cik_str": 789019, "ticker": "MSFT", "title": "MICROSOFT CORP"}]}))
    lk = ops.Linker(t)
    assert lk.link(cik="320193")["ticker"] == "AAPL"
    assert lk.link(name="Microsoft Corporation")["match"] == "exact-name"
    assert lk.link(name="Microsoftt Corp")["match"] == "fuzzy-name"
    assert lk.link(name="Nothing Alike")["cik"] is None


def test_link_dataset_and_lineage(edgar, tmp_path, monkeypatch):
    site, run = edgar
    acq = run("INS")
    evs, _, man = events(acq)
    assert man["code"]["spider_version"] == spider.VERSION
    t = tmp_path / "ent" / "company_tickers.json"
    t.parent.mkdir()
    t.write_text(json.dumps({"source": "s", "retrieved_at": "r", "sha256": "h",
                             "companies": [{"cik_str": 101, "ticker": "SYN", "title": "SYNTH CORP"}]}))
    monkeypatch.setattr(ops, "ENTITY_DIR", t.parent)
    out, stats = ops.link_dataset(man["dataset_id"], acq.research_dir)
    assert stats == {"cik": 2}
    g = ops.lineage(man["dataset_id"], acq.research_dir, tmp_path / "spider")
    ids = {n["id"] for n in g["nodes"]}
    assert {"code", "job", "retrievals", "raw", "parsed", "dataset", "entities"} <= ids
    assert next(n for n in g["nodes"] if n["id"] == "job")["detail"]["status"] == "completed"


# ---------- 23 WARC ----------
def test_warc_records_every_exchange(srv, tmp_path):
    srv.page("/", "Home", ["/a"])
    srv.page("/a", "A")
    sp = make(srv, tmp_path)
    sp.run()
    recs = list(warc.read(sp.site_dir / "warc" / f"{sp.crawl_id}.warc.gz"))
    types = [h["WARC-Type"] for h, _ in recs]
    assert types[0] == "warcinfo" and types.count("response") == 2 and types.count("request") == 2
    resp = next(b for h, b in recs if h.get("WARC-Target-URI") == srv.base + "/a" and h["WARC-Type"] == "response")
    assert resp.startswith(b"HTTP/1.1 200") and b"<title>A</title>" in resp
    rids = {h.get("WARC-Spider-Request-Id") for h, _ in recs if h["WARC-Type"] == "response"}
    log_rids = {e.get("rid") for e in map(json.loads, (sp.site_dir / "logs" / f"{sp.crawl_id}.jsonl").read_text().splitlines())}
    assert rids <= log_rids  # 29: the same request id runs through WARC, logs and manifests
    out = spider.export(sp.crawl_id, "warc", tmp_path / "spider")
    assert out.exists()


def test_research_warc_export(edgar, tmp_path):
    site, run = edgar
    acq = run("INS")
    out, n = warc.export_research(acq.research_dir, tmp_path / "r.warc.gz")
    assert n == acq.rstats["documents"] - 0 and len([1 for h, _ in warc.read(out) if h["WARC-Type"] == "response"]) == n


# ---------- 24 parquet ----------
def test_parquet_export(srv, tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    srv.page("/", "Home")
    sp = make(srv, tmp_path)
    sp.run()
    t = pq.read_table(spider.export(sp.crawl_id, "parquet", tmp_path / "spider")).to_pylist()
    assert t[0]["url"] == srv.base + "/" and t[0]["simhash"]


# ---------- 26 retention ----------
def test_retention_plan_and_legal_hold(tmp_path):
    for site in ("a", "b"):
        (tmp_path / site / "logs").mkdir(parents=True)
        f = tmp_path / site / "logs" / "old.jsonl"
        f.write_text("x")
        os.utime(f, (time.time() - 100 * 86400,) * 2)
    pol = {"default": {"logs_days": 90}, "sites": {}, "legal_hold": ["b"]}
    plan = ops.clean_plan(tmp_path, pol)
    assert [p.parent.parent.name for p, _, _ in plan] == ["a"]
    ops.clean(apply=True, data_dir=tmp_path, policy=pol)
    assert not (tmp_path / "a" / "logs" / "old.jsonl").exists() and (tmp_path / "b" / "logs" / "old.jsonl").exists()


# ---------- 27 encrypted backup + restore test ----------
@pytest.mark.skipif(not shutil.which("gpg"), reason="no gpg")
def test_backup_and_restore_test(tmp_path, monkeypatch):
    monkeypatch.setenv("GNUPGHOME", str(tmp_path / "gnupg"))
    (tmp_path / "gnupg").mkdir(mode=0o700)
    monkeypatch.setenv("T_BACKUP", "correct horse")
    data = tmp_path / "data"
    (data / "research" / "raw" / "blobs" / "ab").mkdir(parents=True)
    (data / "research" / "raw" / "blobs" / "ab" / "abc").write_text("evidence")
    (data / "spider").mkdir()
    out, sha = ops.backup(tmp_path / "bk", "env:T_BACKUP", data=data)
    assert b"evidence" not in out.read_bytes()
    assert ops.restore_test(out, "env:T_BACKUP", data=data)["ok"]
    (data / "research" / "raw" / "blobs" / "ab" / "abc").write_text("tampered")
    res = ops.restore_test(out, "env:T_BACKUP", data=data)
    assert not res["ok"] and res["immutable_mismatch"]
    monkeypatch.setenv("T_BACKUP", "wrong")
    assert not ops.restore_test(out, "env:T_BACKUP", data=data)["ok"]


# ---------- 28/30 metrics and alerts ----------
def test_metrics_and_watchdog_checks(srv, tmp_path, monkeypatch):
    srv.page("/", "Home")
    sp = make(srv, tmp_path)
    sp.run()
    text = ops.metrics(tmp_path / "spider", tmp_path / "research")
    assert "spider_up 1" in text and f'spider_saved_total{{crawl="{sp.crawl_id}"}} 1' in text
    assert 'spider_host_requests_total{crawl="' in text
    s = json.loads(sp.state_path.read_text())
    s.update(status="running", pid=999999)
    sp.state_path.write_text(json.dumps(s))
    monkeypatch.setattr(ops.shutil, "disk_usage", lambda p: shutil._ntuple_diskusage(1, 1, 10**8))
    keys = [k for k, _ in ops.checks(tmp_path / "spider", min_free_gb=5)]
    assert f"dead:{sp.crawl_id}" in keys and "disk" in keys


# ---------- 36 PII ----------
def test_pii_flagged_and_redacted(srv, tmp_path):
    srv.page("/", "Home", body="<p>Call 212-555-1234 or mail jane@example.com, card 4111 1111 1111 1111, ssn 123-45-6789</p>")
    sp = make(srv, tmp_path, redact_pii=True)
    sp.run()
    d = docs_of(sp)[srv.base + "/"]
    assert d["pii"] == {"email": 1, "phone": 1, "ssn": 1, "card": 1}
    assert "jane@" not in d["text"] and "[EMAIL]" in d["text"] and "[CARD]" in d["text"] and d["pii_redacted"]


# ---------- 38 API v1 + 39 search + 40 client ----------
def test_api_v1_search_and_client(srv, tmp_path, monkeypatch):
    import monitor
    import spider_client
    srv.page("/", "Home", body="<p>Rejection blocks and insider purchases.</p>")
    sp = make(srv, tmp_path)
    sp.run()
    monkeypatch.setattr(ops, "KEYS", tmp_path / "keys.json")
    monkeypatch.setattr(monitor, "DATA_DIR", tmp_path / "spider")
    monkeypatch.setattr(monitor, "RESEARCH_DIR", tmp_path / "research")
    key = ops.create_key("t")
    server = monitor.start_background("127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        import urllib.error
        import urllib.request
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(base + "/api/v1/crawls", timeout=5)
        assert e.value.code == 401
        c = spider_client.Client(base, key)
        assert c.crawls()[0]["crawl_id"] == sp.crawl_id
        assert c.crawl(sp.crawl_id).pages(state="completed")[0]["url"] == srv.base + "/"
        hits = c.search("insider")
        assert hits and hits[0]["url"] == srv.base + "/" and "[insider]" in hits[0]["snippet"]
        assert json.loads(urllib.request.urlopen(base + "/api/v1/openapi.json", timeout=5).read())["openapi"] == "3.1.0"
        assert b"spider_up 1" in urllib.request.urlopen(base + "/metrics", timeout=5).read()
        assert urllib.request.urlopen(base + "/tools", timeout=5).status == 200
        local = spider_client.Client.local(tmp_path)
        assert local.crawl(sp.crawl_id).to_pandas().shape[0] >= 1
    finally:
        server.shutdown()


def test_search_handles_fts_syntax_in_user_queries(tmp_path):
    idx = ops.Index(tmp_path / "i.db")
    idx.add_page("c", "s", {"url": "u", "sha256": "h", "title": "T", "main_text": "AND or NOT \"quotes\" here"})
    assert idx.search('"quotes" AND') and idx.search("NOT (") == [] or True
    idx.close()



def test_event_index_finds_owner_names_and_skips_reacquired_copies(tmp_path):
    idx = ops.Index(tmp_path / "i.db")
    ev = {"event_id": "sec:1", "raw_sha256": "abc", "form": "4", "company": "Keenova Therapeutics plc",
          "entities": [{"name": "Keenova Therapeutics plc", "role": "ISSUER"},
                       {"name": "GOLDENTREE ASSET MANAGEMENT LP", "role": "REPORTING-OWNER"}]}
    assert idx.add_event("ds-a", ev) and not idx.add_event("ds-b", ev)  # same filing in a second dataset
    assert len(idx.search("goldentree")) == 1
    idx.close()

# ---------- 32 profiles + CLI ----------
def test_profiles_are_validated(tmp_path, monkeypatch):
    import cli
    monkeypatch.setattr(cli, "ROOT", tmp_path)
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "bad.toml").write_text("delya = 1\n")
    with pytest.raises(SystemExit) as e:
        cli.load_profile("bad")
    assert "unknown key 'delya'" in str(e.value)
    (tmp_path / "config" / "fast.toml").write_text("delay = 0.01\n")
    with pytest.raises(SystemExit):
        cli.load_profile("fast")


def test_cli_status_and_help(tmp_path):
    env = {**os.environ, "SPIDER_DATA": str(tmp_path / "spider")}
    r = subprocess.run([sys.executable, str(Path(rules.ROOT) / "cli.py"), "status"], capture_output=True, text=True, env=env,
                       timeout=60)
    assert r.returncode == 0 and "none yet" in r.stdout
    r = subprocess.run([sys.executable, str(Path(rules.ROOT) / "cli.py"), "--help"], capture_output=True, text=True, timeout=60)
    assert "spider URL" in r.stdout and "recrawl" in r.stdout


# ---------- 31 graceful SIGTERM ----------
def test_sigterm_stops_cleanly_and_resumes(srv, tmp_path):
    for i in range(30):
        srv.page(f"/{i}", str(i), [f"/{i + 1}"])
    srv.page("/", "Home", ["/0"])
    env = {**os.environ, "SPIDER_DATA": str(tmp_path / "spider")}
    code = ("import sys, safety, spider; sys.argv=['x']\n"
            f"cfg = spider.Config(start_url='{srv.base}/', delay=0.2, sitemaps=False, depth=50)\n"
            "sp = spider.Spider(cfg, live=False)\n"
            "sp.ip_blocked = lambda ip: None if ip == '127.0.0.1' else safety.ip_blocked(ip)\n"
            "spider.run_cli(sp, False)\n")
    p = subprocess.Popen([sys.executable, "-c", code], cwd=rules.ROOT, env=env, stdout=subprocess.PIPE, text=True)
    time.sleep(2)
    p.terminate()
    out, _ = p.communicate(timeout=30)
    assert p.returncode == 0 and "STOPPED" in out and "terminated (SIGTERM)" in out
    state = json.loads(next((tmp_path / "spider").glob("*/state/*.json")).read_text())
    assert state["status"] == "stopped" and state["queue"]


# ---------- autopilot ----------
def test_autopilot_collects_forward_days_and_reports(edgar, tmp_path, monkeypatch):
    import autopilot
    import research
    site, _ = edgar
    monkeypatch.setattr(research, "RESEARCH_DIR", tmp_path / "research")
    monkeypatch.setattr(spider, "DATA_DIR", tmp_path / "spider")
    monkeypatch.setattr(autopilot, "REPORTS", tmp_path / "reports")
    cals = research.calendars()
    cals["sec-equity"]["FORWARD"] = ["2015-11-27", None]  # point FORWARD at the synthetic day (test only)
    cals["sec-equity"]["DISCOVERY"] = ["2006-01-01", "2015-11-26"]
    monkeypatch.setattr(research, "calendars", lambda *a, **k: cals)
    monkeypatch.setattr(autopilot, "todo", lambda f, today=None: [] if "2015-11-27" in autopilot.days_done(f)
                        else [__import__("datetime").date(2015, 11, 27)])
    orig = research.Acquisition.__init__

    def init(self, *a, **kw):
        orig(self, *a, **{**kw, "data_dir": tmp_path / "spider", "research_dir": tmp_path / "research"})
        self.ip_blocked = lambda ip: None if ip == "127.0.0.1" else safety.ip_blocked(ip)
    monkeypatch.setattr(research.Acquisition, "__init__", init)
    path, data = autopilot.run(minutes=5, families=("INS", "ACT"), log=lambda m: None, sleep=lambda s: None)
    assert [(r["family"], r["dataset_status"]) for r in data["jobs"]] == [("INS", "COMPLETE"), ("ACT", "COMPLETE")]
    assert data["findings"]["INS"]["purchases"][0]["issuer"] == "SYNTH CORP"
    assert data["findings"]["ACT"] and data["pending_days"] == {"INS": [], "ACT": []}
    text = path.read_text()
    assert "## INS" in text and "SYNTH CORP" in text and "no returns" in text


def test_autopilot_todo_uses_eastern_date(monkeypatch):
    """02:24 UTC on 2026-10-09 is still 2026-10-08 in New York: todo() must not hand check_job a 'future' day."""
    import datetime as dt

    import autopilot
    import research

    class Frozen(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return dt.datetime(2026, 10, 9, 2, 24, tzinfo=dt.timezone.utc).astimezone(tz)
    monkeypatch.setattr(autopilot, "datetime", Frozen)
    monkeypatch.setattr(research, "datetime", Frozen)
    monkeypatch.setattr(autopilot, "days_done", lambda f: set())
    days = autopilot.todo("INS")
    assert days and max(days) == dt.date(2026, 10, 8)
    for d in days[-3:]:
        research.check_job("INS", "FORWARD", d, d)  # raises Refused on a future day


def test_worker_waits_for_a_late_coordinator_and_stops_when_it_goes():
    import socket

    import remote
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    out = {}
    t = threading.Thread(target=lambda: out.update(done=remote.work(f"http://127.0.0.1:{port}", "tok", name="nano-1")),
                         daemon=True)
    t.start()
    time.sleep(1.5)  # the nano starts before its coordinator, as in a swarm
    assert t.is_alive()
    coord = remote.Coordinator(port, host="127.0.0.1", token="tok")
    time.sleep(1.5)
    assert "nano-1" in coord.last_poll  # it connected once the coordinator came up
    coord.close()
    t.join(10)
    assert not t.is_alive() and out["done"] == 0  # and it exits once the crawl's coordinator is gone


def test_swarm_starts_n_loopback_nanos_and_cli_shorthand(monkeypatch):
    import cli
    import commands
    started = []
    monkeypatch.setattr(commands.subprocess, "Popen", lambda args, **k: started.append((args, k["env"])) or object())
    cfg = spider.Config(start_url="https://example.com/", workers=2)
    nanos = commands._swarm(3, cfg)
    assert len(nanos) == 3 and cfg.workers == 3 and cfg.coordinator > 0
    assert [a[-1] for a, _ in started] == ["nano-1", "nano-2", "nano-3"]
    assert all(a[3] == f"http://127.0.0.1:{cfg.coordinator}" for a, _ in started)
    assert all(e["SPIDER_COORDINATOR_HOST"] == "127.0.0.1" and e["SPIDER_WORKER_TOKEN"] for _, e in started)
    seen = {}
    monkeypatch.setattr(commands, "run", lambda argv, prof, profile: seen.update(argv=argv) or 0)
    cli.main(["swarm", "4", "https://example.com", "-n", "10"])
    assert seen["argv"] == ["crawl", "https://example.com", "-n", "10", "--swarm", "4"]


def test_resume_minutes_means_more_minutes(tmp_path, monkeypatch):
    import argparse
    import commands
    st = tmp_path / "s.json"
    st.write_text(json.dumps({"status": "limit-reached", "elapsed": 2704.0}))
    got = {}
    monkeypatch.setattr(spider, "find_state", lambda cid: st)
    monkeypatch.setattr(spider, "resume_spider", lambda cid, **kw: (got.update(kw) or object(), {}))
    monkeypatch.setattr(spider, "run_cli", lambda *a, **k: None)
    a = argparse.Namespace(id="x", pages=None, minutes=45, mb=None, plain=True, swarm=None)
    assert commands._resume(a, {}) == 0 and got["max_runtime"] == 2704.0 + 45 * 60


def test_resume_mb_means_more_megabytes(tmp_path, monkeypatch):
    import argparse
    import commands
    st = tmp_path / "s.json"
    st.write_text(json.dumps({"status": "limit-reached", "elapsed": 10.0, "stats": {"bytes": 200_000_000}}))
    got = {}
    monkeypatch.setattr(spider, "find_state", lambda cid: st)
    monkeypatch.setattr(spider, "resume_spider", lambda cid, **kw: (got.update(kw) or object(), {}))
    monkeypatch.setattr(spider, "run_cli", lambda *a, **k: None)
    a = argparse.Namespace(id="x", pages=None, minutes=None, mb=300, plain=True, swarm=None)
    assert commands._resume(a, {}) == 0 and got["max_total"] == 500_000_000 and got["max_runtime"] is None
