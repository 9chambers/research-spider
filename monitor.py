#!/usr/bin/env python3
"""Research Spider web monitor: live view of the crawl state files, LAN only.

    python monitor.py                         # serves http://0.0.0.0:8765
    SPIDER_MONITOR_HOST=127.0.0.1 SPIDER_MONITOR_PORT=9000 python monitor.py

It reads the same state file the terminal view renders from; it never runs crawler logic. The only
write it can make is a stop/pause/resume request file that the crawler polls.
"""
import ipaddress
import json
import os
import re
import secrets
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import ops
import research
import spider

HOST = os.environ.get("SPIDER_MONITOR_HOST", "0.0.0.0")
PORT = int(os.environ.get("SPIDER_MONITOR_PORT", "8765"))
DATA_DIR = spider.DATA_DIR
RESEARCH_DIR = research.RESEARCH_DIR
# Viewing is open to the LAN; stop/pause/resume needs this token (printed on the Arch terminal).
TOKEN = os.environ.get("SPIDER_MONITOR_TOKEN") or secrets.token_urlsafe(9)
STATIC = Path(__file__).resolve().parent / "static"
FILES = {"/": ("index.html", "text/html; charset=utf-8"), "/app.js": ("app.js", "text/javascript; charset=utf-8"),
         "/tools": ("tools.html", "text/html; charset=utf-8"), "/tools.js": ("tools.js", "text/javascript; charset=utf-8"),
         "/bot": ("bot.html", "text/html; charset=utf-8")}
CSP = ("default-src 'self'; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; "
       "frame-ancestors 'none'; form-action 'none'")


def is_local(addr):
    """Loopback or private-LAN address. Anything public is refused even if the port leaks out."""
    try:
        ip = ipaddress.ip_address(addr)
    except ValueError:
        return False
    if ip.version == 6 and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    return ip.is_loopback or ip.is_private


def host_ok(host_header):
    # Only IP literals or localhost: a DNS name could be rebound to us by a page in the viewer's browser.
    h = urlsplit("//" + (host_header or "")).hostname or ""
    return h == "localhost" or is_local(h)


def state_path(crawl_id):
    if not spider.CRAWL_ID_RE.match(crawl_id):
        return None
    hits = list(Path(DATA_DIR).glob(f"*/state/{crawl_id}.json"))
    return hits[0] if hits else None


def read_state(path):
    s = json.loads(path.read_text())  # written atomically by the crawler, so never half a file
    if s["status"] in ("ready", "running", "paused") and not spider.pid_alive(s["pid"]):
        s["status"] = "dead"
        s["stop_reason"] = (f"crawler process exited; resume with: python "
                            f"{'research.py resume ' if 'research' in s else 'spider.py --resume '}{s['crawl_id']}")
    return s


def list_crawls():
    out = []
    for path in Path(DATA_DIR).glob("*/state/*.json"):  # ponytail: rereads every state file per poll; index if history grows large
        if not spider.CRAWL_ID_RE.match(path.stem):
            continue
        try:
            s = read_state(path)
        except (ValueError, KeyError, OSError):
            continue
        out.append({k: s.get(k) for k in ("crawl_id", "site", "status", "stop_reason", "target", "started_at",
                                          "updated_at", "elapsed")} | {"saved": s["stats"]["saved"],
                                                                       "visited": s["stats"]["visited"]})
    return sorted(out, key=lambda c: c["crawl_id"][:16], reverse=True)


class Handler(BaseHTTPRequestHandler):
    server_version, sys_version = "ResearchSpiderMonitor", ""

    def log_message(self, *args):
        pass

    def _send(self, code, body, ctype="application/json"):
        self.send_response(code)
        for k, v in (("Content-Type", ctype), ("Content-Length", str(len(body))), ("Cache-Control", "no-store"),
                     ("X-Content-Type-Options", "nosniff"), ("X-Frame-Options", "DENY"),
                     ("Referrer-Policy", "no-referrer"), ("Content-Security-Policy", CSP)):
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj).encode())

    def _allowed(self):
        if is_local(self.client_address[0]) and host_ok(self.headers.get("Host")):
            return True
        self._send(403, b"forbidden", "text/plain")
        return False

    def do_GET(self):
        if not self._allowed():
            return
        u = urlsplit(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        if u.path in FILES:
            name, ctype = FILES[u.path]
            return self._send(200, (STATIC / name).read_bytes(), ctype)
        if u.path == "/healthz":
            return self._json({"ok": True, "version": spider.VERSION, "data": str(DATA_DIR)})
        if u.path == "/metrics":
            return self._send(200, ops.metrics(DATA_DIR, RESEARCH_DIR).encode(), "text/plain; version=0.0.4")
        if u.path == "/api/docs":
            return self._send(200, api_docs_html().encode(), "text/html; charset=utf-8")
        if u.path == "/api/v1/openapi.json":
            return self._json(OPENAPI)
        if u.path.startswith("/api/v1/"):
            return self._api_v1(u.path[len("/api/v1"):], q)
        if u.path == "/api/search":
            return self._search(q)
        if u.path == "/api/sites":
            return self._json(sorted(p.name for p in Path(DATA_DIR).iterdir() if (p / "state").is_dir())
                              if Path(DATA_DIR).exists() else [])
        m = re.fullmatch(r"/api/(lineage|recrawl)/([\w.:-]+)", u.path)
        if m:
            return self._lineage_or_recrawl(m.group(1), m.group(2))
        if u.path == "/api/crawls":
            return self._json(list_crawls())
        if u.path == "/api/research":  # read-only: datasets, environments, sources, data health
            return self._json(research.status(RESEARCH_DIR))
        m = re.fullmatch(r"/api/crawl/([^/]+)(/log)?", u.path)
        path = m and state_path(m.group(1))
        if not path:
            return self._json({"error": "not found"}, 404)
        if m.group(2):
            try:
                n = max(1, min(int(parse_qs(u.query).get("n", ["200"])[0]), 2000))
            except ValueError:
                n = 200
            log = path.parent.parent / "logs" / f"{m.group(1)}.jsonl"
            lines = log.read_text().splitlines()[-n:] if log.exists() else []
            return self._json([json.loads(x) for x in lines if x.startswith("{") and x.endswith("}")])
        try:
            return self._json(read_state(path))
        except (ValueError, KeyError):
            return self._json({"error": "state unreadable"}, 503)

    def _search(self, q):
        if not q.get("q", "").strip():
            return self._json({"error": "q required"}, 400)
        idx_path = Path(DATA_DIR).parent / "index.db"
        if not idx_path.exists():
            return self._json([])
        idx = ops.Index(idx_path)
        try:
            return self._json(idx.search(q["q"][:500], site=q.get("site"), kind=q.get("kind"), since=q.get("since"),
                                         limit=_int(q.get("limit"), 20, 1, 200), offset=_int(q.get("offset"), 0, 0, 10**6)))
        finally:
            idx.close()

    def _lineage_or_recrawl(self, what, name):
        try:
            if what == "lineage":
                if not research.DATASET_RE.match(name):
                    return self._json({"error": "bad dataset id"}, 400)
                return self._json(ops.lineage(name, RESEARCH_DIR, DATA_DIR))
            site = Path(DATA_DIR) / name
            if not (site / "state").is_dir() or site.parent != Path(DATA_DIR):
                return self._json({"error": "no such site"}, 404)
            return self._json(ops.recrawl_plan(site))
        except FileNotFoundError as e:
            return self._json({"error": str(e)}, 404)

    def _api_v1(self, path, q):
        """Read-only, versioned, key-protected (Authorization: Bearer sk_spider_...; create with: spider key add NAME)."""
        auth = self.headers.get("Authorization", "")
        if not ops.check_key(auth[7:].strip() if auth.lower().startswith("bearer ") else ""):
            return self._json({"error": "API key required (Authorization: Bearer ...)"}, 401)
        limit, offset = _int(q.get("limit"), 100, 1, 5000), _int(q.get("offset"), 0, 0, 10**9)
        if path == "/crawls":
            return self._json(list_crawls())
        if path == "/datasets":
            return self._json(research.manifests(RESEARCH_DIR))
        if path == "/search":
            return self._search(q)
        if path == "/metrics":
            return self._send(200, ops.metrics(DATA_DIR, RESEARCH_DIR).encode(), "text/plain; version=0.0.4")
        m = re.fullmatch(r"/crawls/([^/]+)(/pages|/log|/records)?", path)
        if m:
            sp = state_path(m.group(1))
            if not sp:
                return self._json({"error": "not found"}, 404)
            s = read_state(sp)
            if m.group(2) == "/pages":
                rows = [{"url": u, **r} for u, r in s["pages"].items() if not q.get("state") or r["state"] == q["state"]]
                return self._json({"total": len(rows), "items": rows[offset:offset + limit]})
            if m.group(2) in ("/log", "/records"):
                f = sp.parent.parent / ("logs" if m.group(2) == "/log" else "records") / f"{m.group(1)}.jsonl"
                lines = f.read_text().splitlines() if f.exists() else []
                return self._json({"total": len(lines), "items": [json.loads(x) for x in lines[offset:offset + limit]]})
            return self._json({k: v for k, v in s.items() if k not in ("pages", "edges", "queue")})
        m = re.fullmatch(r"/datasets/([\w.:-]+)(/events|/quarantine|/lineage)?", path)
        if m and research.DATASET_RE.match(m.group(1)):
            d = Path(RESEARCH_DIR) / "datasets" / m.group(1)
            if not d.exists():
                return self._json({"error": "not found"}, 404)
            if m.group(2) == "/lineage":
                return self._json(ops.lineage(m.group(1), RESEARCH_DIR, DATA_DIR))
            if m.group(2):
                lines = (d / f"{m.group(2)[1:]}.jsonl").read_text().splitlines()
                return self._json({"total": len(lines), "items": [json.loads(x) for x in lines[offset:offset + limit]]})
            return self._json(json.loads((d / "manifest.json").read_text()))
        return self._json({"error": "not found"}, 404)

    def do_POST(self):
        if not self._allowed():
            return
        m = re.fullmatch(r"/api/crawl/([^/]+)/control", urlsplit(self.path).path)
        origin = urlsplit(self.headers.get("Origin") or "")
        # Same-origin only, and the JSON content type forces a CORS preflight we never answer.
        if not m or self.headers.get("Content-Type", "").split(";")[0].strip() != "application/json" or \
                origin.scheme != "http" or origin.netloc != self.headers.get("Host"):
            return self._json({"error": "bad request"}, 400)
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            return self._json({"error": "length required"}, 411)
        if not 0 < length <= 1000:
            self.close_connection = True
            return self._json({"error": "body too large"}, 413)
        try:
            body = json.loads(self.rfile.read(length))
            action, token = body["action"], str(body.get("token", ""))
        except (ValueError, KeyError, TypeError):
            return self._json({"error": "bad request"}, 400)
        if not secrets.compare_digest(token, TOKEN):
            return self._json({"error": "control token required (shown on the Arch terminal)"}, 401)
        if action not in ("stop", "pause", "resume"):
            return self._json({"error": "unknown action"}, 400)
        path = state_path(m.group(1))
        if not path:
            return self._json({"error": "not found"}, 404)
        if read_state(path)["status"] not in ("running", "paused"):
            return self._json({"error": "crawl is not running"}, 409)
        spider.atomic_write(path.with_suffix(".control"), action)
        return self._json({"ok": True, "action": action})


def _int(v, default, lo, hi):
    try:
        return max(lo, min(int(v), hi))
    except (TypeError, ValueError):
        return default


def _op(summary, params=(), text=False):
    return {"get": {"summary": summary, "parameters": [{"name": n, "in": "query", "schema": {"type": t}}
                                                       for n, t in params],
                    "responses": {"200": {"description": "OK", "content": {
                        "text/plain" if text else "application/json": {}}}, "401": {"description": "no or bad key"}}}}


_PAGE = [("limit", "integer"), ("offset", "integer")]
OPENAPI = {
    "openapi": "3.1.0",
    "info": {"title": "Research Spider API", "version": "1",
             "description": "Read-only. LAN/loopback clients only; every call needs `Authorization: Bearer <key>` "
                            "(create one with `spider key add NAME`)."},
    "components": {"securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}}},
    "security": [{"bearer": []}],
    "paths": {
        "/api/v1/crawls": _op("All crawls and research jobs, newest first"),
        "/api/v1/crawls/{crawl_id}": _op("One crawl's state (without the page table)"),
        "/api/v1/crawls/{crawl_id}/pages": _op("Pages of a crawl", [("state", "string"), *_PAGE]),
        "/api/v1/crawls/{crawl_id}/log": _op("Structured log lines (each has a request id)", _PAGE),
        "/api/v1/crawls/{crawl_id}/records": _op("Records extracted by site rules", _PAGE),
        "/api/v1/datasets": _op("Dataset manifests"),
        "/api/v1/datasets/{dataset_id}": _op("One manifest"),
        "/api/v1/datasets/{dataset_id}/events": _op("Validated events", _PAGE),
        "/api/v1/datasets/{dataset_id}/quarantine": _op("Quarantined records with reasons", _PAGE),
        "/api/v1/datasets/{dataset_id}/lineage": _op("How the dataset was made"),
        "/api/v1/search": _op("Full-text search", [("q", "string"), ("site", "string"), ("kind", "string"),
                                                   ("since", "string"), *_PAGE]),
        "/api/v1/metrics": _op("Prometheus metrics", text=True),
    },
}


def api_docs_html():
    rows = "".join(f"<tr><td><code>GET {p}</code></td><td>{v['get']['summary']}</td><td>"
                   f"{', '.join(x['name'] for x in v['get']['parameters']) or '-'}</td></tr>"
                   for p, v in OPENAPI["paths"].items())
    return ("<!doctype html><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
            "<title>Research Spider API</title><style>body{font:14px/1.5 ui-monospace,monospace;background:#0d1117;"
            "color:#c9d1d9;margin:16px}td,th{border-bottom:1px solid #30363d;padding:4px 8px;text-align:left}"
            "a{color:#58a6ff}table{border-collapse:collapse}</style><h1>Research Spider API v1</h1>"
            f"<p>{OPENAPI['info']['description']}</p><p><a href='/api/v1/openapi.json'>openapi.json</a> · "
            "<a href='/'>monitor</a></p><table><tr><th>endpoint</th><th>what</th><th>query</th></tr>"
            f"{rows}</table><p>Python: <code>from spider_client import Client; Client(url, key).dataset(ID).to_pandas()</code></p>")


def lan_ip():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.connect(("10.255.255.255", 1))  # no packet is sent; just picks the outbound interface
            return s.getsockname()[0]
        except OSError:
            return "127.0.0.1"


def serve(host=HOST, port=PORT):
    server = ThreadingHTTPServer((host, port), Handler)
    shown = lan_ip() if host == "0.0.0.0" else host
    print(f"web monitor: http://{shown}:{port}  (bound {host}:{port}; LAN/loopback clients only)\n"
          f"control token (pause/resume/stop): {TOKEN}", flush=True)
    return server


def start_background(host=HOST, port=PORT):
    server = serve(host, port)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


if __name__ == "__main__":
    try:
        serve().serve_forever()
    except KeyboardInterrupt:
        pass
