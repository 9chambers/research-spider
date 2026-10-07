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

import research
import spider

HOST = os.environ.get("SPIDER_MONITOR_HOST", "0.0.0.0")
PORT = int(os.environ.get("SPIDER_MONITOR_PORT", "8765"))
DATA_DIR = spider.DATA_DIR
RESEARCH_DIR = research.RESEARCH_DIR
# Viewing is open to the LAN; stop/pause/resume needs this token (printed on the Arch terminal).
TOKEN = os.environ.get("SPIDER_MONITOR_TOKEN") or secrets.token_urlsafe(9)
STATIC = Path(__file__).resolve().parent / "static"
FILES = {"/": ("index.html", "text/html; charset=utf-8"), "/app.js": ("app.js", "text/javascript; charset=utf-8")}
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
        if u.path in FILES:
            name, ctype = FILES[u.path]
            return self._send(200, (STATIC / name).read_bytes(), ctype)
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
