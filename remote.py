"""Distributed crawling: remote workers fetch, the coordinating crawl decides.

    spider crawl https://example.com --remote 8766          # coordinator (prints a worker token)
    spider worker http://192.168.1.157:8766 --token TOKEN   # on any LAN machine with this repo
    spider swarm 8 https://example.com                      # 8 local "nano spider" workers on loopback

The coordinator keeps the frontier, robots.txt, scope and politeness: a URL is leased together with the
earliest time it may be requested, and every result is re-checked for scope before it is accepted.
Workers run the same SSRF guard on their own network. LAN/loopback clients only; token required.
"""
import base64
import ipaddress
import json
import secrets
import threading
import time
from concurrent.futures import Future
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit
import urllib.request

LEASE_SECONDS = 180
MAX_BODY = 80_000_000  # base64 of the largest document a worker may return


def _local(addr):
    try:
        ip = ipaddress.ip_address(addr)
    except ValueError:
        return False
    ip = ip.ipv4_mapped or ip if ip.version == 6 else ip
    return ip.is_loopback or ip.is_private


class Coordinator:
    def __init__(self, port, host="0.0.0.0", token=None):
        self.token = token or secrets.token_urlsafe(16)
        self.lock = threading.Lock()
        self.pending = []          # [(lease id, url, not_before_monotonic, future, config, spider)]
        self.leased = {}           # lease id -> (url, future, deadline, spider)
        self.last_poll = {}        # worker name -> monotonic time of its last lease request
        coord = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _json(self, code, obj):
                b = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

            def do_POST(self):
                if not _local(self.client_address[0]):
                    return self._json(403, {"error": "LAN only"})
                try:
                    n = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    n = 0
                if not 0 < n <= MAX_BODY:
                    self.close_connection = True
                    return self._json(413, {"error": "bad length"})
                try:
                    body = json.loads(self.rfile.read(n))
                except ValueError:
                    return self._json(400, {"error": "bad json"})
                if not secrets.compare_digest(str(body.get("token", "")), coord.token):
                    return self._json(401, {"error": "token required"})
                if self.path == "/lease":
                    return self._json(200, coord.lease(str(body.get("worker", "?"))[:40]))
                if self.path == "/result":
                    return self._json(200, {"ok": coord.result(body)})
                return self._json(404, {"error": "not found"})

        self.server = ThreadingHTTPServer((host, port), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def waiting(self):
        """True if some worker asked for work in the last few seconds and nothing is pending."""
        now = time.monotonic()
        with self.lock:
            self._expire(now)
            active = sum(1 for t in self.last_poll.values() if now - t < 5)
            return active > len(self.pending)

    def submit(self, spider, url):
        """Queue a URL for a remote worker; the politeness slot is reserved now, here."""
        host = urlsplit(url).hostname
        with spider.lock:
            h = spider._host(host)
            t = max(time.monotonic(), h["next"])
            h["next"] = t + spider.host_delay(host)
        cfg = {"start_url": spider.start, "seeds": spider.cfg.seeds, "timeout": spider.cfg.timeout,
               "max_response": spider.cfg.max_response, "max_total": spider.cfg.max_total,
               "types": spider.cfg.types, "user_agent": spider.agent(), "retries": spider.cfg.retries,
               "headers": spider.conditional_headers(url)}
        f = Future()
        with self.lock:
            self.pending.append((secrets.token_hex(8), url, t, f, cfg, spider))
        return f

    def lease(self, worker):
        now = time.monotonic()
        with self.lock:
            self.last_poll[worker] = now
            self._expire(now)
            if not self.pending:
                return {"lease": None}
            lid, url, t, f, cfg, sp = self.pending.pop(0)
            self.leased[lid] = (url, f, now + LEASE_SECONDS, sp)
            return {"lease": lid, "url": url, "wait": max(0.0, t - now), "config": cfg}

    def result(self, body):
        with self.lock:
            item = self.leased.pop(str(body.get("lease")), None)
        if item is None:
            return False
        import safety
        import spider as spider_mod
        url, f, _, sp = item
        if body.get("error"):
            reason = str(body["error"])[:300]
            kind = body.get("error_kind")
            f.set_exception(spider_mod.Skipped(reason) if kind == "skipped" else
                            safety.Blocked(reason, url) if kind == "blocked" else OSError(f"remote worker: {reason}"))
            return True
        try:
            r = body["result"]
            r["body"] = base64.b64decode(r["body"]) if r.get("body") is not None else None
            r["request_id"] = r.get("request_id") or body["lease"]
            sp.check_scope(safety.normalize(r["url"]))  # never trust a worker's idea of where it ended up
            with sp.lock:
                sp.stats["requests"] += 1
                sp.req_times.append(time.monotonic())
                sp.last_http = r["status"]
            sp._observe(urlsplit(url).hostname, r["status"], r.get("latency"))
            if r["body"] is not None:
                sp._count_bytes(len(r["body"]), urlsplit(url).hostname)
        except safety.Blocked as b:
            f.set_exception(b)
            return True
        except (KeyError, ValueError, TypeError) as e:
            f.set_exception(OSError(f"remote worker sent a malformed result: {e}"))
            return True
        f.set_result(r)
        return True

    def _expire(self, now):
        for lid, (url, f, deadline, _) in list(self.leased.items()):
            if now > deadline:
                del self.leased[lid]
                f.set_exception(TimeoutError(f"remote lease expired for {url}"))

    def close(self):
        with self.lock:
            for _, _, _, f, _, _ in self.pending:
                if not f.done():
                    f.set_exception(OSError("crawl ended before a worker took this URL"))
            self.pending.clear()
        self.server.shutdown()
        self.server.server_close()  # stop listening, so workers see the crawl is over at once


def work(coordinator, token, name=None, once=False, ip_blocked=None):
    """Worker loop: lease, wait the polite delay, fetch with the local SSRF guard, post the result."""
    import socket

    import safety
    import spider
    name = name or socket.gethostname()
    fetchers = {}

    def post(path, obj):
        req = urllib.request.Request(coordinator.rstrip("/") + path, json.dumps(obj).encode(),
                                     {"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read())

    done, connected, started = 0, False, time.monotonic()
    while True:
        try:
            job = post("/lease", {"token": token, "worker": name})
            connected = True
        except OSError:  # coordinator not up yet (swarm start) or gone (crawl finished)
            if connected or time.monotonic() - started > 60:
                return done
            time.sleep(1)
            continue
        if not job.get("lease"):
            if once:
                return done
            time.sleep(1)
            continue
        cfg = job["config"]
        key = json.dumps({k: cfg[k] for k in ("start_url", "seeds", "user_agent", "types")}, sort_keys=True)
        if key not in fetchers:
            import tempfile
            c = spider.Config(start_url=cfg["start_url"], seeds=cfg["seeds"], timeout=cfg["timeout"],
                              max_response=cfg["max_response"], max_total=cfg["max_total"], types=cfg["types"],
                              user_agent=cfg["user_agent"], retries=0, delay=0.2, warc=False, index=False,
                              sitemaps=False, rules=False)
            fetchers[key] = spider.Spider(c, data_dir=tempfile.mkdtemp(prefix="spider-worker-"), live=False)
            if ip_blocked:
                fetchers[key].ip_blocked = ip_blocked
        sp = fetchers[key]
        time.sleep(job["wait"])
        try:
            r = sp.fetch(job["url"], headers=cfg.get("headers"))
            r["body"] = base64.b64encode(r["body"]).decode() if r["body"] is not None else None
            post("/result", {"token": token, "lease": job["lease"], "result": r})
        except spider.Skipped as e:
            post("/result", {"token": token, "lease": job["lease"], "error": e.reason, "error_kind": "skipped"})
        except safety.Blocked as b:
            post("/result", {"token": token, "lease": job["lease"], "error": b.reason, "error_kind": "blocked"})
        except Exception as e:  # noqa: BLE001 - every failure is reported to the coordinator, which decides
            post("/result", {"token": token, "lease": job["lease"], "error": f"{type(e).__name__}: {e}"})
        done += 1
        if once:
            return done
