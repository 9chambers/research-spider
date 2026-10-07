#!/usr/bin/env python3
"""Research Spider: a polite, single-threaded, same-site research crawler.

    python spider.py https://quotes.toscrape.com --depth 2 [--monitor] [--find "text"]
    python spider.py --resume <crawl-id>
    python spider.py --export <crawl-id> --format json|jsonl|csv|graph
"""
import argparse
import csv
import email.utils
import hashlib
import http.client
import json
import os
import re
import shutil
import signal
import socket
import ssl
import sys
import tempfile
import time
import zlib
from collections import deque
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

import safety
from extract import decode, extract

VERSION = "2.0"
DATA_DIR = Path(os.environ.get("SPIDER_DATA", Path(__file__).resolve().parent / "data" / "spider"))
CRAWL_ID_RE = re.compile(r"^\d{8}T\d{6}Z-[a-z0-9.-]{1,80}$")
HTML_TYPES = {"text/html", "application/xhtml+xml"}
RETRYABLE = {429, 500, 502, 503, 504}
REDIRECTS = {301, 302, 303, 307, 308}
MAX_REDIRECTS = 5
BINARY_EXT = re.compile(
    r"\.(exe|msi|dmg|pkg|deb|rpm|apk|bin|iso|img|zip|tar|gz|tgz|bz2|xz|7z|rar|zst|jar|"
    r"mp4|mkv|avi|mov|webm|flv|wmv|m4v|mp3|wav|flac|ogg|m4a|aac|"
    r"jpe?g|png|gif|webp|bmp|tiff?|ico|svg|avif|heic|psd|"
    r"pdf|docx?|xlsx?|pptx?|odt|ods|epub|woff2?|ttf|otf|eot|css|js|json|xml|rss|csv)$", re.I)
TERMINAL_STATUSES = {"completed", "stopped", "limit-reached", "failed"}
LOGO = r"""      /\_/\
     / o o \
    (   ^   )
     \ \_/ /
   RESEARCH SPIDER"""


@dataclass
class Config:
    start_url: str = ""
    depth: int = 2
    max_pages: int = 200
    delay: float = 1.0               # minimum seconds between requests to one host
    max_response: int = 5_000_000    # bytes per response
    max_total: int = 200_000_000     # bytes per crawl
    max_runtime: float = 1800.0      # seconds
    timeout: float = 15.0            # per socket operation
    retries: int = 3
    retry_delay: float = 2.0         # base of the exponential backoff
    max_backoff: float = 120.0
    find: str = ""
    user_agent: str = f"ResearchSpider/{VERSION} (personal research crawler; polite; robots.txt honoured)"


class Skipped(Exception):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


class _StopNow(Exception):
    """Raised from a wait when a stop was requested; the current URL goes back on the queue."""


class _PinnedHTTP(http.client.HTTPConnection):
    """Connects to an address that already passed the SSRF check, never re-resolving the name."""

    def __init__(self, host, port, ip, timeout):
        super().__init__(host, port, timeout=timeout)
        self.ip = ip

    def connect(self):
        self.sock = socket.create_connection((self.ip, self.port), self.timeout)


class _PinnedHTTPS(http.client.HTTPSConnection):
    def __init__(self, host, port, ip, timeout):
        super().__init__(host, port, timeout=timeout, context=ssl.create_default_context())
        self.ip = ip

    def connect(self):
        sock = socket.create_connection((self.ip, self.port), self.timeout)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def site_key(host):
    return re.sub(r"[^a-z0-9.-]", "_", host.lower())[:80] or "_"


def url_key(url):
    return hashlib.sha256(url.encode()).hexdigest()[:16]


def atomic_write(path, text):
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")  # unique, O_EXCL: no symlink games
    try:
        with os.fdopen(fd, "w") as f:
            f.write(text)
        os.replace(tmp, path)
    except BaseException:
        os.unlink(tmp)
        raise


def same_site(a, b):
    strip = lambda h: h[4:] if h.startswith("www.") else h
    return strip(a) == strip(b)


def find_state(crawl_id, data_dir=DATA_DIR):
    if not CRAWL_ID_RE.match(crawl_id or ""):
        raise SystemExit(f"invalid crawl id: {crawl_id!r}")
    hits = list(Path(data_dir).glob(f"*/state/{crawl_id}.json"))
    if not hits:
        raise SystemExit(f"no saved crawl named {crawl_id} under {data_dir}")
    return hits[0]


def pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class Spider:
    accept_types = HTML_TYPES  # content types saved; anything else is SKIPPED

    def __init__(self, cfg, data_dir=DATA_DIR, resume_state=None, live=None, seeds=None):
        self.cfg = cfg
        self.start = safety.normalize(cfg.start_url)
        self.host = urlsplit(self.start).hostname
        self.ports = {80, 443, urlsplit(self.start).port or 0}
        self.ip_blocked = safety.ip_blocked   # tests swap this to reach a loopback test server
        self.site_dir = Path(data_dir) / site_key(self.host)
        for d in ("raw", "extracted", "manifests", "state", "logs", "exports"):
            (self.site_dir / d).mkdir(parents=True, exist_ok=True)
        self.live = sys.stdout.isatty() if live is None else live
        self.host_next, self.robots, self.robots_delay, self.robots_status = {}, {}, {}, {}
        self.req_times = deque()
        self.stop_reason = None
        self.paused = False
        self._last_render = self._last_save = 0.0
        self.prior = self._load_hashes()

        s = resume_state or {}
        self.crawl_id = s.get("crawl_id") or \
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ-") + site_key(self.host)
        self.started_at = s.get("started_at", now_iso())
        self.elapsed_before = s.get("elapsed", 0.0)
        self.pages = s.get("pages", {})
        self.queue = deque(s.get("queue", []))
        self.edges = s.get("edges", [])
        self._edge_set = {tuple(e) for e in self.edges}
        self.matches = s.get("matches", [])
        self.events = deque(s.get("events", []), maxlen=100)
        self.errors = deque(s.get("errors", []), maxlen=50)
        self.blocked = deque(s.get("blocked", []), maxlen=50)
        self.stats = s.get("stats") or dict.fromkeys(
            ("visited", "saved", "failed", "blocked", "skipped", "links", "external", "duplicates",
             "requests", "bytes", "bytes_written", "new", "changed", "unchanged", "gone"), 0)
        self.current, self.last_http = None, s.get("last_http")
        for url, rec in self.pages.items():  # anything in flight when the last run died goes back on the queue
            if rec["state"] == "active":
                rec["state"] = "queued"
                if url not in self.queue:
                    self.queue.appendleft(url)
        if not resume_state:
            for u in seeds or [self.start]:
                self._add(u, 0, None)
        self.state_path = self.site_dir / "state" / f"{self.crawl_id}.json"
        self.control_path = self.site_dir / "state" / f"{self.crawl_id}.control"
        self.status = "ready"
        self._seg_start = time.monotonic()

    # ---------- files ----------
    def _load_hashes(self):
        prior, path = {}, self.site_dir / "state" / "hashes.jsonl"
        if path.exists():
            for line in path.read_text().splitlines():
                try:
                    r = json.loads(line)
                    prior[r["url"]] = r
                except (ValueError, KeyError):
                    continue  # a torn last line from a crash must not break change detection
        return prior

    def _append(self, rel, obj):
        with open(self.site_dir / rel, "a") as f:
            f.write(json.dumps(obj) + "\n")

    def _write_new(self, path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "xb") as f:  # "x": a historical snapshot is never overwritten
            f.write(data)
        self.stats["bytes_written"] += len(data)

    # ---------- events ----------
    def event(self, kind, url="", detail=""):
        e = {"t": now_iso(), "kind": kind, "url": url, "detail": detail}
        self.events.append(e)
        if kind == "BLOCKED":
            self.blocked.append(e)
        elif kind in ("ERROR", "FAILED"):
            self.errors.append(e)
        self._append(f"logs/{self.crawl_id}.jsonl", e)
        if not self.live:
            print(f"{e['t']} {kind:9} {url} {detail}".rstrip(), flush=True)
        self.tick()

    def elapsed(self):
        return self.elapsed_before + (time.monotonic() - self._seg_start)

    def snapshot(self):
        cutoff = time.monotonic() - 60
        while self.req_times and self.req_times[0] < cutoff:
            self.req_times.popleft()
        robots = self.robots_status.get(self.host, "pending")
        crawl_delay = max([self.cfg.delay, *self.robots_delay.values()])
        disk = shutil.disk_usage(self.site_dir)
        counts = {}
        for rec in self.pages.values():
            counts[rec["state"]] = counts.get(rec["state"], 0) + 1
        return {
            "version": 1, "crawl_id": self.crawl_id, "site": self.site_dir.name, "host": "arch",
            "status": self.status, "stop_reason": self.stop_reason, "pid": os.getpid(),
            "config": asdict(self.cfg), "target": self.start, "current": self.current,
            "started_at": self.started_at, "updated_at": now_iso(), "elapsed": round(self.elapsed(), 1),
            "stats": self.stats, "frontier": counts, "queue_size": len(self.queue),
            "queue": list(self.queue), "rate_per_min": len(self.req_times), "last_http": self.last_http,
            "max_depth_seen": max((r["depth"] for r in self.pages.values() if r["state"] != "queued"), default=0),
            "security": {
                "robots": robots,
                "scope": f"{self.host} (+www)",
                "ssrf": "on: public unicast IPs only; DNS pinned",
                "redirects": f"re-validated each hop (max {MAX_REDIRECTS})",
                "response_limit": f"{self.cfg.max_response / 1e6:.1f} MB/page, {self.cfg.max_total / 1e6:.0f} MB/crawl",
                "rate_limit": f"{crawl_delay:.1f}s per host, backoff x2 to {self.cfg.max_backoff:.0f}s",
            },
            **self.extra_snapshot(),
            "storage": {"dir": str(self.site_dir), "written": self.stats["bytes_written"],
                        "disk_free": disk.free},
            "events": list(self.events), "errors": list(self.errors), "blocked": list(self.blocked),
            "matches": self.matches, "pages": self.pages, "edges": self.edges,
        }

    def extra_snapshot(self):
        return {}

    def agent(self):
        return self.cfg.user_agent

    def save(self):
        atomic_write(self.state_path, json.dumps(self.snapshot()))
        self._last_save = time.monotonic()

    def tick(self):
        """Keep both views fresh: redraw the terminal and refresh the state file the web monitor reads."""
        now = time.monotonic()
        if self.live and now - self._last_render > 0.25:
            self._last_render = now
            sys.stdout.write("\x1b[H\x1b[J" + render(self.snapshot(), shutil.get_terminal_size()) + "\n")
            sys.stdout.flush()
        if now - self._last_save > 0.5:
            self.save()

    # ---------- control ----------
    def poll_control(self):
        try:
            action = self.control_path.read_text().strip()
            self.control_path.unlink()
        except FileNotFoundError:
            return
        if action == "stop" and not self.stop_reason:
            self.stop_reason = "stopped from web monitor"
            self.event("CONTROL", "", "stop requested")
        elif action in ("pause", "resume"):
            self.paused = action == "pause"
            self.status = "paused" if self.paused else "running"
            self.event("CONTROL", "", action)

    def sleep(self, seconds):
        end = time.monotonic() + seconds
        while True:
            self.poll_control()
            if self.stop_reason:
                raise _StopNow
            left = end - time.monotonic()
            if left <= 0:
                return
            time.sleep(min(0.2, left))
            self.tick()

    # ---------- frontier ----------
    def _add(self, url, depth, source, **extra):
        self.pages[url] = {"depth": depth, "source": source, "state": "queued", **extra}
        self.queue.append(url)

    def _finish(self, url, state, **info):
        rec = self.pages[url]
        rec.update(state=state, **info)
        if state in ("failed", "blocked", "skipped"):
            self.stats[state] += 1

    def discover(self, href, page_url, depth, base):
        self.stats["links"] += 1
        try:
            url = safety.normalize(href, base)
        except safety.Blocked as b:
            scheme = b.reason.split(":", 1)[-1]
            if scheme not in safety.QUIET_SCHEMES and scheme != "none":
                self.stats["blocked"] += 1
                self.event("BLOCKED", b.url, f"reason={b.reason} (link on {page_url})")
            return
        parts = urlsplit(url)
        if not same_site(parts.hostname, self.host):
            self.stats["external"] += 1
            return
        if (page_url, url) not in self._edge_set and url != page_url:
            self._edge_set.add((page_url, url))
            self.edges.append([page_url, url])
        if url in self.pages:
            self.stats["duplicates"] += 1
        elif depth + 1 > self.cfg.depth:
            return
        elif BINARY_EXT.search(parts.path):
            self.pages[url] = {"depth": depth + 1, "source": page_url, "state": "skipped",
                               "reason": "binary-extension"}
            self.stats["skipped"] += 1
        else:
            self._add(url, depth + 1, page_url)

    # ---------- network ----------
    def wait_turn(self, host):
        wait = self.host_next.get(host, 0) - time.monotonic()
        if wait > 0:
            self.sleep(wait)
        self.host_next[host] = time.monotonic() + max(self.cfg.delay, self.robots_delay.get(host, 0))

    def check_scope(self, url):
        p = urlsplit(url)
        if not same_site(p.hostname, self.host):
            raise safety.Blocked("out-of-scope", url)
        if (p.port or {"http": 80, "https": 443}[p.scheme]) not in self.ports:
            raise safety.Blocked("port-not-allowed", url)

    def fetch(self, url, robots=False):
        """One GET with manual redirects. Every hop is re-checked for scope and SSRF before connecting."""
        redirects = []
        for _ in range(MAX_REDIRECTS + 1):
            self.check_scope(url)
            p = urlsplit(url)
            port = p.port or (443 if p.scheme == "https" else 80)
            ip = safety.resolve(p.hostname, port, self.ip_blocked)
            self.wait_turn(p.hostname)
            cls = _PinnedHTTPS if p.scheme == "https" else _PinnedHTTP
            conn = cls(p.hostname, port, ip, self.cfg.timeout)
            try:
                conn.request("GET", (p.path or "/") + (f"?{p.query}" if p.query else ""), headers={
                    "User-Agent": self.agent(), "Accept-Encoding": "identity",
                    "Accept": ", ".join(sorted(self.accept_types)) if not robots else "text/plain"})
                sock = conn.sock  # http.client drops conn.sock for close-delimited responses
                resp = conn.getresponse()
                self.stats["requests"] += 1
                self.req_times.append(time.monotonic())
                self.last_http = resp.status
                headers = {k.lower(): v for k, v in resp.getheaders()}
                if resp.status in REDIRECTS and headers.get("location"):
                    nxt = safety.normalize(headers["location"], base=url)  # Blocked on file:, javascript: etc.
                    redirects.append(nxt)
                    self.event("REDIRECT", url, f"{resp.status} -> {nxt}")
                    url = nxt
                    continue
                body = None
                if resp.status == 200:
                    body = self._read(resp, url, headers, robots, sock)
                return {"url": url, "status": resp.status, "headers": headers, "body": body,
                        "redirects": redirects}
            finally:
                conn.close()
        raise safety.Blocked("too-many-redirects", url)

    def _read(self, resp, url, headers, robots, sock):
        ctype = headers.get("content-type", "").split(";")[0].strip().lower()
        if not robots and ctype not in self.accept_types:
            raise Skipped(f"content-type:{ctype or 'missing'}")
        limit = 512_000 if robots else self.cfg.max_response
        if int(headers.get("content-length") or 0) > limit:
            raise safety.Blocked("response-size-limit", url)
        enc = headers.get("content-encoding", "identity").lower()
        if enc not in ("identity", "gzip", "deflate"):
            raise Skipped(f"content-encoding:{enc}")
        deadline = time.monotonic() + self.cfg.timeout * 4
        body = bytearray()
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("response took too long")
            sock.settimeout(min(self.cfg.timeout, left))  # a slow drip cannot outlive the deadline
            chunk = resp.read1(65536)
            if not chunk:
                break
            body += chunk
            self.stats["bytes"] += len(chunk)
            if len(body) > limit:
                raise safety.Blocked("response-size-limit", url)
            if self.stats["bytes"] > self.cfg.max_total:
                self.stop_reason = self.stop_reason or "limit: max total bytes"
                raise safety.Blocked("total-bytes-limit", url)
        if enc != "identity":  # we asked for identity; decompress defensively with the same cap
            d = zlib.decompressobj(zlib.MAX_WBITS | 32)
            out = d.decompress(bytes(body), limit + 1)
            if len(out) > limit or d.unconsumed_tail:
                raise safety.Blocked("response-size-limit", url)
            return out
        return bytes(body)

    def backoff(self, attempt, retry_after=None):
        return min(self.cfg.max_backoff, max(retry_after or 0, self.cfg.retry_delay * 2 ** attempt))

    def fetch_retry(self, url, robots=False):
        for attempt in range(self.cfg.retries + 1):
            try:
                r = self.fetch(url, robots)
            except (OSError, http.client.HTTPException) as e:
                if attempt == self.cfg.retries:
                    raise
                wait, why = self.backoff(attempt), f"{type(e).__name__}: {e}"
            else:
                if r["status"] not in RETRYABLE or attempt == self.cfg.retries:
                    return r
                wait = self.backoff(attempt, parse_retry_after(r["headers"].get("retry-after")))
                why = f"HTTP {r['status']}"
            self.event("RETRY", url, f"{why}; attempt {attempt + 1}/{self.cfg.retries}, waiting {wait:.0f}s")
            host = urlsplit(url).hostname
            self.host_next[host] = max(self.host_next.get(host, 0), time.monotonic() + wait)

    def robots_allows(self, url):
        p = urlsplit(url)
        origin = f"{p.scheme}://{p.netloc}"
        if origin not in self.robots:
            rp, status = RobotFileParser(), "ok"
            try:
                r = self.fetch_retry(origin + "/robots.txt", robots=True)
                if r["status"] == 200:
                    rp.parse(decode(r["body"] or b"").splitlines())
                elif 400 <= r["status"] < 500:
                    rp.allow_all, status = True, f"missing ({r['status']}): allow all"
                else:
                    rp.disallow_all, status = True, f"unreachable ({r['status']}): disallow all"
            except (OSError, http.client.HTTPException, safety.Blocked, Skipped) as e:
                rp.disallow_all, status = True, f"unreachable ({type(e).__name__}): disallow all"
            if status == "ok":
                delay = rp.crawl_delay(self.cfg.user_agent)
                if delay:
                    self.robots_delay[p.hostname] = min(float(delay), 60.0)
                status = f"ok{f', crawl-delay {delay}s' if delay else ''}"
            self.robots[origin] = rp
            self.robots_status[p.hostname] = status
            self.event("ROBOTS", origin + "/robots.txt", status)
        return self.robots[origin].can_fetch(self.cfg.user_agent, url)

    # ---------- one page ----------
    def crawl_one(self, url):
        rec = self.pages[url]
        if not self.robots_allows(url):
            self._finish(url, "skipped", reason="robots.txt")
            self.event("SKIPPED", url, "disallowed by robots.txt")
            return
        ts = now_iso()
        try:
            r = self.fetch_retry(url)
        except safety.Blocked as b:
            self._finish(url, "blocked", reason=b.reason)
            self.event("BLOCKED", b.url, f"reason={b.reason}")
            return self._manifest(url, ts, "blocked", reason=b.reason)
        except Skipped as s:
            self._finish(url, "skipped", reason=s.reason)
            self.event("SKIPPED", url, s.reason)
            return self._manifest(url, ts, "skipped", reason=s.reason)
        except (OSError, http.client.HTTPException) as e:
            self._finish(url, "failed", reason=f"{type(e).__name__}: {e}")
            self.event("FAILED", url, f"{type(e).__name__}: {e}")
            return self._manifest(url, ts, "failed", reason=str(e))
        self.stats["visited"] += 1
        final = r["url"]
        if final != url:
            rec["final_url"] = final
            if final in self.pages and self.pages[final]["state"] != "queued":
                self._finish(url, "skipped", reason="redirects to an already-crawled URL", status=r["status"])
                return
            # the target is crawled under the original URL; mark it so it is never fetched a second time
            self.pages[final] = {**self.pages.get(final, {"depth": rec["depth"], "source": url}),
                                 "state": "redirect-target", "via": url}
            if final in self.queue:
                self.queue.remove(final)
        if r["status"] != 200:
            self._finish(url, "failed", status=r["status"])
            change = None
            if r["status"] in (404, 410) and url in self.prior and self.prior[url].get("hash"):
                change = "GONE"
                self.stats["gone"] += 1
                self._append("state/hashes.jsonl", {"url": url, "hash": None, "t": ts, "crawl": self.crawl_id})
            self.event("FAILED", url, f"HTTP {r['status']}" + (" GONE" if change else ""))
            return self._manifest(url, ts, "failed", status=r["status"], change=change)
        self.save_page(url, rec, r, ts)

    def save_page(self, url, rec, r, ts):
        body, headers = r["body"], r["headers"]
        digest = hashlib.sha256(body).hexdigest()
        stamp = ts.replace(":", "").replace("-", "").replace("+0000", "Z")
        key = url_key(url)
        self._write_new(self.site_dir / "raw" / key / f"{stamp}_{digest[:12]}.html", body)
        html = decode(body, headers.get("content-type", ""))
        ex = extract(html)
        base = r["url"]
        if ex["base"]:
            try:
                base = safety.normalize(ex["base"], r["url"])
            except safety.Blocked:
                pass
        canonical = None
        if ex["canonical"]:
            try:
                canonical = safety.normalize(ex["canonical"], base)
            except safety.Blocked:
                pass
        prev = self.prior.get(url, {}).get("hash")
        change = "NEW" if not prev else ("UNCHANGED" if prev == digest else "CHANGED")
        self.stats[change.lower()] += 1
        self._append("state/hashes.jsonl", {"url": url, "hash": digest, "t": ts, "crawl": self.crawl_id})
        doc = {"url": url, "final_url": r["url"], "status": r["status"], "content_type": headers.get("content-type"),
               "retrieved_at": ts, "sha256": digest, "size": len(body), "title": ex["title"],
               "headings": ex["headings"], "meta": ex["meta"], "canonical": canonical,
               "links": ex["links"], "text": ex["text"], "raw_file": f"raw/{key}/{stamp}_{digest[:12]}.html"}
        self._write_new(self.site_dir / "extracted" / key / f"{stamp}.json", json.dumps(doc, indent=1).encode())
        self.stats["saved"] += 1
        self._finish(url, "completed", status=r["status"], title=ex["title"], hash=digest, size=len(body),
                     change=change)
        detail = f"{r['status']} {len(body) / 1024:.0f}KB {change} \"{ex['title'][:60]}\""
        self.event("SAVED", url, detail)
        if self.cfg.find:
            n = ex["text"].lower().count(self.cfg.find.lower()) + ex["title"].lower().count(self.cfg.find.lower())
            if n:
                self.matches.append({"url": url, "title": ex["title"], "count": n})
                self.event("MATCH", url, f"{n}x \"{self.cfg.find}\" in \"{ex['title'][:60]}\"")
        self._manifest(url, ts, "completed", status=r["status"], content_type=headers.get("content-type"),
                       title=ex["title"], hash=digest, size=len(body), change=change)
        for href in ex["links"]:
            self.discover(href, url, rec["depth"], base)

    def _manifest(self, url, ts, state, **info):
        rec = self.pages[url]
        self._append(f"manifests/{self.crawl_id}.jsonl",
                     {"url": url, "timestamp": ts, "state": state, "depth": rec["depth"],
                      "source_url": rec["source"], **info})

    # ---------- main loop ----------
    def limit_hit(self):
        if self.stats["visited"] >= self.cfg.max_pages:
            return "limit: max pages"
        if self.elapsed() >= self.cfg.max_runtime:
            return "limit: max runtime"
        if self.stats["bytes"] >= self.cfg.max_total:
            return "limit: max total bytes"
        return None

    def run(self):
        self.status = "running"
        self._seg_start = time.monotonic()
        self.event("START", self.start, f"crawl {self.crawl_id} depth={self.cfg.depth} max_pages={self.cfg.max_pages}")
        try:
            while self.queue and not self.stop_reason:
                self.stop_reason = self.limit_hit()
                if self.stop_reason:
                    break
                self.poll_control()
                if self.paused:
                    self.sleep(0.5)
                    continue
                url = self.queue.popleft()
                self.pages[url]["state"] = "active"
                self.current = url
                try:
                    self.crawl_one(url)
                except _StopNow:
                    self.pages[url]["state"] = "queued"
                    self.queue.appendleft(url)
                self.current = None
                self.save()
            self.status = ("completed" if not self.queue and not self.stop_reason else
                           "limit-reached" if (self.stop_reason or "").startswith("limit") else "stopped")
        except _StopNow:
            self.status = "stopped"
        except BaseException as e:
            self.status = "stopped" if isinstance(e, KeyboardInterrupt) else "failed"
            self.stop_reason = self.stop_reason or ("interrupted" if isinstance(e, KeyboardInterrupt) else repr(e))
            if self.current and self.pages.get(self.current, {}).get("state") == "active":
                self.pages[self.current]["state"] = "queued"
                self.queue.appendleft(self.current)
            if not isinstance(e, KeyboardInterrupt):
                raise
        finally:
            self.current = None
            self.event("END", self.start, f"{self.status}{': ' + self.stop_reason if self.stop_reason else ''}")
            self.save()
        return self.status


# ---------- helpers used by the CLI and the monitor ----------
def parse_retry_after(value):
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        try:
            return max(0.0, email.utils.parsedate_to_datetime(value).timestamp() - time.time())
        except (TypeError, ValueError):
            return None


def human(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f}{unit}" if unit == "B" else f"{n:.1f}{unit}"
        n /= 1024


def render(s, size=None):
    """Terminal view. The web monitor renders the very same state dict."""
    width = (size.columns if size else 100) - 1
    st, sec = s["stats"], s["security"]
    lines = [*LOGO.splitlines(), "",
             f"STATUS: {s['status'].upper()}{'  (' + s['stop_reason'] + ')' if s['stop_reason'] else ''}"
             f"   HOST: ARCH   MODE: SAFE CRAWL   CRAWL: {s['crawl_id']}",
             f"TARGET: {s['target']}   depth<={s['config']['depth']}   elapsed {s['elapsed']:.0f}s",
             f"CURRENT: {s['current'] or '-'}",
             "",
             f"visited {st['visited']}  saved {st['saved']}  failed {st['failed']}  blocked {st['blocked']}  "
             f"skipped {st['skipped']}  links {st['links']}  queue {s['queue_size']}",
             f"rate {s['rate_per_min']}/min  last HTTP {s['last_http'] or '-'}  downloaded {human(st['bytes'])}  "
             f"written {human(s['storage']['written'])}  new {st['new']} changed {st['changed']} "
             f"unchanged {st['unchanged']} gone {st['gone']}",
             "", "SECURITY"]
    lines += [f"  ✓ {k:<15}{v}" for k, v in
              (("robots.txt", sec["robots"]), ("domain scope", sec["scope"]), ("SSRF protection", sec["ssrf"]),
               ("redirects", sec["redirects"]), ("response limit", sec["response_limit"]),
               ("rate limit", sec["rate_limit"]))]
    for b in s["blocked"][-3:]:
        lines.append(f"  ✗ BLOCKED  {b['detail']}  URL: {b['url']}")
    if (r := s.get("research")):
        j, rs, ds = r["job"], r["stats"], r.get("dataset")
        lines += ["", f"RESEARCH  source {j['source']}  family {j['family']}  environment {j['environment']}  "
                      f"window {j['start']}..{j['end']}",
                  f"  documents {rs['documents']} ({human(rs['raw_bytes'])})  parsed {rs['parsed']}  "
                  f"validated {rs['validated']}  quarantined {rs['quarantined']}  parse errors {rs['parse_errors']}",
                  f"  dataset: {ds['dataset_id'] + '  ' + ds['status'] if ds else 'built when the job completes'}"]
        for e in r["recent"][-3:]:
            lines.append(f"  {'✓' if e['ok'] else '✗'} {e['event_id'] or '-'} {e['form'] or ''} {e['company'] or ''} "
                         f"{e['accepted_at'] or ''} {e['reason'] or ''} sha256:{e['sha256'][:12]}")
    lines += ["", "RECENT ACTIVITY"]
    lines += [f"  {e['t'][11:19]} {e['kind']:9} {e['url']} {e['detail']}" for e in s["events"][-10:]]
    if s["matches"]:
        lines += ["", f"MATCHES for \"{s['config']['find']}\""]
        lines += [f"  MATCH {m['count']:>4}  {m['url']}  {m['title']}" for m in s["matches"][-5:]]
    return "\n".join(line[:width] for line in lines)


def summary(s):
    st = s["stats"]
    out = ["", "=" * 60, f"CRAWL {s['crawl_id']}  {s['status'].upper()}"
           f"{'  (' + s['stop_reason'] + ')' if s['stop_reason'] else ''}",
           f"target {s['target']}  elapsed {s['elapsed']:.0f}s  requests {st['requests']}",
           f"visited {st['visited']}  saved {st['saved']}  failed {st['failed']}  blocked {st['blocked']}  "
           f"skipped {st['skipped']}  queue left {s['queue_size']}",
           f"links {st['links']} (external {st['external']}, duplicates {st['duplicates']})  "
           f"downloaded {human(st['bytes'])}",
           f"changes: NEW {st['new']}  CHANGED {st['changed']}  UNCHANGED {st['unchanged']}  GONE {st['gone']}",
           f"data: {s['storage']['dir']}"]
    if s["config"]["find"]:
        out.append(f"\nMATCHES for \"{s['config']['find']}\": {len(s['matches'])} page(s)")
        out.append(f"  {'MATCH':5} {'COUNT':>5}  URL  TITLE")
        out += [f"  MATCH {m['count']:>5}  {m['url']}  {m['title']}" for m in s["matches"]]
    if s["status"] != "completed":
        more = "  --max-pages N / --max-runtime S" if s["status"] == "limit-reached" else ""
        cmd = "research.py resume " if s.get("research") else "spider.py --resume "
        out.append(f"\nresume with: python {cmd}{s['crawl_id']}{more}")
    return "\n".join(out)


EXPORT_FIELDS = ["url", "timestamp", "state", "status", "content_type", "title", "hash", "size", "depth",
                 "source_url", "change", "reason"]


def export(crawl_id, fmt, data_dir=DATA_DIR):
    state_path = find_state(crawl_id, data_dir)
    site = state_path.parent.parent
    out = site / "exports" / f"{crawl_id}.{'graph.json' if fmt == 'graph' else fmt}"
    out.parent.mkdir(exist_ok=True)
    if fmt == "graph":
        s = json.loads(state_path.read_text())
        nodes = [{"url": u, "state": r["state"], "depth": r["depth"], "title": r.get("title")}
                 for u, r in s["pages"].items()]
        atomic_write(out, json.dumps({"crawl_id": crawl_id, "root": s["target"], "nodes": nodes,
                                      "edges": [{"source": a, "target": b} for a, b in s["edges"]]}, indent=1))
        return out
    mpath = site / "manifests" / f"{crawl_id}.jsonl"
    rows = [json.loads(line) for line in mpath.read_text().splitlines() if line.strip()] if mpath.exists() else []
    rows = [{k: r.get(k) for k in EXPORT_FIELDS} for r in rows]
    if fmt == "json":
        atomic_write(out, json.dumps(rows, indent=1))
    elif fmt == "jsonl":
        atomic_write(out, "".join(json.dumps(r) + "\n" for r in rows))
    else:
        with open(out, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=EXPORT_FIELDS)
            w.writeheader()
            w.writerows(rows)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="Research Spider: polite same-site research crawler")
    ap.add_argument("url", nargs="?")
    d = Config()
    ap.add_argument("--depth", type=int, help=f"default {d.depth}")
    ap.add_argument("--max-pages", type=int, help=f"default {d.max_pages}")
    ap.add_argument("--delay", type=float, default=d.delay, help="min seconds between requests per host")
    ap.add_argument("--max-response-mb", type=float, default=d.max_response / 1e6)
    ap.add_argument("--max-total-mb", type=float, default=d.max_total / 1e6)
    ap.add_argument("--max-runtime", type=float, help=f"seconds, default {d.max_runtime:.0f}")
    ap.add_argument("--retries", type=int, default=d.retries)
    ap.add_argument("--retry-delay", type=float, default=d.retry_delay)
    ap.add_argument("--find", default="", help="report pages containing this text (case-insensitive)")
    ap.add_argument("--resume", metavar="CRAWL_ID")
    ap.add_argument("--export", metavar="CRAWL_ID")
    ap.add_argument("--format", choices=["json", "jsonl", "csv", "graph"], default="json")
    ap.add_argument("--monitor", action="store_true", help="also serve the web monitor (see monitor.py)")
    ap.add_argument("--plain", action="store_true", help="log lines instead of the live terminal view")
    a = ap.parse_args(argv)

    if a.export:
        print(export(a.export, a.format))
        return 0
    if a.resume:
        state = json.loads(find_state(a.resume).read_text())
        if "research" in state:
            raise SystemExit(f"{a.resume} is a research acquisition; use: python research.py resume {a.resume}")
        if state["status"] == "completed":
            raise SystemExit(f"{a.resume} already completed; start a new crawl to re-check pages for changes")
        if state["status"] in ("running", "paused") and state.get("pid") != os.getpid() and pid_alive(state["pid"]):
            raise SystemExit(f"{a.resume} is still running (pid {state['pid']})")
        cfg = Config(**{f.name: state["config"][f.name] for f in fields(Config) if f.name in state["config"]})
        for name in ("depth", "max_pages", "max_runtime"):  # raising a limit is how a limit-reached crawl continues
            if getattr(a, name) is not None:
                setattr(cfg, name, getattr(a, name))
    elif a.url:
        state = None
        cfg = Config(start_url=a.url, depth=d.depth if a.depth is None else a.depth,
                     max_pages=a.max_pages or d.max_pages, delay=max(0.2, a.delay),
                     max_response=int(a.max_response_mb * 1e6), max_total=int(a.max_total_mb * 1e6),
                     max_runtime=a.max_runtime or d.max_runtime, retries=a.retries, retry_delay=a.retry_delay, find=a.find)
    else:
        ap.error("give a start URL, --resume or --export")

    try:
        spider = Spider(cfg, resume_state=state, live=False if a.plain else None)
    except safety.Blocked as b:
        raise SystemExit(f"BLOCKED start URL\nReason: {b.reason}\nURL: {b.url}")
    run_cli(spider, a.monitor, resumed=bool(state))
    keep_serving(a.monitor)
    return 0


def run_cli(spider, with_monitor, resumed=False):
    """Banner, optional web monitor, Ctrl+C handling, run, final summary. Shared with research.py."""
    print(LOGO, "\n", f"\nRESEARCH SPIDER v{VERSION}\nSTATUS: READY\nHOST: ARCH\nMODE: SAFE CRAWL\n"
          f"CRAWL: {spider.crawl_id}{'  (resumed)' if resumed else ''}", sep="")
    if with_monitor:
        import monitor
        monitor.start_background()
    if spider.live:
        time.sleep(1.5)

    def first_ctrl_c(*_):
        spider.stop_reason = "interrupted (Ctrl+C)"
        signal.signal(signal.SIGINT, signal.default_int_handler)  # a second Ctrl+C aborts immediately
    signal.signal(signal.SIGINT, first_ctrl_c)
    spider.run()
    print(summary(spider.snapshot()))


def keep_serving(with_monitor):
    if with_monitor:
        print("\nweb monitor still serving; Ctrl+C to exit")
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            pass

if __name__ == "__main__":
    sys.exit(main())
