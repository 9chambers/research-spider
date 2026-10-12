#!/usr/bin/env python3
"""Research Spider: a polite, concurrent research crawler.

    spider crawl https://quotes.toscrape.com            # the simple CLI (cli.py); legacy entry points below
    python spider.py https://quotes.toscrape.com --depth 2 [--monitor] [--find "text"]
    python spider.py --resume <crawl-id>
    python spider.py --export <crawl-id> --format json|jsonl|csv|graph|warc|parquet

Engine: a worker pool fetches in parallel while every host keeps its own politeness budget (delay,
robots.txt Crawl-delay, adaptive slow-down, per-host concurrency). The frontier is a priority queue.
Pages are fetched conditionally (ETag / Last-Modified), sitemaps seed the frontier, URL traps and
near-duplicates are cut off, and every fetch carries a request id through logs, manifests, WARC and
extracted records.
"""
import argparse
import base64
import csv
import email.utils
import hashlib
import heapq
import http.client
import itertools
import json
import os
import re
import secrets
import shutil
import signal
import sys
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
import zlib
from collections import Counter, deque
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime, timezone
from http.cookies import SimpleCookie
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.robotparser import RobotFileParser

import docs
import extract
import net
import rules
import safety
import warc
from extract import decode

VERSION = "3.0"
DATA_DIR = Path(os.environ.get("SPIDER_DATA", Path(__file__).resolve().parent / "data" / "spider"))
CRAWL_ID_RE = re.compile(r"^\d{8}T\d{6}Z-[a-z0-9.-]{1,80}$")
HTML_TYPES = {"text/html", "application/xhtml+xml"}
RETRYABLE = {429, 500, 502, 503, 504}
REDIRECTS = {301, 302, 303, 307, 308}
MAX_REDIRECTS = 5
SITEMAP_LIMIT = 50_000_000
MAX_SITEMAPS, MAX_SITEMAP_URLS = 50, 50_000
BINARY_EXT = re.compile(
    r"\.(exe|msi|dmg|pkg|deb|rpm|apk|bin|iso|img|zip|tar|gz|tgz|bz2|xz|7z|rar|zst|jar|"
    r"mp4|mkv|avi|mov|webm|flv|wmv|m4v|mp3|wav|flac|ogg|m4a|aac|"
    r"jpe?g|png|gif|webp|bmp|tiff?|ico|svg|avif|heic|psd|"
    r"pdf|docx?|xlsx?|pptx?|odt|ods|epub|woff2?|ttf|otf|eot|css|js|json|xml|rss|csv|txt|xbrl)$", re.I)
TERMINAL_STATUSES = {"completed", "stopped", "limit-reached", "failed"}
NEW_STATS = ("not_modified", "near_duplicates", "traps", "records", "quarantined", "sitemap_urls")
_MIRROR = str.maketrans("╱╲╭╮╰╯▌▐", "╲╱╮╭╯╰▐▌")


def _sym(rows):
    """Left halves + centre column -> lines mirrored about the centre (keeps the art symmetric)."""
    return [left + mid + left[::-1].translate(_MIRROR) for left, mid in rows]


_SPIDER_ART = _sym([  # hanging on its thread: head with eyes, round abdomen, eight jointed legs
    ("                 ", "│"),
    ("                 ", "│"),
    ("    ╱╲           ", "│"),
    ("   ╱  ╲   ╱╲   ▄█", "█"),
    ("  ╱    ╲ ╱  ╲ █● ", "▀"),
    (" ╱     ╱╲    ╲▀██", "█"),
    ("╱     ╱  ╲▁▁▁▁▄██", "█"),
    ("     ╱   ╱╲ ▄████", "█"),
    ("    ╱   ╱  ╲█████", "█"),
    ("       ╱    ▀████", "█"),
    ("        ╱    ▀▀██", "█"),
    ("                ▀", "▀"),
])
_NANO = _sym([("╱╲▄", "█"), ("╱ ▀", "█")])  # one nano spider, 7 columns


_DROPS = (2, 6, 1, 8, 4, 7, 3, 5)  # ponytail: draws at most 8 spiders (banner width); more workers show as 8


def _swarm_art(n=5, rows=12, gap=8, frame=0):
    """n nano spiders dropping from one strand of web at different heights (each bobs one row, out of phase)."""
    drops = [d + (frame // 2 + k) % 2 for k, d in enumerate(_DROPS[:n])]
    width = gap * (len(drops) - 1) + len(_NANO[0])
    g = [list("┄" * width)] + [[" "] * width for _ in range(rows - 1)]
    for k, d in enumerate(drops):
        c = k * gap
        g[0][c + 3] = "┬"
        for r in range(1, d + 1):
            g[r][c + 3] = "│"
        for i, line in enumerate(_NANO):
            for j, ch in enumerate(line):
                if ch != " ":
                    g[d + 1 + i][c + j] = ch
    return ["".join(r) for r in g]


_WORD = [
    "███████╗██████╗ ██╗██████╗ ███████╗██████╗ ",
    "██╔════╝██╔══██╗██║██╔══██╗██╔════╝██╔══██╗",
    "███████╗██████╔╝██║██║  ██║█████╗  ██████╔╝",
    "╚════██║██╔═══╝ ██║██║  ██║██╔══╝  ██╔══██╗",
    "███████║██║     ██║██████╔╝███████╗██║  ██║",
    "╚══════╝╚═╝     ╚═╝╚═════╝ ╚══════╝╚═╝  ╚═╝",
]


_BOB = (0, 1, 2, 2, 1, 0)  # rows the big spider drops down its thread, frame by frame


def _banner(swarm=0, frame=0):
    title = "         S  W  A  R  M" if swarm else "         R  E  S  E  A  R  C  H"
    tag = (f"  {swarm} nano spiders · one frontier · polite per host   v{VERSION}" if swarm
           else f"  polite · concurrent · evidence-first   v{VERSION}")
    if swarm:
        art = _swarm_art(swarm, frame=frame)
    else:  # constant height, so the board below never jumps
        k, top, blank = _BOB[frame % len(_BOB)], _SPIDER_ART[:2], " " * len(_SPIDER_ART[0])
        art = top + top[:1] * k + _SPIDER_ART[2:] + [blank] * (max(_BOB) - k)
    side = ["", "", "", title, *_WORD, tag, ""]
    side += [""] * (len(art) - len(side))
    pad = max(len(a) for a in art)
    return "\n".join(f"{a.ljust(pad)}   {b}".rstrip() for a, b in zip(art, side))


LOGO = _banner()


def logo(color=False, width=None, swarm=None):
    """The banner (the swarm banner while nano spiders help: SPIDER_SWARM=N), cut to `width` columns.
    color=True (terminals only): black and white, animated by the clock, so every redraw is the next
    frame: the spider bobs on its thread and a white shimmer sweeps across a grey ramp."""
    if swarm is None:
        swarm = int(os.environ.get("SPIDER_SWARM") or 0)
    frame = int(time.time() * 4) if color else 0
    text = _banner(swarm, frame)
    plain = [line[:width] if width else line for line in text.splitlines()]
    if not color:
        return "\n".join(plain)
    span = max(len(line) for line in text.splitlines())
    shine = frame * 3 % (span + 24) - 12  # column of the shimmer's centre

    def grey(i):  # 256-colour greys 244..252 left to right; 255 (white) inside the shimmer
        return 255 if abs(i - shine) < 4 else 244 + 8 * i // span

    return "\n".join("".join(c if c == " " else f"\x1b[38;5;{grey(i)}m{c}" for i, c in enumerate(line)) + "\x1b[0m"
                     for line in plain)


def contact():
    """Operator contact for the User-Agent / From header (SPIDER_CONTACT: an email or URL). Never stored."""
    return os.environ.get("SPIDER_CONTACT", "").strip()


def default_agent():
    c = contact()
    about = os.environ.get("SPIDER_BOT_URL", "").strip()
    bits = [f"+{about}" if about else None, c or None, "research crawler; robots.txt honoured"]
    return f"ResearchSpider/{VERSION} ({'; '.join(b for b in bits if b)})"


@dataclass
class Config:
    start_url: str = ""
    depth: int = 2
    max_pages: int = 200
    delay: float = 1.0               # minimum seconds between requests to one host
    max_response: int = 5_000_000    # bytes per HTML response (documents: see docs.TYPES / site max_bytes)
    max_total: int = 200_000_000     # bytes per crawl
    max_runtime: float = 1800.0      # seconds
    timeout: float = 15.0            # per socket operation
    retries: int = 3
    retry_delay: float = 2.0         # base of the exponential backoff
    max_backoff: float = 120.0
    find: str = ""
    user_agent: str = field(default_factory=default_agent)
    seeds: list = field(default_factory=list)      # more start URLs; their hosts join the crawl scope
    workers: int = 4                 # parallel fetches across hosts
    per_host: int = 1                # parallel fetches to one host (sites/<host>.toml may raise it)
    types: list = field(default_factory=lambda: ["all"])  # document kinds saved (docs.KINDS)
    sitemaps: bool = True
    conditional: bool = True         # If-None-Match / If-Modified-Since against the last crawl
    render: bool = False             # headless Chromium for every host (or per site: render = true)
    http2: bool = False
    strip_tracking: bool = True
    near_dup: int = 3                # SimHash bits; -1 disables near-duplicate detection
    trap_pattern_cap: int = 1000     # pages per URL template (digits -> N) before it counts as a trap
    max_url_length: int = 2000
    adaptive: bool = True            # slow down when a host slows down or answers 429/503
    warc: bool = True
    redact_pii: bool = False
    prefer: list = field(default_factory=list)     # path regexes crawled first
    include: list = field(default_factory=list)    # path regexes to follow (default all)
    exclude: list = field(default_factory=list)
    index: bool = True               # full-text search index (ops.Index)
    rules: bool = True               # declarative extraction from sites/<host>.toml
    coordinator: int = 0             # port for remote workers (remote.py); 0 = off


class Skipped(Exception):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


class _StopNow(Exception):
    """Raised from a wait when a stop was requested; the current URL goes back on the queue."""


_PinnedHTTP, _PinnedHTTPS = net.PinnedHTTP, net.PinnedHTTPS  # v2 names


_CODE = None


def code_version():
    """{spider_version, commit, dirty} of this checkout, stamped on dataset manifests (lineage)."""
    global _CODE
    if _CODE is None:
        import subprocess
        root = str(Path(__file__).resolve().parent)
        try:
            commit = subprocess.run(["git", "-C", root, "rev-parse", "HEAD"], capture_output=True, text=True,
                                    timeout=10).stdout.strip()
            dirty = bool(subprocess.run(["git", "-C", root, "status", "--porcelain", "--untracked-files=no"],
                                        capture_output=True, text=True, timeout=10).stdout.strip())
        except OSError:
            commit, dirty = "", None
        _CODE = {"spider_version": VERSION, "commit": commit or "unknown", "dirty": dirty}
    return _CODE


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
    return strip(a or "") == strip(b or "")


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


def template(url):
    """URL shape for trap detection: digits -> N, query values dropped."""
    p = urlsplit(url)
    keys = sorted(kv.split("=", 1)[0] for kv in p.query.split("&") if kv)
    return f"{p.hostname}{re.sub(r'[0-9]+', 'N', p.path)}?{'&'.join(keys)}"


class Frontier:
    """Priority queue of URLs (lowest score first, FIFO within a score) with deque-style helpers.
    ponytail: stale heap entries are skipped lazily; pop_if scans past busy hosts linearly."""

    def __init__(self, score, items=()):
        self.score, self.heap, self.live, self.seq = score, [], {}, itertools.count()
        for u in items:
            self.append(u)

    def append(self, url):
        if url in self.live:
            return
        k = (self.score(url), next(self.seq))
        self.live[url] = k
        heapq.heappush(self.heap, (k, url))

    def appendleft(self, url):
        self.live.pop(url, None)
        k = (float("-inf"), -next(self.seq))
        self.live[url] = k
        heapq.heappush(self.heap, (k, url))

    def remove(self, url):
        del self.live[url]

    def __contains__(self, url):
        return url in self.live

    def __len__(self):
        return len(self.live)

    def __bool__(self):
        return bool(self.live)

    def __iter__(self):
        return iter(sorted(self.live, key=self.live.get))

    def pop_if(self, ok=lambda u: True):
        skipped, found = [], None
        while self.heap:
            k, u = heapq.heappop(self.heap)
            if self.live.get(u) != k:
                continue
            if ok(u):
                del self.live[u]
                found = u
                break
            skipped.append((k, u))
        for item in skipped:
            heapq.heappush(self.heap, item)
        return found

    def popleft(self):
        u = self.pop_if()
        if u is None:
            raise IndexError("pop from an empty frontier")
        return u


class Spider:
    accept_types = HTML_TYPES  # subclasses (research.Acquisition) set their own before __init__

    def __init__(self, cfg, data_dir=DATA_DIR, resume_state=None, live=None, seeds=None):
        self.cfg = cfg
        self.start = safety.normalize(cfg.start_url)
        self.host = urlsplit(self.start).hostname
        extra = [safety.normalize(u) for u in (cfg.seeds or [])]
        self.scope_hosts = {self.host} | {urlsplit(u).hostname for u in extra}
        self.ports = {80, 443} | {urlsplit(u).port or 0 for u in [self.start, *extra]}
        self.ip_blocked = safety.ip_blocked   # tests swap this to reach a loopback test server
        self.site_dir = Path(data_dir) / site_key(self.host)
        for d in ("raw", "extracted", "manifests", "state", "logs", "exports", "records", "warc"):
            (self.site_dir / d).mkdir(parents=True, exist_ok=True)
        if "accept_types" not in self.__dict__:
            self.accept_types = docs.types_for(cfg.types)
        self.live = sys.stdout.isatty() if live is None else live
        self.lock = threading.RLock()
        self.robots, self.robots_delay, self.robots_status = {}, {}, {}
        self.req_times = deque()
        self.stop_reason = None
        self.paused = False
        self._last_render = self._last_save = 0.0
        self.prior = self._load_hashes()
        self.pool = net.Pool()
        self.h2_off, self.auth, self.cookies, self._site_cfgs = set(), {}, {}, {}
        self.remote = None
        self._index = None
        self._schemas = {}

        s = resume_state or {}
        self.crawl_id = s.get("crawl_id") or \
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ-") + site_key(self.host)
        self.started_at = s.get("started_at", now_iso())
        self.elapsed_before = s.get("elapsed", 0.0)
        self.pages = s.get("pages", {})
        self.queue = Frontier(self._score, s.get("queue", []))
        self.edges = s.get("edges", [])
        self._edge_set = {tuple(e) for e in self.edges}
        self.matches = s.get("matches", [])
        self.events = deque(s.get("events", []), maxlen=100)
        self.errors = deque(s.get("errors", []), maxlen=50)
        self.blocked = deque(s.get("blocked", []), maxlen=50)
        self.stats = s.get("stats") or dict.fromkeys(
            ("visited", "saved", "failed", "blocked", "skipped", "links", "external", "duplicates",
             "requests", "bytes", "bytes_written", "new", "changed", "unchanged", "gone"), 0)
        for k in NEW_STATS:
            self.stats.setdefault(k, 0)
        self.hosts = s.get("hosts", {})
        for h in self.hosts.values():
            h["next"], h["active"] = 0.0, 0  # monotonic times and in-flight counts do not survive a restart
        self.templates = Counter(s.get("templates", {}))
        self.sitemaps_done = set(s.get("sitemaps_done", []))
        self.simhashes = [(int(r["simhash"], 16), u) for u, r in self.pages.items() if r.get("simhash")]
        self.current, self.inflight, self.last_http = None, {}, s.get("last_http")
        for url, rec in self.pages.items():  # anything in flight when the last run died goes back on the queue
            if rec["state"] == "active":
                rec["state"] = "queued"
                if url not in self.queue:
                    self.queue.appendleft(url)
        if not resume_state:
            for u in seeds or [self.start, *extra]:
                if u not in self.pages:
                    self._add(u, 0, None)
        self.state_path = self.site_dir / "state" / f"{self.crawl_id}.json"
        self.control_path = self.site_dir / "state" / f"{self.crawl_id}.control"
        self.warc = warc.Writer(self.site_dir / "warc" / f"{self.crawl_id}.warc.gz",
                                {"software": f"Research Spider {VERSION}", "format": "WARC File Format 1.1",
                                 "crawl": self.crawl_id, "robots": "obey"}) if cfg.warc else None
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
        with self.lock, open(self.site_dir / rel, "a") as f:
            f.write(json.dumps(obj) + "\n")

    def _write_new(self, path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with open(path, "xb") as f:  # "x": a historical snapshot is never overwritten
                f.write(data)
        except FileExistsError:
            if path.read_bytes() != data:  # raw names carry the content hash: same name, same bytes
                raise
            return
        self.stats["bytes_written"] += len(data)

    # ---------- events ----------
    LEVELS = {"ERROR": "error", "FAILED": "error", "BLOCKED": "warning", "RETRY": "warning",
              "QUARANTINE": "warning", "TRAP": "warning"}

    def event(self, kind, url="", detail="", **extra):
        e = {"t": now_iso(), "kind": kind, "url": url, "detail": detail, "level": self.LEVELS.get(kind, "info"),
             "crawl": self.crawl_id, **({"host": urlsplit(url).hostname} if url.startswith("http") else {}), **extra}
        with self.lock:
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
        with self.lock:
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
                "inflight": [u for u, _ in self.inflight.values()], "started_at": self.started_at, "updated_at": now_iso(),
                "elapsed": round(self.elapsed(), 1), "stats": self.stats, "frontier": counts,
                "queue_size": len(self.queue), "queue": list(self.queue), "rate_per_min": len(self.req_times),
                "last_http": self.last_http,
                "max_depth_seen": max((r["depth"] for r in self.pages.values() if r["state"] != "queued"), default=0),
                "hosts": {h: {k: v for k, v in d.items() if k not in ("next", "active")} | {"active": d.get("active", 0)}
                          for h, d in self.hosts.items()},
                "templates": dict(self.templates.most_common(2000)), "sitemaps_done": sorted(self.sitemaps_done),
                "security": {
                    "robots": robots,
                    "scope": ", ".join(f"{h} (+www)" for h in sorted(self.scope_hosts)),
                    "ssrf": "on: public unicast IPs only; DNS pinned" + ("; render: check-then-connect" if self.cfg.render else ""),
                    "redirects": f"re-validated each hop (max {MAX_REDIRECTS})",
                    "response_limit": f"{self.cfg.max_response / 1e6:.1f} MB/page, {self.cfg.max_total / 1e6:.0f} MB/crawl",
                    "rate_limit": f"{crawl_delay:.1f}s per host{', adaptive' if self.cfg.adaptive else ''}, "
                                  f"backoff x2 to {self.cfg.max_backoff:.0f}s",
                },
                **self.extra_snapshot(),
                "storage": {"dir": str(self.site_dir), "written": self.stats["bytes_written"], "disk_free": disk.free},
                "events": list(self.events), "errors": list(self.errors), "blocked": list(self.blocked),
                "matches": self.matches, "pages": self.pages, "edges": self.edges,
            }

    def extra_snapshot(self):
        return {}

    def agent(self):
        return self.cfg.user_agent

    def save(self):
        with self.lock:
            atomic_write(self.state_path, json.dumps(self.snapshot()))
            self._last_save = time.monotonic()

    def tick(self):
        """Keep both views fresh: redraw the terminal and refresh the state file the web monitor reads."""
        now = time.monotonic()
        with self.lock:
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
        main = threading.current_thread() is threading.main_thread()
        end = time.monotonic() + seconds
        while True:
            if main:
                self.poll_control()
            if self.stop_reason:
                raise _StopNow
            left = end - time.monotonic()
            if left <= 0:
                return
            time.sleep(min(0.2, left))
            if main:
                self.tick()

    # ---------- per-site settings ----------
    def site(self, host):
        h = host[4:] if host.startswith("www.") else host
        if h not in self._site_cfgs:
            self._site_cfgs[h] = {} if hasattr(self, "adapter") else rules.site_config(h)
        return self._site_cfgs[h]

    def _accepts(self, host):
        types = self.site(host).get("types")
        return docs.types_for(types) if types else self.accept_types

    def _host(self, host):
        return self.hosts.setdefault(host, {"next": 0.0, "active": 0, "requests": 0, "errors": 0, "bytes": 0,
                                            "latency": None, "penalty": 1.0, "status": {}, "delay": self.cfg.delay})

    def host_delay(self, host):
        h, site = self._host(host), self.site(host)
        base = max(self.cfg.delay, site.get("delay", 0), self.robots_delay.get(host, 0))
        if self.cfg.adaptive and h["latency"]:
            base = max(base, min(h["latency"], self.cfg.max_backoff))
        d = min(self.cfg.max_backoff, base * h["penalty"]) if h["penalty"] > 1 else base
        h["delay"] = round(d, 3)
        return d

    def _observe(self, host, status, latency):
        with self.lock:
            h = self._host(host)
            h["requests"] += 1
            h["status"][str(status)] = h["status"].get(str(status), 0) + 1
            if latency is not None:
                h["latency"] = latency if h["latency"] is None else 0.7 * h["latency"] + 0.3 * latency
            if status in (429, 503) and self.cfg.adaptive:
                h["penalty"] = min(64.0, h["penalty"] * 2)
            elif status and status < 400:
                h["penalty"] = max(1.0, h["penalty"] * 0.9)
            if status is None or status >= 500 or status == 429:
                h["errors"] += 1

    def render_for(self, host):
        return self.cfg.render or bool(self.site(host).get("render"))

    # ---------- frontier ----------
    def _score(self, url):
        rec = self.pages.get(url, {})
        path = urlsplit(url).path
        prefer = [*self.cfg.prefer, *self.site(urlsplit(url).hostname or "").get("prefer", [])] if url.startswith("http") else []
        return rec.get("depth", 0) * 10 - (5 if any(re.search(rx, path) for rx in prefer) else 0) - rec.get("boost", 0)

    def _add(self, url, depth, source, **extra):
        self.pages[url] = {"depth": depth, "source": source, "state": "queued", **extra}
        self.queue.append(url)

    def _finish(self, url, state, **info):
        rec = self.pages[url]
        rec.update(state=state, **info)
        if state in ("failed", "blocked", "skipped"):
            self.stats[state] += 1

    def in_scope(self, host):
        return any(same_site(host, h) for h in self.scope_hosts)

    def excluded(self, url):
        p = urlsplit(url)
        target = p.path + (f"?{p.query}" if p.query else "")
        site = self.site(p.hostname)
        inc = [*self.cfg.include, *site.get("include", [])]
        exc = [*self.cfg.exclude, *site.get("exclude", [])]
        if any(re.search(rx, target) for rx in exc):
            return "excluded-by-pattern"
        if inc and not any(re.search(rx, target) for rx in inc):
            return "not-included"
        return None

    def trap(self, url):
        p = urlsplit(url)
        segs = [s for s in p.path.split("/") if s]
        if len(url) > self.cfg.max_url_length:
            return "trap:url-length"
        if len(segs) > 25:
            return "trap:path-depth"
        if segs and Counter(segs).most_common(1)[0][1] >= 3:
            return "trap:repeated-segment"
        if self.templates[template(url)] >= self.cfg.trap_pattern_cap:
            return "trap:pattern-cap"
        return None

    def _kind_accepted(self, path, host):
        ext = path.rsplit(".", 1)[-1].lower() if "." in path.rsplit("/", 1)[-1] else ""
        kind = docs.EXT_KIND.get(ext)
        if not kind:
            return False
        accepted = {docs.TYPES[ct][0] for ct in self._accepts(host) if ct in docs.TYPES}
        return kind in accepted

    def discover(self, href, page_url, depth, base):
        self.stats["links"] += 1
        try:
            url = safety.normalize(href, base, strip_tracking=self.cfg.strip_tracking)
        except safety.Blocked as b:
            scheme = b.reason.split(":", 1)[-1]
            if scheme not in safety.QUIET_SCHEMES and scheme != "none":
                self.stats["blocked"] += 1
                self.event("BLOCKED", b.url, f"reason={b.reason} (link on {page_url})")
            return
        parts = urlsplit(url)
        if not self.in_scope(parts.hostname):
            self.stats["external"] += 1
            return
        if (page_url, url) not in self._edge_set and url != page_url:
            self._edge_set.add((page_url, url))
            self.edges.append([page_url, url])
        if url in self.pages:
            self.stats["duplicates"] += 1
        elif depth + 1 > self.cfg.depth:
            return
        elif why := self.excluded(url):
            self.pages[url] = {"depth": depth + 1, "source": page_url, "state": "skipped", "reason": why}
            self.stats["skipped"] += 1
        elif BINARY_EXT.search(parts.path) and not self._kind_accepted(parts.path, parts.hostname):
            self.pages[url] = {"depth": depth + 1, "source": page_url, "state": "skipped",
                               "reason": "binary-extension"}
            self.stats["skipped"] += 1
        elif why := self.trap(url):
            self.pages[url] = {"depth": depth + 1, "source": page_url, "state": "skipped", "reason": why}
            self.stats["skipped"] += 1
            self.stats["traps"] += 1
            if self.stats["traps"] <= 20 or self.stats["traps"] % 100 == 0:
                self.event("TRAP", url, why)
        else:
            self.templates[template(url)] += 1
            self._add(url, depth + 1, page_url)

    # ---------- network ----------
    def wait_turn(self, host):
        with self.lock:
            h = self._host(host)
            t = max(time.monotonic(), h["next"])
            h["next"] = t + self.host_delay(host)
        wait_s = t - time.monotonic()
        if wait_s > 0:
            self.sleep(wait_s)

    def check_scope(self, url):
        p = urlsplit(url)
        if not self.in_scope(p.hostname):
            raise safety.Blocked("out-of-scope", url)
        if (p.port or {"http": 80, "https": 443}[p.scheme]) not in self.ports:
            raise safety.Blocked("port-not-allowed", url)

    def _limit(self, ctype, kind):
        if kind == "robots":
            return 512_000
        if kind == "sitemap":
            return SITEMAP_LIMIT
        dkind, default, _ = docs.TYPES.get(ctype, ("html", self.cfg.max_response, ""))
        site_max = self.site(self.host).get("max_bytes", {})
        if dkind in site_max:
            return int(site_max[dkind])
        return self.cfg.max_response if dkind == "html" else max(self.cfg.max_response, default)

    def _check(self, status, headers, url, kind):
        """Refuse a body before reading it (type, size, encoding). Only 200 bodies are read."""
        if status != 200:
            return
        ctype = headers.get("content-type", "").split(";")[0].strip().lower()
        if kind is None and ctype not in self._accepts(urlsplit(url).hostname):
            raise Skipped(f"content-type:{ctype or 'missing'}")
        if int(headers.get("content-length") or 0) > self._limit(ctype, kind):
            raise safety.Blocked("response-size-limit", url)
        enc = headers.get("content-encoding", "identity").lower()
        if enc not in ("identity", "gzip", "deflate"):
            raise Skipped(f"content-encoding:{enc}")

    def _count_bytes(self, n, host=None):
        with self.lock:
            self.stats["bytes"] += n
            if host:
                self._host(host)["bytes"] += n
            if self.stats["bytes"] > self.cfg.max_total:
                self.stop_reason = self.stop_reason or "limit: max total bytes"
                raise safety.Blocked("total-bytes-limit", "")

    def request_headers(self, host, kind, first_hop_extra):
        hdrs = {"User-Agent": self.agent(), "Accept-Encoding": "identity",
                "Accept": "text/plain" if kind == "robots" else "*/*" if kind == "sitemap"
                else ", ".join(sorted(self._accepts(host)))}
        if "@" in contact() and not hasattr(self, "adapter"):
            hdrs["From"] = contact()
        hdrs |= self.auth.get(host, {})
        if self.cookies.get(host):
            hdrs["Cookie"] = "; ".join(f"{k}={v}" for k, v in self.cookies[host].items())
        return hdrs | (first_hop_extra or {})

    def fetch(self, url, robots=False, kind=None, method="GET", data=None, headers=None, rid=None):
        """One request with manual redirects. Every hop is re-checked for scope and SSRF before connecting."""
        kind = "robots" if robots else kind
        rid = rid or secrets.token_hex(8)
        redirects = []
        for hop in range(MAX_REDIRECTS + 1):
            self.check_scope(url)
            p = urlsplit(url)
            port = p.port or (443 if p.scheme == "https" else 80)
            ip = safety.resolve(p.hostname, port, self.ip_blocked)
            self.wait_turn(p.hostname)
            hdrs = self.request_headers(p.hostname, kind, headers if hop == 0 else None)
            if data is not None:
                hdrs["Content-Type"] = "application/x-www-form-urlencoded"
            target = (p.path or "/") + (f"?{p.query}" if p.query else "")
            t0 = time.monotonic()
            status, rheaders, body, cookies = self._exchange(p, port, ip, method, target, hdrs, data, url, kind)
            latency = time.monotonic() - t0
            with self.lock:
                self.stats["requests"] += 1
                self.req_times.append(time.monotonic())
                self.last_http = status
            self._observe(p.hostname, status, latency)
            if cookies and p.hostname in self.auth or p.hostname in self.cookies:
                jar = self.cookies.setdefault(p.hostname, {})
                for c in cookies:
                    for k, m in SimpleCookie(c).items():
                        jar[k] = m.value
            if self.warc and kind is None:
                self.warc.exchange(url, method, hdrs, status, rheaders, body, request_id=rid)
            if status in REDIRECTS and rheaders.get("location"):
                nxt = safety.normalize(rheaders["location"], base=url, strip_tracking=self.cfg.strip_tracking)
                redirects.append(nxt)
                self.event("REDIRECT", url, f"{status} -> {nxt}", rid=rid)
                url = nxt
                if status in (301, 302, 303) and method == "POST":
                    method, data = "GET", None
                continue
            return {"url": url, "status": status, "headers": rheaders, "body": body, "redirects": redirects,
                    "request_id": rid, "latency": round(latency, 3)}
        raise safety.Blocked("too-many-redirects", url)

    def _exchange(self, p, port, ip, method, target, hdrs, data, url, kind):
        """Send one request; returns (status, headers, body or None, set-cookie values)."""
        host = p.hostname
        deadline = time.monotonic() + self.cfg.timeout * 4
        if self.cfg.http2 and p.scheme == "https" and host not in self.h2_off and method == "GET":
            try:
                ctype = {}

                def check(st, h):
                    ctype["v"] = h.get("content-type", "").split(";")[0].strip().lower()
                    self._check(st, h, url, kind)
                status, rh, body = net.h2_get(host, port, ip, target, hdrs, self.cfg.timeout, check,
                                              SITEMAP_LIMIT if kind == "sitemap" else self.cfg.max_total,
                                              lambda n: self._count_bytes(n, host), deadline)
                if status == 200 and len(body) > self._limit(ctype.get("v", ""), kind):
                    raise safety.Blocked("response-size-limit", url)
                return status, rh, self._decompress(body, rh, url, kind) if status == 200 else None, \
                    [v for k, v in rh.items() if k == "set-cookie"]
            except net.H2Unavailable:
                self.h2_off.add(host)
            except OverflowError:
                raise safety.Blocked("response-size-limit", url) from None
        for attempt in (0, 1):
            conn, key = self.pool.get(p.scheme, host, port, ip, self.cfg.timeout)
            reused = conn.sock is not None
            try:
                conn.request(method, target, body=urlencode(data) if data is not None else None, headers=hdrs)
                sock = conn.sock  # http.client drops conn.sock for close-delimited responses
                resp = conn.getresponse()
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError,
                    http.client.CannotSendRequest, http.client.BadStatusLine):
                self.pool.drop(key)
                if reused and attempt == 0:
                    continue  # the server closed an idle keep-alive connection: one fresh retry
                raise
            except BaseException:
                self.pool.drop(key)
                raise
            break
        try:
            raw = resp.getheaders()
            headers = {k.lower(): v for k, v in raw}
            cookies = [v for k, v in raw if k.lower() == "set-cookie"]
            body = None
            if resp.status == 200:
                self._check(resp.status, headers, url, kind)
                body = self._read(resp, url, headers, kind, sock)
            if resp.status != 200 or resp.will_close:
                self.pool.drop(key)  # unread bodies (redirects, errors) are not drained: close instead
            return resp.status, headers, body, cookies
        except BaseException:
            self.pool.drop(key)
            raise

    def _read(self, resp, url, headers, kind, sock):
        ctype = headers.get("content-type", "").split(";")[0].strip().lower()
        limit = self._limit(ctype, kind)
        host = urlsplit(url).hostname
        deadline = time.monotonic() + self.cfg.timeout * 4
        body = bytearray()
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("response took too long")
            if sock is not None:
                sock.settimeout(min(self.cfg.timeout, left))  # a slow drip cannot outlive the deadline
            chunk = resp.read1(65536)
            if not chunk:
                break
            body += chunk
            try:
                self._count_bytes(len(chunk), host)
            except safety.Blocked:
                raise safety.Blocked("total-bytes-limit", url) from None
            if len(body) > limit:
                raise safety.Blocked("response-size-limit", url)
        return self._decompress(bytes(body), headers, url, kind)

    def _decompress(self, body, headers, url, kind):
        enc = headers.get("content-encoding", "identity").lower()
        if enc == "identity":
            return body
        limit = self._limit(headers.get("content-type", "").split(";")[0].strip().lower(), kind)
        d = zlib.decompressobj(zlib.MAX_WBITS | 32)  # we asked for identity; decompress defensively, same cap
        out = d.decompress(body, limit + 1)
        if len(out) > limit or d.unconsumed_tail:
            raise safety.Blocked("response-size-limit", url)
        return out

    def backoff(self, attempt, retry_after=None):
        return min(self.cfg.max_backoff, max(retry_after or 0, self.cfg.retry_delay * 2 ** attempt))

    def fetch_retry(self, url, robots=False, **kw):
        for attempt in range(self.cfg.retries + 1):
            try:
                r = self.fetch(url, robots, **kw)
            except (OSError, http.client.HTTPException) as e:
                self._observe(urlsplit(url).hostname, None, None)
                if attempt == self.cfg.retries:
                    raise
                wait_s, why = self.backoff(attempt), f"{type(e).__name__}: {e}"
            else:
                if r["status"] not in RETRYABLE or attempt == self.cfg.retries:
                    return r
                wait_s = self.backoff(attempt, parse_retry_after(r["headers"].get("retry-after")))
                why = f"HTTP {r['status']}"
            self.event("RETRY", url, f"{why}; attempt {attempt + 1}/{self.cfg.retries}, waiting {wait_s:.0f}s")
            host = urlsplit(url).hostname
            with self.lock:
                h = self._host(host)
                h["next"] = max(h["next"], time.monotonic() + wait_s)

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
            if self.cfg.sitemaps and not getattr(rp, "disallow_all", False):
                self.load_sitemaps(origin, rp)
        return self.robots[origin].can_fetch(self.cfg.user_agent, url)

    # ---------- sitemaps ----------
    def load_sitemaps(self, origin, rp):
        if origin in self.sitemaps_done or self.cfg.depth < 1:
            return
        self.sitemaps_done.add(origin)
        declared = rp.site_maps() or []
        todo = list(declared) or [origin + "/sitemap.xml"]
        seen, added = set(), 0
        while todo and len(seen) < MAX_SITEMAPS and added < MAX_SITEMAP_URLS:
            try:
                sm = safety.normalize(todo.pop(0))
            except safety.Blocked:
                continue
            if sm in seen or not self.in_scope(urlsplit(sm).hostname) or \
                    (sm not in declared and not rp.can_fetch(self.cfg.user_agent, sm)):
                continue
            seen.add(sm)
            try:
                r = self.fetch_retry(sm, kind="sitemap")
            except _StopNow:
                raise
            except (OSError, http.client.HTTPException, safety.Blocked, Skipped) as e:
                self.event("SITEMAP", sm, f"unreadable: {type(e).__name__}")
                continue
            if r["status"] != 200 or not r["body"]:
                if sm in declared:
                    self.event("SITEMAP", sm, f"HTTP {r['status']}")
                continue
            body = r["body"]
            if body[:2] == b"\x1f\x8b":
                try:
                    d = zlib.decompressobj(zlib.MAX_WBITS | 32)
                    body = d.decompress(body, SITEMAP_LIMIT)
                except zlib.error:
                    continue
            try:
                root = ET.fromstring(body)
            except ET.ParseError:
                self.event("SITEMAP", sm, "not XML")
                continue
            local = lambda e: e.tag.rsplit("}", 1)[-1]
            if local(root) == "sitemapindex":
                todo += [c.text.strip() for c in root.iter() if local(c) == "loc" and c.text]
                continue
            for u in root:
                if local(u) != "url" or added >= MAX_SITEMAP_URLS:
                    continue
                d = {local(c): (c.text or "").strip() for c in u}
                try:
                    loc = safety.normalize(d.get("loc", ""), strip_tracking=self.cfg.strip_tracking)
                except safety.Blocked:
                    continue
                if loc in self.pages or not self.in_scope(urlsplit(loc).hostname) or self.excluded(loc) or self.trap(loc):
                    continue
                try:
                    prio = float(d.get("priority") or 0.5)
                except ValueError:
                    prio = 0.5
                self._add(loc, 1, sm, boost=round(5 * prio, 2), lastmod=d.get("lastmod"), via="sitemap")
                self.templates[template(loc)] += 1
                added += 1
        self.stats["sitemap_urls"] += added
        if added or declared:
            self.event("SITEMAP", origin, f"{added} URL(s) from {len(seen)} sitemap(s)")

    # ---------- login (only for sites configured in sites/<host>.toml) ----------
    def prepare_auth(self, host):
        a = self.site(host).get("auth")
        if not a or host in self.auth or hasattr(self, "adapter"):
            return
        scheme = urlsplit(self.start).scheme
        if scheme != "https" and host not in ("127.0.0.1", "localhost"):
            raise rules.ConfigError(f"{host}: credentials are only sent over https")
        sec = rules.secret(a["secret"])
        if a["type"] == "basic":
            self.auth[host] = {"Authorization": "Basic " + base64.b64encode(f"{a.get('username', '')}:{sec}".encode()).decode()}
        elif a["type"] == "bearer":
            self.auth[host] = {"Authorization": f"Bearer {sec}"}
        elif a["type"] == "cookie":
            self.auth[host] = {}
            self.cookies[host] = {k: m.value for k, m in SimpleCookie(sec).items()}
        else:
            self.auth[host] = {}
            login = safety.normalize(a["login_url"])
            if not same_site(urlsplit(login).hostname, host):
                raise rules.ConfigError(f"{host}: login_url must be on the same site")
            fields_ = {a.get("user_field", "username"): a.get("username", ""), a.get("pass_field", "password"): sec,
                       **a.get("fields", {})}
            self.cookies.setdefault(host, {})
            r = self.fetch_retry(login, method="POST", data=fields_)
            self.event("LOGIN", login, f"HTTP {r['status']}; {len(self.cookies.get(host, {}))} session cookie(s)")

    # ---------- one page: before, during and after the fetch ----------
    def prepare(self, url):
        """Main thread, before dispatch: robots.txt and login. False = the page is finished (skipped)."""
        if not self.robots_allows(url):
            self._finish(url, "skipped", reason="robots.txt")
            self.event("SKIPPED", url, "disallowed by robots.txt")
            return False
        try:
            self.prepare_auth(urlsplit(url).hostname)
        except rules.ConfigError as e:
            self._finish(url, "failed", reason=str(e))
            self.event("FAILED", url, str(e))
            return False
        return True

    def conditional_headers(self, url):
        prev = self.prior.get(url) or {}
        if not self.cfg.conditional or not prev.get("hash") or hasattr(self, "adapter"):
            return {}
        h = {}
        if prev.get("etag"):
            h["If-None-Match"] = prev["etag"]
        if prev.get("last_modified"):
            h["If-Modified-Since"] = prev["last_modified"]
        return h

    def fetch_page(self, url):
        """Worker thread: the network part of one page."""
        host = urlsplit(url).hostname
        if self.render_for(host):
            import render as rd
            self.check_scope(url)
            p = urlsplit(url)
            safety.resolve(host, p.port or (443 if p.scheme == "https" else 80), self.ip_blocked)
            self.wait_turn(host)
            t0 = time.monotonic()
            r = rd.render(url, user_agent=self.agent(), timeout=self.cfg.timeout * 4, ip_blocked=self.ip_blocked,
                          extra_headers=self.auth.get(host))
            self._observe(host, r["status"], time.monotonic() - t0)
            with self.lock:
                self.stats["requests"] += 1
                self.req_times.append(time.monotonic())
                self.last_http = r["status"]
            self.check_scope(r["url"])
            self._count_bytes(len(r["body"]), host)
            for b in r["blocked"][:5]:
                self.event("BLOCKED", url, f"render subrequest refused: {b}")
            r |= {"redirects": [r["url"]] if r["url"] != url else [], "request_id": secrets.token_hex(8)}
            if self.warc:
                self.warc.exchange(r["url"], "GET", {"User-Agent": self.agent()}, r["status"], r["headers"], r["body"],
                                   request_id=r["request_id"])
            return r
        return self.fetch_retry(url, headers=self.conditional_headers(url))

    def crawl_one(self, url):
        """Sequential path (v2 API): prepare, fetch, process."""
        if not self.prepare(url):
            return
        f = Future()
        try:
            f.set_result(self.fetch_page(url))
        except _StopNow:
            raise
        except Exception as e:
            f.set_exception(e)
        self.process(url, f, now_iso())

    def process(self, url, fut, ts):
        """Main thread: turn a finished fetch into page state, files and new links."""
        rec = self.pages[url]
        try:
            r = fut.result()
        except _StopNow:
            raise
        except safety.Blocked as b:
            self._finish(url, "blocked", reason=b.reason)
            self.event("BLOCKED", b.url or url, f"reason={b.reason}")
            return self._manifest(url, ts, "blocked", reason=b.reason)
        except Skipped as s:
            self._finish(url, "skipped", reason=s.reason)
            self.event("SKIPPED", url, s.reason)
            return self._manifest(url, ts, "skipped", reason=s.reason)
        except (OSError, http.client.HTTPException) as e:
            self._finish(url, "failed", reason=f"{type(e).__name__}: {e}")
            self.event("FAILED", url, f"{type(e).__name__}: {e}")
            return self._manifest(url, ts, "failed", reason=str(e))
        except Exception as e:  # renderer and remote-worker errors
            self._finish(url, "failed", reason=f"{type(e).__name__}: {e}"[:300])
            self.event("FAILED", url, f"{type(e).__name__}: {e}"[:300])
            return self._manifest(url, ts, "failed", reason=str(e)[:300])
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
        if r["status"] == 304 and self.prior.get(url, {}).get("hash"):
            return self.not_modified(url, rec, r, ts)
        if r["status"] != 200:
            self._finish(url, "failed", status=r["status"])
            change = None
            if r["status"] in (404, 410) and url in self.prior and self.prior[url].get("hash"):
                change = "GONE"
                self.stats["gone"] += 1
                self._append("state/hashes.jsonl", {"url": url, "hash": None, "t": ts, "crawl": self.crawl_id})
            self.event("FAILED", url, f"HTTP {r['status']}" + (" GONE" if change else ""), rid=r.get("request_id"))
            return self._manifest(url, ts, "failed", status=r["status"], change=change, request_id=r.get("request_id"))
        self.save_page(url, rec, r, ts)

    def not_modified(self, url, rec, r, ts):
        prev = self.prior[url]
        self.stats["unchanged"] += 1
        self.stats["not_modified"] += 1
        self._append("state/hashes.jsonl", {**prev, "t": ts, "crawl": self.crawl_id, "not_modified": True})
        self._finish(url, "completed", status=304, hash=prev["hash"], change="UNCHANGED", not_modified=True)
        self.event("SAVED", url, "304 not modified UNCHANGED", rid=r.get("request_id"))
        self._manifest(url, ts, "completed", status=304, hash=prev["hash"], change="UNCHANGED",
                       request_id=r.get("request_id"))
        doc = self.site_dir / prev["doc"] if prev.get("doc") else None
        if doc and doc.exists():
            old = json.loads(doc.read_text())
            for href in old.get("links", []):
                self.discover(href, url, rec["depth"], old.get("final_url") or url)

    def save_page(self, url, rec, r, ts):
        body, headers = r["body"], r["headers"]
        ctype = headers.get("content-type", "").split(";")[0].strip().lower()
        kind, _, ext = docs.TYPES.get(ctype, ("html", 0, "html"))
        digest = hashlib.sha256(body).hexdigest()
        stamp = ts.replace(":", "").replace("-", "").replace("+0000", "Z")
        key = url_key(url)
        raw_rel = f"raw/{key}/{stamp}_{digest[:12]}.{ext}"
        self._write_new(self.site_dir / raw_rel, body)
        root = None
        if kind == "html":
            root = extract.parse(decode(body, headers.get("content-type", "")))
            ex = extract.extract("", root)
        else:
            try:
                ex = docs.parse(kind, body, headers.get("content-type", ""))
            except ValueError as e:
                ex = docs._record(kind, meta={"parse_error": str(e)[:300]})
                self.event("PARSE-ERR", url, str(e)[:200])
            ex |= {"headings": [], "canonical": None, "base": None, "main_text": ex["text"],
                   "simhash": f"{extract.simhash(ex['text']):016x}", "pii": extract.pii(ex["text"])}
        base = r["url"]
        if ex.get("base"):
            try:
                base = safety.normalize(ex["base"], r["url"])
            except safety.Blocked:
                pass
        canonical = None
        if ex.get("canonical"):
            try:
                canonical = safety.normalize(ex["canonical"], base, strip_tracking=self.cfg.strip_tracking)
            except safety.Blocked:
                pass
        prev = self.prior.get(url, {}).get("hash")
        change = "NEW" if not prev else ("UNCHANGED" if prev == digest else "CHANGED")
        self.stats[change.lower()] += 1
        # near-duplicates: same content under another URL; saved, but its links are not followed again
        sh, dup_of = int(ex["simhash"], 16), None
        if self.cfg.near_dup >= 0 and len(ex.get("main_text") or ex["text"]) >= 300 and not hasattr(self, "adapter"):
            dup_of = next((u for h, u in self.simhashes if u != url and extract.hamming(h, sh) <= self.cfg.near_dup), None)
            if dup_of:
                self.stats["near_duplicates"] += 1
            else:
                self.simhashes.append((sh, url))  # ponytail: linear scan; band the hash if crawls reach 1e5 pages
        canonical_dup = None
        if canonical and canonical != url and self.in_scope(urlsplit(canonical).hostname):
            other = self.pages.get(canonical)
            if other and other["state"] == "completed":
                canonical_dup = canonical
            elif not other:
                self.pages[canonical] = {"depth": rec["depth"], "source": url, "state": "canonical-alias", "via": url}
            elif other["state"] == "queued":
                self.queue.remove(canonical)
                other.update(state="canonical-alias", via=url)
        text, main = ex["text"], ex.get("main_text", "")
        if self.cfg.redact_pii:
            text, main = extract.redact(text), extract.redact(main)
        doc_rel = f"extracted/{key}/{stamp}_{r.get('request_id') or digest[:12]}.json"
        doc = {"url": url, "final_url": r["url"], "status": r["status"], "content_type": headers.get("content-type"),
               "kind": kind, "retrieved_at": ts, "request_id": r.get("request_id"), "sha256": digest, "size": len(body),
               "title": ex["title"], "headings": ex["headings"], "meta": ex["meta"], "canonical": canonical,
               "links": ex["links"], "text": text, "main_text": main, "structured": ex.get("structured", {}),
               "tables": ex.get("tables", []), "simhash": ex["simhash"], "pii": ex.get("pii", {}),
               "pii_redacted": self.cfg.redact_pii, "near_duplicate_of": dup_of or canonical_dup,
               "raw_file": raw_rel}
        self._write_new(self.site_dir / doc_rel, json.dumps(doc, indent=1).encode())
        self._append("state/hashes.jsonl", {"url": url, "hash": digest, "t": ts, "crawl": self.crawl_id,
                                            "etag": headers.get("etag"), "last_modified": headers.get("last-modified"),
                                            "doc": doc_rel})
        self.stats["saved"] += 1
        self._finish(url, "completed", status=r["status"], title=ex["title"], hash=digest, size=len(body),
                     change=change, kind=kind, simhash=ex["simhash"],
                     **({"near_duplicate_of": dup_of or canonical_dup} if dup_of or canonical_dup else {}))
        detail = f"{r['status']} {len(body) / 1024:.0f}KB {change}{' NEAR-DUP' if dup_of or canonical_dup else ''} " \
                 f"\"{ex['title'][:60]}\""
        self.event("SAVED", url, detail, rid=r.get("request_id"))
        if self.cfg.find:
            n = text.lower().count(self.cfg.find.lower()) + ex["title"].lower().count(self.cfg.find.lower())
            if n:
                self.matches.append({"url": url, "title": ex["title"], "count": n})
                self.event("MATCH", url, f"{n}x \"{self.cfg.find}\" in \"{ex['title'][:60]}\"")
        if root is not None and self.cfg.rules:
            self.apply_rules(url, root, r, ts)
        if self.cfg.index:
            self.index_doc(doc)
        self._manifest(url, ts, "completed", status=r["status"], content_type=headers.get("content-type"),
                       title=ex["title"], hash=digest, size=len(body), change=change, kind=kind,
                       request_id=r.get("request_id"))
        if not (dup_of or canonical_dup):
            for href in ex["links"]:
                self.discover(href, url, rec["depth"], base)

    def apply_rules(self, url, root, r, ts):
        site = self.site(urlsplit(url).hostname)
        if not site.get("rules"):
            return
        for rule, rec in rules.apply_rules(site["rules"], root, urlsplit(url).path):
            row = {"rule": rule["name"], "schema": rule.get("schema"), "url": url, "request_id": r.get("request_id"),
                   "retrieved_at": ts, "record": rec}
            why = []
            if rule.get("schema"):
                if rule["schema"] not in self._schemas:
                    self._schemas[rule["schema"]] = rules.load_schema(rule["schema"])
                why = rules.validate(rec, self._schemas[rule["schema"]])
            if why:
                self.stats["quarantined"] += 1
                self._append(f"records/{self.crawl_id}.quarantine.jsonl", row | {"reasons": why})
                self.event("QUARANTINE", url, f"{rule['name']}: {why[0]}")
            else:
                self.stats["records"] += 1
                self._append(f"records/{self.crawl_id}.jsonl", row)

    def index_doc(self, doc):
        try:
            import ops
            if self._index is None:
                self._index = ops.Index(self.site_dir.parent.parent / "index.db")
            self._index.add_page(self.crawl_id, self.site_dir.name, doc)
        except Exception as e:  # the index is a convenience; a failure never costs a page
            self.event("ERROR", doc["url"], f"search index: {type(e).__name__}: {e}"[:200])
            self.cfg.index = False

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

    def _ready(self, url):
        host = urlsplit(url).hostname
        h = self._host(host)
        cap = max(1, min(8, self.site(host).get("concurrency", self.cfg.per_host)))
        return h["active"] < cap

    def _submit(self, pool, url):
        if self.remote is not None and self.remote.waiting() and not self.render_for(urlsplit(url).hostname):
            return self.remote.submit(self, url)
        return pool.submit(self.fetch_page, url)

    def run(self):
        self.status = "running"
        self._seg_start = time.monotonic()
        self.event("START", self.start, f"crawl {self.crawl_id} depth={self.cfg.depth} max_pages={self.cfg.max_pages} "
                                        f"workers={self.cfg.workers}")
        if self.cfg.coordinator and self.remote is None:
            import remote
            self.remote = remote.Coordinator(self.cfg.coordinator,  # swarm: loopback and a preset token
                                             host=os.environ.get("SPIDER_COORDINATOR_HOST", "0.0.0.0"),
                                             token=os.environ.get("SPIDER_WORKER_TOKEN") or None)
            self.event("REMOTE", "", f"coordinator on :{self.cfg.coordinator}; token {self.remote.token}")
        pool = ThreadPoolExecutor(max_workers=max(1, self.cfg.workers), thread_name_prefix="fetch")
        inflight, abort = self.inflight, False
        try:
            while not self.stop_reason:
                with self.lock:
                    self.stop_reason = self.limit_hit()
                    if self.stop_reason:
                        break
                    self.poll_control()
                    while not self.paused and not self.stop_reason and len(inflight) < max(1, self.cfg.workers) and \
                            self.stats["visited"] + len(inflight) < self.cfg.max_pages:
                        url = self.queue.pop_if(self._ready)
                        if url is None:
                            break
                        self.pages[url]["state"] = "active"
                        self.current = url
                        try:
                            ok = self.prepare(url)
                        except _StopNow:
                            self.pages[url]["state"] = "queued"
                            self.queue.appendleft(url)
                            break
                        if not ok:
                            continue
                        self._host(urlsplit(url).hostname)["active"] += 1
                        inflight[self._submit(pool, url)] = (url, now_iso())
                if not inflight:
                    if not self.queue or self.stop_reason:
                        break
                    if self.stats["visited"] >= self.cfg.max_pages:
                        continue
                    self.sleep(0.5 if self.paused else 0.05)
                    continue
                done, _ = wait(list(inflight), timeout=0.2, return_when=FIRST_COMPLETED)
                self._collect(done)
                self.tick()
            self._drain()
            self.status = ("completed" if not self.queue and not self.stop_reason else
                           "limit-reached" if (self.stop_reason or "").startswith("limit") else "stopped")
        except _StopNow:
            self._drain()
            self.status = "stopped"
        except BaseException as e:
            abort = True
            self.status = "stopped" if isinstance(e, KeyboardInterrupt) else "failed"
            self.stop_reason = self.stop_reason or ("interrupted" if isinstance(e, KeyboardInterrupt) else repr(e))
            with self.lock:
                for url, _ in list(inflight.values()):
                    if self.pages.get(url, {}).get("state") == "active":
                        self.pages[url]["state"] = "queued"
                        self.queue.appendleft(url)
                inflight.clear()
                if self.current and self.pages.get(self.current, {}).get("state") == "active":
                    self.pages[self.current]["state"] = "queued"
                    self.queue.appendleft(self.current)
            if not isinstance(e, KeyboardInterrupt):
                raise
        finally:
            pool.shutdown(wait=not abort, cancel_futures=True)
            self.pool.close_all()
            if self.remote is not None:
                self.remote.close()
            if self._index is not None:
                self._index.close()
                self._index = None
            self.current = None
            self.event("END", self.start, f"{self.status}{': ' + self.stop_reason if self.stop_reason else ''}")
            self.save()
        return self.status

    def _collect(self, done):
        for f in done:
            url, ts = self.inflight.pop(f)
            with self.lock:
                self._host(urlsplit(url).hostname)["active"] -= 1
                self.current = url
                try:
                    self.process(url, f, ts)
                except _StopNow:
                    self.pages[url]["state"] = "queued"
                    self.queue.appendleft(url)
                self.current = None
            self.save()

    def _drain(self):
        """After a stop: finish what is in flight (bounded by the fetch deadline), requeue what never ran."""
        while self.inflight:
            done, _ = wait(list(self.inflight), timeout=self.cfg.timeout * 5, return_when=FIRST_COMPLETED)
            if not done:
                break
            self._collect(done)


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
    lines = ["",
             f"STATUS: {s['status'].upper()}{'  (' + s['stop_reason'] + ')' if s['stop_reason'] else ''}"
             f"   HOST: ARCH   MODE: SAFE CRAWL   CRAWL: {s['crawl_id']}",
             f"TARGET: {s['target']}   depth<={s['config']['depth']}   elapsed {s['elapsed']:.0f}s   "
             f"workers {s['config'].get('workers', 1)}   in flight {len(s.get('inflight', []))}",
             f"CURRENT: {s['current'] or (s.get('inflight') or ['-'])[0]}",
             "",
             f"visited {st['visited']}  saved {st['saved']}  failed {st['failed']}  blocked {st['blocked']}  "
             f"skipped {st['skipped']}  links {st['links']}  queue {s['queue_size']}",
             f"rate {s['rate_per_min']}/min  last HTTP {s['last_http'] or '-'}  downloaded {human(st['bytes'])}  "
             f"written {human(s['storage']['written'])}  new {st['new']} changed {st['changed']} "
             f"unchanged {st['unchanged']} gone {st['gone']}",
             f"304 {st.get('not_modified', 0)}  near-dup {st.get('near_duplicates', 0)}  traps {st.get('traps', 0)}  "
             f"sitemap URLs {st.get('sitemap_urls', 0)}  records {st.get('records', 0)} "
             f"(quarantined {st.get('quarantined', 0)})",
             "", "SECURITY"]
    lines += [f"  ✓ {k:<15}{v}" for k, v in
              (("robots.txt", sec["robots"]), ("domain scope", sec["scope"]), ("SSRF protection", sec["ssrf"]),
               ("redirects", sec["redirects"]), ("response limit", sec["response_limit"]),
               ("rate limit", sec["rate_limit"]))]
    for b in s["blocked"][-3:]:
        lines.append(f"  ✗ BLOCKED  {b['detail']}  URL: {b['url']}")
    if s.get("hosts"):
        lines += ["", "HOSTS"]
        for h, d in sorted(s["hosts"].items(), key=lambda x: -x[1].get("requests", 0))[:5]:
            lat = f"{d['latency']:.2f}s" if d.get("latency") else "-"
            lines.append(f"  {h:<32} req {d.get('requests', 0):>5}  err {d.get('errors', 0):>3}  latency {lat}  "
                         f"delay {d.get('delay', 0):.1f}s  active {d.get('active', 0)}")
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
    return logo(color=bool(size), width=width) + "\n" + "\n".join(line[:width] for line in lines)


def summary(s):
    st = s["stats"]
    out = ["", "=" * 60, f"CRAWL {s['crawl_id']}  {s['status'].upper()}"
           f"{'  (' + s['stop_reason'] + ')' if s['stop_reason'] else ''}",
           f"target {s['target']}  elapsed {s['elapsed']:.0f}s  requests {st['requests']}",
           f"visited {st['visited']}  saved {st['saved']}  failed {st['failed']}  blocked {st['blocked']}  "
           f"skipped {st['skipped']}  queue left {s['queue_size']}",
           f"links {st['links']} (external {st['external']}, duplicates {st['duplicates']})  "
           f"downloaded {human(st['bytes'])}",
           f"changes: NEW {st['new']}  CHANGED {st['changed']}  UNCHANGED {st['unchanged']}  GONE {st['gone']}"
           f"  (304: {st.get('not_modified', 0)})",
           f"near-duplicates {st.get('near_duplicates', 0)}  traps {st.get('traps', 0)}  "
           f"records {st.get('records', 0)}  quarantined {st.get('quarantined', 0)}",
           f"data: {s['storage']['dir']}"]
    if s["config"]["find"]:
        out.append(f"\nMATCHES for \"{s['config']['find']}\": {len(s['matches'])} page(s)")
        out.append(f"  {'MATCH':5} {'COUNT':>5}  URL  TITLE")
        out += [f"  MATCH {m['count']:>5}  {m['url']}  {m['title']}" for m in s["matches"]]
    if s["status"] != "completed":
        more = "  --pages N / --minutes M / --mb MB" if s["status"] == "limit-reached" else ""
        out.append(f"\nresume with: spider resume {s['crawl_id']}{more}")
    return "\n".join(out)


EXPORT_FIELDS = ["url", "timestamp", "state", "status", "content_type", "title", "hash", "size", "depth",
                 "source_url", "change", "reason"]
EXPORT_FORMATS = ["json", "jsonl", "csv", "graph", "warc", "parquet"]


def _rows(site, crawl_id):
    mpath = site / "manifests" / f"{crawl_id}.jsonl"
    return [json.loads(line) for line in mpath.read_text().splitlines() if line.strip()] if mpath.exists() else []


def export(crawl_id, fmt, data_dir=DATA_DIR):
    state_path = find_state(crawl_id, data_dir)
    site = state_path.parent.parent
    suffix = {"graph": "graph.json", "warc": "warc.gz"}.get(fmt, fmt)
    out = site / "exports" / f"{crawl_id}.{suffix}"
    out.parent.mkdir(exist_ok=True)
    if fmt == "graph":
        s = json.loads(state_path.read_text())
        nodes = [{"url": u, "state": r["state"], "depth": r["depth"], "title": r.get("title")}
                 for u, r in s["pages"].items()]
        atomic_write(out, json.dumps({"crawl_id": crawl_id, "root": s["target"], "nodes": nodes,
                                      "edges": [{"source": a, "target": b} for a, b in s["edges"]]}, indent=1))
        return out
    if fmt == "warc":
        live = site / "warc" / f"{crawl_id}.warc.gz"
        if live.exists():
            shutil.copyfile(live, out)
            return out
        w = warc.Writer(out, {"software": f"Research Spider {VERSION}", "crawl": crawl_id,
                              "note": "rebuilt from raw snapshots; response headers reduced to content-type"})
        for r in _rows(site, crawl_id):
            if r.get("state") == "completed" and r.get("hash"):
                for raw in (site / "raw" / url_key(r["url"])).glob(f"*_{r['hash'][:12]}.*"):
                    w.exchange(r["url"], "GET", {}, 200, {"content-type": r.get("content_type") or "text/html"},
                               raw.read_bytes(), date=r["timestamp"])
                    break
        return out
    rows = [{k: r.get(k) for k in EXPORT_FIELDS} for r in _rows(site, crawl_id)]
    if fmt == "parquet":
        return write_parquet(rows, out, extra=_texts(site, crawl_id))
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


def _texts(site, crawl_id):
    """url -> {main_text, simhash, kind} from this crawl's extracted records."""
    out = {}
    hashes = site / "state" / "hashes.jsonl"
    if hashes.exists():
        for line in hashes.read_text().splitlines():
            try:
                h = json.loads(line)
            except ValueError:
                continue
            if h.get("crawl") == crawl_id and h.get("doc") and (site / h["doc"]).exists():
                d = json.loads((site / h["doc"]).read_text())
                out[h["url"]] = {"main_text": d.get("main_text"), "simhash": d.get("simhash"), "kind": d.get("kind")}
    return out


def write_parquet(rows, out, extra=None):
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        raise SystemExit("parquet export needs pyarrow (pip install pyarrow)") from None
    extra = extra or {}
    rows = [r | extra.get(r.get("url"), {}) for r in rows]
    cols = sorted({k for r in rows for k in r}) or EXPORT_FIELDS
    table = pa.table({c: [None if r.get(c) is None else (json.dumps(r[c]) if isinstance(r.get(c), (dict, list))
                                                          else r[c]) for r in rows] for c in cols})
    pq.write_table(table, out)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="Research Spider: polite research crawler (legacy CLI; see `spider`)")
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
    ap.add_argument("--format", choices=EXPORT_FORMATS, default="json")
    ap.add_argument("--monitor", action="store_true", help="also serve the web monitor (see monitor.py)")
    ap.add_argument("--plain", action="store_true", help="log lines instead of the live terminal view")
    a = ap.parse_args(argv)

    if a.export:
        print(export(a.export, a.format))
        return 0
    if a.resume:
        spider_, state = resume_spider(a.resume, depth=a.depth, max_pages=a.max_pages, max_runtime=a.max_runtime,
                                       live=False if a.plain else None)
    elif a.url:
        state = None
        cfg = Config(start_url=a.url, depth=d.depth if a.depth is None else a.depth,
                     max_pages=a.max_pages or d.max_pages, delay=max(0.2, a.delay),
                     max_response=int(a.max_response_mb * 1e6), max_total=int(a.max_total_mb * 1e6),
                     max_runtime=a.max_runtime or d.max_runtime, retries=a.retries, retry_delay=a.retry_delay, find=a.find)
        try:
            spider_ = Spider(cfg, live=False if a.plain else None)
        except safety.Blocked as b:
            raise SystemExit(f"BLOCKED start URL\nReason: {b.reason}\nURL: {b.url}") from None
    else:
        ap.error("give a start URL, --resume or --export")
    run_cli(spider_, a.monitor, resumed=bool(state))
    keep_serving(a.monitor)
    return 0


def resume_spider(crawl_id, depth=None, max_pages=None, max_runtime=None, live=None, data_dir=DATA_DIR,
                  max_total=None):
    state = json.loads(find_state(crawl_id, data_dir).read_text())
    if "research" in state:
        raise SystemExit(f"{crawl_id} is a research acquisition; use: spider resume {crawl_id}")
    if state["status"] == "completed":
        raise SystemExit(f"{crawl_id} already completed; start a new crawl to re-check pages for changes")
    if state["status"] in ("running", "paused") and state.get("pid") != os.getpid() and pid_alive(state["pid"]):
        raise SystemExit(f"{crawl_id} is still running (pid {state['pid']})")
    cfg = Config(**{f.name: state["config"][f.name] for f in fields(Config) if f.name in state["config"]})
    for name, v in (("depth", depth), ("max_pages", max_pages), ("max_runtime", max_runtime),
                    ("max_total", max_total)):
        if v is not None:  # raising a limit is how a limit-reached crawl continues
            setattr(cfg, name, v)
    return Spider(cfg, data_dir=data_dir, resume_state=state, live=live), state


def run_cli(spider, with_monitor, resumed=False):
    """Banner, optional web monitor, Ctrl+C / SIGTERM handling, run, final summary. Shared with research.py."""
    print(logo(color=sys.stdout.isatty()), "\n", f"\nRESEARCH SPIDER v{VERSION}\nSTATUS: READY\nHOST: ARCH\nMODE: SAFE CRAWL\n"
          f"CRAWL: {spider.crawl_id}{'  (resumed)' if resumed else ''}", sep="")
    if with_monitor:
        import monitor
        monitor.start_background()
    if spider.live:
        time.sleep(1.5)

    def first_stop(signum, _frame):
        spider.stop_reason = "interrupted (Ctrl+C)" if signum == signal.SIGINT else "terminated (SIGTERM)"
        signal.signal(signal.SIGINT, signal.default_int_handler)  # a second Ctrl+C aborts immediately
    signal.signal(signal.SIGINT, first_stop)
    signal.signal(signal.SIGTERM, first_stop)  # systemd stop / docker stop: finish in-flight pages, save, exit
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
