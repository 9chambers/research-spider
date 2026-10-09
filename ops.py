"""Operations: search index, recrawl scheduling, retention, encrypted backups, alerts, Prometheus metrics,
entity linking, lineage and API keys. Everything reads the files the crawler and research layer write;
nothing here changes raw evidence or a dataset.
"""
import difflib
import hashlib
import json
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import tarfile
import tempfile
import time
import tomllib
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import archive
import spider

ROOT = Path(__file__).resolve().parent
DATA = spider.DATA_DIR.parent  # data/  (spider/, research/, index.db, entities/, alerts.json, api_keys.json)


def research_dir():
    import research
    return research.RESEARCH_DIR


# ---------- full-text search (SQLite FTS5) ----------
class Index:
    def __init__(self, path=None):
        self.path = Path(path or DATA / "index.db")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS seen(key TEXT PRIMARY KEY);
            CREATE VIRTUAL TABLE IF NOT EXISTS fts USING fts5(
                title, body, url UNINDEXED, site UNINDEXED, source UNINDEXED, kind UNINDEXED,
                retrieved_at UNINDEXED, ref UNINDEXED, sha256 UNINDEXED, tokenize='porter unicode61');
        """)

    def _add(self, key, **row):
        if self.db.execute("SELECT 1 FROM seen WHERE key=?", (key,)).fetchone():
            return False
        self.db.execute("INSERT INTO seen VALUES (?)", (key,))
        self.db.execute("INSERT INTO fts(title, body, url, site, source, kind, retrieved_at, ref, sha256) "
                        "VALUES (:title, :body, :url, :site, :source, :kind, :retrieved_at, :ref, :sha256)", row)
        self.db.commit()
        return True

    def add_page(self, crawl_id, site, doc):
        return self._add(f"page|{doc['url']}|{doc['sha256']}", title=doc.get("title") or "",
                         body=doc.get("main_text") or doc.get("text") or "", url=doc["url"], site=site,
                         source=crawl_id, kind=doc.get("kind") or "html", retrieved_at=doc.get("retrieved_at"),
                         ref=doc.get("raw_file"), sha256=doc["sha256"])

    def add_event(self, dataset_id, e):
        names = [x.get("name") or "" for x in e.get("entities") or [] if isinstance(x, dict)]  # issuer, owners, filers
        body = " ".join([*(str(e.get(k) or "") for k in ("company", "form", "cik", "event_type", "filing_date",
                                                          "accepted_at")), *names])
        # one filing re-acquired into a second dataset (same id, same raw bytes) is indexed once
        return self._add(f"event|{e.get('event_id')}|{e.get('raw_sha256')}", title=f"{e.get('form')} {e.get('company')}",
                         body=body, url=e.get("source_url"), site=e.get("source") or "sec", source=dataset_id,
                         kind="event", retrieved_at=(e.get("times") or {}).get("retrieval_time"),
                         ref=e.get("event_id"), sha256=e.get("raw_sha256"))

    def search(self, q, site=None, kind=None, since=None, limit=20, offset=0):
        where, args = ["fts MATCH ?"], []
        for col, v in (("site", site), ("kind", kind)):
            if v:
                where.append(f"{col} = ?")
                args.append(v)
        if since:
            where.append("retrieved_at >= ?")
            args.append(since)
        sql = (f"SELECT title, url, site, source, kind, retrieved_at, ref, sha256, "
               f"snippet(fts, 1, '[', ']', '…', 14) AS snippet, bm25(fts) AS score FROM fts "
               f"WHERE {' AND '.join(where)} ORDER BY score LIMIT ? OFFSET ?")
        cols = ["title", "url", "site", "source", "kind", "retrieved_at", "ref", "sha256", "snippet", "score"]
        for query in (q, " ".join('"' + t.replace('"', '""') + '"' for t in q.split())):
            try:
                rows = self.db.execute(sql, [query, *args, int(limit), int(offset)]).fetchall()
                return [dict(zip(cols, r)) for r in rows]
            except sqlite3.OperationalError:
                continue  # FTS syntax error in the user's query: retry with every word quoted
        return []

    def count(self):
        return self.db.execute("SELECT count(*) FROM seen").fetchone()[0]

    def close(self):
        self.db.close()


def rebuild_index(data_dir=None, rdir=None):
    """Index every extracted page and dataset event not yet indexed. Returns counts."""
    data_dir, rdir = Path(data_dir or spider.DATA_DIR), Path(rdir or research_dir())
    idx, n_pages, n_events = Index(data_dir.parent / "index.db"), 0, 0
    try:
        for doc_path in sorted(data_dir.glob("*/extracted/*/*.json")):
            try:
                doc = json.loads(doc_path.read_text())
            except ValueError:
                continue
            crawl = _crawl_of(doc_path.parent.parent.parent, doc.get("url"), doc.get("retrieved_at"))
            n_pages += idx.add_page(crawl, doc_path.parent.parent.parent.name, doc)
        for ev in sorted(rdir.glob("datasets/*/events.jsonl")):
            for line in ev.read_text().splitlines():
                if line.strip():
                    n_events += idx.add_event(ev.parent.name, json.loads(line))
        return {"pages_added": n_pages, "events_added": n_events, "total": idx.count(), "path": str(idx.path)}
    finally:
        idx.close()


def _crawl_of(site_dir, url, ts):
    h = Path(site_dir) / "state" / "hashes.jsonl"
    if h.exists():
        for line in h.read_text().splitlines():
            if f'"{url}"' in line and (ts or "") in line:
                try:
                    return json.loads(line).get("crawl")
                except ValueError:
                    pass
    return None


# ---------- recrawl scheduling ----------
MIN_INTERVAL, MAX_INTERVAL, FIRST_INTERVAL = timedelta(hours=1), timedelta(days=30), timedelta(days=1)


def recrawl_plan(site_dir, now=None):
    """Per URL: interval halves after a change and doubles after an unchanged check (1 h .. 30 d).
    Returns rows sorted most overdue first; GONE pages are not rescheduled."""
    now = now or datetime.now(timezone.utc)
    hist = defaultdict(list)
    path = Path(site_dir) / "state" / "hashes.jsonl"
    if path.exists():
        for line in path.read_text().splitlines():
            try:
                r = json.loads(line)
                hist[r["url"]].append((datetime.fromisoformat(r["t"]), r.get("hash")))
            except (ValueError, KeyError):
                continue
    rows = []
    for url, h in hist.items():
        h.sort()
        if h[-1][1] is None:
            continue
        interval, changes = FIRST_INTERVAL, 0
        for (_, a), (_, b) in zip(h, h[1:]):
            if a != b:
                changes += 1
                interval = max(MIN_INTERVAL, interval / 2)
            else:
                interval = min(MAX_INTERVAL, interval * 2)
        due = h[-1][0] + interval
        rows.append({"url": url, "last_checked": h[-1][0].isoformat(), "interval_hours": round(interval.total_seconds() / 3600, 1),
                     "due": due.isoformat(), "overdue": due <= now, "checks": len(h), "changes": changes})
    return sorted(rows, key=lambda r: r["due"])


# ---------- retention ----------
RETENTION_FILE = ROOT / "retention.toml"
NEVER = ("research raw archive", "research datasets", "state", "manifests")  # never deleted by clean


def retention_policy(path=RETENTION_FILE):
    p = tomllib.loads(Path(path).read_text()) if Path(path).exists() else {}
    default = {"logs_days": 90, "exports_days": 30, "warc_days": 0, "extracted_days": 0, "raw_days": 0, "records_days": 0}
    default |= p.get("default", {})
    return {"default": default, "sites": p.get("sites", {}), "legal_hold": p.get("legal_hold", [])}


def clean_plan(data_dir=None, policy=None, now=None):
    """Files that retention would delete: [(path, reason, bytes)]. 0 days = keep forever. Anything matching a
    legal_hold entry (site name or crawl id) is kept. Research raw blobs, datasets, state and manifests are
    never candidates."""
    data_dir, policy = Path(data_dir or spider.DATA_DIR), policy or retention_policy()
    now = now or time.time()
    out = []
    for site in sorted(p for p in data_dir.iterdir() if p.is_dir()) if data_dir.exists() else []:
        rules_ = policy["default"] | policy["sites"].get(site.name, {})
        if any(h == site.name for h in policy["legal_hold"]):
            continue
        for sub in ("logs", "exports", "warc", "extracted", "raw", "records"):
            days = rules_.get(f"{sub}_days", 0)
            if not days:
                continue
            for f in (site / sub).rglob("*"):
                if not f.is_file() or any(h in f.name for h in policy["legal_hold"]):
                    continue
                age = (now - f.stat().st_mtime) / 86400
                if age > days:
                    out.append((f, f"{sub} older than {days}d ({age:.0f}d)", f.stat().st_size))
    return out


def clean(apply=False, **kw):
    plan = clean_plan(**kw)
    if apply:
        for f, _, _ in plan:
            if os.access(f, os.W_OK) or os.access(f.parent, os.W_OK):
                f.unlink(missing_ok=True)
    return plan


# ---------- encrypted backups ----------
def _passphrase(spec):
    import rules
    return rules.secret(spec or os.environ.get("SPIDER_BACKUP_SECRET", "keyring:spider/backup"))


def _gpg(args, passphrase, **kw):
    r, w = os.pipe()
    os.write(w, passphrase.encode() + b"\n")
    os.close(w)
    try:
        return subprocess.Popen(["gpg", "--batch", "--yes", "--quiet", "--pinentry-mode", "loopback",
                                 "--passphrase-fd", str(r), *args], pass_fds=(r,), **kw)
    finally:
        os.close(r)


def backup(dest, secret_spec=None, data=None):
    """data/ (spider crawls, research archive and datasets, index, entities) + sites/ + schemas/ + retention.toml
    -> <dest>/spider-backup-<UTC>.tar.gz.gpg (AES-256, passphrase from the keyring) and a .sha256 sidecar."""
    data = Path(data or DATA)
    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    out = dest / f"spider-backup-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.tar.gz.gpg"
    with open(out, "wb") as fout:
        p = _gpg(["--symmetric", "--cipher-algo", "AES256", "--compress-algo", "none"], _passphrase(secret_spec),
                 stdin=subprocess.PIPE, stdout=fout)
        files = 0
        with tarfile.open(fileobj=p.stdin, mode="w|gz") as tar:
            for src, arc in ((data, "data"), (ROOT / "sites", "sites"), (ROOT / "schemas", "schemas"),
                             (RETENTION_FILE, "retention.toml")):
                if src.exists():
                    tar.add(src, arcname=arc, filter=lambda ti: None if ti.name.endswith(("-wal", "-shm")) else ti)
                    files += 1
        p.stdin.close()
        if p.wait() != 0:
            out.unlink(missing_ok=True)
            raise RuntimeError("gpg encryption failed")
    sha = archive.sha256_file(out)
    out.with_suffix(out.suffix + ".sha256").write_text(f"{sha}  {out.name}\n")
    return out, sha


def restore_test(path, secret_spec=None, data=None):
    """Decrypt and unpack into a temp dir, then compare with the live data. Raw research blobs and dataset
    files must match exactly (they are immutable); other files are reported as changed-since-backup."""
    path, data = Path(path), Path(data or DATA)
    side = path.with_suffix(path.suffix + ".sha256")
    if side.exists() and side.read_text().split()[0] != archive.sha256_file(path):
        return {"ok": False, "error": "backup file does not match its .sha256 sidecar"}
    with tempfile.TemporaryDirectory(prefix="spider-restore-") as tmp:
        with open(path, "rb") as fin:
            p = _gpg(["--decrypt"], _passphrase(secret_spec), stdin=fin, stdout=subprocess.PIPE,
                     stderr=subprocess.DEVNULL)
            try:
                with tarfile.open(fileobj=p.stdout, mode="r|gz") as tar:
                    tar.extractall(tmp, filter="data")
            except (tarfile.TarError, EOFError, OSError) as e:
                p.kill()
                p.wait()
                return {"ok": False, "error": f"cannot unpack ({type(e).__name__}): wrong passphrase or damaged file"}
            if p.wait() != 0:
                return {"ok": False, "error": "gpg decryption failed (wrong passphrase?)"}
        restored = Path(tmp) / "data"
        res = {"files": 0, "same": 0, "changed_since": 0, "missing_live": 0, "immutable_mismatch": []}
        for f in restored.rglob("*"):
            if not f.is_file():
                continue
            res["files"] += 1
            live = data / f.relative_to(restored)
            if not live.exists():
                res["missing_live"] += 1
            elif archive.sha256_file(live) == archive.sha256_file(f):
                res["same"] += 1
            else:
                rel = str(f.relative_to(restored))
                if "/raw/blobs/" in f"/{rel}" or "/datasets/" in f"/{rel}":
                    res["immutable_mismatch"].append(rel)
                res["changed_since"] += 1
        res["ok"] = res["files"] > 0 and not res["immutable_mismatch"]
        return res


# ---------- alerts ----------
ALERT_STATE = DATA / "alerts.json"


def checks(data_dir=None, min_free_gb=5.0, stall_minutes=10):
    """Problems worth waking someone for: [(key, message)]."""
    data_dir = Path(data_dir or spider.DATA_DIR)
    out = []
    now = datetime.now(timezone.utc)
    for st in data_dir.glob("*/state/*.json"):
        try:
            s = json.loads(st.read_text())
        except (ValueError, OSError):
            continue
        cid = s.get("crawl_id")
        if s.get("status") in ("running", "paused", "ready"):
            if not spider.pid_alive(s.get("pid", 0)):
                out.append((f"dead:{cid}", f"crawl {cid} died while {s['status']}; resume: spider resume {cid}"))
                continue
            age = (now - datetime.fromisoformat(s["updated_at"])).total_seconds() / 60
            if s["status"] == "running" and age > stall_minutes:
                out.append((f"stalled:{cid}", f"crawl {cid} has not updated for {age:.0f} min"))
            recent = s.get("events", [])[-50:]
            errs = sum(e.get("kind") in ("FAILED", "ERROR", "RETRY") for e in recent)
            if len(recent) >= 20 and errs / len(recent) > 0.5:
                out.append((f"errors:{cid}", f"crawl {cid}: {errs} of the last {len(recent)} events are errors"))
    free = shutil.disk_usage(data_dir if data_dir.exists() else data_dir.parent).free / 1e9
    if free < min_free_gb:
        out.append(("disk", f"only {free:.1f} GB free on the data disk"))
    try:
        import research
        for did, probs in research.verify(deep=False).items():
            if probs:
                out.append((f"verify:{did}", f"dataset {did} failed verification: {probs[0]}"))
    except Exception as e:  # noqa: BLE001 - an unreadable research store is itself an alert
        out.append(("verify", f"research verify could not run: {type(e).__name__}: {e}"))
    return out


def notify(title, message):
    """Desktop (notify-send), email (msmtp to SPIDER_ALERT_EMAIL) and webhook (SPIDER_ALERT_WEBHOOK, JSON POST).
    Returns which channels delivered."""
    sent = []
    if shutil.which("notify-send"):
        if subprocess.run(["notify-send", "-a", "Research Spider", "-u", "critical", title, message],
                          capture_output=True, timeout=10).returncode == 0:
            sent.append("desktop")
    to = os.environ.get("SPIDER_ALERT_EMAIL")
    if to and shutil.which("msmtp"):
        mail = f"To: {to}\nSubject: [spider] {title}\nContent-Type: text/plain; charset=utf-8\n\n{message}\n"
        if subprocess.run(["msmtp", "-t"], input=mail, text=True, capture_output=True, timeout=30).returncode == 0:
            sent.append("email")
    hook = os.environ.get("SPIDER_ALERT_WEBHOOK")
    if hook and hook.startswith("https://"):
        req = urllib.request.Request(hook, json.dumps({"title": title, "text": message}).encode(),
                                     {"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=10).close()
            sent.append("webhook")
        except OSError:
            pass
    return sent


def watchdog(resend_hours=6, **kw):
    """Run checks() and alert on new problems (each problem at most once per resend_hours)."""
    state = json.loads(ALERT_STATE.read_text()) if ALERT_STATE.exists() else {}
    now, fired = time.time(), []
    for key, msg in checks(**kw):
        if now - state.get(key, 0) >= resend_hours * 3600:
            fired.append((key, msg, notify("Research Spider alert", msg)))
            state[key] = now
    ALERT_STATE.parent.mkdir(parents=True, exist_ok=True)
    spider.atomic_write(ALERT_STATE, json.dumps(state))
    return fired


# ---------- Prometheus metrics ----------
def _lbl(**kv):
    return "{" + ",".join(f'{k}="{str(v).replace(chr(92), chr(92) * 2).replace(chr(34), chr(92) + chr(34))}"'
                          for k, v in kv.items()) + "}"


def metrics(data_dir=None, rdir=None, recent=20):
    """Prometheus text exposition: running crawls plus the most recent finished ones (bounded cardinality)."""
    data_dir = Path(data_dir or spider.DATA_DIR)
    states = []
    for st in data_dir.glob("*/state/*.json"):
        if spider.CRAWL_ID_RE.match(st.stem):
            try:
                states.append(json.loads(st.read_text()))
            except (ValueError, OSError):
                continue
    states.sort(key=lambda s: s.get("updated_at", ""), reverse=True)
    keep = [s for s in states if s.get("status") in ("running", "paused")] + \
           [s for s in states if s.get("status") not in ("running", "paused")][:recent]
    m = defaultdict(list)
    for s in keep:
        c = s["crawl_id"]
        alive = s["status"] not in ("running", "paused") or spider.pid_alive(s.get("pid", 0))
        m["spider_crawl_info"].append((_lbl(crawl=c, site=s["site"], status=s["status"] if alive else "dead"), 1))
        m["spider_crawl_running"].append((_lbl(crawl=c), int(s["status"] == "running" and alive)))
        for k in ("requests", "bytes", "visited", "saved", "failed", "blocked", "skipped", "new", "changed",
                  "unchanged", "gone", "not_modified", "near_duplicates", "traps", "records", "quarantined"):
            m[f"spider_{k}_total"].append((_lbl(crawl=c), s["stats"].get(k, 0)))
        m["spider_queue_depth"].append((_lbl(crawl=c), s.get("queue_size", 0)))
        m["spider_requests_per_minute"].append((_lbl(crawl=c), s.get("rate_per_min", 0)))
        m["spider_elapsed_seconds"].append((_lbl(crawl=c), s.get("elapsed", 0)))
        for h, d in (s.get("hosts") or {}).items():
            m["spider_host_requests_total"].append((_lbl(crawl=c, host=h), d.get("requests", 0)))
            m["spider_host_errors_total"].append((_lbl(crawl=c, host=h), d.get("errors", 0)))
            m["spider_host_bytes_total"].append((_lbl(crawl=c, host=h), d.get("bytes", 0)))
            m["spider_host_delay_seconds"].append((_lbl(crawl=c, host=h), d.get("delay", 0)))
            if d.get("latency") is not None:
                m["spider_host_latency_seconds"].append((_lbl(crawl=c, host=h), round(d["latency"], 4)))
    try:
        import research
        mans = research.manifests(rdir or research.RESEARCH_DIR)
    except Exception:  # noqa: BLE001
        mans = []
    for man in mans:
        m["spider_dataset_records"].append((_lbl(dataset=man["dataset_id"], status=man["status"],
                                                 environment=man["environment"]), man["record_count"]))
        m["spider_dataset_quarantined"].append((_lbl(dataset=man["dataset_id"]), man["quarantine_count"]))
    du = shutil.disk_usage(data_dir if data_dir.exists() else data_dir.parent)
    m["spider_disk_free_bytes"].append(("", du.free))
    m["spider_up"].append(("", 1))
    lines = []
    for name, samples in sorted(m.items()):
        kind = "counter" if name.endswith("_total") else "gauge"
        lines += [f"# TYPE {name} {kind}"] + [f"{name}{lbl} {v}" for lbl, v in samples]
    return "\n".join(lines) + "\n"


# ---------- entity linking (company name / CIK -> CIK, ticker) ----------
ENTITY_DIR = DATA / "entities"
TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
_SUFFIX = re.compile(r"\b(INCORPORATED|INC|CORPORATION|CORP|COMPANY|CO|LIMITED|LTD|LLC|L\.?P|PLC|NV|SA|AG|HOLDINGS?|"
                     r"GROUP|TRUST|THE|DE|/[A-Z]{2}/?)\b\.?")


def norm_name(n):
    n = re.sub(r"[^A-Z0-9 ]", " ", _SUFFIX.sub(" ", (n or "").upper().replace("&", " AND ")))
    return re.sub(r"\s+", " ", n).strip()


def refresh_entities():
    """Download SEC company_tickers.json (needs SPIDER_SEC_USER_AGENT) into data/entities/."""
    from adapters import sec
    req = urllib.request.Request(TICKERS_URL, headers={"User-Agent": sec.user_agent(), "Accept-Encoding": "identity"})
    with urllib.request.urlopen(req, timeout=60) as r:  # urllib speaks HTTP/1.1 (SEC and Yahoo dislike h2 clients)
        body = r.read(50_000_000)
    rows = list(json.loads(body).values())
    ENTITY_DIR.mkdir(parents=True, exist_ok=True)
    spider.atomic_write(ENTITY_DIR / "company_tickers.json", json.dumps(
        {"source": TICKERS_URL, "retrieved_at": spider.now_iso(), "sha256": hashlib.sha256(body).hexdigest(),
         "companies": rows}))
    return len(rows)


class Linker:
    def __init__(self, path=None):
        path = Path(path or ENTITY_DIR / "company_tickers.json")
        if not path.exists():
            raise FileNotFoundError("no entity table; run: spider entities refresh")
        data = json.loads(path.read_text())
        self.source = {k: data[k] for k in ("source", "retrieved_at", "sha256")}
        self.by_cik, self.by_ticker, self.by_name = {}, {}, defaultdict(list)
        for c in data["companies"]:
            row = {"cik": f"{int(c['cik_str']):010d}", "ticker": c["ticker"], "name": c["title"]}
            self.by_cik.setdefault(row["cik"], row)
            self.by_ticker[c["ticker"].upper()] = row
            self.by_name[norm_name(c["title"])].append(row)
        self._names = list(self.by_name)

    def link(self, name=None, cik=None, ticker=None, cusip=None):
        if cik and (row := self.by_cik.get(f"{int(re.sub(r'\D', '', str(cik)) or 0):010d}")):
            return row | {"match": "cik", "score": 1.0, "cusip": cusip}
        if ticker and (row := self.by_ticker.get(str(ticker).upper())):
            return row | {"match": "ticker", "score": 1.0, "cusip": cusip}
        n = norm_name(name)
        if n and n in self.by_name:
            rows = self.by_name[n]
            return rows[0] | {"match": "exact-name", "score": 1.0, "ambiguous": len(rows) > 1, "cusip": cusip}
        if n:
            hit = difflib.get_close_matches(n, [x for x in self._names if x[:1] == n[:1]], n=1, cutoff=0.92)
            if hit:
                score = difflib.SequenceMatcher(None, n, hit[0]).ratio()
                return self.by_name[hit[0]][0] | {"match": "fuzzy-name", "score": round(score, 3), "cusip": cusip}
        return {"cik": None, "ticker": None, "name": None, "match": None, "score": 0.0, "cusip": cusip}


def link_dataset(dataset_id, rdir=None):
    """Write data/research/derived/<dataset>/entities.jsonl (the dataset itself is immutable)."""
    rdir = Path(rdir or research_dir())
    ev = rdir / "datasets" / dataset_id / "events.jsonl"
    if not ev.exists():
        raise FileNotFoundError(f"no dataset {dataset_id}")
    lk = Linker()
    out_dir = rdir / "derived" / dataset_id
    out_dir.mkdir(parents=True, exist_ok=True)
    rows, stats = [], defaultdict(int)
    for line in ev.read_text().splitlines():
        e = json.loads(line)
        hit = lk.link(name=e.get("company"), cik=e.get("cik"), cusip=e.get("cusip"))
        stats[hit["match"] or "unlinked"] += 1
        rows.append({"event_id": e["event_id"], "company": e.get("company"), "linked": hit})
    spider.atomic_write(out_dir / "entities.jsonl", "".join(json.dumps(r, sort_keys=True) + "\n" for r in rows))
    spider.atomic_write(out_dir / "entities.manifest.json", json.dumps(
        {"dataset_id": dataset_id, "entity_source": lk.source, "created_at": spider.now_iso(),
         "counts": dict(stats), "events_sha256": archive.sha256_file(ev)}, indent=1))
    return out_dir / "entities.jsonl", dict(stats)


# ---------- lineage ----------
def lineage(dataset_id, rdir=None, data_dir=None):
    """Graph of how a dataset was made: code + job -> retrievals -> raw blobs -> parsed -> dataset."""
    rdir, data_dir = Path(rdir or research_dir()), Path(data_dir or spider.DATA_DIR)
    mp = rdir / "datasets" / dataset_id / "manifest.json"
    if not mp.exists():
        raise FileNotFoundError(f"no dataset {dataset_id}")
    m = json.loads(mp.read_text())
    job = next(iter(data_dir.glob(f"*/state/{m['job_id']}.json")), None)
    js = json.loads(job.read_text()) if job else {}
    rets = [r for r in archive.load_retrievals(rdir).values() if r.get("job_id") == m["job_id"]]
    nodes = [{"id": "code", "type": "code", "label": f"spider {m.get('code', {}).get('spider_version', '?')} "
                                                    f"@ {m.get('code', {}).get('commit', 'unknown')[:10]}",
              "detail": m.get("code") or {"note": "manifest predates code stamping"}},
             {"id": "adapter", "type": "adapter", "label": f"{m['source']} parser {m['parser_version']} / schema {m['schema_version']}"},
             {"id": "job", "type": "job", "label": m["job_id"],
              "detail": {k: js.get(k) for k in ("status", "started_at", "elapsed")} | {"config": js.get("config")}},
             {"id": "retrievals", "type": "retrievals", "label": f"{len(rets)} retrievals",
              "detail": {"first": min((r["retrieved_at"] for r in rets), default=None),
                         "last": max((r["retrieved_at"] for r in rets), default=None),
                         "withheld": sum(1 for r in rets if r.get("withheld"))}},
             {"id": "raw", "type": "raw", "label": f"{len(m['raw_hashes'])} raw blobs (write-once)",
              "detail": {"sample": m["raw_hashes"][:20]}},
             {"id": "parsed", "type": "parsed", "label": m["parsed"]["path"], "detail": {"sha256": m["parsed"]["sha256"]}},
             {"id": "dataset", "type": "dataset", "label": dataset_id,
              "detail": {k: m[k] for k in ("status", "record_count", "quarantine_count", "environment", "window", "files")}}]
    derived = rdir / "derived" / dataset_id
    edges = [("code", "job"), ("adapter", "job"), ("job", "retrievals"), ("retrievals", "raw"), ("raw", "parsed"),
             ("parsed", "dataset")]
    if (derived / "entities.manifest.json").exists():
        nodes.append({"id": "entities", "type": "derived", "label": "entities.jsonl",
                      "detail": json.loads((derived / "entities.manifest.json").read_text())})
        edges.append(("dataset", "entities"))
    return {"dataset_id": dataset_id, "nodes": nodes, "edges": [{"from": a, "to": b} for a, b in edges]}


# ---------- API keys ----------
KEYS = DATA / "api_keys.json"


def _keys():
    return json.loads(KEYS.read_text()) if KEYS.exists() else {}


def create_key(name):
    """Returns the key once; only its SHA-256 is stored."""
    if not re.fullmatch(r"[\w.-]{1,40}", name):
        raise ValueError("key name: letters, digits, . _ - (max 40)")
    keys = _keys()
    key = "sk_spider_" + secrets.token_urlsafe(24)
    keys[name] = {"sha256": hashlib.sha256(key.encode()).hexdigest(), "created_at": spider.now_iso(), "scopes": ["read"]}
    KEYS.parent.mkdir(parents=True, exist_ok=True)
    spider.atomic_write(KEYS, json.dumps(keys, indent=1))
    os.chmod(KEYS, 0o600)
    return key


def revoke_key(name):
    keys = _keys()
    if keys.pop(name, None) is None:
        return False
    spider.atomic_write(KEYS, json.dumps(keys, indent=1))
    return True


def check_key(key):
    """Name of the key, or None."""
    if not key:
        return None
    h = hashlib.sha256(key.encode()).hexdigest()
    for name, k in _keys().items():
        if secrets.compare_digest(k["sha256"], h):
            return name
    return None


def list_keys():
    return {n: {k: v for k, v in d.items() if k != "sha256"} for n, d in _keys().items()}
