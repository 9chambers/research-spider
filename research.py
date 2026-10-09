#!/usr/bin/env python3
"""Research Spider data-acquisition layer: DISCOVER -> FETCH -> PRESERVE -> PARSE -> VALIDATE -> VERSION -> DELIVER.

    python research.py acquire sec --family INS --env DISCOVERY --from 2015-11-27 [--to 2015-11-27] [--monitor]
    python research.py resume <job-id>
    python research.py datasets                 # the lab feed catalogue
    python research.py verify [<dataset-id>]    # re-hash every file and raw blob behind a dataset
    python research.py trace <event-id>         # event -> parsed record -> raw document -> URL -> retrieval -> hash

Layers on disk (data/research/, git-ignored):
    raw/          RAW ARCHIVE: write-once blobs + retrievals.jsonl (archive.py)
    jobs/<id>/    PARSED: parsed.jsonl, every parser output of one acquisition job, before validation
    datasets/<id>/ VALIDATED + DATASET: events.jsonl, quarantine.jsonl, manifest.json (read-only, immutable)
    feeds/catalogue.json  LAB FEEDS: the only file the quant lab needs to read first

The spider supplies evidence; the quant lab decides what it means. Nothing here computes returns,
labels events, or tunes anything.
"""
import argparse
import dataclasses
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
from collections import Counter, deque
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import archive
import spider
from adapters import ADAPTERS, PLANNED

ROOT = Path(__file__).resolve().parent
RESEARCH_DIR = Path(os.environ.get("SPIDER_RESEARCH", ROOT / "data" / "research"))
ENV_FILE = ROOT / "environments.json"
ENVIRONMENTS = ("DISCOVERY", "VALIDATION", "HOLDOUT", "FORWARD")
DATASET_RE = re.compile(r"^[a-z0-9]+-[a-z0-9]+-[a-z]+-\d{8}-\d{8}-[0-9a-f]{12}$")
TIME_KEYS = {"retrieval_time", "publication_time", "acceptance_time", "event_time", "effective_time"}
EASTERN = ZoneInfo("America/New_York")
# field: (types, may be null)
SCHEMA = {
    "record_type": (str, False), "event_id": (str, False), "event_type": (str, False), "source": (str, False),
    "form": (str, False), "filing_id": (str, False), "cik": (str, False), "company": (str, False),
    "entities": (list, False), "accepted_at": (str, False), "acceptance_raw": (str, False),
    "filing_date": (str, False), "period_of_report": (str, True), "times": (dict, False),
    "time_basis": (dict, False), "details": (dict, False), "source_url": (str, False),
    "raw_sha256": (str, False), "retrieval_id": (str, False), "parser_version": (str, False),
    "schema_version": (str, False), "index_url": (str, False), "index_date": (str, False),
    "index_form": (str, False), "index_ciks": (list, False), "environment": (str, False),
}


class Refused(Exception):
    """The research firewall refused a job or a record."""


# ---------- research environments (firewall) ----------
def calendars(path=ENV_FILE):
    return json.loads(Path(path).read_text())["calendars"]


def calendar_for(family, cals=None):
    for name, cal in (cals or calendars()).items():
        if family in cal["families"]:
            return name, cal
    raise Refused(f"no research calendar covers family {family!r}")


def sealed_hit(family, day, cals=None):
    """Name of the sealed environment containing `day`, if any."""
    _, cal = calendar_for(family, cals)
    for env in cal["sealed"]:
        lo, hi = cal[env]
        if date.fromisoformat(lo) <= day and (hi is None or day <= date.fromisoformat(hi)):
            return env
    return None


def check_job(family, env, start, end, today=None, cals=None):
    """Refuse any job whose window is not wholly inside one open environment of its family."""
    if env not in ENVIRONMENTS:
        raise Refused(f"unknown research environment {env!r}; one of {', '.join(ENVIRONMENTS)}")
    _, cal = calendar_for(family, cals)
    if env in cal["sealed"]:
        raise Refused(f"{env} is sealed for {family}: opening it is a lab decision, logged in the lab first; "
                      "the spider has no unseal path")
    if start > end:
        raise Refused(f"window start {start} is after end {end}")
    lo, hi = cal[env]
    lo, hi = date.fromisoformat(lo), hi and date.fromisoformat(hi)
    if start < lo or (hi and end > hi):
        raise Refused(f"{start}..{end} is not inside {env} for {family} ({lo}..{hi or 'open'})")
    today = today or datetime.now(EASTERN).date()
    if end > today:
        raise Refused(f"window end {end} is in the future")


# ---------- validation ----------
def _when(s):
    t = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("naive timestamp")
    return t


def validate(rec, *, adapter, family, env, start, end, retrieval_of, root, cals=None):
    """Reasons the record may not enter a dataset; [] means VALIDATED. Never repairs anything."""
    if rec.get("record_type") == "parse-error":
        return ["parse-error: " + str(rec.get("error"))]
    if rec.get("record_type") == "withheld":
        return [rec["reason"]]
    for f in ("filing_date", "index_date"):  # firewall first: sealed content is not examined further
        try:
            day = date.fromisoformat(rec.get(f) or "")
        except ValueError:
            continue
        if (hit := sealed_hit(family, day, cals)):
            return [f"firewall: {f} {day} is inside sealed {hit}"]
    why = ["timestamp: " + n for n in rec.get("parse_notes") or []]  # parser-detected problems come first
    for f, (types, nullable) in SCHEMA.items():
        v = rec.get(f)
        if f not in rec:
            why.append(f"schema: missing field {f}")
        elif v is None or v == "":
            if not nullable:
                why.append(f"required: {f} is empty")
        elif not isinstance(v, types):
            why.append(f"schema: {f} has type {type(v).__name__}")
    if why:
        return why
    if set(rec["times"]) != TIME_KEYS:
        why.append("schema: times must have exactly " + ", ".join(sorted(TIME_KEYS)))
    if rec["event_type"] != family or rec["environment"] != env or rec["source"] != adapter.NAME:
        why.append("schema: event_type/environment/source differ from the job")
    if rec["parser_version"] != adapter.PARSER_VERSION or rec["schema_version"] != adapter.SCHEMA_VERSION:
        why.append("schema: parser or schema version differs from the adapter")
    try:
        accepted = _when(rec["accepted_at"])
        retrieved = _when(rec["times"]["retrieval_time"] or "")
        index_day = date.fromisoformat(rec["index_date"])
        date.fromisoformat(rec["filing_date"])
        if rec["times"]["acceptance_time"] != rec["accepted_at"]:
            why.append("timestamp: times.acceptance_time differs from accepted_at")
        if retrieved < accepted:
            why.append("timestamp: retrieved before the SEC accepted it")
        if not start <= index_day <= end:
            why.append(f"firewall: index date {index_day} outside the job window {start}..{end}")
    except ValueError as e:
        why.append(f"timestamp: unparseable ({e})")
    why += adapter.validate(rec)
    if (problem := archive.verify_blob(root, rec["raw_sha256"])):
        why.append("provenance: " + problem)
    r = retrieval_of(rec["retrieval_id"])
    if not r:
        why.append("provenance: retrieval record missing")
    elif (r["sha256"], r["url"], r["retrieved_at"]) != (rec["raw_sha256"], rec["source_url"],
                                                        rec["times"]["retrieval_time"]):
        why.append("provenance: retrieval record does not match hash/url/time")
    elif r.get("final_url") != r["url"]:
        why.append(f"provenance: document was served from a redirect ({r.get('final_url')})")
    elif r.get("withheld"):
        why.append("provenance: retrieval was withheld by the firewall")
    return why


# ---------- acquisition job (crawler core + adapter) ----------
class Acquisition(spider.Spider):
    """A crawl whose frontier is driven by a source adapter instead of HTML links. Networking, robots.txt,
    SSRF/redirect checks, limits, rate limiting, pause/resume/stop and the live views are the core's."""

    def __init__(self, job, cfg, data_dir=spider.DATA_DIR, research_dir=RESEARCH_DIR, resume_state=None,
                 live=None):
        self.job = job
        self.adapter = ADAPTERS[job["source"]]
        self.accept_types = self.adapter.ACCEPT_TYPES
        self.research_dir = Path(research_dir)
        self.window = date.fromisoformat(job["start"]), date.fromisoformat(job["end"])
        check_job(job["family"], job["environment"], *self.window)
        r = (resume_state or {}).get("research") or {}
        self.rstats = r.get("stats") or dict.fromkeys(
            ("documents", "raw_bytes", "parsed", "validated", "quarantined", "parse_errors"), 0)
        self.recent = deque(r.get("recent", []), maxlen=25)
        self.dataset = r.get("dataset")
        # The adapter drives the frontier and the raw archive is the evidence: crawl-only features stay off.
        cfg = dataclasses.replace(cfg, sitemaps=False, conditional=False, near_dup=-1, strip_tracking=False,
                                  rules=False, index=False, warc=False, render=False, http2=False, seeds=[])
        super().__init__(cfg, data_dir, resume_state, live, seeds=self.adapter.seeds(job["family"], *self.window))
        for u, p in list(self.pages.items()):  # state saved before metadata existed: re-read the index instead
            if p["state"] == "queued" and p.get("source") and "meta" not in p and p["source"] in self.pages:
                del self.pages[u]
                self.queue.remove(u)
                if self.pages[p["source"]]["state"] != "queued":
                    self.pages[p["source"]]["state"] = "queued"
                    self.queue.appendleft(p["source"])
        self.job_dir = self.research_dir / "jobs" / self.crawl_id
        self.job_dir.mkdir(parents=True, exist_ok=True)

    def agent(self):
        return self.adapter.user_agent()

    def extra_snapshot(self):
        return {"research": {"job": self.job, "stats": self.rstats, "recent": list(self.recent),
                             "dataset": self.dataset, "parsed": str(self.job_dir / "parsed.jsonl")}}

    def _validate(self, rec, retrieval_of):
        return validate(rec, adapter=self.adapter, family=self.job["family"], env=self.job["environment"],
                        start=self.window[0], end=self.window[1], retrieval_of=retrieval_of,
                        root=self.research_dir)

    def outside_environment(self, p):
        """Reason if a parsed record dates itself outside this job's environment (e.g. into a sealed holdout).
        Fails closed: a filing document that does not establish its filing date is withheld too."""
        lo, hi = calendar_for(self.job["family"])[1][self.job["environment"]]
        is_filing = p.get("index_url") != p.get("source_url")  # index-level records come from in-window indexes
        for f in ("filing_date", "index_date"):
            try:
                day = date.fromisoformat(p.get(f) or "")
            except (ValueError, TypeError):
                if is_filing:
                    return f"firewall: {f} not established by the document; withheld (fail closed)"
                continue
            if day < date.fromisoformat(lo) or (hi and day > date.fromisoformat(hi)):
                hit = sealed_hit(self.job["family"], day)
                return f"firewall: {f} {day} is outside {self.job['environment']}" + (f" (inside sealed {hit})" if hit else "")
        return None

    def save_page(self, url, rec, r, ts):
        body, fam, root = r["body"], self.job["family"], self.research_dir
        # Parse in memory first: a document that dates itself outside this environment is never archived.
        prov = {"sha256": hashlib.sha256(body).hexdigest(), "retrieval_id": archive.new_retrieval_id(), "retrieved_at": ts}
        try:
            children, records = self.adapter.handle(url, rec.get("meta") or {}, body, prov, fam, *self.window)
        except (ValueError, KeyError, TypeError) as e:  # a listing/index we cannot read: the job is incomplete
            children, records, err = [], [], f"parse: {type(e).__name__}: {e}"[:300]
        else:
            err = None
        common = dict(source=self.adapter.NAME, url=url, final_url=r["url"], status=r["status"], body=body,
                      retrieved_at=ts, job_id=self.crawl_id, retrieval_id=prov["retrieval_id"])
        withheld = next((w for w in map(self.outside_environment, records) if w), None)
        if withheld:
            archive.log_withheld(root, reason=withheld, **common)
            records = [{"record_type": "withheld", "reason": withheld, "source_url": url,
                        **{k: p.get(k) for k in ("event_id", "filing_id")}} for p in records]
            children = []
        else:
            archive.store(root, headers=r["headers"], **common)
            self.rstats["raw_bytes"] += len(body)
            self.stats["bytes_written"] += len(body)
        self.rstats["documents"] += 1
        if err:
            self._finish(url, "failed", reason=err, hash=prov["sha256"])
            self.event("FAILED", url, err[:200])
            return self._manifest(url, ts, "failed", reason="parse", hash=prov["sha256"])
        for u, meta in children:
            if u not in self.pages:
                self._add(u, rec["depth"] + 1, url, meta=meta)  # URL and its provenance metadata in one step
        with open(self.job_dir / "parsed.jsonl", "a") as f:
            for p in records:
                p["environment"] = self.job["environment"]
                f.write(json.dumps(p, sort_keys=True) + "\n")
        for p in records:
            self.rstats["parsed"] += 1
            self.rstats["parse_errors"] += p.get("record_type") == "parse-error"
            why = [p["reason"]] if withheld else self._validate(p, {prov["retrieval_id"]: {
                **prov, "url": url, "final_url": r["url"]}}.get)  # provisional; the dataset build re-checks
            self.rstats["quarantined" if why else "validated"] += 1
            shown = {} if withheld else {"form": p.get("form"), "company": p.get("company"),
                                         "accepted_at": p.get("accepted_at")}  # withheld content is never shown
            self.recent.append({"event_id": p.get("event_id"), "form": None, "company": None, "accepted_at": None,
                                **shown, "ok": not why, "reason": why[0] if why else None, "sha256": prov["sha256"],
                                "url": url})
            self.event("EVENT" if not why else "QUARANTINE", url,
                       f"{p.get('form')} {p.get('company')} accepted {p.get('accepted_at')}" if not why else why[0])
        self.stats["saved"] += 1
        self._finish(url, "completed", status=r["status"], hash=prov["sha256"], size=len(body),
                     retrieval_id=prov["retrieval_id"], retrieved_at=ts, **({"withheld": withheld} if withheld else {}))
        self.event("SAVED" if not withheld else "WITHHELD", url,
                   f"{r['status']} {len(body) / 1024:.0f}KB sha256:{prov['sha256'][:12]} "
                   f"+{len(children)} queued, {len(records)} records" + (f"; not archived: {withheld}" if withheld else ""))
        self._manifest(url, ts, "completed", status=r["status"], hash=prov["sha256"], size=len(body))

    def finalize(self):
        if self.status == "completed" and not self.dataset:
            m = build_dataset(self)
            self.dataset = {k: m[k] for k in ("dataset_id", "status", "record_count", "quarantine_count")}
            self.event("DATASET", m["dataset_id"], f"{m['status']} {m['record_count']} events, "
                                                   f"{m['quarantine_count']} quarantined")
            self.save()
        return self.dataset


# ---------- datasets, manifests, feeds ----------
def _jsonl(rows):
    return "".join(json.dumps(r, sort_keys=True) + "\n" for r in rows).encode()


def _sha(b):
    return hashlib.sha256(b).hexdigest()


def build_dataset(acq):
    root, job = acq.research_dir, acq.job
    retrievals = archive.load_retrievals(root)
    parsed_path = acq.job_dir / "parsed.jsonl"
    parsed_bytes = parsed_path.read_bytes() if parsed_path.exists() else b""
    groups, torn = {}, 0
    for line in parsed_bytes.decode().splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            torn += 1
            continue
        key = rec.get("event_id") or f"parse-error|{rec.get('source_url')}|{rec.get('filing_id')}|{rec.get('error')}"
        groups.setdefault(key, []).append(rec)
    events, quarantine, dup_identical = [], [], 0
    for recs in groups.values():
        if len({r.get("raw_sha256") for r in recs}) > 1:
            quarantine += [{"reasons": ["duplicate: same event_id parsed from different raw documents"], "record": r}
                           for r in recs]
            continue
        dup_identical += len(recs) - 1  # the same document fetched again (e.g. after a resume)
        rec = min(recs, key=lambda r: (r.get("times") or {}).get("retrieval_time") or "")
        why = acq._validate(rec, retrievals.get)
        if not why:
            events.append(rec)
        elif why[0].startswith("firewall:"):  # out-of-environment content is recorded by identifier only
            quarantine.append({"reasons": why[:1], "record": {k: rec.get(k) for k in ("event_id", "filing_id", "source_url")}})
        else:
            quarantine.append({"reasons": why, "record": rec})
    events.sort(key=lambda r: (r["accepted_at"], r["event_id"]))
    quarantine.sort(key=lambda q: json.dumps(q, sort_keys=True))
    missing = [{"url": u, "state": p["state"], "reason": p.get("reason") or p.get("status")}
               for u, p in acq.pages.items() if p["state"] not in ("completed", "redirect-target")]
    # EDGAR publishes a day's index late that evening: a recent business day without one is not yet
    # available, so the dataset cannot claim it. Older business days without an index were closures.
    read = {p["meta"]["index_date"] for p in acq.pages.values() if p.get("meta") and p.get("depth") == 1}
    today = datetime.now(EASTERN).date()  # EDGAR days are Eastern dates
    d = acq.window[0]
    while d <= acq.window[1]:
        if (today - d).days <= 2 and acq.adapter.business_day(d) and d.isoformat() not in read:
            missing.append({"url": None, "state": "unpublished", "reason": f"EDGAR daily index for {d} not published yet"})
        d = date.fromordinal(d.toordinal() + 1)
    status = "COMPLETE" if not missing and not torn and acq.status == "completed" else "INCOMPLETE"
    ev_b, q_b = _jsonl(events), _jsonl(quarantine)
    start, end = acq.window
    did = (f"{acq.adapter.NAME}-{job['family'].lower()}-{job['environment'].lower()}-"
           f"{start:%Y%m%d}-{end:%Y%m%d}-{_sha(ev_b + b'|' + q_b + status.encode())[:12]}")
    done = [p for p in acq.pages.values() if p.get("hash")]
    _, cal = calendar_for(job["family"])
    manifest = {
        "manifest_version": 1, "dataset_id": did, "source": acq.adapter.NAME, "family": job["family"],
        "event_types": [job["family"]], "environment": job["environment"],
        "window": {"start": start.isoformat(), "end": end.isoformat(),
                   "basis": "EDGAR filing date (daily form index date), inclusive"},
        "retrieval_window": {"first": min((p["retrieved_at"] for p in done), default=None),
                             "last": max((p["retrieved_at"] for p in done), default=None)},
        "created_at": spider.now_iso(), "job_id": acq.crawl_id, "status": status,
        "record_count": len(events), "quarantine_count": len(quarantine),
        "quarantine_reasons": dict(Counter(q["reasons"][0].split(":")[0] for q in quarantine)),
        "duplicates_identical": dup_identical, "torn_parsed_lines": torn, "missing": missing,
        "index_dates": sorted(p["meta"]["index_date"] for p in acq.pages.values()
                              if p.get("meta") and p.get("depth") == 1),
        "documents": len(done), "withheld_documents": sum(bool(p.get("withheld")) for p in done),
        "raw_hashes": sorted({p["hash"] for p in done if not p.get("withheld")}),  # only archived evidence
        "files": {"events.jsonl": {"sha256": _sha(ev_b), "bytes": len(ev_b), "records": len(events)},
                  "quarantine.jsonl": {"sha256": _sha(q_b), "bytes": len(q_b), "records": len(quarantine)}},
        "parsed": {"path": str(parsed_path.relative_to(root)), "sha256": _sha(parsed_bytes)},
        "parser_version": acq.adapter.PARSER_VERSION, "schema_version": acq.adapter.SCHEMA_VERSION,
        "code": spider.code_version(),  # lineage; not part of the content-addressed dataset id
        "time_basis": "see each event's time_basis; null timestamps are unknown, never estimated",
        "firewall": {"environment": job["environment"], "calendar": cal[job["environment"]],
                     "sealed": {e: cal[e] for e in cal["sealed"]}, "sources": cal["sources"]},
    }
    dsdir = root / "datasets"
    dsdir.mkdir(parents=True, exist_ok=True)
    final = dsdir / did
    if final.exists():  # same id = same content: dataset versions are immutable, so keep the first
        write_catalogue(root)  # repairs a catalogue left stale by a crash between rename and catalogue write
        return json.loads((final / "manifest.json").read_text())
    tmp = Path(tempfile.mkdtemp(dir=dsdir, prefix=".build-"))
    try:
        for name, data in (("events.jsonl", ev_b), ("quarantine.jsonl", q_b),
                           ("manifest.json", json.dumps(manifest, indent=1, sort_keys=True).encode())):
            (tmp / name).write_bytes(data)
            os.chmod(tmp / name, 0o444)
        os.rename(tmp, final)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    os.chmod(final, 0o555)
    write_catalogue(root)
    return manifest


def manifests(root=RESEARCH_DIR):
    out = []
    for p in sorted((Path(root) / "datasets").glob("*/manifest.json")):
        if DATASET_RE.match(p.parent.name):
            try:
                out.append(json.loads(p.read_text()))
            except ValueError:
                continue
    return out


def write_catalogue(root=RESEARCH_DIR):
    """The lab interface: one entry per dataset version; regenerated from the manifests, so it cannot drift."""
    entries = [{k: m[k] for k in ("dataset_id", "source", "family", "environment", "window", "status",
                                  "record_count", "quarantine_count", "created_at", "parser_version",
                                  "schema_version")}
               | {"events": f"datasets/{m['dataset_id']}/events.jsonl",
                  "events_sha256": m["files"]["events.jsonl"]["sha256"],
                  "manifest": f"datasets/{m['dataset_id']}/manifest.json"}
               for m in manifests(root)]
    (Path(root) / "feeds").mkdir(parents=True, exist_ok=True)
    spider.atomic_write(Path(root) / "feeds" / "catalogue.json", json.dumps(
        {"catalogue_version": 1, "generated_at": spider.now_iso(),
         "rule": "read only COMPLETE datasets of your environment; verify events_sha256 before use",
         "datasets": entries}, indent=1))


def verify(root=RESEARCH_DIR, dataset_id=None, deep=True):
    """{dataset_id: [problems]}. deep=False checks only the dataset files (cheap enough for the monitor)."""
    retrievals = archive.load_retrievals(root) if deep else {}
    out = {}
    for m in manifests(root):
        if dataset_id and m["dataset_id"] != dataset_id:
            continue
        d, probs = Path(root) / "datasets" / m["dataset_id"], []
        for name, meta in m["files"].items():
            if not (d / name).exists() or archive.sha256_file(d / name) != meta["sha256"]:
                probs.append(f"{name}: hash mismatch or missing")
        if deep:
            for sha in m["raw_hashes"]:
                if (p := archive.verify_blob(root, sha)):
                    probs.append(f"raw {sha[:12]}: {p}")
            for line in (d / "events.jsonl").read_text().splitlines():
                e = json.loads(line)
                r = retrievals.get(e["retrieval_id"])
                if not r or r["sha256"] != e["raw_sha256"] or e["raw_sha256"] not in m["raw_hashes"]:
                    probs.append(f"{e['event_id']}: provenance chain broken")
        out[m["dataset_id"]] = probs
    return out


def trace(event_id, root=RESEARCH_DIR):
    """Walk back from an event to its source evidence, re-checking every link on the way."""
    retrievals = archive.load_retrievals(root)
    found = []
    for m in manifests(root):
        d = Path(root) / "datasets" / m["dataset_id"]
        for line in (d / "events.jsonl").read_text().splitlines():
            e = json.loads(line)
            if e["event_id"] != event_id:
                continue
            parsed = Path(root) / m["parsed"]["path"]
            twins = [json.loads(x) for x in parsed.read_text().splitlines() if x.strip()] if parsed.exists() else []
            r = retrievals.get(e["retrieval_id"]) or {}
            checks = {
                "dataset events file matches manifest": archive.sha256_file(d / "events.jsonl") == m["files"]["events.jsonl"]["sha256"],
                "parsed file matches manifest": parsed.exists() and archive.sha256_file(parsed) == m["parsed"]["sha256"],
                "parsed record identical to event": e in twins,
                "retrieval record exists": bool(r),
                "retrieval hash/url/time match event": (r.get("sha256"), r.get("url"), r.get("retrieved_at")) ==
                    (e["raw_sha256"], e["source_url"], e["times"]["retrieval_time"]),
                "served without redirect": r.get("final_url") == e["source_url"],
                "raw blob present and hashes to its name": archive.verify_blob(root, e["raw_sha256"]) is None,
                "raw hash listed in manifest": e["raw_sha256"] in m["raw_hashes"],
            }
            found.append({
                "event": {k: e[k] for k in ("event_id", "event_type", "form", "cik", "company", "accepted_at",
                                            "filing_date")},
                "dataset": m["dataset_id"], "environment": m["environment"], "dataset_status": m["status"],
                "parsed_record": m["parsed"]["path"], "raw_blob": r.get("raw_path"), "sha256": e["raw_sha256"],
                "url": e["source_url"], "index_url": e["index_url"],
                "retrieval": {k: r.get(k) for k in ("retrieval_id", "retrieved_at", "http_status", "headers", "job_id")},
                "checks": checks, "chain_ok": all(checks.values()),
            })
    return found


_health_cache = {}


def status(root=RESEARCH_DIR):
    """Read-only summary for the web monitor."""
    cats = manifests(root)
    health = {}
    for m in cats:
        d = Path(root) / "datasets" / m["dataset_id"]
        key = tuple((f, (d / f).stat().st_mtime_ns, (d / f).stat().st_size) for f in m["files"] if (d / f).exists())
        if _health_cache.get(m["dataset_id"], (None,))[0] != key:
            _health_cache[m["dataset_id"]] = (key, verify(root, m["dataset_id"], deep=False).get(m["dataset_id"], []))
        health[m["dataset_id"]] = _health_cache[m["dataset_id"]][1]
    envs = {}
    for name, cal in calendars().items():
        for env in ENVIRONMENTS:
            e = envs.setdefault(env, {"windows": {}, "sealed": False, "datasets": 0, "events": 0, "quarantined": 0})
            e["windows"][name] = cal.get(env)
            e["sealed"] |= env in cal["sealed"]
    for m in cats:
        e = envs[m["environment"]]
        e["datasets"] += 1
        e["events"] += m["record_count"]
        e["quarantined"] += m["quarantine_count"]
    return {
        "sources": {n: {"status": "ready", "families": {f: list(v) for f, v in a.FAMILIES.items()},
                        "host": a.HOST, "parser": a.PARSER_VERSION, "schema": a.SCHEMA_VERSION}
                    for n, a in ADAPTERS.items()} | {n: {"status": why} for n, why in PLANNED.items()},
        "environments": envs,
        "datasets": [{k: m[k] for k in ("dataset_id", "family", "environment", "status", "record_count",
                                        "quarantine_count", "quarantine_reasons", "created_at", "window")}
                     | {"health": health[m["dataset_id"]] or "ok", "documents": m["documents"]}
                     for m in sorted(cats, key=lambda m: m["created_at"], reverse=True)],
    }


# ---------- CLI ----------
def main(argv=None):
    ap = argparse.ArgumentParser(description="Research Spider data acquisition")
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("acquire", help="fetch one source/family/environment window into a dataset")
    a.add_argument("source", choices=sorted(ADAPTERS))
    a.add_argument("--family", required=True)
    a.add_argument("--env", required=True, choices=ENVIRONMENTS)
    a.add_argument("--from", dest="start", required=True, type=date.fromisoformat)
    a.add_argument("--to", dest="end", type=date.fromisoformat, help="default: same as --from")
    for p in (a, r := sub.add_parser("resume", help="continue a stopped acquisition")):
        p.add_argument("--max-pages", type=int)
        p.add_argument("--max-runtime", type=float)
        p.add_argument("--monitor", action="store_true")
        p.add_argument("--plain", action="store_true")
    a.add_argument("--delay", type=float, default=1.0, help="seconds between requests (SEC: >= 0.2)")
    a.add_argument("--max-response-mb", type=float, default=20)
    a.add_argument("--max-total-mb", type=float, default=2000)
    r.add_argument("job_id")
    sub.add_parser("datasets", help="print the lab feed catalogue")
    v = sub.add_parser("verify", help="re-hash datasets and their raw evidence")
    v.add_argument("dataset_id", nargs="?")
    t = sub.add_parser("trace", help="walk an event back to its source evidence")
    t.add_argument("event_id")
    a = ap.parse_args(argv)

    if a.cmd == "datasets":
        write_catalogue()
        print((RESEARCH_DIR / "feeds" / "catalogue.json").read_text())
        return 0
    if a.cmd == "verify":
        res = verify(dataset_id=a.dataset_id)
        for did, probs in res.items():
            print(f"{'OK ' if not probs else 'BAD'} {did}" + "".join(f"\n    {p}" for p in probs))
        return 1 if any(res.values()) or (a.dataset_id and not res) else 0
    if a.cmd == "trace":
        hits = trace(a.event_id)
        print(json.dumps(hits, indent=1) if hits else f"{a.event_id}: not in any dataset")
        return 0 if hits and all(h["chain_ok"] for h in hits) else 1
    try:
        if a.cmd == "acquire":
            if a.family not in ADAPTERS[a.source].FAMILIES:
                raise Refused(f"{a.source} has no family {a.family!r} ({', '.join(ADAPTERS[a.source].FAMILIES)})")
            job = {"source": a.source, "family": a.family, "environment": a.env, "start": a.start.isoformat(),
                   "end": (a.end or a.start).isoformat()}
            check_job(a.family, a.env, a.start, a.end or a.start)  # the firewall answers first, credentials or not
            ADAPTERS[a.source].user_agent()  # fail before any request if the fair-access identity is missing
            cfg = spider.Config(start_url=ADAPTERS[a.source].BASE + "/", depth=3, delay=max(0.2, a.delay),
                                max_pages=a.max_pages or 100_000, max_runtime=a.max_runtime or 4 * 3600,
                                max_response=int(a.max_response_mb * 1e6), max_total=int(a.max_total_mb * 1e6))
            acq = Acquisition(job, cfg, live=False if a.plain else None)
        else:
            state = json.loads(spider.find_state(a.job_id).read_text())
            if "research" not in state:
                raise SystemExit(f"{a.job_id} is a plain crawl; use spider.py --resume")
            if state["status"] == "completed":
                raise SystemExit(f"{a.job_id} already completed")
            if state["status"] in ("running", "paused") and spider.pid_alive(state["pid"]):
                raise SystemExit(f"{a.job_id} is still running (pid {state['pid']})")
            cfg = spider.Config(**{k: v for k, v in state["config"].items() if k in spider.Config.__dataclass_fields__})
            cfg.max_pages, cfg.max_runtime = a.max_pages or cfg.max_pages, a.max_runtime or cfg.max_runtime
            acq = Acquisition(state["research"]["job"], cfg, resume_state=state, live=False if a.plain else None)
    except Refused as e:
        raise SystemExit(f"REFUSED by the research firewall\nReason: {e}") from None
    spider.run_cli(acq, a.monitor, resumed=a.cmd == "resume")
    acq.finalize()
    if acq.dataset:
        print(f"dataset {acq.dataset['dataset_id']}  {acq.dataset['status']}  {acq.dataset['record_count']} events, "
              f"{acq.dataset['quarantine_count']} quarantined\n  {RESEARCH_DIR / 'datasets' / acq.dataset['dataset_id']}")
    spider.keep_serving(a.monitor)
    return 0


if __name__ == "__main__":
    sys.exit(main())
