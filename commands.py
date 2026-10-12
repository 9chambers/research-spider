"""The `spider` subcommands (imported by cli.py after the profile has set the environment)."""
import argparse
import getpass
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
import webbrowser
from datetime import date, datetime, timezone
from pathlib import Path

import ops
import research
import rules
import safety
import spider
from adapters import ADAPTERS

ROOT = Path(__file__).resolve().parent
MONITOR_LOG = Path.home() / ".cache" / "spider-monitor.log"


def _monitor_url(local=False):
    import monitor
    host = "127.0.0.1" if local else monitor.lan_ip() if monitor.HOST in ("0.0.0.0", "") else monitor.HOST
    return f"http://{host}:{monitor.PORT}"


def _monitor_up():
    try:
        with urllib.request.urlopen(_monitor_url(True) + "/healthz", timeout=2) as r:
            return r.status == 200
    except OSError:
        return False


def ensure_monitor():
    """Start the web monitor in the background if it is not already serving (systemd unit first)."""
    if _monitor_up():
        return "already running"
    unit = Path.home() / ".config/systemd/user/spider-monitor.service"
    if unit.exists() and shutil.which("systemctl"):
        subprocess.run(["systemctl", "--user", "start", "spider-monitor"], check=False)
    else:
        MONITOR_LOG.parent.mkdir(parents=True, exist_ok=True)
        log = open(MONITOR_LOG, "a")
        os.chmod(MONITOR_LOG, 0o600)  # the control token is printed there
        subprocess.Popen([sys.executable, str(ROOT / "monitor.py")], stdout=log, stderr=log, start_new_session=True,
                         cwd=ROOT)
    for _ in range(30):
        if _monitor_up():
            return "started"
        time.sleep(0.2)
    return "failed to start (see ~/.cache/spider-monitor.log)"


def _crawl(a, prof):
    seeds = a.urls[1:]
    cfg = spider.Config(
        start_url=a.urls[0], seeds=seeds, depth=a.depth if a.depth is not None else prof.get("depth", 2),
        max_pages=a.pages or prof.get("max_pages", 200), delay=max(0.2, a.delay or prof.get("delay", 1.0)),
        max_runtime=(a.minutes or prof.get("minutes", 30)) * 60, find=a.find or "",
        workers=a.workers or prof.get("workers", 4), render=a.render or prof.get("render", False),
        http2=a.http2 or prof.get("http2", False), types=a.docs.split(",") if a.docs else ["all"],
        prefer=a.prefer or [], include=a.only or [], exclude=a.skip or [], redact_pii=a.redact,
        conditional=not a.full, sitemaps=not a.no_sitemaps, coordinator=a.remote or 0)
    if a.mb:
        cfg.max_total = int(a.mb * 1e6)
    nanos = _swarm(a.swarm, cfg) if a.swarm else []
    try:
        sp = spider.Spider(cfg, live=False if a.plain else None)
    except safety.Blocked as b:
        sys.exit(f"BLOCKED start URL\nReason: {b.reason}\nURL: {b.url}")
    except (rules.ConfigError, ValueError) as e:
        sys.exit(str(e))
    if a.monitor:
        print(f"monitor: {ensure_monitor()} — {_monitor_url()}")
    try:
        spider.run_cli(sp, False)
    finally:
        for p in nanos:
            p.terminate()
    return 0 if sp.status in ("completed", "limit-reached") else 1


def _swarm(n, cfg):
    """Start n nano spiders: local worker processes leasing URLs from this crawl over loopback. The crawl
    keeps the frontier, robots.txt, scope and per-host politeness, so more nanos add parallelism across
    hosts, never more load on one host."""
    import secrets
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        cfg.coordinator = s.getsockname()[1]
    token = secrets.token_urlsafe(16)
    os.environ.update(SPIDER_WORKER_TOKEN=token, SPIDER_COORDINATOR_HOST="127.0.0.1", SPIDER_SWARM=str(n))
    cfg.workers = max(cfg.workers, n)  # hosts the crawl may fetch in parallel, locally or via nanos
    url = f"http://127.0.0.1:{cfg.coordinator}"
    return [subprocess.Popen([sys.executable, str(ROOT / "cli.py"), "worker", url, "--name", f"nano-{i + 1}"],
                             env=os.environ.copy(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             start_new_session=True) for i in range(n)]


def _sec(a, prof):
    env = a.env.upper()
    start = a.start or (date.today() if env == "FORWARD" else None)
    if start is None:
        sys.exit("--from DATE is required outside FORWARD")
    argv = ["acquire", "sec", "--family", a.family.upper(), "--env", env, "--from", start.isoformat()]
    if a.to:
        argv += ["--to", a.to.isoformat()]
    if a.plain:
        argv.append("--plain")
    if a.monitor:
        print(f"monitor: {ensure_monitor()} — {_monitor_url()}")
    return research.main(argv)


def _resume(a, prof):
    state = json.loads(spider.find_state(a.id).read_text())
    if "research" in state:
        argv = ["resume", a.id] + (["--max-pages", str(a.pages)] if a.pages else []) + \
               (["--max-runtime", str(a.minutes * 60)] if a.minutes else []) + (["--plain"] if a.plain else [])
        return research.main(argv)
    # --minutes M = M more minutes: max_runtime is checked against the crawl's cumulative elapsed time
    sp, _ = spider.resume_spider(a.id, max_pages=a.pages,
                                 max_runtime=state.get("elapsed", 0) + a.minutes * 60 if a.minutes else None,
                                 max_total=int((state.get("stats") or {}).get("bytes", 0) + a.mb * 1e6) if a.mb else None,
                                 live=False if a.plain else None)
    nanos = _swarm(a.swarm, sp.cfg) if a.swarm else []
    try:
        spider.run_cli(sp, False, resumed=True)
    finally:
        for p in nanos:
            p.terminate()
    return 0


def _control(a, prof):
    path = spider.find_state(a.id)
    s = json.loads(path.read_text())
    if s["status"] not in ("running", "paused") or not spider.pid_alive(s["pid"]):
        sys.exit(f"{a.id} is not running ({s['status']})")
    spider.atomic_write(path.with_suffix(".control"), {"continue": "resume"}.get(a.cmd, a.cmd))
    print(f"{a.cmd} sent to {a.id}")


def _next_auto():
    """Next spider-auto.timer run, as systemd prints it ('' when unknown)."""
    try:
        state = subprocess.run(["systemctl", "--user", "show", "spider-auto.service", "-p", "ActiveState", "--value"],
                               capture_output=True, text=True, timeout=5).stdout.strip()
        if state in ("active", "activating"):  # oneshot: "activating" while the run is in progress
            return "running now"
        return subprocess.run(["systemctl", "--user", "show", "spider-auto.timer", "-p", "NextElapseUSecRealtime",
                               "--value"], capture_output=True, text=True, timeout=5).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return ""


def _banner():
    return spider.logo(color=sys.stdout.isatty(), width=shutil.get_terminal_size().columns)


def _board(n):
    """The terminal status board below the banner: autopilot (last report, next run, pending days) and recent
    crawls."""
    import autopilot
    import monitor
    lines = ["", "AUTOPILOT"]
    reports = sorted(autopilot.REPORTS.glob("auto-*.json"))
    if reports:
        r = json.loads(reports[-1].read_text())
        lines.append(f"  last run   {r['started_at'][:16].replace('T', ' ')} UTC  ({r['minutes']} min)")
        for fam in r["families"]:
            got = [c for c in r["collected"] if c["family"] == fam]
            pend = r.get("pending_days", {}).get(fam, [])
            lines.append(f"  {fam:<4} {sum(c['events'] for c in got):>6} events  days {', '.join(c['day'] for c in got) or '-'}"
                         + (f"   pending {', '.join(pend)}" if pend else ""))
    else:
        lines.append("  no runs yet — spider auto")
    lines += [f"  next run   {_next_auto() or 'not scheduled (spider install)'}", "", "CRAWLS"]
    rows = monitor.list_crawls()
    lines += [f"  {c['crawl_id']:<48} {c['status']:<14} saved {c['saved']:>6}  visited {c['visited']:>6}  {c['target']}"
              for c in rows[:n]] or ["  none yet — spider https://quotes.toscrape.com"]
    return "\n".join(lines)


def _status(a, prof):
    import monitor
    if a.id:
        s = monitor.read_state(spider.find_state(a.id))
        print(spider.summary(s))
        return 0
    if not a.watch:
        print(_banner() + "\n" + _board(a.n))
        return 0
    body, read_at = "", 0.0
    try:
        while True:  # the banner animates every 0.25 s; the board's files are re-read every 5 s
            if time.monotonic() - read_at > 5:
                body, read_at = _board(a.n), time.monotonic()
            cols, rows = shutil.get_terminal_size()
            banner = _banner()
            room = max(0, rows - banner.count("\n") - 4)  # keep the banner on screen: cut the board, not it
            frame = "\n".join([banner, *(line[:cols] for line in body.split("\n")[:room]), "",
                               f"  {datetime.now():%H:%M:%S} · Ctrl+C to quit"])
            sys.stdout.write("\x1b[H" + frame.replace("\n", "\x1b[K\n") + "\x1b[K\x1b[J")
            sys.stdout.flush()
            time.sleep(0.25)
    except KeyboardInterrupt:
        return 0


def _export(a, prof):
    fmt = a.format
    if a.id == "research":
        out, n = __import__("warc").export_research(research.RESEARCH_DIR, research.RESEARCH_DIR / "exports" /
                                                    f"research-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.warc.gz")
        print(f"{out}  ({n} records)")
        return 0
    if research.DATASET_RE.match(a.id):
        src = research.RESEARCH_DIR / "datasets" / a.id / "events.jsonl"
        if not src.exists():
            sys.exit(f"no dataset {a.id}")
        rows = [json.loads(x) for x in src.read_text().splitlines() if x.strip()]
        out_dir = research.RESEARCH_DIR / "exports"
        out_dir.mkdir(parents=True, exist_ok=True)
        out = out_dir / f"{a.id}.{fmt}"
        if fmt == "parquet":
            spider.write_parquet([{k: (json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in r.items()}
                                  for r in rows], out)
        elif fmt == "csv":
            import csv
            cols = sorted({k for r in rows for k in r})
            with open(out, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=cols)
                w.writeheader()
                w.writerows({k: json.dumps(v) if isinstance(v, (dict, list)) else v for k, v in r.items()} for r in rows)
        elif fmt in ("json", "jsonl"):
            spider.atomic_write(out, json.dumps(rows, indent=1) if fmt == "json" else
                                "".join(json.dumps(r) + "\n" for r in rows))
        else:
            sys.exit("datasets export as parquet, csv, json or jsonl")
        print(out)
        return 0
    print(spider.export(a.id, fmt))
    return 0


def _search(a, prof):
    path = spider.DATA_DIR.parent / "index.db"
    if not path.exists():
        sys.exit("no search index yet — it fills as you crawl, or run: spider index")
    idx = ops.Index(path)
    try:
        rows = idx.search(" ".join(a.words), site=a.site, kind=a.kind, limit=a.n)
    finally:
        idx.close()
    for r in rows:
        print(f"[{r['kind']}] {r['title'] or '(untitled)'}\n    {r['url']}\n    {r['snippet']}\n")
    print(f"{len(rows)} result(s)")
    return 0


def _recrawl(a, prof):
    site = spider.DATA_DIR / spider.site_key(a.site)
    plan = ops.recrawl_plan(site)
    due = [r["url"] for r in plan if r["overdue"]][: a.pages or 500]
    if a.plan or not due:
        for r in plan[:50]:
            print(f"{'DUE ' if r['overdue'] else '    '}{r['due'][:16]}  every {r['interval_hours']:>6} h  {r['url']}")
        print(f"\n{len(due)} due of {len(plan)}" + ("" if due else " — nothing to do"))
        return 0
    cfg = spider.Config(start_url=due[0], depth=1 if a.expand else 0, max_pages=len(due) * (20 if a.expand else 1),
                        sitemaps=False, workers=prof.get("workers", 4), delay=prof.get("delay", 1.0))
    sp = spider.Spider(cfg, seeds=due, live=False if a.plain else None)
    spider.run_cli(sp, False)
    return 0


def _backup(a, prof):
    out, sha = ops.backup(a.dest, a.secret)
    print(f"{out}\nsha256 {sha}\nverify with: spider restore-test {out}")
    return 0


def _restore_test(a, prof):
    res = ops.restore_test(a.file, a.secret)
    print(json.dumps(res, indent=1))
    return 0 if res.get("ok") else 1


def _login(a, prof):
    cfg = rules.site_config(a.host)
    auth = cfg.get("auth")
    if not auth:
        sys.exit(f"sites/{a.host}.toml has no [auth] section (see rules.py for the format)")
    spec = auth["secret"]
    if not spec.startswith("keyring:"):
        sys.exit(f"{a.host} reads its secret from {spec}; set that environment variable instead")
    value = getpass.getpass(f"secret for {a.host} ({auth['type']}): ")
    rules.store_secret(spec.split(":", 1)[1], value)
    print(f"stored in the keyring as service={spec.split(':', 1)[1]} (never written to the repo)")
    return 0


def _backup_key(a, prof):
    rules.store_secret("spider/backup", getpass.getpass("backup passphrase: "))
    print("stored in the keyring as service=spider/backup")
    return 0


def _key(a, prof):
    if a.action == "add":
        print(f"{ops.create_key(a.name)}\n(shown once; use it as: Authorization: Bearer <key>)")
    elif a.action == "rm":
        print("revoked" if ops.revoke_key(a.name) else "no such key")
    else:
        print(json.dumps(ops.list_keys(), indent=1))
    return 0


def _entities(a, prof):
    if a.action == "refresh":
        print(f"{ops.refresh_entities()} companies")
    else:
        print(json.dumps(ops.Linker().link(name=" ".join(a.name)), indent=1))
    return 0


def _doctor(a, prof):
    ok = True

    def row(good, what, detail=""):
        nonlocal ok
        ok &= good
        print(f"{'✓' if good else '✗'} {what:<28} {detail}")
    row(sys.prefix != sys.base_prefix, "virtualenv", sys.prefix)
    row(bool(os.environ.get("SPIDER_SEC_USER_AGENT") or os.environ.get("QRL_SEC_USER_AGENT")), "SEC user agent",
        "set" if os.environ.get("SPIDER_SEC_USER_AGENT") or os.environ.get("QRL_SEC_USER_AGENT") else
        "missing: export SPIDER_SEC_USER_AGENT='Name email' (needed for spider sec)")
    print(f"- web monitor (optional)       {_monitor_url() if _monitor_up() else 'off — spider monitor to start'}")
    free = shutil.disk_usage(spider.DATA_DIR if spider.DATA_DIR.exists() else ROOT).free / 1e9
    row(free > prof.get("min_free_gb", 5), "disk", f"{free:.1f} GB free")
    bad = {k: v for k, v in research.verify(deep=False).items() if v}
    row(not bad, "datasets verify", f"{len(bad)} with problems" if bad else "ok")
    for mod, why in (("playwright", "--render"), ("pypdf", "PDF text"), ("pdfplumber", "PDF tables"),
                     ("pyarrow", "parquet"), ("h2", "--http2")):
        try:
            __import__(mod)
            row(True, f"optional: {mod}", why)
        except ImportError:
            print(f"- optional: {mod:<18} not installed ({why})")
    row(bool(shutil.which("secret-tool")), "keyring (secret-tool)", "for logins and backups")
    row(bool(shutil.which("gpg")), "gpg", "for encrypted backups")
    row(bool(spider.contact()), "contact in User-Agent", spider.contact() or "export SPIDER_CONTACT='you@example.com'")
    return 0 if ok else 1


def _check(a, prof):
    if a.install_hook:
        hook = ROOT / ".git" / "hooks" / "pre-commit"
        hook.write_text("#!/bin/sh\nexec \"$(git rev-parse --show-toplevel)/.venv/bin/python\" "
                        "\"$(git rev-parse --show-toplevel)/cli.py\" --profile test check --fast\n")
        hook.chmod(0o755)
        print(f"installed {hook}")
        return 0
    py = sys.executable
    steps = [("tests", [py, "-m", "pytest", "-q"]),
             ("lint", [py, "-m", "ruff", "check", "."]),
             ("types", [py, "-m", "mypy", "--ignore-missing-imports", "--follow-imports=silent", "--no-error-summary",
                        "cli.py", "commands.py", "ops.py", "rules.py", "docs.py", "net.py", "warc.py", "remote.py",
                        "spider_client.py"]),
             ("dependency audit", [py, "-m", "pip_audit", "--progress-spinner", "off", "--skip-editable"])]
    failed = []
    for name, cmd in steps:
        if a.fast and name == "dependency audit":
            continue
        print(f"== {name}: {' '.join(cmd[2:])}", flush=True)
        if subprocess.run(cmd, cwd=ROOT).returncode != 0:
            failed.append(name)
    print("\nOK" if not failed else f"\nFAILED: {', '.join(failed)}")
    return 1 if failed else 0


def _install(a, prof):
    """~/.local/bin/spider, zsh completion, systemd user units (watchdog + autopilot timers)."""
    home = Path.home()
    bin_ = home / ".local" / "bin" / "spider"
    bin_.parent.mkdir(parents=True, exist_ok=True)
    bin_.write_text(f"#!/bin/sh\nexec \"{ROOT}/.venv/bin/python\" \"{ROOT}/cli.py\" \"$@\"\n")
    bin_.chmod(0o755)
    comp = home / ".zsh" / "completions" / "_spider"
    comp.parent.mkdir(parents=True, exist_ok=True)
    comp.write_text((ROOT / "deploy" / "_spider").read_text().replace("@ROOT@", str(ROOT)))
    units = home / ".config" / "systemd" / "user"
    units.mkdir(parents=True, exist_ok=True)
    for f in (ROOT / "deploy" / "systemd").glob("*"):
        (units / f.name).write_text(f.read_text().replace("@ROOT@", str(ROOT)))
    print(f"installed {bin_}\ninstalled {comp}  (add to ~/.zshrc: fpath=(~/.zsh/completions $fpath); autoload -U compinit; compinit)")
    if shutil.which("systemctl") and not a.no_services:
        subprocess.run(["systemctl", "--user", "daemon-reload"], check=False)
        subprocess.run(["systemctl", "--user", "enable", "--now", "spider-watchdog.timer", "spider-auto.timer"], check=False)
        print("enabled spider-watchdog.timer and spider-auto.timer (daily 04:30 UTC); watch it with: spider status -w")
    return 0


def _datasets(a, prof):
    return research.main(["datasets"])


def _verify(a, prof):
    return research.main(["verify", *([a.id] if a.id else [])])


def _trace(a, prof):
    return research.main(["trace", a.event])


def _lineage(a, prof):
    print(json.dumps(ops.lineage(a.dataset), indent=1))
    return 0


def _link(a, prof):
    out, stats = ops.link_dataset(a.dataset)
    print(f"{out}\n{json.dumps(stats)}")
    return 0


def _index(a, prof):
    print(json.dumps(ops.rebuild_index(), indent=1))
    return 0


def _monitor(a, prof):
    if a.fg:
        import monitor
        monitor.serve().serve_forever()
        return 0
    print(f"{ensure_monitor()} — {_monitor_url()}\ncontrol token: see {MONITOR_LOG} "
          f"(or journalctl --user -u spider-monitor)")
    return 0


def _open(a, prof):
    print(f"monitor {ensure_monitor()}")
    webbrowser.open(_monitor_url(True) + ("/tools" if a.tools else "/"))
    return 0


def _worker(a, prof):
    import remote
    print(f"worker → {a.coordinator} (Ctrl+C to stop)")
    remote.work(a.coordinator, a.token or os.environ.get("SPIDER_WORKER_TOKEN", ""), name=a.name)
    return 0


def _auto(a, prof):
    import autopilot
    fams = tuple(f.strip().upper() for f in a.families.split(",") if f.strip())
    bad = [f for f in fams if f not in autopilot.FAMILIES]
    if bad:
        sys.exit(f"unknown families {bad}; choose from {', '.join(autopilot.FAMILIES)}")
    stamp = lambda: datetime.now(timezone.utc).strftime("%H:%M:%S")  # noqa: E731
    path, data = autopilot.run(a.minutes, fams, a.poll, log=lambda m: print(f"{stamp()} {m}", flush=True))
    print(f"\nreport: {path}")
    if a.email:
        sent = ops.notify("Spider autopilot report", path.read_text()[:20000]) if os.environ.get("SPIDER_ALERT_EMAIL") else []
        print(f"report emailed: {'yes' if 'email' in sent else 'no (set SPIDER_ALERT_EMAIL and msmtp)'}")
    return 0


def _watchdog(a, prof):
    fired = ops.watchdog(min_free_gb=prof.get("min_free_gb", 5), stall_minutes=prof.get("stall_minutes", 10))
    for key, msg, via in fired:
        print(f"ALERT {key}: {msg}  (sent: {', '.join(via) or 'nowhere — no channel available'})")
    if not fired:
        print("all quiet")
    return 0


def _clean(a, prof):
    plan = ops.clean(apply=a.yes)
    for f, why, n in plan[:200]:
        print(f"{'deleted' if a.yes else 'would delete'}  {spider.human(n):>8}  {why:<32} {f}")
    total = sum(n for _, _, n in plan)
    print(f"\n{len(plan)} file(s), {spider.human(total)}" + ("" if a.yes else " — run again with --yes to delete"))
    return 0


def parser():
    ap = argparse.ArgumentParser(prog="spider", description="Research Spider",
                                 formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__import__("cli").__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True, metavar="COMMAND")
    c = sub.add_parser("crawl", help="crawl one or more sites")
    c.add_argument("urls", nargs="+", metavar="URL")
    c.add_argument("-d", "--depth", type=int)
    c.add_argument("-n", "--pages", type=int, help="max pages (default 200)")
    c.add_argument("--minutes", type=float, help="max runtime (default 30)")
    c.add_argument("--mb", type=float, help="max megabytes downloaded (default 200)")
    c.add_argument("--find", help="report pages containing this text")
    c.add_argument("--delay", type=float, help="seconds between requests to one host (min 0.2)")
    c.add_argument("--workers", type=int, help="parallel fetches across hosts (default 4)")
    c.add_argument("--render", action="store_true", help="headless Chromium for JavaScript pages")
    c.add_argument("--http2", action="store_true")
    c.add_argument("--docs", help="kinds to save, e.g. html,pdf (default all)")
    c.add_argument("--prefer", action="append", metavar="REGEX", help="crawl matching paths first")
    c.add_argument("--only", action="append", metavar="REGEX", help="follow only matching paths")
    c.add_argument("--skip", action="append", metavar="REGEX", help="never follow matching paths")
    c.add_argument("--redact", action="store_true", help="redact emails/phones/SSNs/cards in extracted text")
    c.add_argument("--full", action="store_true", help="re-download everything (no If-None-Match)")
    c.add_argument("--no-sitemaps", action="store_true")
    c.add_argument("--remote", type=int, metavar="PORT", help="let remote workers help (spider worker)")
    c.add_argument("--swarm", type=int, metavar="N", help="N local nano-spider workers help this crawl")
    c.add_argument("--monitor", action="store_true", help="make sure the web monitor is running")
    c.add_argument("--plain", action="store_true", help="log lines instead of the live view")
    c.set_defaults(fn=_crawl)
    s = sub.add_parser("sec", help="SEC filings (INS, ACT, 13F, F144) into a versioned dataset")
    s.add_argument("family", choices=sorted({f for a in ADAPTERS.values() for f in a.FAMILIES}, key=str.upper),
                   type=str.upper)
    s.add_argument("--env", default="FORWARD", type=str.upper, choices=research.ENVIRONMENTS)
    s.add_argument("--from", dest="start", type=date.fromisoformat)
    s.add_argument("--to", type=date.fromisoformat)
    s.add_argument("--monitor", action="store_true")
    s.add_argument("--plain", action="store_true")
    s.set_defaults(fn=_sec)
    r = sub.add_parser("resume", help="continue a stopped crawl or SEC job")
    r.add_argument("id")
    r.add_argument("-n", "--pages", type=int)
    r.add_argument("--minutes", type=float, help="run M more minutes")
    r.add_argument("--mb", type=float, help="download up to MB more megabytes")
    r.add_argument("--swarm", type=int, metavar="N", help="N local nano-spider workers help this crawl")
    r.add_argument("--plain", action="store_true")
    r.set_defaults(fn=_resume)
    for name in ("stop", "pause", "continue"):
        p = sub.add_parser(name, help=f"{name} a running crawl")
        p.add_argument("id")
        p.set_defaults(fn=_control)
    st = sub.add_parser("status", help="list crawls, or show one")
    st.add_argument("id", nargs="?")
    st.add_argument("-n", type=int, default=20)
    st.add_argument("-w", "--watch", action="store_true", help="refresh every 5 s (Ctrl+C to quit)")
    st.set_defaults(fn=_status)
    e = sub.add_parser("export", help="export a crawl or dataset")
    e.add_argument("id", help="crawl id, dataset id, or 'research' (WARC of the raw archive)")
    e.add_argument("format", nargs="?", default="csv", choices=spider.EXPORT_FORMATS)
    e.set_defaults(fn=_export)
    q = sub.add_parser("search", help="full-text search over everything crawled")
    q.add_argument("words", nargs="+")
    q.add_argument("--site")
    q.add_argument("--kind")
    q.add_argument("-n", type=int, default=20)
    q.set_defaults(fn=_search)
    sub.add_parser("index", help="index pages and events not yet in the search index").set_defaults(fn=_index)
    rc = sub.add_parser("recrawl", help="re-check pages that are due (adaptive schedule)")
    rc.add_argument("site")
    rc.add_argument("--plan", action="store_true", help="only show the schedule")
    rc.add_argument("--expand", action="store_true", help="also follow new links one level")
    rc.add_argument("-n", "--pages", type=int)
    rc.add_argument("--plain", action="store_true")
    rc.set_defaults(fn=_recrawl)
    sub.add_parser("datasets", help="the lab feed catalogue").set_defaults(fn=_datasets)
    v = sub.add_parser("verify", help="re-hash datasets and their evidence")
    v.add_argument("id", nargs="?")
    v.set_defaults(fn=_verify)
    t = sub.add_parser("trace", help="walk an event back to its source")
    t.add_argument("event")
    t.set_defaults(fn=_trace)
    li = sub.add_parser("lineage", help="how a dataset was made")
    li.add_argument("dataset")
    li.set_defaults(fn=_lineage)
    lk = sub.add_parser("link", help="link a dataset's companies to CIK/ticker")
    lk.add_argument("dataset")
    lk.set_defaults(fn=_link)
    en = sub.add_parser("entities", help="'refresh' the SEC company table, or look up a NAME")
    en.add_argument("action", choices=["refresh", "lookup"])
    en.add_argument("name", nargs="*")
    en.set_defaults(fn=_entities)
    m = sub.add_parser("monitor", help="start the web monitor in the background")
    m.add_argument("--fg", action="store_true", help="run in the foreground")
    m.set_defaults(fn=_monitor)
    o = sub.add_parser("open", help="open the monitor in the browser")
    o.add_argument("--tools", action="store_true")
    o.set_defaults(fn=_open)
    w = sub.add_parser("worker", help="help a crawl started with --remote")
    w.add_argument("coordinator", help="http://IP:PORT")
    w.add_argument("--token")
    w.add_argument("--name")
    w.set_defaults(fn=_worker)
    au = sub.add_parser("auto", help="run unattended (default 60 min) collecting lab data, then write a report")
    au.add_argument("--minutes", type=float, default=60)
    au.add_argument("--families", default="INS,ACT,13F,F144")
    au.add_argument("--poll", type=float, default=15, help="minutes between checks for newly published EDGAR days")
    au.add_argument("--email", action="store_true", help="email the report (SPIDER_ALERT_EMAIL)")
    au.set_defaults(fn=_auto)
    sub.add_parser("watchdog", help="check for stuck/dead crawls, errors, disk, verify; alert").set_defaults(fn=_watchdog)
    cl = sub.add_parser("clean", help="apply retention.toml (dry run without --yes)")
    cl.add_argument("--yes", action="store_true")
    cl.set_defaults(fn=_clean)
    b = sub.add_parser("backup", help="encrypted backup of all data to DIR")
    b.add_argument("dest")
    b.add_argument("--secret", help="passphrase source (default keyring:spider/backup)")
    b.set_defaults(fn=_backup)
    rt = sub.add_parser("restore-test", help="decrypt a backup and compare it with the live data")
    rt.add_argument("file")
    rt.add_argument("--secret")
    rt.set_defaults(fn=_restore_test)
    sub.add_parser("backup-key", help="store the backup passphrase in the keyring").set_defaults(fn=_backup_key)
    lg = sub.add_parser("login", help="store a site's credential in the keyring")
    lg.add_argument("host")
    lg.set_defaults(fn=_login)
    k = sub.add_parser("key", help="API keys: add NAME | list | rm NAME")
    k.add_argument("action", choices=["add", "list", "rm"])
    k.add_argument("name", nargs="?", default="")
    k.set_defaults(fn=_key)
    sub.add_parser("doctor", help="check the setup").set_defaults(fn=_doctor)
    ck = sub.add_parser("check", help="tests, lint, types, dependency audit")
    ck.add_argument("--fast", action="store_true", help="skip the dependency audit (network)")
    ck.add_argument("--install-hook", action="store_true", help="run `check --fast` before every git commit")
    ck.set_defaults(fn=_check)
    ins = sub.add_parser("install", help="put `spider` on PATH, zsh completion, systemd units")
    ins.add_argument("--no-services", action="store_true")
    ins.set_defaults(fn=_install)
    return ap


def run(argv, prof, profile):
    a = parser().parse_args(argv)
    if a.cmd == "key" and a.action in ("add", "rm") and not a.name:
        sys.exit("spider key add|rm NAME")
    try:
        return a.fn(a, prof) or 0
    except (rules.ConfigError, FileNotFoundError, research.Refused) as e:
        sys.exit(str(e))
