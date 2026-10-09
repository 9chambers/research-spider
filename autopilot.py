"""spider auto: run unattended for a fixed time, collecting what the quant lab can use, then write a report.

    spider auto                     # 60 minutes, families INS, ACT, 13F, F144
    spider auto --minutes 30 --families INS

What it collects (all inside the research firewall's open FORWARD window, never the sealed holdout):
  INS  Form 4 / 4/A   insider transactions: feeds INS-FWD, and the sale rows feed INS-S (backlog #1)
  ACT  SC 13D / 13D/A activist stakes: feeds ACT-PAPER
  13F  13F-HR         institutional holdings filings (backlog #2)
  F144 144 / 144/A    notices of proposed insider sales: feeds RET-144 (IDEA; researcher decision R-4)

One acquisition per family per EDGAR business day, oldest first. A day counts as done only when its daily
index was actually read (EDGAR publishes it late in the evening), so today is retried every --poll minutes
until the time is up. Datasets land in data/research/datasets and the lab catalogue (feeds/catalogue.json);
the report lands in data/reports/. Facts only: counts and filings, no prices, no returns.
"""
import json
import time
from datetime import date, datetime, timedelta, timezone

import ops
import research
import spider
from adapters import sec

REPORTS = spider.DATA_DIR.parent / "reports"
FAMILIES = ("INS", "ACT", "13F", "F144")


def forward_start(family):
    _, cal = research.calendar_for(family)
    return date.fromisoformat(cal["FORWARD"][0])


def days_done(family):
    """EDGAR days whose daily index a COMPLETE FORWARD dataset of this family has read."""
    done = set()
    for m in research.manifests(research.RESEARCH_DIR):
        if m["family"] == family and m["environment"] == "FORWARD" and m["status"] == "COMPLETE":
            done |= set(m.get("index_dates") or [])
    return done


def todo(family, today=None):
    today = today or datetime.now(research.EASTERN).date()  # same clock as check_job: EDGAR days are Eastern
    d, out, done = forward_start(family), [], days_done(family)
    while d <= today:
        if sec.business_day(d) and d.isoformat() not in done:
            out.append(d)
        d += timedelta(days=1)
    return out


def acquire(family, day, deadline, log):
    """One FORWARD acquisition for one EDGAR day, bounded by the run's deadline."""
    left = deadline - time.monotonic()
    if left < 60:
        return None
    job = {"source": "sec", "family": family, "environment": "FORWARD", "start": day.isoformat(), "end": day.isoformat()}
    research.check_job(family, "FORWARD", day, day)
    cfg = spider.Config(start_url=sec.BASE + "/", depth=3, delay=0.2, max_pages=100_000, max_runtime=left,
                        max_response=20_000_000, max_total=2_000_000_000)
    t0 = time.monotonic()
    acq = research.Acquisition(job, cfg, live=False)
    acq.run()
    ds = acq.finalize()
    row = {"family": family, "day": day.isoformat(), "job": acq.crawl_id, "status": acq.status,
           "seconds": round(time.monotonic() - t0), "documents": acq.rstats["documents"],
           "dataset": ds["dataset_id"] if ds else None, "dataset_status": ds["status"] if ds else None,
           "events": ds["record_count"] if ds else 0, "quarantined": ds["quarantine_count"] if ds else 0,
           "published": day.isoformat() in days_done(family)}
    log(f"{family} {day}: {acq.status}, {row['events']} events, {row['quarantined']} quarantined"
        + ("" if row["published"] else " (daily index not published yet; will retry)"))
    return row


def run(minutes=60, families=FAMILIES, poll=15, log=print, sleep=time.sleep):
    """Process every pending day once, then re-poll unpublished days every `poll` minutes until time is up."""
    sec.user_agent()  # fail now, not an hour in, if the SEC contact is missing
    started = datetime.now(timezone.utc)
    deadline = time.monotonic() + minutes * 60
    rows, tried = [], set()
    log(f"autopilot: {minutes:.0f} min, families {', '.join(families)}, FORWARD window only")
    while time.monotonic() < deadline - 60:
        pending = [(f, d) for f in families for d in todo(f)]
        if not pending:
            log("everything in the FORWARD window is collected")
            break
        batch = [p for p in pending if p not in tried]
        if not batch:  # only unpublished days left: wait for EDGAR, then try them again
            wait = min(poll * 60, deadline - 60 - time.monotonic())
            if wait <= 0:
                break
            log(f"waiting {wait / 60:.0f} min for EDGAR to publish: "
                f"{', '.join(sorted({f'{f} {d}' for f, d in pending}))}")
            sleep(wait)
            tried.clear()
            continue
        for f, d in batch:
            tried.add((f, d))
            row = acquire(f, d, deadline, log)
            if row is None:
                break
            rows.append(row)
    try:
        log(f"search index: {ops.rebuild_index()['total']} entries")
    except Exception as e:  # noqa: BLE001 — the index is derived; never lose the report over it
        log(f"search index not updated: {e}")
    return report(started, minutes, families, rows)


# ---------- report ----------
def _num(s):
    try:
        return float(str(s).replace(",", ""))
    except (TypeError, ValueError):
        return None


def window_datasets(families):
    """The newest COMPLETE FORWARD dataset for each (family, EDGAR day) collected so far."""
    best = {}
    for m in research.manifests(research.RESEARCH_DIR):
        if m["family"] in families and m["environment"] == "FORWARD" and m["status"] == "COMPLETE":
            for d in m.get("index_dates") or []:
                k = (m["family"], d)
                if k not in best or m["created_at"] > best[k]["created_at"]:
                    best[k] = m
    return [{"family": f, "day": d, "dataset": m["dataset_id"], "events": m["record_count"],
             "quarantined": m["quarantine_count"]} for (f, d), m in sorted(best.items())]


def summarize(rows):
    """Findings from the given datasets (filings as filed; no prices joined, no returns)."""
    seen, out = set(), {"INS": {"purchases": [], "sales": [], "filings": 0}, "ACT": [], "13F": [], "F144": []}
    for r in rows:
        did = r.get("dataset")
        if not did or did in seen:
            continue
        seen.add(did)
        for line in (research.RESEARCH_DIR / "datasets" / did / "events.jsonl").read_text().splitlines():
            e = json.loads(line)
            if r["family"] == "INS":
                out["INS"]["filings"] += 1
                det = e.get("details") or {}
                owner = (det.get("owners") or [{}])[0]
                role = ", ".join(x for x, k in (("director", "is_director"), ("officer", "is_officer"),
                                                 ("10% owner", "is_ten_percent_owner")) if owner.get(k) in ("1", "true"))
                for t in det.get("non_derivative") or []:
                    if t.get("code") not in ("P", "S"):
                        continue
                    sh, px = _num(t.get("shares")), _num(t.get("price_per_share"))
                    item = {"issuer": det.get("issuer_name") or e.get("company"), "ticker": det.get("ticker_as_filed"),
                            "owner": owner.get("name"), "role": role or owner.get("officer_title") or "",
                            "shares": t.get("shares"), "price": t.get("price_per_share"),
                            "value_as_filed": round(sh * px) if sh and px else None, "date": t.get("transaction_date"),
                            "accepted_at": e["accepted_at"], "event_id": e["event_id"]}
                    out["INS"]["purchases" if t["code"] == "P" else "sales"].append(item)
            elif r["family"] == "F144":
                det = e.get("details") or {}
                s0 = (det.get("securities") or [{}])[0]
                out["F144"].append({"issuer": det.get("issuer_name") or e.get("company"), "person": det.get("person"),
                                    "relationship": ", ".join(det.get("relationships") or []),
                                    "units": s0.get("units_to_sell"), "value": s0.get("aggregate_market_value"),
                                    "approx_sale_date": s0.get("approx_sale_date"), "accepted_at": e["accepted_at"],
                                    "event_id": e["event_id"]})
            else:
                ents = {x.get("role"): x.get("name") for x in e.get("entities") or []}
                out[r["family"]].append({"form": e.get("form"), "accepted_at": e["accepted_at"],
                                         "subject": ents.get("SUBJECT-COMPANY"),
                                         "filer": ents.get("FILED-BY") or ents.get("FILER") or e.get("company"),
                                         "event_id": e["event_id"]})
    for k in ("purchases", "sales"):
        out["INS"][k].sort(key=lambda x: -(x["value_as_filed"] or 0))
    return out


def report(started, minutes, families, rows):
    REPORTS.mkdir(parents=True, exist_ok=True)
    collected = window_datasets(families)
    s = summarize(collected)
    stamp = started.strftime("%Y%m%dT%H%M%SZ")
    pending = {f: [d.isoformat() for d in todo(f)] for f in families}
    last = {}
    for r in rows:  # one row per (family, day): the last attempt, with how many attempts it took
        k = (r["family"], r["day"])
        last[k] = r | {"attempts": last.get(k, {}).get("attempts", 0) + 1}
    data = {"started_at": started.isoformat(timespec="seconds"), "finished_at": spider.now_iso(), "minutes": minutes,
            "families": list(families), "jobs": rows, "collected": collected, "pending_days": pending, "findings": s,
            "rules": "FORWARD window only; holdout sealed; values are as filed (shares x price), not returns"}
    jpath = REPORTS / f"auto-{stamp}.json"
    spider.atomic_write(jpath, json.dumps(data, indent=1))
    ins = s["INS"]
    md = [f"# Spider autopilot report {started:%Y-%m-%d %H:%M} UTC", "",
          f"Ran {minutes:.0f} min · families {', '.join(families)} · FORWARD window only (holdout sealed) · "
          f"facts as filed, no prices joined, no returns.", "", "## This run", "",
          "| family | EDGAR day | result | attempts | events | quarantined |", "|---|---|---|---|---|---|"]
    md += [f"| {r['family']} | {r['day']} | {'collected' if r['published'] else 'index not published yet'} | "
           f"{r['attempts']} | {r['events']} | {r['quarantined']} |" for r in last.values()] or ["| - | - | nothing new | | | |"]
    md += ["", "## FORWARD window collected so far (findings below cover all of it)", "",
           "| family | EDGAR day | events | quarantined | dataset |", "|---|---|---|---|---|"]
    md += [f"| {c['family']} | {c['day']} | {c['events']} | {c['quarantined']} | `{c['dataset']}` |" for c in collected]
    md += ["", "Still pending (EDGAR has not published these daily indexes yet): " +
           ("; ".join(f"{f}: {', '.join(v)}" for f, v in pending.items() if v) or "none"), ""]
    if "INS" in families:
        md += ["## INS: insider open-market transactions (Form 4, code P / S)", "",
               f"{ins['filings']} filings · {len(ins['purchases'])} purchase rows · {len(ins['sales'])} sale rows "
               "(sales are the raw input for INS-S; its opportunistic-sale rule is not applied here).", "",
               "### Largest purchases by value as filed", "", "| issuer | ticker | insider | role | shares | price | accepted |",
               "|---|---|---|---|---|---|---|"]
        md += [f"| {p['issuer']} | {p['ticker'] or ''} | {p['owner']} | {p['role']} | {p['shares']} | {p['price'] or '-'} | "
               f"{p['accepted_at']} |" for p in ins["purchases"][:25]] or ["| none | | | | | | |"]
        md += ["", "### Largest sales by value as filed", "", "| issuer | ticker | insider | role | shares | price | accepted |",
               "|---|---|---|---|---|---|---|"]
        md += [f"| {p['issuer']} | {p['ticker'] or ''} | {p['owner']} | {p['role']} | {p['shares']} | {p['price'] or '-'} | "
               f"{p['accepted_at']} |" for p in ins["sales"][:15]] or ["| none | | | | | | |"]
        md.append("")
    if "ACT" in families:
        md += ["## ACT: activist 13D filings", "", "| form | target | filed by | accepted |", "|---|---|---|---|"]
        md += [f"| {a['form']} | {a['subject']} | {a['filer']} | {a['accepted_at']} |" for a in s["ACT"]] or ["| none | | | |"]
        md.append("")
    if "13F" in families:
        md += ["## 13F: institutional holdings filings", "", f"{len(s['13F'])} filings. Holdings tables are not parsed "
               "(header-only acquisition); filers:", ""]
        md += [f"- {x['filer']} ({x['form']}, {x['accepted_at']})" for x in s["13F"][:40]]
        md.append("")
    if "F144" in families:
        f144 = sorted(s["F144"], key=lambda x: -(_num(x["value"]) or 0))
        md += ["## F144: notices of proposed sale (Form 144)", "", f"{len(f144)} notices (intentions to sell, as filed; "
               "whether the sale happened is a later Form 4 question for RET-144). Largest by stated value:", "",
               "| issuer | person | relationship | units | value as filed | approx. sale date | accepted |",
               "|---|---|---|---|---|---|---|"]
        md += [f"| {x['issuer']} | {x['person']} | {x['relationship']} | {x['units']} | {x['value']} | "
               f"{x['approx_sale_date']} | {x['accepted_at']} |" for x in f144[:25]] or ["| none | | | | | | |"]
        md.append("")
    md += ["## For the lab", "", "- Datasets: `~/research-spider/data/research/datasets/` (immutable, hashed); catalogue "
           "`feeds/catalogue.json`; verify with `spider verify`, trace any event with `spider trace EVENT_ID`.",
           f"- Machine-readable report: `{jpath}`", ""]
    mpath = REPORTS / f"auto-{stamp}.md"
    spider.atomic_write(mpath, "\n".join(md))
    return mpath, data
