"""Research layer tests on a synthetic local EDGAR (no real SEC traffic)."""
import json
import os
import stat
from datetime import date
from pathlib import Path

import pytest

from test_spider import mon, site  # noqa: F401  (fixtures)
import archive
import monitor
import research
import safety
import spider
from adapters import sec

UA = "Synthetic Tester synthetic-contact@example.invalid"
DAY = "20151127"


def form4_txt(acc, name="SYNTH CORP", issuer_cik="0000000101", owner_cik="0000000202", form="4", accepted="20151127142839",
              filed=DAY, period="20151124", xml_issuer=None, extra_issuer="", xml=True, doctype=""):
    xml_part = f"""<XML>
<?xml version="1.0"?>{doctype}
<ownershipDocument>
<documentType>{form}</documentType><periodOfReport>2015-11-24</periodOfReport>
<issuer><issuerCik>{xml_issuer or issuer_cik}</issuerCik><issuerName>{name}</issuerName>
<issuerTradingSymbol>SYN</issuerTradingSymbol></issuer>
<reportingOwner><reportingOwnerId><rptOwnerCik>{owner_cik}</rptOwnerCik><rptOwnerName>DOE JANE</rptOwnerName>
</reportingOwnerId><reportingOwnerRelationship><isDirector>1</isDirector><isOfficer>0</isOfficer>
<isTenPercentOwner>0</isTenPercentOwner><isOther>0</isOther></reportingOwnerRelationship></reportingOwner>
<nonDerivativeTable><nonDerivativeTransaction><securityTitle><value>Common Stock</value></securityTitle>
<transactionDate><value>2015-11-24</value></transactionDate><transactionCoding><transactionCode>P</transactionCode>
</transactionCoding><transactionAmounts><transactionShares><value>1000</value></transactionShares>
<transactionPricePerShare><footnoteId id="F1"/></transactionPricePerShare>
<transactionAcquiredDisposedCode><value>A</value></transactionAcquiredDisposedCode></transactionAmounts>
<postTransactionAmounts><sharesOwnedFollowingTransaction><value>5000.50</value></sharesOwnedFollowingTransaction>
</postTransactionAmounts><ownershipNature><directOrIndirectOwnership><value>D</value></directOrIndirectOwnership>
</ownershipNature></nonDerivativeTransaction></nonDerivativeTable>
</ownershipDocument>
</XML>""" if xml else ""
    return f"""<SEC-DOCUMENT>{acc}.txt : {filed}
<SEC-HEADER>{acc}.hdr.sgml : {filed}
<ACCEPTANCE-DATETIME>{accepted}
ACCESSION NUMBER:\t\t{acc}
CONFORMED SUBMISSION TYPE:\t{form}
PUBLIC DOCUMENT COUNT:\t\t1
CONFORMED PERIOD OF REPORT:\t{period}
FILED AS OF DATE:\t\t{filed}

ISSUER:\t\t

\tCOMPANY DATA:\t
\t\tCOMPANY CONFORMED NAME:\t\t\t{name}
\t\tCENTRAL INDEX KEY:\t\t\t{issuer_cik}
{extra_issuer}
REPORTING-OWNER:\t

\tOWNER DATA:\t
\t\tCOMPANY CONFORMED NAME:\t\t\tDOE JANE
\t\tCENTRAL INDEX KEY:\t\t\t{owner_cik}
</SEC-HEADER>
<DOCUMENT>
<TYPE>{form}
{xml_part}
</DOCUMENT>
</SEC-DOCUMENT>
""".encode()


def hdr_sgml(acc, form="SC 13D", accepted="20151127172636", filed=DAY, subject="0000000303", filer="0000000404"):
    return f"""<SEC-HEADER>{acc}.hdr.sgml : {filed}
<ACCEPTANCE-DATETIME>{accepted}
<ACCESSION-NUMBER>{acc}
<TYPE>{form}
<PUBLIC-DOCUMENT-COUNT>2
<FILING-DATE>{filed}
<SUBJECT-COMPANY>
<COMPANY-DATA>
<CONFORMED-NAME>Target Inc.
<CIK>{subject}
</COMPANY-DATA>
<FORMER-COMPANY>
<FORMER-CONFORMED-NAME>Old Target
</FORMER-COMPANY>
</SUBJECT-COMPANY>
<FILED-BY>
<COMPANY-DATA>
<CONFORMED-NAME>Activist LP
<CIK>{filer}
</COMPANY-DATA>
</FILED-BY>
</SEC-HEADER>
""".encode()


def idx_row(form, company, cik, filed, acc):
    return f"{form:<12}{company:<62}{cik:<12}{filed:<12}edgar/data/{cik}/{acc}.txt         "


@pytest.fixture
def edgar(site, monkeypatch, tmp_path):
    """A synthetic EDGAR: quarter listing, one daily index, filings. Returns (site, run) where run(family, ...)
    executes an acquisition and returns it."""
    monkeypatch.setattr(sec, "BASE", site.base)
    monkeypatch.setenv("SPIDER_SEC_USER_AGENT", UA)
    monkeypatch.delenv("QRL_SEC_USER_AGENT", raising=False)
    site.routes["/robots.txt"] = (200, {"Content-Type": "text/plain"}, b"User-agent: *\nDisallow: /cgi-bin\n")
    site.agents = []
    orig = site.on_hit
    site.routes["/Archives/edgar/daily-index/2015/QTR4/index.json"] = (200, {"Content-Type": "application/json"}, json.dumps(
        {"directory": {"item": [{"name": "form.20151125.idx"}, {"name": f"form.{DAY}.idx"}, {"name": "index.json"}]}}).encode())
    rows = [idx_row("10-K", "OTHER CO", "999", DAY, "0000000999-15-000001"),
            idx_row("4", "SYNTH CORP", "101", DAY, "0000000101-15-000001"),
            idx_row("4", "DOE JANE", "202", DAY, "0000000101-15-000001"),  # same filing, second filer row
            idx_row("4/A", "SYNTH CORP", "101", DAY, "0000000101-15-000002"),
            idx_row("SC 13D", "Target Inc.", "303", DAY, "0000000404-15-000001"),
            idx_row("SC 13D/A", "Target Inc.", "303", "20151126", "0000000404-15-000002")]  # wrong date for this index
    site.routes[f"/Archives/edgar/daily-index/2015/QTR4/form.{DAY}.idx"] = (
        200, {"Content-Type": "application/octet-stream"},
        ("Description: synthetic\n\nForm Type   Company Name   CIK   Date Filed  File Name\n" + "-" * 80 + "\n"
         + "\n".join(rows) + "\n").encode())
    site.routes["/Archives/edgar/data/101/0000000101-15-000001.txt"] = (
        200, {"Content-Type": "text/plain"}, form4_txt("0000000101-15-000001"))
    site.routes["/Archives/edgar/data/101/0000000101-15-000002.txt"] = (
        200, {"Content-Type": "text/plain"}, form4_txt("0000000101-15-000002", form="4/A", accepted="20151127203000"))
    site.routes["/Archives/edgar/data/303/000000040415000001/0000000404-15-000001.hdr.sgml"] = (
        200, {"Content-Type": "text/sgml"}, hdr_sgml("0000000404-15-000001"))

    def run(family, env="DISCOVERY", start=DAY, end=None, **kw):
        s, e = date.fromisoformat(f"{start[:4]}-{start[4:6]}-{start[6:]}"), None
        e = e or s if end is None else date.fromisoformat(end)
        job = {"source": "sec", "family": family, "environment": env, "start": s.isoformat(), "end": e.isoformat()}
        cfg = spider.Config(start_url=site.base + "/", **{"depth": 3, "delay": 0.01, "retry_delay": 0.01,
                                                          "retries": 1, "max_pages": 1000, **kw})
        acq = research.Acquisition(job, cfg, data_dir=tmp_path / "spider", research_dir=tmp_path / "research", live=False)
        acq.ip_blocked = lambda ip: None if ip == "127.0.0.1" else safety.ip_blocked(ip)
        acq.run()
        acq.finalize()
        return acq
    yield site, run
    site.on_hit = orig


def events(acq):
    d = acq.research_dir / "datasets" / acq.dataset["dataset_id"]
    return [json.loads(x) for x in (d / "events.jsonl").read_text().splitlines()], \
           [json.loads(x) for x in (d / "quarantine.jsonl").read_text().splitlines()], \
           json.loads((d / "manifest.json").read_text())


# ---------- end to end ----------
def test_ins_end_to_end(edgar, tmp_path):
    site, run = edgar
    acq = run("INS")
    assert acq.status == "completed"
    evs, quar, man = events(acq)
    assert [e["event_id"] for e in evs] == ["sec:0000000101-15-000001", "sec:0000000101-15-000002"]
    e = evs[0]
    assert e["event_type"] == "INS" and e["form"] == "4" and e["cik"] == "0000000101" and e["company"] == "SYNTH CORP"
    assert e["accepted_at"] == "2015-11-27T19:28:39Z"  # 14:28:39 EST = UTC-5
    assert e["acceptance_raw"] == "20151127142839" and e["filing_date"] == "2015-11-27"
    assert set(e["times"]) == research.TIME_KEYS
    assert e["times"]["publication_time"] is None and e["times"]["effective_time"] is None
    assert e["times"]["event_time"] == "2015-11-24" and e["times"]["retrieval_time"]
    t = e["details"]["non_derivative"][0]
    assert t["code"] == "P" and t["shares"] == "1000" and t["shares_owned_after"] == "5000.50"
    assert t["price_per_share"] is None  # footnote only: not invented
    assert e["details"]["ticker_as_filed"] == "SYN" and e["details"]["owners"][0]["is_director"] == "1"
    assert e["parser_version"] == sec.PARSER_VERSION and e["schema_version"] == sec.SCHEMA_VERSION
    # the 13D rows were not fetched for INS; the doubly listed filing was fetched once
    assert site.count("/Archives/edgar/data/101/0000000101-15-000001.txt") == 1
    assert site.count("/Archives/edgar/data/303/000000040415000001/0000000404-15-000001.hdr.sgml") == 0
    assert site.count("/Archives/edgar/daily-index/2015/QTR4/form.20151125.idx") == 0  # outside the window
    assert man["status"] == "COMPLETE" and man["record_count"] == 2 and man["quarantine_count"] == 0
    assert man["environment"] == "DISCOVERY" and man["window"]["start"] == "2015-11-27"
    assert man["index_dates"] == ["2015-11-27"] and man["documents"] == 4
    assert {e["raw_sha256"] for e in evs} <= set(man["raw_hashes"])
    cat = json.loads((acq.research_dir / "feeds" / "catalogue.json").read_text())
    assert cat["datasets"][0]["dataset_id"] == man["dataset_id"]
    assert research.verify(acq.research_dir) == {man["dataset_id"]: []}


def test_act_header_only(edgar):
    site, run = edgar
    acq = run("ACT")
    evs, quar, man = events(acq)
    assert len(evs) == 1
    e = evs[0]
    assert e["form"] == "SC 13D" and e["cik"] == "0000000303" and e["company"] == "Target Inc."
    assert [x["role"] for x in e["entities"]] == ["SUBJECT-COMPANY", "FILED-BY"]
    assert e["entities"][0]["name"] == "Target Inc."  # not the FORMER-CONFORMED-NAME
    assert e["times"]["event_time"] is None and "unknown" in e["time_basis"]["event_time"]
    assert e["accepted_at"] == "2015-11-27T22:26:36Z"
    # the row listed under another date is quarantined, never fetched or re-dated
    assert [q["reasons"][0] for q in quar] == ["parse-error: index rows disagree with each other or with the "
                                               "2015-11-27 index: forms ['SC 13D/A'], dates ['20151126']"]
    assert site.count("/Archives/edgar/data/303/000000040415000002/0000000404-15-000002.hdr.sgml") == 0


def test_user_agent_sent_but_never_stored(edgar, tmp_path):
    site, run = edgar
    seen = []
    site.on_hit = lambda p: None
    import http.server
    orig = http.server.BaseHTTPRequestHandler.parse_request

    def spy(self):
        ok = orig(self)
        seen.append(self.headers.get("User-Agent"))
        return ok
    http.server.BaseHTTPRequestHandler.parse_request = spy
    try:
        run("INS")
    finally:
        http.server.BaseHTTPRequestHandler.parse_request = orig
    assert seen and all(s == UA for s in seen)
    for p in tmp_path.rglob("*"):
        if p.is_file():
            assert b"synthetic-contact" not in p.read_bytes(), p


def test_missing_user_agent_refused(monkeypatch):
    monkeypatch.delenv("SPIDER_SEC_USER_AGENT", raising=False)
    monkeypatch.delenv("QRL_SEC_USER_AGENT", raising=False)
    with pytest.raises(SystemExit):
        sec.user_agent()


def test_failed_filing_makes_dataset_incomplete(edgar):
    site, run = edgar
    site.routes["/Archives/edgar/data/101/0000000101-15-000002.txt"] = (403, {}, b"denied")
    acq = run("INS")
    evs, quar, man = events(acq)
    assert man["status"] == "INCOMPLETE" and len(evs) == 1
    assert man["missing"][0]["url"].endswith("0000000101-15-000002.txt") and man["missing"][0]["reason"] == 403


def test_stopped_job_builds_no_dataset_and_resumes(edgar, tmp_path):
    site, run = edgar
    acq = run("INS", max_runtime=0.0001)
    assert acq.status == "limit-reached" and acq.dataset is None
    assert not (acq.research_dir / "datasets").exists()


# ---------- timestamps ----------
@pytest.mark.parametrize("raw,want", [
    ("20151127142839", "2015-11-27T19:28:39Z"),   # EST
    ("20150715120000", "2015-07-15T16:00:00Z"),   # EDT
    ("20151231235959", "2016-01-01T04:59:59Z"),   # crosses the UTC date (and a firewall year boundary)
])
def test_acceptance_utc(raw, want):
    assert sec.acceptance_utc(raw) == (want, None)


@pytest.mark.parametrize("raw", ["20151101013000", "20150308023000", "2015112714", "", None])
def test_acceptance_ambiguous_or_malformed(raw):
    t, problem = sec.acceptance_utc(raw)
    assert t is None and problem


def test_text_and_sgml_headers_agree():
    acc = "0000000404-15-000001"
    sg = sec.parse_sgml_header(hdr_sgml(acc).decode())
    tx = sec.parse_text_header(f"""<SEC-HEADER>x
<ACCEPTANCE-DATETIME>20151127172636
ACCESSION NUMBER:\t\t{acc}
CONFORMED SUBMISSION TYPE:\tSC 13D
FILED AS OF DATE:\t\t{DAY}

SUBJECT COMPANY:\t

\tCOMPANY DATA:\t
\t\tCOMPANY CONFORMED NAME:\t\t\tTarget Inc.
\t\tCENTRAL INDEX KEY:\t\t\t0000000303

\tFORMER COMPANY:\t
\t\tFORMER CONFORMED NAME:\tOld Target

FILED BY:\t

\tCOMPANY DATA:\t
\t\tCOMPANY CONFORMED NAME:\t\t\tActivist LP
\t\tCENTRAL INDEX KEY:\t\t\t0000000404
</SEC-HEADER>""")
    for k in ("acceptance_raw", "accession", "form", "filing_date", "entities"):
        assert sg[k] == tx[k], k


# ---------- validation and quarantine ----------
def _quarantine_case(edgar, path, body, family="INS"):
    site, run = edgar
    site.routes[path] = (200, {"Content-Type": "text/plain" if family == "INS" else "text/sgml"}, body)
    return events(run(family))


@pytest.mark.parametrize("kw,reason", [
    ({"filed": "20151130"}, "timestamp: header filing date 2015-11-30 differs from index date 2015-11-27"),
    ({"accepted": "20151201100000"}, "timestamp: filing date before acceptance date"),
    ({"accepted": "20151101013000"}, "timestamp: acceptance datetime 20151101013000 is ambiguous"),
    ({"xml_issuer": "0000000999"}, "identifier: XML issuerCik differs from header ISSUER CIK"),
    ({"period": "20151201"}, "timestamp: period of report after filing date"),
    ({"form": "4/A"}, "identifier: header form '4/A' differs from index form '4'"),
    ({"doctype": '<!DOCTYPE x [<!ENTITY a "b">]>'}, "parse-error: ParseError: ownership XML declares a DOCTYPE"),
    ({"extra_issuer": "ISSUER:\t\t\n\n\tCOMPANY DATA:\t\n\t\tCOMPANY CONFORMED NAME:\t\t\tOTHER\n"
                      "\t\tCENTRAL INDEX KEY:\t\t\t0000000555\n"}, "required: cik is empty"),
])
def test_quarantine_reasons(edgar, kw, reason):
    evs, quar, man = _quarantine_case(edgar, "/Archives/edgar/data/101/0000000101-15-000001.txt",
                                      form4_txt("0000000101-15-000001", **kw))
    assert [e["event_id"] for e in evs] == ["sec:0000000101-15-000002"]
    assert len(quar) == 1 and any(r.startswith(reason) for r in quar[0]["reasons"]), quar[0]["reasons"]
    assert man["quarantine_count"] == 1 and man["status"] == "COMPLETE"


def test_retrieved_before_acceptance_is_quarantined(edgar):
    # acceptance in the future relative to the Arch clock: impossible evidence
    site, run = edgar
    evs, quar, man = _quarantine_case(edgar, "/Archives/edgar/data/101/0000000101-15-000001.txt",
                                      form4_txt("0000000101-15-000001", accepted="20991127142839"))
    assert any("retrieved before the SEC accepted it" in r for r in quar[0]["reasons"])


def test_schema_rejects_missing_and_wrong_types(tmp_path):
    rec = {"record_type": "event", "event_id": 5}
    why = research.validate(rec, adapter=sec, family="INS", env="DISCOVERY", start=date(2015, 1, 1),
                            end=date(2015, 12, 31), retrieval_of={}.get, root=tmp_path)
    assert "schema: event_id has type int" in why and "schema: missing field cik" in why


# ---------- duplicates ----------
def test_duplicates_identical_collapse_conflicting_quarantine(edgar):
    site, run = edgar
    acq = run("INS")
    parsed = acq.job_dir / "parsed.jsonl"
    lines = parsed.read_text().splitlines()
    second = json.loads(lines[1])
    with open(parsed, "a") as f:
        f.write(lines[0] + "\n")  # identical re-parse of event 1 (e.g. after a resume): collapses
        f.write(json.dumps(dict(second, raw_sha256="0" * 64)) + "\n")  # event 2 from a different document
    acq.dataset = None
    m = research.build_dataset(acq)
    assert m["duplicates_identical"] == 1 and m["record_count"] == 1
    assert m["quarantine_count"] == 2 and m["quarantine_reasons"] == {"duplicate": 2}  # every conflicting copy


# ---------- hashes, provenance, immutability ----------
def test_archive_write_once_and_retrievals(tmp_path):
    kw = dict(source="sec", url="https://x/a", final_url="https://x/a", status=200,
              headers={"content-type": "text/plain", "set-cookie": "secret"}, job_id="j")
    r1 = archive.store(tmp_path, body=b"abc", retrieved_at="2026-01-01T00:00:00+00:00", **kw)
    r2 = archive.store(tmp_path, body=b"abc", retrieved_at="2026-01-01T00:00:01+00:00", **kw)
    assert r1["sha256"] == r2["sha256"] and r1["retrieval_id"] != r2["retrieval_id"]
    assert "set-cookie" not in r1["headers"]
    blob = archive.blob_path(tmp_path, r1["sha256"])
    assert stat.S_IMODE(blob.stat().st_mode) == 0o444 and blob.read_bytes() == b"abc"
    assert len(archive.load_retrievals(tmp_path)) == 2
    assert len(list(blob.parent.iterdir())) == 1  # no temp files left behind
    os.chmod(blob, 0o644)
    blob.write_bytes(b"tampered")
    with pytest.raises(archive.Corrupt):
        archive.store(tmp_path, body=b"abc", retrieved_at="2026-01-01T00:00:02+00:00", **kw)
    assert archive.verify_blob(tmp_path, r1["sha256"]) == "raw blob hash mismatch"
    with pytest.raises(ValueError):
        archive.blob_path(tmp_path, "../../etc/passwd")


def test_trace_and_tamper_detection(edgar):
    site, run = edgar
    acq = run("INS")
    root = acq.research_dir
    hit = research.trace("sec:0000000101-15-000001", root)
    assert len(hit) == 1 and hit[0]["chain_ok"]
    assert hit[0]["url"].endswith("/Archives/edgar/data/101/0000000101-15-000001.txt")
    assert hit[0]["retrieval"]["http_status"] == 200
    assert all(hit[0]["checks"].values())
    blob = archive.blob_path(root, hit[0]["sha256"])
    os.chmod(blob, 0o644)
    blob.write_bytes(b"tampered")
    assert not research.trace("sec:0000000101-15-000001", root)[0]["chain_ok"]
    probs = research.verify(root)[acq.dataset["dataset_id"]]
    assert any("raw blob hash mismatch" in p for p in probs)


def test_dataset_immutable_and_content_addressed(edgar):
    site, run = edgar
    acq = run("INS")
    did = acq.dataset["dataset_id"]
    assert research.DATASET_RE.match(did) and did.startswith("sec-ins-discovery-20151127-20151127-")
    d = acq.research_dir / "datasets" / did
    for f in d.iterdir():
        assert stat.S_IMODE(f.stat().st_mode) == 0o444
    assert stat.S_IMODE(d.stat().st_mode) == 0o555
    before = (d / "manifest.json").read_bytes()
    acq.dataset = None
    assert research.build_dataset(acq)["dataset_id"] == did  # same content -> same id, nothing rewritten
    assert (d / "manifest.json").read_bytes() == before
    with pytest.raises(PermissionError):
        (d / "events.jsonl").write_text("x")


def test_manifest_fields(edgar):
    _, run = edgar
    _, _, man = events(run("INS"))
    for k in ("dataset_id", "source", "family", "environment", "window", "retrieval_window", "created_at",
              "record_count", "raw_hashes", "parser_version", "schema_version", "status", "files", "parsed",
              "firewall", "missing", "job_id"):
        assert k in man, k
    assert man["firewall"]["sealed"] == {"HOLDOUT": ["2021-01-01", "2025-12-31"]}
    assert man["retrieval_window"]["first"] <= man["retrieval_window"]["last"]


# ---------- research environments and the holdout boundary ----------
D = date.fromisoformat


@pytest.mark.parametrize("env,start,end", [
    ("DISCOVERY", "2006-01-01", "2015-12-31"),
    ("VALIDATION", "2020-12-31", "2020-12-31"),
    ("FORWARD", "2026-10-06", "2026-10-07"),
])
def test_firewall_allows(env, start, end):
    research.check_job("INS", env, D(start), D(end), today=D("2026-10-07"))


@pytest.mark.parametrize("family,env,start,end,msg", [
    ("INS", "HOLDOUT", "2021-01-01", "2021-01-31", "sealed"),
    ("13F", "HOLDOUT", "2022-01-01", "2022-01-01", "sealed"),
    ("INS", "VALIDATION", "2020-12-31", "2021-01-01", "not inside"),   # straddles into the holdout
    ("ACT", "DISCOVERY", "2015-12-31", "2016-01-01", "not inside"),     # discovery must not see validation
    ("INS", "DISCOVERY", "2005-12-31", "2006-01-02", "not inside"),
    ("INS", "FORWARD", "2026-01-01", "2026-01-02", "not inside"),       # unassigned 2026 gap
    ("INS", "FORWARD", "2026-10-06", "2026-10-08", "future"),
    ("INS", "PLAYGROUND", "2010-01-01", "2010-01-01", "unknown research environment"),
    ("FINRA", "DISCOVERY", "2010-01-01", "2010-01-01", "no research calendar"),
    ("INS", "DISCOVERY", "2010-01-02", "2010-01-01", "after end"),
])
def test_firewall_refuses(family, env, start, end, msg):
    with pytest.raises(research.Refused, match=msg):
        research.check_job(family, env, D(start), D(end), today=D("2026-10-07"))


def test_acquisition_refuses_holdout_before_any_request(edgar, tmp_path):
    site, run = edgar
    with pytest.raises(research.Refused, match="sealed"):
        run("INS", env="HOLDOUT", start="20210104")
    assert site.hits == []


def test_sealed_record_quarantined_by_identifier_only(edgar, tmp_path):
    """A record that claims a sealed date (here: a validation job's index serving a 2021 filing date) is
    not examined or stored beyond its identifiers."""
    site, run = edgar
    q = "/Archives/edgar/daily-index/2020/QTR4/"
    site.routes[q + "index.json"] = (200, {"Content-Type": "application/json"},
                                     json.dumps({"directory": {"item": [{"name": "form.20201231.idx"}]}}).encode())
    site.routes[q + "form.20201231.idx"] = (200, {"Content-Type": "application/octet-stream"},
                                            ("-" * 10 + "\n" + idx_row("4", "SYNTH", "101", "20201231", "0000000101-20-000009")).encode())
    site.routes["/Archives/edgar/data/101/0000000101-20-000009.txt"] = (
        200, {"Content-Type": "text/plain"}, form4_txt("0000000101-20-000009", accepted="20210104100000", filed="20210104",
                                                        name="SEALEDCO"))
    acq = run("INS", env="VALIDATION", start="20201231")
    evs, quar, man = events(acq)
    assert evs == [] and quar[0]["reasons"] == ["firewall: filing_date 2021-01-04 is outside VALIDATION (inside sealed HOLDOUT)"]
    assert set(quar[0]["record"]) == {"event_id", "filing_id", "source_url"}
    assert man["environment"] == "VALIDATION" and man["withheld_documents"] == 1
    # the sealed document's content is nowhere: not archived, not parsed, not in state/logs, not served
    secret = (b"SEALEDCO", b"20210104100000", b"DOE JANE")
    for f in tmp_path.rglob("*"):
        if f.is_file():
            assert not any(x in f.read_bytes() for x in secret), f
    sha = __import__("hashlib").sha256(site.routes["/Archives/edgar/data/101/0000000101-20-000009.txt"][2]).hexdigest()
    assert not archive.blob_path(acq.research_dir, sha).exists() and sha not in man["raw_hashes"]
    assert research.verify(acq.research_dir) == {man["dataset_id"]: []}


def test_environments_file_matches_lab_calendar():
    cal = research.calendars()["sec-equity"]
    assert cal["DISCOVERY"] == ["2006-01-01", "2015-12-31"] and cal["VALIDATION"] == ["2016-01-01", "2020-12-31"]
    assert cal["HOLDOUT"] == ["2021-01-01", "2025-12-31"] and cal["sealed"] == ["HOLDOUT"]


# ---------- live views ----------
def test_snapshot_and_terminal_render(edgar):
    _, run = edgar
    acq = run("INS")
    s = acq.snapshot()
    assert s["research"]["stats"]["validated"] == 2 and s["research"]["dataset"]["status"] == "COMPLETE"
    out = spider.render(s)
    assert "RESEARCH  source sec  family INS  environment DISCOVERY" in out and "validated 2" in out


def test_monitor_research_endpoint(edgar, mon, monkeypatch):
    _, run = edgar
    acq = run("INS")
    monkeypatch.setattr(research, "RESEARCH_DIR", acq.research_dir)
    monkeypatch.setattr(monitor, "RESEARCH_DIR", acq.research_dir)
    import http.client
    c = http.client.HTTPConnection("127.0.0.1", mon)
    c.request("GET", "/api/research")
    r = json.loads(c.getresponse().read())
    assert r["environments"]["HOLDOUT"]["sealed"] and r["environments"]["DISCOVERY"]["events"] == 2
    assert r["datasets"][0]["health"] == "ok" and r["sources"]["sec"]["status"] == "ready"
    assert "fed" in r["sources"] and "finra" in r["sources"]


# ---------- Codex round 1 regressions ----------
def test_index_rows_grouped_before_dedup():
    """A bad row listed first must not hide a good one, and disagreeing rows are quarantined, not resolved."""
    hdr = "-" * 10 + "\n"
    good = idx_row("4", "A", "1", DAY, "0000000001-15-000001")
    bad_first = idx_row("4", "A", "2", "20151126", "0000000001-15-000001")
    kids, bad = sec._day("u", date(2015, 11, 27), (hdr + bad_first + "\n" + good).encode(), "INS")
    assert kids == [] and "dates ['20151126', '20151127']" in bad[0]["error"]
    mixed = idx_row("4/A", "A", "2", DAY, "0000000001-15-000001")
    kids, bad = sec._day("u", date(2015, 11, 27), (hdr + good + "\n" + mixed).encode(), "INS")
    assert kids == [] and "forms ['4', '4/A']" in bad[0]["error"]
    two = idx_row("4", "B", "202", DAY, "0000000001-15-000001")
    kids, bad = sec._day("u", date(2015, 11, 27), (hdr + good + "\n" + two).encode(), "INS")
    assert len(kids) == 1 and bad == [] and kids[0][1]["form"] == "4"


@pytest.mark.parametrize("accepted,filed,ok", [
    ("20151127142839", "20151127", True),    # same day
    ("20151125180201", "20151127", True),    # after 17:30 Wed, Thanksgiving Thu -> Fri (real case)
    ("20151127180000", "20151130", True),    # after hours Fri -> Mon
    ("20151128110000", "20151130", True),    # Saturday -> Mon
    ("20151127100000", "20151130", False),   # Friday morning should be filed Friday
    ("20151123180000", "20151127", False),   # skips business days
    ("20151105180000", "20151109", False),   # Thu after hours -> Mon, but Fri 11-06 was a business day
    ("20151110180000", "20151112", True),    # Tue after hours -> Thu: Veterans Day Wed
    ("20211231180000", "20220103", True),    # Fri Dec 31 2021 was a holiday (New Year observed) itself
    ("20210618100000", "20210621", True),    # Juneteenth observed Fri 2021-06-18: non-business day -> Mon
    ("20151109180000", "20151111", False),   # Mon after hours must be filed Tue, not on the holiday
])
def test_filing_lag_rule(accepted, filed, ok):
    t, _ = sec.acceptance_utc(accepted)
    fd = f"{filed[:4]}-{filed[4:6]}-{filed[6:]}"
    why = sec.validate({"event_type": "INS", "form": "4", "index_form": "4", "filing_id": "0000000001-15-000001",
                        "event_id": "sec:0000000001-15-000001", "source_url": "x/0000000001-15-000001.txt",
                        "cik": "0000000001", "accepted_at": t, "filing_date": fd, "index_date": fd,
                        "entities": [{"cik": "0000000001"}], "index_ciks": [1]})
    assert (why == []) == ok, why


def test_children_keep_metadata_in_saved_state(edgar):
    _, run = edgar
    acq = run("INS", max_pages=2)  # stops after the index: filings are still queued
    state = json.loads(acq.state_path.read_text())
    queued = [p for u, p in state["pages"].items() if u.endswith(".txt")]
    assert queued and all(p["state"] == "queued" and p["meta"]["index_date"] == "2015-11-27" for p in queued)


def test_catalogue_repaired_when_dataset_already_exists(edgar):
    _, run = edgar
    acq = run("INS")
    cat = acq.research_dir / "feeds" / "catalogue.json"
    cat.unlink()  # as if the process died between the dataset rename and the catalogue write
    research.build_dataset(acq)
    assert [d["dataset_id"] for d in json.loads(cat.read_text())["datasets"]] == [acq.dataset["dataset_id"]]


def test_redirected_document_is_quarantined(edgar):
    site, run = edgar
    site.routes["/Archives/edgar/data/101/0000000101-15-000001.txt"] = (301, {"Location": "/moved.txt"}, b"")
    site.routes["/moved.txt"] = (200, {"Content-Type": "text/plain"}, form4_txt("0000000101-15-000001"))
    evs, quar, _ = events(run("INS"))
    assert any("served from a redirect" in r for r in quar[0]["reasons"])


def test_trace_detects_edited_parsed_file(edgar):
    _, run = edgar
    acq = run("INS")
    parsed = acq.job_dir / "parsed.jsonl"
    parsed.write_text(parsed.read_text().replace("SYNTH CORP", "OTHER CORP"))
    hit = research.trace("sec:0000000101-15-000001", acq.research_dir)[0]
    assert not hit["chain_ok"] and not hit["checks"]["parsed file matches manifest"]
    assert not hit["checks"]["parsed record identical to event"]


def test_retrieval_ids_unique_for_identical_fetches(tmp_path):
    kw = dict(source="sec", url="u", final_url="u", status=200, headers={}, body=b"x",
              retrieved_at="2026-01-01T00:00:00+00:00", job_id="j")
    assert archive.store(tmp_path, **kw)["retrieval_id"] != archive.store(tmp_path, **kw)["retrieval_id"]
    assert len(archive.load_retrievals(tmp_path)) == 2


# ---------- Codex round 2 regressions ----------
def test_unparseable_sealed_filing_is_withheld(edgar, tmp_path):
    """A sealed filing whose XML fails to parse must still be judged by its header date and never archived."""
    site, run = edgar
    q = "/Archives/edgar/daily-index/2020/QTR4/"
    site.routes[q + "index.json"] = (200, {"Content-Type": "application/json"},
                                     json.dumps({"directory": {"item": [{"name": "form.20201231.idx"}]}}).encode())
    site.routes[q + "form.20201231.idx"] = (200, {"Content-Type": "application/octet-stream"},
                                            ("-" * 10 + "\n" + idx_row("4", "X", "101", "20201231", "0000000101-20-000009")).encode())
    body = form4_txt("0000000101-20-000009", accepted="20210104100000", filed="20210104", name="SEALEDCO",
                     doctype="<!DOCTYPE x>")
    site.routes["/Archives/edgar/data/101/0000000101-20-000009.txt"] = (200, {"Content-Type": "text/plain"}, body)
    acq = run("INS", env="VALIDATION", start="20201231")
    _, quar, man = events(acq)
    assert quar[0]["reasons"][0].startswith("firewall: filing_date 2021-01-04 is outside VALIDATION")
    assert not archive.blob_path(acq.research_dir, __import__("hashlib").sha256(body).hexdigest()).exists()
    for f in tmp_path.rglob("*"):
        if f.is_file():
            assert b"SEALEDCO" not in f.read_bytes(), f


def test_filing_without_readable_date_is_withheld_fail_closed(edgar):
    site, run = edgar
    site.routes["/Archives/edgar/data/101/0000000101-15-000001.txt"] = (200, {"Content-Type": "text/plain"}, b"garbage")
    _, quar, man = events(run("INS"))
    assert quar[0]["reasons"] == ["firewall: filing_date not established by the document; withheld (fail closed)"]
    assert man["withheld_documents"] == 1


def test_in_window_parse_error_is_archived_and_quarantined(edgar):
    site, run = edgar
    body = form4_txt("0000000101-15-000001", doctype="<!DOCTYPE x>")
    site.routes["/Archives/edgar/data/101/0000000101-15-000001.txt"] = (200, {"Content-Type": "text/plain"}, body)
    acq = run("INS")
    _, quar, man = events(acq)
    assert quar[0]["reasons"][0].startswith("parse-error: ParseError: ownership XML declares a DOCTYPE")
    assert archive.blob_path(acq.research_dir, __import__("hashlib").sha256(body).hexdigest()).exists()


def test_index_cik_missing_from_header_is_quarantined(edgar):
    site, run = edgar
    site.routes["/Archives/edgar/data/101/0000000101-15-000001.txt"] = (
        200, {"Content-Type": "text/plain"}, form4_txt("0000000101-15-000001", owner_cik="0000000999"))
    _, quar, _ = events(run("INS"))
    assert any("index lists CIKs [202]" in r for r in quar[0]["reasons"])


def test_index_row_choice_is_order_independent():
    hdr = "-" * 10 + "\n"
    a = idx_row("4", "A", "202", DAY, "0000000001-15-000001")
    b = idx_row("4", "B", "101", DAY, "0000000001-15-000001")
    k1, _ = sec._day("u", date(2015, 11, 27), (hdr + a + "\n" + b).encode(), "INS")
    k2, _ = sec._day("u", date(2015, 11, 27), (hdr + b + "\n" + a).encode(), "INS")
    assert k1 == k2 and "/data/101/" in k1[0][0] and k1[0][1]["index_ciks"] == [101, 202]


def test_resume_without_child_metadata_rereads_index(edgar, tmp_path):
    site, run = edgar
    acq = run("INS", max_pages=2)
    state = json.loads(acq.state_path.read_text())
    for u, p in state["pages"].items():
        p.pop("meta", None) if u.endswith(".txt") else None  # as saved by a version without child metadata
    state["status"] = "stopped"
    cfg = spider.Config(**{k: v for k, v in state["config"].items() if k in spider.Config.__dataclass_fields__})
    cfg.max_pages = 1000
    again = research.Acquisition(acq.job, cfg, data_dir=tmp_path / "spider", research_dir=tmp_path / "research",
                                 resume_state=state, live=False)
    again.ip_blocked = acq.ip_blocked
    again.run()
    again.finalize()
    evs, quar, man = events(again)
    assert len(evs) == 2 and man["status"] == "COMPLETE"


def test_recent_day_without_published_index_is_incomplete(edgar, monkeypatch):
    """EDGAR publishes a day's index that evening: a dataset built before then must not claim the day."""
    import datetime as dt
    site, run = edgar

    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return dt.datetime(2015, 11, 30, 18, 0, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(research, "datetime", Clock)
    acq = run("INS", start="20151130")  # a Monday; the quarter listing has no form.20151130.idx yet
    _, _, man = events(acq)
    assert man["status"] == "INCOMPLETE" and man["record_count"] == 0
    assert any("2015-11-30 not published yet" in (m["reason"] or "") for m in man["missing"])
    acq = run("INS")  # 2015-11-27 is three days before the clock: published, complete
    assert events(acq)[2]["status"] == "COMPLETE"
