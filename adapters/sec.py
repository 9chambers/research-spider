"""SEC EDGAR adapter: quarterly listing -> daily form index -> filing -> one event per filing.

Families: INS (Form 4, 4/A), ACT (Schedule 13D and amendments), 13F (13F-HR, 13F-HR/A), F144 (Form 144
notices of proposed sale, 144/A). Only www.sec.gov/Archives is fetched (robots.txt allows it). INS and F144
fetch the full submission (.txt, header + XML); ACT and 13F fetch only the SGML header (.hdr.sgml).

Facts are copied as filed (strings), never converted or repaired. A filing that does not support a
field leaves it null. What the lab counts as an insider purchase or an activist is the lab's call.

The fair-access User-Agent (it contains the researcher's contact) comes from SPIDER_SEC_USER_AGENT or
QRL_SEC_USER_AGENT and is never written to disk.
"""
import json
import os
import re
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

NAME = "sec"
HOST = "www.sec.gov"
BASE = "https://www.sec.gov"  # tests point this at a local synthetic server
PARSER_VERSION = "sec-parser/2"
SCHEMA_VERSION = "sec-event/2"
ACCEPT_TYPES = {"application/json", "application/octet-stream", "text/plain", "text/sgml"}
FAMILIES = {"INS": ("4", "4/A"),
            "ACT": ("SC 13D", "SC 13D/A", "SCHEDULE 13D", "SCHEDULE 13D/A"),
            "13F": ("13F-HR", "13F-HR/A"),
            "F144": ("144", "144/A")}
PRIMARY_ROLE = {"INS": "ISSUER", "ACT": "SUBJECT-COMPANY", "13F": "FILER", "F144": "SUBJECT-COMPANY"}
FULL_SUBMISSION = {"INS", "F144"}  # families whose XML body is parsed
EASTERN = ZoneInfo("America/New_York")  # EDGAR's ACCEPTANCE-DATETIME is Eastern wall-clock time
AFTER_HOURS = (17, 30)  # EDGAR: accepted after 17:30 ET (or on a non-business day) -> next business day's filing date

# What each timestamp means for each family. null in a record means "not provided by the source".
TIME_BASIS = {
    "retrieval_time": "when this spider received the document (UTC, from the Arch clock)",
    "publication_time": "unknown: EDGAR publishes no dissemination timestamp",
    "acceptance_time": "SEC-HEADER ACCEPTANCE-DATETIME, Eastern wall clock converted to UTC",
    "event_time": {"INS": "CONFORMED PERIOD OF REPORT (date of earliest reported transaction; date only)",
                   "13F": "CONFORMED PERIOD OF REPORT (holdings report date; date only)",
                   "ACT": "unknown: the event date is in the cover-page narrative, which is not parsed",
                   "F144": "not applicable: approxSaleDate is a stated intention, kept in details as filed"},
    "effective_time": "not applicable / not provided",
}

R_QUARTER = re.compile(r"^/Archives/edgar/daily-index/(\d{4})/QTR([1-4])/index\.json$")
R_DAY = re.compile(r"^/Archives/edgar/daily-index/(\d{4})/QTR([1-4])/form\.(\d{8})\.idx$")
R_TXT = re.compile(r"^/Archives/edgar/data/(\d{1,10})/(\d{10}-\d{2}-\d{6})\.txt$")
R_HDR = re.compile(r"^/Archives/edgar/data/(\d{1,10})/(\d{18})/(\d{10}-\d{2}-\d{6})\.hdr\.sgml$")
R_ROW = re.compile(r"^(?P<company>.*?)\s+(?P<cik>\d{1,10})\s+(?P<date>\d{8})\s+"
                   r"(?P<file>edgar/data/(?P<fcik>\d{1,10})/(?P<acc>\d{10}-\d{2}-\d{6})\.txt)\s*$")
ACCESSION = re.compile(r"^\d{10}-\d{2}-\d{6}$")
CIK = re.compile(r"^\d{10}$")


class ParseError(Exception):
    pass


def user_agent():
    ua = (os.environ.get("SPIDER_SEC_USER_AGENT") or os.environ.get("QRL_SEC_USER_AGENT") or "").strip()
    if "@" not in ua:
        raise SystemExit("SEC fair-access policy: set SPIDER_SEC_USER_AGENT='Name contact@example.com' "
                         "(or source ~/.config/qrl/sec.env)")
    return ua


def _d(yyyymmdd):
    return datetime.strptime(yyyymmdd, "%Y%m%d").date()


def seeds(family, start, end):
    """One quarterly listing per quarter touched; it says which daily indexes exist (weekends and
    holidays have none, and EDGAR answers 403, not 404, for a missing one)."""
    out, d = [], date(start.year, 3 * ((start.month - 1) // 3) + 1, 1)
    while d <= end:
        out.append(f"{BASE}/Archives/edgar/daily-index/{d.year}/QTR{(d.month - 1) // 3 + 1}/index.json")
        d = date(d.year + (d.month == 10), (d.month + 2) % 12 + 1, 1)
    return out


def handle(url, meta, body, retrieval, family, start, end):
    path = urlsplit(url).path
    if R_QUARTER.match(path):
        return _quarter(url, body, start, end), []
    if (m := R_DAY.match(path)):
        return _day(url, _d(m.group(3)), body, family)
    if R_TXT.match(path) or R_HDR.match(path):
        try:
            rec = _filing(path, body, family)
        except (ParseError, ValueError, ET.ParseError) as e:
            rec = {"record_type": "parse-error", "error": f"{type(e).__name__}: {e}"[:300],
                   "filing_date": _header_filing_date(path, body)}  # lets the firewall judge it; None -> withheld
        rec.update(source=NAME, event_type=family, source_url=url, raw_sha256=retrieval["sha256"],
                   retrieval_id=retrieval["retrieval_id"], parser_version=PARSER_VERSION,
                   schema_version=SCHEMA_VERSION, index_url=meta.get("index_url"),
                   index_date=meta.get("index_date"), index_form=meta.get("form"), index_ciks=meta.get("index_ciks"))
        if rec.get("record_type") == "event":
            rec["times"]["retrieval_time"] = retrieval["retrieved_at"]
        return [], [rec]
    raise ParseError(f"no SEC handler for {url}")


def _header_filing_date(path, body):
    try:
        text = _decode(body)
        return _iso((parse_text_header(text) if R_TXT.match(path) else parse_sgml_header(text)).get("filing_date"))
    except (ParseError, ValueError):
        return None


def _quarter(url, body, start, end):
    items = json.loads(body)["directory"]["item"]
    base = url.rsplit("/", 1)[0]
    out = []
    for it in items:
        m = re.fullmatch(r"form\.(\d{8})\.idx", it.get("name", ""))
        if m and start <= _d(m.group(1)) <= end:
            out.append((f"{base}/{m.group(0)}", {"index_date": _d(m.group(1)).isoformat()}))
    return sorted(out)


def _day(url, day, body, family):
    """Rows of the requested forms -> one filing URL per accession. A filing is listed once per filer entity;
    its rows must agree (form, date = this index's date) or it is not fetched and becomes a parse-error record
    (quarantined, never repaired or re-dated)."""
    forms = sorted(FAMILIES[family], key=len, reverse=True)
    groups, bad = {}, []
    for line in body.decode("latin-1").splitlines():
        form = next((f for f in forms if line.startswith(f + " ")), None)
        if not form:
            continue
        m = R_ROW.match(line[len(form):])
        if not m:
            bad.append({"record_type": "parse-error", "error": f"unparsed index row: {line.strip()[:200]}"})
        else:
            groups.setdefault(m["acc"], []).append((form, m))
    children = []
    for acc, rows in groups.items():
        dates, kinds = {m["date"] for _, m in rows}, {f for f, _ in rows}
        if dates != {day.strftime("%Y%m%d")} or len(kinds) > 1:
            bad.append({"record_type": "parse-error", "filing_id": acc,
                        "error": f"index rows disagree with each other or with the {day} index: "
                                 f"forms {sorted(kinds)}, dates {sorted(dates)}"})
            continue
        form, m = min(rows, key=lambda r: int(r[1]["fcik"]))  # any listed CIK serves the same filing; pick deterministically
        meta = {"index_url": url, "index_date": day.isoformat(), "form": form,
                "index_ciks": sorted({int(r["cik"]) for _, r in rows})}
        if family in FULL_SUBMISSION:
            children.append((f"{BASE}/Archives/{m['file']}", meta))
        else:
            children.append((f"{BASE}/Archives/edgar/data/{m['fcik']}/{acc.replace('-', '')}/{acc}.hdr.sgml", meta))
    for b in bad:
        b.update(source=NAME, event_type=family, source_url=url, index_url=url, index_date=day.isoformat(),
                 parser_version=PARSER_VERSION, schema_version=SCHEMA_VERSION)
    return children, bad


# ---------- headers ----------
_TEXT_ROLES = {"ISSUER": "ISSUER", "REPORTING-OWNER": "REPORTING-OWNER", "SUBJECT COMPANY": "SUBJECT-COMPANY",
               "FILED BY": "FILED-BY", "FILER": "FILER"}


def parse_text_header(text):
    """The tab-indented header at the top of a full submission (.txt)."""
    m = re.search(r"<SEC-HEADER>(.*?)</SEC-HEADER>", text, re.S)
    if not m:
        raise ParseError("no SEC-HEADER")
    h, role = {"entities": []}, None
    for line in m.group(1).splitlines():
        if line.startswith("<ACCEPTANCE-DATETIME>"):
            h["acceptance_raw"] = line[len("<ACCEPTANCE-DATETIME>"):].strip()
            continue
        if not line.strip():
            continue
        key, _, val = line.strip().partition(":")
        val = val.strip()
        if not line[0].isspace():
            role = _TEXT_ROLES.get(key)
            if role:
                h["entities"].append({"role": role, "cik": None, "name": None})
            elif key == "ACCESSION NUMBER":
                h["accession"] = val
            elif key == "CONFORMED SUBMISSION TYPE":
                h["form"] = val
            elif key == "CONFORMED PERIOD OF REPORT":
                h["period"] = val
            elif key == "FILED AS OF DATE":
                h["filing_date"] = val
        elif role and key == "CENTRAL INDEX KEY":
            h["entities"][-1]["cik"] = val
        elif role and key == "COMPANY CONFORMED NAME":
            h["entities"][-1]["name"] = val
    return h


def parse_sgml_header(text):
    """The SGML header file (.hdr.sgml): <TAG>value lines, entity blocks closed by </TAG>."""
    h, role = {"entities": []}, None
    for line in text.splitlines():
        m = re.match(r"<(/?)([A-Z0-9-]+)>(.*)$", line.strip())
        if not m:
            continue
        close, tag, val = m.group(1), m.group(2), m.group(3).strip()
        if tag in ("ISSUER", "REPORTING-OWNER", "SUBJECT-COMPANY", "FILED-BY", "FILER"):
            role = None if close else tag
            if not close:
                h["entities"].append({"role": tag, "cik": None, "name": None})
        elif close:
            continue
        elif role and tag == "CIK" and h["entities"][-1]["cik"] is None:
            h["entities"][-1]["cik"] = val
        elif role and tag == "CONFORMED-NAME" and h["entities"][-1]["name"] is None:
            h["entities"][-1]["name"] = val
        elif not role:
            key = {"ACCEPTANCE-DATETIME": "acceptance_raw", "ACCESSION-NUMBER": "accession", "TYPE": "form",
                   "PERIOD": "period", "FILING-DATE": "filing_date"}.get(tag)
            if key and key not in h:
                h[key] = val
    if "accession" not in h:
        raise ParseError("no ACCESSION-NUMBER in SGML header")
    return h


def acceptance_utc(raw):
    """(UTC ISO string, problem). Eastern wall clock -> UTC; a time inside a DST fold or gap is ambiguous."""
    if not raw or not re.fullmatch(r"\d{14}", raw):
        return None, f"acceptance datetime missing or malformed: {raw!r}"
    local = datetime.strptime(raw, "%Y%m%d%H%M%S")
    a, b = local.replace(tzinfo=EASTERN, fold=0), local.replace(tzinfo=EASTERN, fold=1)
    if a.utcoffset() != b.utcoffset():
        return None, f"acceptance datetime {raw} is ambiguous or nonexistent in America/New_York (DST)"
    return a.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"), None


def federal_holidays(year):
    """US federal holidays (EDGAR is closed), observed dates. Ad hoc closures (days of mourning, storms) are not
    listed: a filing dated around one is quarantined rather than assumed valid."""
    def nth(month, weekday, n):  # n-th weekday of a month; n=-1 for the last
        if n > 0:
            d = date(year, month, 1)
            return d + timedelta(days=(weekday - d.weekday()) % 7 + 7 * (n - 1))
        d = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
        return d - timedelta(days=(d.weekday() - weekday) % 7)

    def observed(d):
        return d - timedelta(days=1) if d.weekday() == 5 else d + timedelta(days=1) if d.weekday() == 6 else d
    fixed = [(1, 1), (7, 4), (11, 11), (12, 25)] + ([(6, 19)] if year >= 2021 else [])
    days = {observed(date(year, m, d)) for m, d in fixed}
    days |= {nth(1, 0, 3), nth(2, 0, 3), nth(5, 0, -1), nth(9, 0, 1), nth(10, 0, 2), nth(11, 3, 4)}
    if date(year + 1, 1, 1).weekday() == 5:  # next New Year's Day observed on this year's Dec 31
        days.add(date(year, 12, 31))
    return days


def business_day(d):
    return d.weekday() < 5 and d not in federal_holidays(d.year)


def _iso(yyyymmdd):
    if not yyyymmdd:
        return None
    if not re.fullmatch(r"\d{8}", yyyymmdd):
        raise ParseError(f"bad date {yyyymmdd!r}")
    return _d(yyyymmdd).isoformat()


# ---------- Form 4 ownership XML ----------
def _v(node, path):
    """Text of <path>/value or <path>, as filed; None if absent or empty (e.g. only a footnote)."""
    if node is None:
        return None
    el = node.find(path + "/value")
    if el is None:
        el = node.find(path)
    t = (el.text or "").strip() if el is not None else ""
    return t or None


def parse_ownership_xml(text):
    m = re.search(r"<XML>\s*(.*?)\s*</XML>", text, re.S)
    if not m:
        return {"xml_present": False}
    xml = m.group(1)
    if re.search(r"<!(DOCTYPE|ENTITY)", xml, re.I):
        raise ParseError("ownership XML declares a DOCTYPE/ENTITY (refused)")
    root = ET.fromstring(xml.encode())
    if root.tag != "ownershipDocument":
        raise ParseError(f"unexpected XML root {root.tag}")

    def txn(t):
        return {"security_title": _v(t, "securityTitle"), "transaction_date": _v(t, "transactionDate"),
                "code": _v(t, "transactionCoding/transactionCode"),
                "shares": _v(t, "transactionAmounts/transactionShares"),
                "price_per_share": _v(t, "transactionAmounts/transactionPricePerShare"),
                "acquired_disposed": _v(t, "transactionAmounts/transactionAcquiredDisposedCode"),
                "shares_owned_after": _v(t, "postTransactionAmounts/sharesOwnedFollowingTransaction"),
                "direct_indirect": _v(t, "ownershipNature/directOrIndirectOwnership")}

    owners = [{"cik": _v(o, "reportingOwnerId/rptOwnerCik"), "name": _v(o, "reportingOwnerId/rptOwnerName"),
               "is_director": _v(o, "reportingOwnerRelationship/isDirector"),
               "is_officer": _v(o, "reportingOwnerRelationship/isOfficer"),
               "is_ten_percent_owner": _v(o, "reportingOwnerRelationship/isTenPercentOwner"),
               "is_other": _v(o, "reportingOwnerRelationship/isOther"),
               "officer_title": _v(o, "reportingOwnerRelationship/officerTitle")}
              for o in root.findall("reportingOwner")]
    return {"xml_present": True, "document_type": _v(root, "documentType"),
            "period_of_report": _v(root, "periodOfReport"),
            "issuer_cik": _v(root, "issuer/issuerCik"), "issuer_name": _v(root, "issuer/issuerName"),
            "ticker_as_filed": _v(root, "issuer/issuerTradingSymbol"), "owners": owners,
            "non_derivative": [txn(t) for t in root.findall("nonDerivativeTable/nonDerivativeTransaction")],
            "derivative": [txn(t) for t in root.findall("derivativeTable/derivativeTransaction")]}


# ---------- Form 144 XML ----------
def _strip_ns(root):
    for el in root.iter():
        if isinstance(el.tag, str) and "}" in el.tag:
            el.tag = el.tag.split("}", 1)[1]
    return root


def parse_form144_xml(text):
    """Form 144 (EDGAR XML since 2023-04-13) as filed. Filer credentials are never kept."""
    m = re.search(r"<XML>\s*(.*?)\s*</XML>", text, re.S)
    if not m:
        return {"xml_present": False}
    xml = m.group(1)
    if re.search(r"<!(DOCTYPE|ENTITY)", xml, re.I):
        raise ParseError("Form 144 XML declares a DOCTYPE/ENTITY (refused)")
    root = _strip_ns(ET.fromstring(xml.encode()))
    if root.tag != "edgarSubmission":
        raise ParseError(f"unexpected XML root {root.tag}")
    f = root.find("formData")
    info = f.find("issuerInfo") if f is not None else None
    sec_info = [{"class": _v(s, "securitiesClassTitle"), "units_to_sell": _v(s, "noOfUnitsSold"),
                 "aggregate_market_value": _v(s, "aggregateMarketValue"),
                 "units_outstanding": _v(s, "noOfUnitsOutstanding"), "approx_sale_date": _v(s, "approxSaleDate"),
                 "exchange": _v(s, "securitiesExchangeName")}
                for s in (f.findall("securitiesInformation") if f is not None else [])]
    acquired = [{"class": _v(s, "securitiesClassTitle"), "acquired_date": _v(s, "acquiredDate"),
                 "nature": _v(s, "natureOfAcquisitionTransaction"), "amount": _v(s, "amountOfSecuritiesAcquired"),
                 "is_gift": _v(s, "isGiftTransaction")}
                for s in (f.findall("securitiesToBeSold") if f is not None else [])]
    past = [{"seller": _v(s, "sellerDetails/name"), "sale_date": _v(s, "saleDate"),
             "amount": _v(s, "amountOfSecuritiesSold"), "gross_proceeds": _v(s, "grossProceeds")}
            for s in (f.findall("securitiesSoldInPast3Months") if f is not None else [])]
    plans = {el.tag: (el.text or "").strip() for el in root.iter()
             if isinstance(el.tag, str) and "plan" in el.tag.lower() and (el.text or "").strip()}
    rel = [(r.text or "").strip() for r in (info.findall("relationshipsToIssuer/relationshipToIssuer")
                                              if info is not None else [])]
    return {"xml_present": True, "submission_type": _v(root, "headerData/submissionType"),
            "issuer_cik": _v(info, "issuerCik"), "issuer_name": _v(info, "issuerName"),
            "person": _v(info, "nameOfPersonForWhoseAccountTheSecuritiesAreToBeSold"),
            "relationships": [r for r in rel if r], "securities": sec_info, "acquired": acquired,
            "sold_past_3_months": past,
            "nothing_sold_past_3_months": _v(f, "nothingToReportFlagOnSecuritiesSoldInPast3Months"),
            "notice_date": _v(f, "noticeSignature/noticeDate"), "plan_fields": plans}


def _decode(body):
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        return body.decode("latin-1")


def _filing(path, body, family):
    text = _decode(body)
    is_txt = bool(R_TXT.match(path))
    h = parse_text_header(text) if is_txt else parse_sgml_header(text)
    prim = [e for e in h["entities"] if e["role"] == PRIMARY_ROLE[family]]
    ciks = {e["cik"] for e in prim}
    one = prim[0] if len(ciks) == 1 else None  # zero or several distinct primary entities: left null, never guessed
    accepted, problem = acceptance_utc(h.get("acceptance_raw"))
    period = _iso(h.get("period"))
    rec = {
        "record_type": "event",
        "event_id": f"sec:{h.get('accession')}",
        "form": h.get("form"),
        "filing_id": h.get("accession"),
        "cik": one and one["cik"],
        "company": one and one["name"],
        "entities": h["entities"],
        "accepted_at": accepted,
        "acceptance_raw": h.get("acceptance_raw"),
        "acceptance_tz": "America/New_York",
        "filing_date": _iso(h.get("filing_date")),
        "period_of_report": period,
        "times": {"retrieval_time": None, "publication_time": None, "acceptance_time": accepted,
                  "event_time": period if family in ("INS", "13F") else None, "effective_time": None},
        "time_basis": {k: (v[family] if isinstance(v, dict) else v) for k, v in TIME_BASIS.items()},
        "details": (parse_ownership_xml(text) if family == "INS"
                    else parse_form144_xml(text) if family == "F144" else {}),
        "parse_notes": [problem] if problem else [],
    }
    return rec


def validate(rec):
    """SEC identifier and timestamp checks. Returns reasons; empty means the record passes."""
    why = []
    fam, form = rec.get("event_type"), rec.get("form")
    if not ACCESSION.match(rec.get("filing_id") or ""):
        why.append("identifier: accession number malformed")
    elif rec.get("filing_id") not in (rec.get("source_url") or ""):
        why.append("identifier: accession not in source URL")
    if rec.get("event_id") != f"sec:{rec.get('filing_id')}":
        why.append("identifier: event_id does not match accession")
    if not CIK.match(rec.get("cik") or ""):
        why.append(f"identifier: primary {PRIMARY_ROLE.get(fam)} CIK missing, malformed or ambiguous")
    if form not in FAMILIES.get(fam, ()):
        why.append(f"schema: form {form!r} is not a {fam} form")
    if form != rec.get("index_form"):
        why.append(f"identifier: header form {form!r} differs from index form {rec.get('index_form')!r}")
    listed = rec.get("index_ciks") or []
    named = {int(e["cik"]) for e in rec.get("entities") or [] if (e.get("cik") or "").isdigit()}
    if not set(listed) <= named:
        why.append(f"identifier: index lists CIKs {sorted(set(listed) - named)} that the filing header does not name")
    d = rec.get("details") or {}
    if fam == "INS" and d.get("xml_present"):
        if (d.get("issuer_cik") or "").zfill(10) != rec.get("cik"):
            why.append("identifier: XML issuerCik differs from header ISSUER CIK")
        if d.get("document_type") != form:
            why.append("identifier: XML documentType differs from header form")
    if fam == "F144" and d.get("xml_present"):
        if (d.get("issuer_cik") or "").zfill(10) != rec.get("cik"):
            why.append("identifier: XML issuerCik differs from header SUBJECT COMPANY CIK")
        if d.get("submission_type") != form:
            why.append("identifier: XML submissionType differs from header form")
    acc, fd, idx = rec.get("accepted_at"), rec.get("filing_date"), rec.get("index_date")
    if acc and fd:
        local = datetime.fromisoformat(acc.replace("Z", "+00:00")).astimezone(EASTERN).date()
        filed = date.fromisoformat(fd)
        local_dt = datetime.fromisoformat(acc.replace("Z", "+00:00")).astimezone(EASTERN)
        if filed < local:
            why.append("timestamp: filing date before acceptance date")
        elif filed > local:
            nxt = local + timedelta(days=1)
            while not business_day(nxt):
                nxt += timedelta(days=1)
            late = not business_day(local) or (local_dt.hour, local_dt.minute) >= AFTER_HOURS
            if not late or filed != nxt:
                why.append(f"timestamp: filing date {filed} is not the EDGAR date for acceptance {local_dt:%Y-%m-%d %H:%M} ET "
                           f"(expected {local if not late else nxt}; an unlisted EDGAR closure is not assumed)")
        if rec.get("period_of_report") and date.fromisoformat(rec["period_of_report"]) > filed:
            why.append("timestamp: period of report after filing date")
    if fd and idx and fd != idx:
        why.append(f"timestamp: header filing date {fd} differs from index date {idx}")
    return why
