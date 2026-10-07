"""Non-HTML documents -> the same record shape as an HTML page: {kind, title, text, tables, links, meta, structured}.

Stdlib for Office/OpenDocument (they are zipped XML), JSON, XML (RSS/Atom/XBRL), CSV and text. PDF needs
pypdf (text) and optionally pdfplumber (tables); without them a PDF is saved raw with no text.
Zip-based formats are size-checked before inflating (zip bombs).
"""
import csv
import io
import json
import re
import xml.etree.ElementTree as ET
import zipfile

from extract import decode, typed

# content type -> (kind, default max bytes, file extension)
TYPES = {
    "text/html": ("html", 5_000_000, "html"), "application/xhtml+xml": ("html", 5_000_000, "html"),
    "application/pdf": ("pdf", 50_000_000, "pdf"),
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ("docx", 20_000_000, "docx"),
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ("xlsx", 20_000_000, "xlsx"),
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": ("pptx", 20_000_000, "pptx"),
    "application/vnd.oasis.opendocument.text": ("odt", 20_000_000, "odt"),
    "application/vnd.oasis.opendocument.spreadsheet": ("ods", 20_000_000, "ods"),
    "application/json": ("json", 10_000_000, "json"), "application/ld+json": ("json", 10_000_000, "json"),
    "application/xml": ("xml", 20_000_000, "xml"), "text/xml": ("xml", 20_000_000, "xml"),
    "application/rss+xml": ("xml", 10_000_000, "xml"), "application/atom+xml": ("xml", 10_000_000, "xml"),
    "application/xbrl+xml": ("xml", 50_000_000, "xbrl"),
    "text/csv": ("csv", 20_000_000, "csv"), "text/plain": ("text", 5_000_000, "txt"),
}
KINDS = sorted({k for k, _, _ in TYPES.values()})
EXT_KIND = {"pdf": "pdf", "docx": "docx", "xlsx": "xlsx", "pptx": "pptx", "odt": "odt", "ods": "ods",
            "json": "json", "xml": "xml", "rss": "xml", "xbrl": "xml", "csv": "csv", "txt": "text"}
MAX_INFLATE = 200_000_000


def types_for(kinds):
    """Content types accepted for a set of kinds ("all" = every kind)."""
    kinds = set(KINDS) if "all" in kinds else set(kinds)
    unknown = kinds - set(KINDS)
    if unknown:
        raise ValueError(f"unknown document kind(s): {', '.join(sorted(unknown))}; known: {', '.join(KINDS)}")
    return {ct for ct, (k, _, _) in TYPES.items() if k in kinds}


def _record(kind, text="", tables=(), links=(), title="", meta=None, structured=None):
    return {"kind": kind, "title": title, "text": re.sub(r"\s+", " ", text).strip(), "tables": list(tables),
            "links": list(links), "meta": meta or {}, "structured": structured or {}}


def _zip(body):
    z = zipfile.ZipFile(io.BytesIO(body))
    if sum(i.file_size for i in z.infolist()) > MAX_INFLATE:
        raise ValueError("archive inflates beyond the size limit")
    return z


def _ns(el):
    return el.tag.rsplit("}", 1)[-1]


def parse_docx(body):
    z = _zip(body)
    root = ET.fromstring(z.read("word/document.xml"))
    paras, tables = [], []
    for el in root.iter():
        if _ns(el) == "p":
            paras.append("".join(t.text or "" for t in el.iter() if _ns(t) == "t"))
        elif _ns(el) == "tbl":
            rows = [["".join(t.text or "" for t in c.iter() if _ns(t) == "t") for c in r if _ns(c) == "tc"]
                    for r in el if _ns(r) == "tr"]
            if rows:
                tables.append({"caption": None, "header": rows[0], "rows": [[typed(c) for c in r] for r in rows[1:]]})
    rels = z.read("word/_rels/document.xml.rels").decode() if "word/_rels/document.xml.rels" in z.namelist() else ""
    links = re.findall(r'Target="(https?://[^"]+)"[^>]*TargetMode="External"', rels)
    meta = _core_props(z)
    return _record("docx", "\n".join(paras), tables, links, meta.get("title", ""), meta)


def _core_props(z):
    if "docProps/core.xml" not in z.namelist():
        return {}
    return {_ns(e): e.text for e in ET.fromstring(z.read("docProps/core.xml")) if e.text}


def parse_xlsx(body):
    z = _zip(body)
    names = z.namelist()
    shared = []
    if "xl/sharedStrings.xml" in names:
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")):
            shared.append("".join(t.text or "" for t in si.iter() if _ns(t) == "t"))
    wb = ET.fromstring(z.read("xl/workbook.xml"))
    sheet_names = [s.get("name") for s in wb.iter() if _ns(s) == "sheet"]
    tables, text = [], []
    files = sorted((n for n in names if re.fullmatch(r"xl/worksheets/sheet\d+\.xml", n)),
                   key=lambda n: int(re.search(r"(\d+)", n.rsplit("/", 1)[1]).group(1)))
    for i, name in enumerate(files):
        rows = []
        for row in ET.fromstring(z.read(name)).iter():
            if _ns(row) != "row":
                continue
            cells = {}
            for c in row:
                if _ns(c) != "c":
                    continue
                col = _col(re.match(r"[A-Z]+", c.get("r", "A")).group())
                v = next((x.text for x in c if _ns(x) == "v"), None)
                if c.get("t") == "s" and v is not None:
                    v = shared[int(v)]
                elif c.get("t") == "inlineStr":
                    v = "".join(t.text or "" for t in c.iter() if _ns(t) == "t")
                cells[col] = v
            if cells:
                rows.append([cells.get(k) for k in range(max(cells) + 1)])
        if rows:
            text.append(" ".join(str(v) for r in rows for v in r if v is not None))
            tables.append({"caption": sheet_names[i] if i < len(sheet_names) else name, "header": rows[0],
                           "rows": [[typed(v) if isinstance(v, str) else v for v in r] for r in rows[1:]]})
    return _record("xlsx", "\n".join(text), tables, meta=_core_props(z))


def _col(letters):
    n = 0
    for ch in letters:
        n = n * 26 + ord(ch) - 64
    return n - 1


def parse_pptx(body):
    z = _zip(body)
    slides = sorted((n for n in z.namelist() if re.fullmatch(r"ppt/slides/slide\d+\.xml", n)),
                    key=lambda n: int(re.search(r"(\d+)\.xml", n).group(1)))
    text = ["".join(t.text or "" for t in ET.fromstring(z.read(s)).iter() if _ns(t) == "t") for s in slides]
    return _record("pptx", "\n".join(text), meta=_core_props(z) | {"slides": len(slides)})


def parse_odf(body, kind):
    z = _zip(body)
    root = ET.fromstring(z.read("content.xml"))
    tables = []
    for t in root.iter():
        if _ns(t) == "table":
            rows = [["".join(c.itertext()) for c in r if _ns(c) == "table-cell"] for r in t.iter() if _ns(r) == "table-row"]
            rows = [r for r in rows if any(r)]
            if rows:
                tables.append({"caption": t.get("{urn:oasis:names:tc:opendocument:xmlns:table:1.0}name"),
                               "header": rows[0], "rows": [[typed(c) for c in r] for r in rows[1:]]})
    return _record(kind, " ".join(root.itertext()), tables)


def parse_pdf(body):
    try:
        from pypdf import PdfReader
    except ImportError:
        return _record("pdf", meta={"note": "pypdf not installed: raw file kept, no text extracted"})
    reader = PdfReader(io.BytesIO(body))
    pages = [(p.extract_text() or "") for p in reader.pages[:2000]]
    links = []
    for p in reader.pages[:2000]:
        for a in p.get("/Annots") or []:
            uri = (a.get_object().get("/A") or {}).get("/URI")
            if uri:
                links.append(str(uri))
    info = {k.lstrip("/").lower(): str(v) for k, v in (reader.metadata or {}).items()}
    tables = []
    try:
        import pdfplumber
        with pdfplumber.open(io.BytesIO(body)) as pdf:
            for n, page in enumerate(pdf.pages[:200], 1):
                for t in page.extract_tables():
                    rows = [[c or "" for c in r] for r in t if r]
                    if len(rows) > 1:
                        tables.append({"caption": f"page {n}", "header": rows[0],
                                       "rows": [[typed(c) for c in r] for r in rows[1:]]})
    except ImportError:
        pass
    return _record("pdf", "\n".join(pages), tables, links, info.get("title", ""), info | {"pages": len(reader.pages)})


def parse_xml(body):
    root = ET.fromstring(body)
    tag = _ns(root)
    if tag == "rss" or tag == "RDF":
        items = [{_ns(c): (c.text or "").strip() for c in it} for it in root.iter() if _ns(it) == "item"]
        return _record("xml", " ".join(i.get("title", "") for i in items), links=[i["link"] for i in items if i.get("link")],
                       title=next((c.text or "" for c in root.iter() if _ns(c) == "title"), ""),
                       structured={"feed": items})
    if tag == "feed":
        items = []
        for e in root:
            if _ns(e) == "entry":
                d = {_ns(c): (c.text or "").strip() for c in e}
                d["link"] = next((c.get("href") for c in e if _ns(c) == "link"), None)
                items.append(d)
        return _record("xml", " ".join(i.get("title", "") for i in items), links=[i["link"] for i in items if i["link"]],
                       structured={"feed": items})
    if tag == "xbrl" or any(_ns(c) == "context" for c in root):
        facts = [{"name": el.tag.split("}")[-1], "namespace": el.tag[1:].split("}")[0] if "}" in el.tag else None,
                  "context": el.get("contextRef"), "unit": el.get("unitRef"), "decimals": el.get("decimals"),
                  "value": typed(el.text or "")}
                 for el in root if el.get("contextRef")]
        return _record("xml", f"XBRL {len(facts)} facts", structured={"xbrl_facts": facts})
    if tag == "urlset" or tag == "sitemapindex":
        locs = [c.text.strip() for c in root.iter() if _ns(c) == "loc" and c.text]
        return _record("xml", "", links=locs, structured={"sitemap": tag})
    return _record("xml", " ".join(root.itertext()))


def parse_csv(body, content_type=""):
    text = decode(body, content_type)
    try:
        dialect = csv.Sniffer().sniff(text[:5000])
    except csv.Error:
        dialect = csv.excel
    rows = list(csv.reader(io.StringIO(text), dialect))
    rows = rows[:100_001]
    table = {"caption": None, "header": rows[0] if rows else [], "rows": [[typed(c) for c in r] for r in rows[1:]]}
    return _record("csv", text[:100_000], [table] if rows else [])


def parse(kind, body, content_type=""):
    """Dispatch by kind. Raises ValueError on a malformed document."""
    try:
        if kind == "pdf":
            return parse_pdf(body)
        if kind == "docx":
            return parse_docx(body)
        if kind == "xlsx":
            return parse_xlsx(body)
        if kind == "pptx":
            return parse_pptx(body)
        if kind in ("odt", "ods"):
            return parse_odf(body, kind)
        if kind == "json":
            v = json.loads(decode(body, content_type))
            return _record("json", json.dumps(v)[:100_000], structured={"json": v})
        if kind == "xml":
            return parse_xml(body)
        if kind == "csv":
            return parse_csv(body, content_type)
        if kind == "text":
            return _record("text", decode(body, content_type))
    except (zipfile.BadZipFile, ET.ParseError, KeyError, IndexError, json.JSONDecodeError) as e:
        raise ValueError(f"{kind}: {type(e).__name__}: {e}") from None
    except Exception as e:  # third-party parsers (pypdf) raise their own types on hostile files
        if type(e).__module__.split(".")[0] in ("pypdf", "pdfplumber", "pdfminer"):
            raise ValueError(f"{kind}: {type(e).__name__}: {e}") from None
        raise
    raise ValueError(f"no parser for kind {kind!r}")
