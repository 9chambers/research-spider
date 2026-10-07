"""Deterministic HTML extraction (stdlib parser, no AI).

One parse builds a small DOM (ElementTree elements), and everything else reads it: title/meta/links,
main text with boilerplate removed, JSON-LD / OpenGraph / microdata, typed tables, SimHash, PII flags,
and the CSS/XPath selectors used by declarative site rules (rules.py).
"""
import hashlib
import json
import re
import xml.etree.ElementTree as ET
from datetime import date
from html.parser import HTMLParser

_HEADINGS = {"h1", "h2", "h3", "h4", "h5", "h6"}
_SKIP = {"script", "style", "noscript", "template", "svg", "iframe", "object"}
VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
# opening one of these closes an open element of the listed kinds (the common HTML implied end tags)
_IMPLIED = {"p": {"p"}, "li": {"li"}, "dt": {"dt", "dd"}, "dd": {"dt", "dd"}, "tr": {"tr", "td", "th"},
            "td": {"td", "th"}, "th": {"td", "th"}, "option": {"option"}, "thead": {"tbody", "tfoot"},
            "tbody": {"thead", "tbody", "tfoot", "tr", "td", "th"}, "tfoot": {"thead", "tbody", "tr", "td", "th"}}
_BLOCK = {"p", "div", "li", "tr", "br", "h1", "h2", "h3", "h4", "h5", "h6", "section", "article", "table",
          "blockquote", "pre", "ul", "ol", "dl", "dt", "dd", "header", "footer", "td", "th"}
_BOILER_TAGS = {"nav", "header", "footer", "aside", "form", "button", "select"}
_BOILER_ATTR = re.compile(r"(^|[\s_-])(nav|navbar|menu|footer|sidebar|breadcrumbs?|comments?|ads?|advert\w*|banner|"
                          r"cookie\w*|share|social|related|promo|subscribe|newsletter|popup|modal)([\s_-]|$)", re.I)


class _Builder(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = ET.Element("document")
        self.stack = [self.root]

    def _close_to(self, tags):
        for i in range(len(self.stack) - 1, 0, -1):
            if self.stack[i].tag in tags:
                del self.stack[i:]
                return

    def handle_starttag(self, tag, attrs):
        for closes in [_IMPLIED.get(tag)] if tag in _IMPLIED else []:
            if self.stack[-1].tag in closes:  # only the innermost: <li><ul><li> nests correctly
                self.stack.pop()
        el = ET.SubElement(self.stack[-1], tag, {k: (v or "") for k, v in attrs if k and _ok_attr(k)})
        if tag not in VOID:
            self.stack.append(el)

    def handle_startendtag(self, tag, attrs):
        ET.SubElement(self.stack[-1], tag, {k: (v or "") for k, v in attrs if k and _ok_attr(k)})

    def handle_endtag(self, tag):
        if any(e.tag == tag for e in self.stack[1:]):
            self._close_to({tag})

    def handle_data(self, data):
        cur = self.stack[-1]
        if len(cur):
            cur[-1].tail = (cur[-1].tail or "") + data
        else:
            cur.text = (cur.text or "") + data


def _ok_attr(k):
    return re.fullmatch(r"[A-Za-z_:][-\w:.]*", k) is not None


def parse(html):
    b = _Builder()
    b.feed(html)
    b.close()
    return b.root


def _squash(s):
    return re.sub(r"\s+", " ", s or "").strip()


def text_of(el, skip=_SKIP, drop=None):
    """Visible text of an element; block elements become separators."""
    out = []

    def walk(e):
        if e.tag in skip or (drop and drop(e)):
            if e.tail:
                out.append(e.tail)
            return
        if e.tag in _BLOCK:
            out.append(" ")
        if e.text:
            out.append(e.text)
        for c in e:
            walk(c)
        if e.tag in _BLOCK:
            out.append(" ")
        if e.tail and e is not el:
            out.append(e.tail)
    walk(el)
    return _squash("".join(out))


def _is_boiler(e):
    if e.tag in _BOILER_TAGS or e.get("role") in ("navigation", "banner", "contentinfo", "complementary"):
        return True
    return bool(_BOILER_ATTR.search(f"{e.get('class', '')} {e.get('id', '')}")) and e.tag not in ("body", "main", "article")


def main_text(root):
    """Readability-style: drop boilerplate, then pick the container with the most non-link text."""
    for tag in ("article", "main"):
        hits = root.findall(f".//{tag}")
        if hits:
            return _squash(" ".join(text_of(h, drop=_is_boiler) for h in hits))
    best, best_score = None, 0.0
    for el in root.iter():
        if el.tag not in ("div", "section", "td", "body") or _is_boiler(el):
            continue
        paras = [text_of(p) for p in el.findall("./p")] + [text_of(p) for p in el.findall("./div/p")]
        txt = sum(len(p) for p in paras)
        if not txt:
            continue
        links = sum(len(text_of(a)) for a in el.iter("a"))
        score = txt * (1 - min(0.9, links / max(1, len(text_of(el))))) + 25 * sum(p.count(",") for p in paras)
        if score > best_score:
            best, best_score = el, score
    body = best if best is not None else (root.find(".//body") if root.find(".//body") is not None else root)
    return text_of(body, drop=_is_boiler)


# ---------- structured data ----------
def json_ld(root):
    out = []
    for s in root.iter("script"):
        if (s.get("type") or "").lower().split(";")[0].strip() == "application/ld+json":
            try:
                v = json.loads((s.text or "").strip())
            except ValueError:
                continue
            for item in v if isinstance(v, list) else [v]:
                out += item.get("@graph", [item]) if isinstance(item, dict) else [item]
    return out


def open_graph(meta):
    return {k: v for k, v in meta.items() if k.startswith(("og:", "twitter:", "article:", "product:"))}


def microdata(root):
    """schema.org microdata: top-level itemscope elements -> {type, properties}."""
    def item(el):
        props = {}

        def walk(e):
            for c in e:
                if c.get("itemprop") is not None:
                    v = item(c) if c.get("itemscope") is not None else _prop_value(c)
                    for name in c.get("itemprop").split():
                        props.setdefault(name, []).append(v)
                    if c.get("itemscope") is not None:
                        continue
                if c.get("itemscope") is None:
                    walk(c)
        walk(el)
        return {"type": el.get("itemtype"), "properties": {k: v[0] if len(v) == 1 else v for k, v in props.items()}}

    tops, nested = [], set()
    for el in root.iter():
        if el.get("itemscope") is not None:
            for d in el.iter():
                if d is not el and d.get("itemscope") is not None:
                    nested.add(id(d))
    for el in root.iter():
        if el.get("itemscope") is not None and id(el) not in nested:
            tops.append(item(el))
    return tops


def _prop_value(e):
    for attr in ("content", "href", "src", "datetime", "value"):
        if e.get(attr):
            return e.get(attr)
    return text_of(e)


# ---------- tables ----------
_NUM = re.compile(r"^([-+−]?)[$€£¥]?\s?(\d[\d,]*(?:\.\d+)?)\s?(%|[kKmMbB]n?)?$")


def typed(v):
    """Best-effort typing of a table cell: int, float, percent (as a fraction), ISO date, else the string.
    Accounting negatives "(1,200)" become -1200."""
    s = _squash(v)
    if not s:
        return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        try:
            return date.fromisoformat(s).isoformat()
        except ValueError:
            return s
    paren = s.startswith("(") and s.endswith(")")
    m = _NUM.match(s[1:-1].strip() if paren else s)
    if not m:
        return s
    sign, core, suffix = m.groups()
    n = float(core.replace(",", "")) * {"k": 1e3, "m": 1e6, "b": 1e9}.get((suffix or "x")[0].lower(), 1)
    n = -n if paren or sign in ("-", "−") else n
    if suffix == "%":
        return n / 100
    return int(n) if n.is_integer() and "." not in core else n


def tables(root, limit=50):
    out = []
    for t in list(root.iter("table"))[:limit]:
        grid, spans = [], {}
        for r_i, tr in enumerate(t.iter("tr")):
            row, c_i = [], 0
            for cell in [c for c in tr if c.tag in ("td", "th")]:
                while (r_i, c_i) in spans:
                    row.append(spans.pop((r_i, c_i)))
                    c_i += 1
                txt = text_of(cell)
                try:
                    cs, rs = max(1, min(int(cell.get("colspan", 1)), 50)), max(1, min(int(cell.get("rowspan", 1)), 50))
                except ValueError:
                    cs = rs = 1
                for k in range(cs):
                    row.append(txt)
                    for dr in range(1, rs):
                        spans[(r_i + dr, c_i + k)] = txt
                c_i += cs
            while (r_i, c_i) in spans:
                row.append(spans.pop((r_i, c_i)))
                c_i += 1
            if row:
                grid.append((row, all(c.tag == "th" for c in tr if c.tag in ("td", "th"))))
        if not grid:
            continue
        header = grid[0][0] if grid[0][1] or t.find(".//thead") is not None else None
        body = [r for r, _ in (grid[1:] if header else grid)]
        cap = t.find("caption")
        out.append({"caption": text_of(cap) if cap is not None else None, "header": header,
                    "rows": [[typed(c) for c in r] for r in body]})
    return out


# ---------- similarity and PII ----------
def simhash(text, bits=64):
    """64-bit SimHash over word 3-shingles; near-duplicates differ in few bits."""
    words = re.findall(r"\w+", text.lower())
    shingles = [" ".join(words[i:i + 3]) for i in range(max(1, len(words) - 2))] if words else []
    v = [0] * bits
    for s in shingles:
        h = int.from_bytes(hashlib.blake2b(s.encode(), digest_size=8).digest(), "big")
        for i in range(bits):
            v[i] += 1 if h >> i & 1 else -1
    return sum(1 << i for i in range(bits) if v[i] > 0)


def hamming(a, b):
    return bin(a ^ b).count("1")


_PII = {
    "email": re.compile(r"\b[\w.+-]+@[\w-]+(\.[\w-]+)+\b"),
    "phone": re.compile(r"(?<!\d)(\+?1[ .-]?)?\(?\d{3}\)?[ .-]\d{3}[ .-]\d{4}(?!\d)"),
    "ssn": re.compile(r"(?<!\d)\d{3}-\d{2}-\d{4}(?!\d)"),
    "card": re.compile(r"(?<!\d)(?:\d[ -]?){13,19}(?!\d)"),
    "ipv4": re.compile(r"(?<!\d)(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)(?!\d)"),
}


def _luhn(s):
    d = [int(c) for c in re.sub(r"\D", "", s)][::-1]
    return 13 <= len(d) <= 19 and (sum(d[0::2]) + sum(sum(divmod(2 * x, 10)) for x in d[1::2])) % 10 == 0


def pii(text):
    """Counts of personal-data patterns found (cards must pass Luhn)."""
    out = {}
    for kind, rx in _PII.items():
        n = sum(1 for m in rx.finditer(text) if kind != "card" or _luhn(m.group()))
        if n:
            out[kind] = n
    return out


def redact(text):
    for kind, rx in _PII.items():
        text = rx.sub(lambda m, k=kind: f"[{k.upper()}]" if k != "card" or _luhn(m.group()) else m.group(), text)
    return text


# ---------- encoding ----------
_BOMS = ((b"\xef\xbb\xbf", "utf-8"), (b"\xff\xfe", "utf-16-le"), (b"\xfe\xff", "utf-16-be"))


def decode(body, content_type=""):
    """BOM, then HTTP charset, then <meta charset>, then strict UTF-8, then charset_normalizer if installed,
    then cp1252. Mojibake (UTF-8 read as cp1252) is repaired afterwards."""
    for bom, enc in _BOMS:
        if body.startswith(bom):
            return body[len(bom):].decode(enc, errors="replace")
    m = re.search(r"charset=[\"']?([\w.:-]+)", content_type or "", re.I) or \
        re.search(rb"<meta[^>]+charset=[\"']?([\w.:-]+)", body[:4096], re.I)
    if m:
        enc = m.group(1)
        enc = enc.decode("ascii", "replace") if isinstance(enc, bytes) else enc
        try:
            return fix_mojibake(body.decode(enc, errors="replace"))
        except LookupError:
            pass
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        pass
    try:
        from charset_normalizer import from_bytes
        if len(body) < 256:  # too little text for a statistical guess
            raise ImportError
        best = from_bytes(body[:200_000]).best()
        if best is not None:
            return body.decode(best.encoding, errors="replace")
    except ImportError:
        pass
    return body.decode("cp1252", errors="replace")


_MOJI = re.compile(r"[ÃÂâ][\x80-\xbfŒœŠšŸŽžƒˆ˜–-›€™]")


def fix_mojibake(s):
    if not _MOJI.search(s):
        return s
    try:
        fixed = s.encode("cp1252").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        return s
    return fixed if len(_MOJI.findall(fixed)) < len(_MOJI.findall(s)) else s


# ---------- the page record ----------
def extract(html, root=None):
    root = parse(html) if root is None else root
    title_el = root.find(".//title")
    meta, links, canonical, base = {}, [], None, None
    for el in root.iter():
        if el.tag == "meta":
            key = el.get("name") or el.get("property") or el.get("http-equiv") or el.get("itemprop")
            if key and "content" in el.attrib:
                meta[key.lower()[:100]] = el.get("content")[:1000]
        elif el.tag in ("a", "area") and el.get("href"):
            links.append(el.get("href"))
        elif el.tag == "link" and "canonical" in el.get("rel", "").lower().split() and el.get("href"):
            canonical = canonical or el.get("href")
        elif el.tag == "base" and el.get("href") and base is None:
            base = el.get("href")
    headings = [{"level": el.tag, "text": t} for el in root.iter() if el.tag in _HEADINGS and (t := text_of(el))][:200]
    full = text_of(root.find(".//body") if root.find(".//body") is not None else root)
    main = main_text(root)
    return {
        "title": _squash("".join(title_el.itertext()) if title_el is not None else "")[:500],
        "headings": headings, "meta": meta, "canonical": canonical, "base": base,
        # "text" keeps its v2 meaning: the <main>/<article> text when the page marks one, else all visible text
        "text": main if root.find(".//main") is not None or root.find(".//article") is not None else full,
        "main_text": main, "links": links,
        "structured": {"json_ld": json_ld(root), "open_graph": open_graph(meta), "microdata": microdata(root)},
        "tables": tables(root), "simhash": f"{simhash(main or full):016x}", "pii": pii(full),
    }
