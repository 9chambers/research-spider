"""Deterministic HTML extraction (stdlib parser, no AI)."""
import re
from html.parser import HTMLParser

_HEADINGS = {"h1", "h2", "h3", "h4", "h5", "h6"}
_SKIP = {"script", "style", "noscript", "template", "svg", "iframe", "object"}


class _Extractor(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.title, self.headings, self.meta, self.links = "", [], {}, []
        self.canonical = self.base = None
        self._skip = self._main = 0
        self._in_title, self._heading = False, None
        self._text, self._main_text = [], []

    def handle_starttag(self, tag, attrs):
        a = {k: (v or "") for k, v in attrs}
        if tag in _SKIP:
            self._skip += 1
        elif tag in ("main", "article"):
            self._main += 1
        elif tag == "title":
            self._in_title = True
        elif tag in _HEADINGS:
            self._heading = [tag, []]
        elif tag in ("a", "area") and a.get("href"):
            self.links.append(a["href"])
        elif tag == "meta":
            key = a.get("name") or a.get("property") or a.get("http-equiv")
            if key and "content" in a:
                self.meta[key.lower()[:100]] = a["content"][:1000]
        elif tag == "link" and "canonical" in a.get("rel", "").lower().split() and a.get("href"):
            self.canonical = a["href"]
        elif tag == "base" and a.get("href") and self.base is None:
            self.base = a["href"]

    def handle_endtag(self, tag):
        if tag in _SKIP:
            self._skip = max(0, self._skip - 1)
        elif tag in ("main", "article"):
            self._main = max(0, self._main - 1)
        elif tag == "title":
            self._in_title = False
        elif tag in _HEADINGS and self._heading:
            text = _squash(" ".join(self._heading[1]))
            if text:
                self.headings.append({"level": self._heading[0], "text": text})
            self._heading = None

    def handle_data(self, data):
        if self._in_title:
            self.title += data
            return
        if self._skip:
            return
        if self._heading:
            self._heading[1].append(data)
        self._text.append(data)
        if self._main:
            self._main_text.append(data)


def _squash(s):
    return re.sub(r"\s+", " ", s).strip()


def decode(body, content_type=""):
    m = re.search(r"charset=([\w.:-]+)", content_type, re.I) or \
        re.search(rb"<meta[^>]+charset=[\"']?([\w.:-]+)", body[:4096], re.I)
    enc = m.group(1) if m else "utf-8"
    enc = enc.decode("ascii", "replace") if isinstance(enc, bytes) else enc
    try:
        return body.decode(enc, errors="replace")
    except LookupError:
        return body.decode("utf-8", errors="replace")


def extract(html):
    p = _Extractor()
    p.feed(html)
    p.close()
    return {
        "title": _squash(p.title)[:500],
        "headings": p.headings[:200],
        "meta": p.meta,
        "canonical": p.canonical,
        "base": p.base,
        "text": _squash(" ".join(p._main_text or p._text)),  # <main>/<article> text when the page has it
        "links": p.links,
    }
