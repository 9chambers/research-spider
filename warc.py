"""WARC/1.1 (ISO 28500) output, the Internet Archive's format: replayable with pywb, readable by warcio.

Each record is its own gzip member, so a file can be appended to and still read after a crash.
"""
import base64
import gzip
import hashlib
import threading
import uuid
from datetime import datetime, timezone
from http.client import responses
from pathlib import Path

import archive


def _id():
    return f"<urn:uuid:{uuid.uuid4()}>"


def _sha1(b):
    return "sha1:" + base64.b32encode(hashlib.sha1(b).digest()).decode()


def _date(iso=None):
    d = datetime.fromisoformat(iso) if iso else datetime.now(timezone.utc)
    return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def record(rtype, block, *, uri=None, date=None, ctype=None, extra=None):
    head = {"WARC-Type": rtype, "WARC-Record-ID": _id(), "WARC-Date": _date(date)}
    if uri:
        head["WARC-Target-URI"] = uri
    if ctype:
        head["Content-Type"] = ctype
    head.update(extra or {})
    head["WARC-Block-Digest"] = _sha1(block)
    head["Content-Length"] = str(len(block))
    text = "WARC/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in head.items()) + "\r\n"
    return head["WARC-Record-ID"], gzip.compress(text.encode() + block + b"\r\n\r\n")


def http_response_block(status, headers, body):
    lines = [f"HTTP/1.1 {status} {responses.get(status, '')}".rstrip()]
    for k, v in headers.items():
        if k.lower() in ("transfer-encoding", "content-encoding"):  # the stored body is already decoded
            continue
        lines.append(f"{k}: {v}")
    if body is not None and "content-length" not in {k.lower() for k in headers}:
        lines.append(f"Content-Length: {len(body)}")
    return ("\r\n".join(lines) + "\r\n\r\n").encode("utf-8", "replace") + (body or b"")


def http_request_block(method, url, headers):
    from urllib.parse import urlsplit
    p = urlsplit(url)
    target = (p.path or "/") + (f"?{p.query}" if p.query else "")
    lines = [f"{method} {target} HTTP/1.1", f"Host: {p.netloc}"] + [f"{k}: {v}" for k, v in headers.items()
                                                                   if k.lower() not in ("authorization", "cookie")]
    return ("\r\n".join(lines) + "\r\n\r\n").encode()


class Writer:
    """Thread-safe appending writer. Authorization and Cookie headers are never written."""

    def __init__(self, path, info):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        if not self.path.exists():
            block = "".join(f"{k}: {v}\r\n" for k, v in info.items()).encode()
            self._write(record("warcinfo", block, ctype="application/warc-fields",
                               extra={"WARC-Filename": self.path.name})[1])

    def _write(self, data):
        with self.lock, open(self.path, "ab") as f:
            f.write(data)

    def exchange(self, url, method, req_headers, status, resp_headers, body, date=None, request_id=None):
        rid, resp = record("response", http_response_block(status, resp_headers, body), uri=url, date=date,
                           ctype="application/http; msgtype=response",
                           extra={"WARC-Payload-Digest": _sha1(body or b"")} |
                                 ({"WARC-Spider-Request-Id": request_id} if request_id else {}))
        _, req = record("request", http_request_block(method, url, req_headers), uri=url, date=date,
                        ctype="application/http; msgtype=request", extra={"WARC-Concurrent-To": rid})
        self._write(resp + req)


def export_research(root, out):
    """Every archived research retrieval as a WARC response record (headers as kept by archive.KEEP_HEADERS)."""
    out = Path(out)
    w = Writer(out, {"software": "Research Spider", "format": "WARC File Format 1.1",
                     "description": "export of data/research/raw (write-once archive)"})
    n = 0
    for r in archive.load_retrievals(root).values():
        if not r.get("raw_path"):
            continue  # withheld by the research firewall: never exported
        body = (Path(root) / r["raw_path"]).read_bytes()
        w.exchange(r["final_url"] or r["url"], "GET", {}, r["http_status"], r.get("headers") or {}, body,
                   date=r["retrieved_at"], request_id=r["retrieval_id"])
        n += 1
    return out, n


def read(path):
    """Minimal reader (tests and verify): yields (headers dict, block bytes)."""
    data = Path(path).read_bytes()
    raw = gzip.decompress(data)
    pos = 0
    while pos < len(raw):
        end = raw.index(b"\r\n\r\n", pos)
        head = raw[pos:end].decode().split("\r\n")
        h = dict(line.split(": ", 1) for line in head[1:])
        n = int(h["Content-Length"])
        block = raw[end + 4:end + 4 + n]
        yield h, block
        pos = end + 4 + n + 4

