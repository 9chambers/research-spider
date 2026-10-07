"""RAW ARCHIVE: write-once, content-addressed store of every acquired document.

    <root>/raw/blobs/<sha256[:2]>/<sha256>   the exact bytes received (read-only, never rewritten)
    <root>/raw/retrievals.jsonl              append-only: one line per retrieval (url, time, HTTP metadata, hash)

Identical bytes fetched twice share one blob and get two retrieval records, so evidence is never
overwritten and every retrieval stays on record.
"""
import hashlib
import json
import os
import re
import secrets
import tempfile
from pathlib import Path

HEX64 = re.compile(r"^[0-9a-f]{64}$")
KEEP_HEADERS = ("content-type", "content-length", "last-modified", "etag", "date")  # never cookies


class Corrupt(Exception):
    """A stored blob no longer matches its name."""


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def blob_path(root, sha):
    if not HEX64.match(sha or ""):
        raise ValueError(f"not a sha256: {sha!r}")
    return Path(root) / "raw" / "blobs" / sha[:2] / sha


def new_retrieval_id():
    return secrets.token_hex(12)  # random: two identical same-second fetches stay two records


def store(root, *, source, url, final_url, status, headers, body, retrieved_at, job_id, retrieval_id=None):
    """Archive one response body and log the retrieval. Returns the retrieval record."""
    sha = hashlib.sha256(body).hexdigest()
    path = blob_path(root, sha)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if sha256_file(path) != sha:
            raise Corrupt(f"blob {sha} does not match its content")
    else:
        fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(body)
                f.flush()
                os.fsync(f.fileno())
            os.chmod(tmp, 0o444)
            try:
                os.link(tmp, path)  # atomic and refuses to replace: a blob is written exactly once
            except FileExistsError:
                if sha256_file(path) != sha:
                    raise Corrupt(f"blob {sha} does not match its content") from None
        finally:
            os.unlink(tmp)
    rec = {"retrieval_id": retrieval_id or new_retrieval_id(), "source": source, "url": url, "final_url": final_url,
           "retrieved_at": retrieved_at, "http_status": status,
           "headers": {k: headers[k] for k in KEEP_HEADERS if k in headers},
           "sha256": sha, "size": len(body), "raw_path": str(path.relative_to(root)), "job_id": job_id}
    with open(Path(root) / "raw" / "retrievals.jsonl", "a") as f:
        f.write(json.dumps(rec, sort_keys=True) + "\n")  # one write() per line: O_APPEND keeps lines whole
    return rec


def log_withheld(root, *, source, url, final_url, status, body, retrieved_at, job_id, retrieval_id, reason):
    """A document the research firewall refused to keep: only its hash and the reason are recorded."""
    rec = {"retrieval_id": retrieval_id, "source": source, "url": url, "final_url": final_url,
           "retrieved_at": retrieved_at, "http_status": status, "sha256": hashlib.sha256(body).hexdigest(),
           "size": len(body), "raw_path": None, "withheld": reason, "job_id": job_id}
    (Path(root) / "raw").mkdir(parents=True, exist_ok=True)
    with open(Path(root) / "raw" / "retrievals.jsonl", "a") as f:
        f.write(json.dumps(rec, sort_keys=True) + "\n")
    return rec


def load_retrievals(root):
    out, path = {}, Path(root) / "raw" / "retrievals.jsonl"
    if path.exists():
        for line in path.read_text().splitlines():
            try:
                r = json.loads(line)
                out[r["retrieval_id"]] = r
            except (ValueError, KeyError):
                continue  # a torn last line after a crash; its blob is unreferenced, not lost
    return out


def verify_blob(root, sha):
    """None if the blob exists and hashes to its name, else the problem."""
    try:
        path = blob_path(root, sha)
    except ValueError as e:
        return str(e)
    if not path.exists():
        return "raw blob missing"
    return None if sha256_file(path) == sha else "raw blob hash mismatch"
