"""Python client for Research Spider data, so research code never reads raw files by hand.

    from spider_client import Client
    c = Client("http://192.168.1.157:8765", key="sk_spider_...")   # over the LAN API (spider key add NAME)
    c = Client.local()                                              # or straight from this machine's files
    c.datasets()                                  # manifests
    df = c.dataset("sec-ins-forward-...").to_pandas()
    c.search("insider purchase", kind="event")
    c.crawl("20261007T...-quotes.toscrape.com").pages(state="completed")
"""
import json
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent


class Rows(list):
    def to_pandas(self):
        import pandas as pd
        return pd.json_normalize(self)


class Client:
    def __init__(self, url=None, key=None, data=None):
        self.url, self.key = (url or "").rstrip("/"), key
        self.data = Path(data) if data else None

    @classmethod
    def local(cls, data=None):
        return cls(data=data or ROOT / "data")

    # ---------- transport ----------
    def _get(self, path, **params):
        q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        req = urllib.request.Request(f"{self.url}/api/v1{path}" + (f"?{q}" if q else ""),
                                     headers={"Authorization": f"Bearer {self.key}"})
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read())

    def _paged(self, path, page=1000, **params):
        out, offset = Rows(), 0
        while True:
            got = self._get(path, limit=page, offset=offset, **params)
            out += got["items"]
            offset += len(got["items"])
            if not got["items"] or offset >= got["total"]:
                return out

    @staticmethod
    def _jsonl(path):
        return Rows(json.loads(x) for x in Path(path).read_text().splitlines() if x.strip()) if Path(path).exists() else Rows()

    # ---------- API ----------
    def datasets(self):
        if self.data:
            return Rows(json.loads(p.read_text()) for p in sorted((self.data / "research" / "datasets").glob("*/manifest.json")))
        return Rows(self._get("/datasets"))

    def dataset(self, dataset_id):
        return Dataset(self, dataset_id)

    def crawls(self):
        if self.data:
            out = Rows()
            for p in sorted((self.data / "spider").glob("*/state/*.json"), reverse=True):
                s = json.loads(p.read_text())
                out.append({k: s.get(k) for k in ("crawl_id", "site", "status", "target", "started_at")} | s["stats"])
            return out
        return Rows(self._get("/crawls"))

    def crawl(self, crawl_id):
        return Crawl(self, crawl_id)

    def search(self, q, site=None, kind=None, since=None, limit=50):
        if self.data:
            import ops
            idx = ops.Index(self.data / "index.db")
            try:
                return Rows(idx.search(q, site=site, kind=kind, since=since, limit=limit))
            finally:
                idx.close()
        return Rows(self._get("/search", q=q, site=site, kind=kind, since=since, limit=limit))


class Dataset:
    def __init__(self, client, dataset_id):
        self.c, self.id = client, dataset_id

    def manifest(self):
        if self.c.data:
            return json.loads((self.c.data / "research" / "datasets" / self.id / "manifest.json").read_text())
        return self.c._get(f"/datasets/{self.id}")

    def events(self):
        if self.c.data:
            return Client._jsonl(self.c.data / "research" / "datasets" / self.id / "events.jsonl")
        return self.c._paged(f"/datasets/{self.id}/events")

    def quarantine(self):
        if self.c.data:
            return Client._jsonl(self.c.data / "research" / "datasets" / self.id / "quarantine.jsonl")
        return self.c._paged(f"/datasets/{self.id}/quarantine")

    def lineage(self):
        if self.c.data:
            import ops
            return ops.lineage(self.id, self.c.data / "research", self.c.data / "spider")
        return self.c._get(f"/datasets/{self.id}/lineage")

    def to_pandas(self):
        return self.events().to_pandas()


class Crawl:
    def __init__(self, client, crawl_id):
        self.c, self.id = client, crawl_id

    def _state(self):
        hits = list((self.c.data / "spider").glob(f"*/state/{self.id}.json"))
        if not hits:
            raise FileNotFoundError(self.id)
        return hits[0]

    def pages(self, state=None):
        if self.c.data:
            s = json.loads(self._state().read_text())
            return Rows({"url": u, **r} for u, r in s["pages"].items() if not state or r["state"] == state)
        return self.c._paged(f"/crawls/{self.id}/pages", state=state)

    def records(self):
        if self.c.data:
            return Client._jsonl(self._state().parent.parent / "records" / f"{self.id}.jsonl")
        return self.c._paged(f"/crawls/{self.id}/records")

    def log(self):
        if self.c.data:
            return Client._jsonl(self._state().parent.parent / "logs" / f"{self.id}.jsonl")
        return self.c._paged(f"/crawls/{self.id}/log")

    def to_pandas(self):
        return self.pages().to_pandas()
