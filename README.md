# Research Spider

Polite, single-threaded, same-site research crawler for the Arch box, with a live terminal view and a
LAN web monitor. Stdlib only (pytest for tests).

```
python spider.py https://quotes.toscrape.com --depth 2              # terminal live view
python spider.py https://quotes.toscrape.com --depth 2 --monitor    # + web monitor on :8765
python monitor.py                                                   # monitor alone (history / other crawls)
python spider.py https://example.com --find "insider purchase"      # keyword mode (plain text match)
python spider.py --resume <crawl-id>                                # continue a stopped/crashed crawl
python spider.py --export <crawl-id> --format json|jsonl|csv|graph  # -> data/spider/<site>/exports/
```

Monitor: `http://192.168.1.157:8765` from the LAN. `SPIDER_MONITOR_HOST` / `SPIDER_MONITOR_PORT` override
the bind (default `0.0.0.0:8765`). Only loopback/private clients and IP-literal Host headers are served.
Controls are limited to pause / resume / stop.

Data (gitignored): `data/spider/<site>/{raw,extracted,manifests,state,logs,exports}`. Raw snapshots are
never overwritten; `state/hashes.jsonl` drives NEW / CHANGED / UNCHANGED / GONE.

Tests: `.venv/bin/pytest -q`

## Data-acquisition layer (lab feeds)

The spider supplies evidence; the quant lab (`~/quant-research-lab`, never modified from here) decides what
it means. `DISCOVER → FETCH → PRESERVE → PARSE → VALIDATE → VERSION → DELIVER`:

| Layer | Code | On disk (`data/research/`) |
|---|---|---|
| Crawler core | `spider.py`, `safety.py` (robots, SSRF, redirects, limits, rate limits, pause/resume/stop) | `data/spider/<host>/state/` (live state, read by both views) |
| Source adapters | `adapters/` (`sec` now; `fed`, `finra` planned) | — |
| Raw archive | `archive.py` | `raw/blobs/<sha[:2]>/<sha256>` (write-once, 0444) + `raw/retrievals.jsonl` |
| Event extractors | `adapters/sec.py` | `jobs/<job>/parsed.jsonl` (PARSED, before validation) |
| Validation | `research.validate` + `sec.validate` | quarantine with reasons |
| Datasets / manifests | `research.build_dataset` | `datasets/<id>/{events,quarantine}.jsonl, manifest.json` (immutable, content-addressed id) |
| Lab feeds | `research.write_catalogue` | `feeds/catalogue.json` |

```
export SPIDER_SEC_USER_AGENT="Name contact@example.com"     # or: set -a; . ~/.config/qrl/sec.env; set +a
python research.py acquire sec --family INS --env DISCOVERY --from 2015-11-27 [--to 2015-11-30] [--monitor]
python research.py acquire sec --family ACT --env FORWARD --from 2026-10-06
python research.py resume <job-id>        # after Ctrl+C / stop / limit; the dataset is built on completion
python research.py datasets               # print feeds/catalogue.json
python research.py verify [<dataset-id>]  # re-hash dataset files, raw blobs and retrieval links (exit 1 on any problem)
python research.py trace sec:<accession>  # event -> parsed record -> raw blob -> URL -> retrieval -> hash
```

Families: `INS` (Form 4, 4/A: full submission with ownership XML), `ACT` (SC 13D[/A], SCHEDULE 13D[/A]: SGML
header only), `13F` (13F-HR[/A]: SGML header only). One event per filing; values copied as filed (strings).

**Research firewall** (`environments.json`, copied from the lab's frozen records): a job must lie wholly inside
one open environment of its family (DISCOVERY 2006–2015, VALIDATION 2016–2020, FORWARD from 2026-10-06, by EDGAR
filing date). HOLDOUT (2021–2025) is sealed: refused before any request; a record claiming a sealed date is
quarantined by identifier only. Plain `spider.py` crawls never produce datasets.

**Timestamps.** `times.retrieval_time` (Arch clock), `acceptance_time` (SEC-HEADER ACCEPTANCE-DATETIME, Eastern →
UTC; DST-ambiguous values are quarantined), `event_time` (INS/13F: period of report, date only; ACT: null),
`publication_time` and `effective_time` null (not provided by EDGAR). null always means unknown.

**For the lab:** read `feeds/catalogue.json`, take `COMPLETE` datasets of your environment, check
`events_sha256` before reading `events.jsonl`. `INCOMPLETE` datasets list what is missing in `manifest.json`.
