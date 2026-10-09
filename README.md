# Research Spider

Polite, concurrent research crawler for the Arch box: one `spider` command, a live terminal view, a LAN web
monitor, SEC acquisition into versioned datasets, and the operations around them (search, recrawl, backups,
alerts, metrics, API). Core is stdlib; optional extras switch on when their library is installed
(`requirements-extra.txt`).

## Commands

| Do this | Command |
|---|---|
| Crawl a site | `spider https://quotes.toscrape.com` (`-d 3` depth, `-n 500` pages, `--minutes 60`) |
| Several sites at once | `spider crawl https://a.example https://b.example` |
| Find text while crawling | `spider https://example.com --find "insider purchase"` |
| JavaScript pages | `spider https://example.com --render` |
| SEC filings into a dataset | `spider sec INS` (FORWARD from today) · `spider sec ACT --env DISCOVERY --from 2015-11-27` |
| What is running / ran | `spider status` · `spider status ID` |
| Pause / continue / stop | `spider pause ID` · `spider continue ID` · `spider stop ID` (Ctrl+C or SIGTERM also stop cleanly) |
| Resume | `spider resume ID` (`-n` / `--minutes` to raise a limit) |
| Export | `spider export ID csv\|json\|jsonl\|graph\|warc\|parquet` · `spider export DATASET parquet` · `spider export research warc` |
| Search everything | `spider search insider purchase --site www.sec.gov` |
| Re-check pages that are due | `spider recrawl quotes.toscrape.com` (`--plan` to see the schedule) |
| Datasets | `spider datasets` · `spider verify` · `spider trace sec:ACCESSION` · `spider lineage DATASET` |
| Companies → CIK / ticker | `spider entities refresh` · `spider link DATASET` · `spider entities lookup Apple` |
| Status (terminal) | `spider status` · `spider status -w` (live, refreshes every 5 s) |
| Web monitor (optional, off by default) | `spider monitor` / `spider open` · http://192.168.1.157:8765 (`/tools`, `/api/docs`, `/metrics`) |
| Health / alerts | `spider doctor` · `spider watchdog` (runs every 5 min from systemd) |
| Retention | `spider clean` (dry run) · `spider clean --yes` (rules in `retention.toml`) |
| Encrypted backup | `spider backup-key` once, then `spider backup /mnt/drive` · `spider restore-test FILE` |
| Site login (sites you may enter) | add `[auth]` to `sites/HOST.toml`, then `spider login HOST` |
| API keys | `spider key add laptop` · `spider key list` · `spider key rm laptop` |
| Help crawl from another machine | `spider crawl URL --remote 8766` here, `spider worker http://192.168.1.157:8766 --token T` there |
| Tests, lint, types, audit | `spider check` (`--install-hook` runs it before every commit) |
| Install / reinstall | `.venv/bin/python cli.py install` (command on PATH, zsh completion, systemd units) |

Profiles: `config/dev.toml` (default), `config/test.toml`, `config/prod.toml`; pick with `SPIDER_PROFILE=prod` or
`spider --profile prod ...`. Unknown keys and unsafe values are refused at startup. Settings for the systemd units
go in `~/.config/spider/env` (names and pointers only; secrets live in the keyring).

## What the crawler does

- **Engine**: worker pool (`--workers`, default 4) with a per-host budget (one request at a time per host by
  default; `concurrency` per site), priority frontier (`--prefer REGEX`, sitemap priority), adaptive throttling
  (slows to the host's latency, doubles the delay on 429/503, honours `Retry-After` and `Crawl-delay`),
  keep-alive connections pinned to the SSRF-checked address, optional HTTP/2 (`--http2`, falls back per host).
- **Discovery**: robots.txt sitemaps (index + gzip), tracking/session parameter removal, `rel=canonical`,
  SimHash near-duplicate detection, trap detection (URL length, repeated segments, per-template caps).
- **Change tracking**: `If-None-Match` / `If-Modified-Since` against the last crawl (304 = UNCHANGED, links still
  followed); NEW / CHANGED / UNCHANGED / GONE; adaptive recrawl schedule (1 h–30 d).
- **Documents**: HTML, PDF (text + tables), DOCX, XLSX, PPTX, ODT/ODS, JSON, XML (RSS/Atom/XBRL/sitemaps), CSV,
  text; per-type size caps; zip-bomb guard; encoding detection with mojibake repair.
- **Extraction**: main text without boilerplate, JSON-LD / OpenGraph / microdata, typed tables, PII flags
  (`--redact` to redact), and declarative per-site rules (CSS/XPath in `sites/HOST.toml`) validated against
  `schemas/NAME.vN.json`; failures are quarantined with reasons.
- **Storage**: raw snapshots (never overwritten), extracted JSON, manifests, WARC 1.1 per crawl, Parquet export,
  SQLite FTS5 search index, structured JSON logs; one request id runs through log, manifest, extracted record
  and WARC.
- **Safety** (unchanged from v2): robots.txt obeyed, SSRF guard on every hop (and on every request a rendered
  page makes), redirect re-validation, size/time/byte limits. Credentials only over https, only to their host,
  never written to WARC, logs or the repo.

Monitor: `http://192.168.1.157:8765` (LAN/loopback clients and IP-literal Host only). Pause/resume/stop need the
control token (`journalctl --user -u spider-monitor | grep token`, or set `SPIDER_MONITOR_TOKEN`). `/api/v1/*`
needs an API key; `/metrics` is Prometheus text. Docker (optional): `docker compose up -d`, with Prometheus +
Grafana via `docker compose --profile metrics up -d` (dashboard in `deploy/grafana`).

Python: `from spider_client import Client; Client.local().dataset(ID).to_pandas()` — see `examples/quickstart.ipynb`.

Data (gitignored): `data/spider/<site>/{raw,extracted,manifests,state,logs,exports,records,warc}`,
`data/index.db`, `data/research/...`.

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
spider sec INS --env DISCOVERY --from 2015-11-27 [--to 2015-11-30]     # = python research.py acquire sec ...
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
