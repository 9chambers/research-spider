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
