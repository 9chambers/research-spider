#!/usr/bin/env python3
"""spider: one command for everything.

  spider URL                          crawl a site (same as: spider crawl URL)
  spider crawl URL [URL...] [-d 2] [-n 200] [--find TEXT] [--render] [--monitor] [--swarm N]
  spider swarm N URL [URL...]         crawl with N local nano-spider workers (same as --swarm N)
  spider sec INS [--from DATE] [--to DATE] [--env FORWARD]     SEC filings into a dataset
  spider auto [--minutes 60]          unattended: collect lab data (INS, ACT, 13F, F144 FORWARD), then report
  spider status [ID] [-w]             board (-w: live) / one crawl         spider stop|pause|continue ID
  spider resume ID [-n PAGES] [--minutes M]
  spider export ID [json|jsonl|csv|graph|warc|parquet]            spider export research warc
  spider search WORDS [--site S]      spider index                    spider recrawl SITE
  spider datasets | verify [ID] | trace EVENT | lineage DATASET | link DATASET | entities refresh
  spider monitor | open | worker URL --token T | watchdog | clean [--yes]
  spider backup DIR | restore-test FILE | login HOST | key add|list|rm NAME
  spider doctor | check | install

Profiles (config/<name>.toml): SPIDER_PROFILE=prod spider ...  or  spider --profile test ...
"""
import os
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PROFILE_KEYS = {"data_dir": str, "monitor_host": str, "monitor_port": int, "workers": int, "delay": (int, float),
                "depth": int, "max_pages": int, "minutes": (int, float), "min_free_gb": (int, float),
                "stall_minutes": (int, float), "sites_dir": str, "render": bool, "http2": bool}


def load_profile(name):
    """Validate config/<name>.toml and export it as SPIDER_* environment before the engine is imported."""
    path = ROOT / "config" / f"{name}.toml"
    if not path.exists():
        sys.exit(f"profile {name!r} not found ({path}); profiles: "
                 f"{', '.join(p.stem for p in sorted((ROOT / 'config').glob('*.toml')))}")
    try:
        prof = tomllib.loads(path.read_text())
    except tomllib.TOMLDecodeError as e:
        sys.exit(f"profile {name}: {e}")
    for k, v in prof.items():
        if k not in PROFILE_KEYS:
            sys.exit(f"profile {name}: unknown key {k!r} (known: {', '.join(sorted(PROFILE_KEYS))})")
        if not isinstance(v, PROFILE_KEYS[k]) or (PROFILE_KEYS[k] is int and isinstance(v, bool)):
            sys.exit(f"profile {name}: {k} must be {getattr(PROFILE_KEYS[k], '__name__', 'a number')}")
    if prof.get("delay", 1) < 0.2 or prof.get("workers", 1) < 1 or not 0 < prof.get("monitor_port", 8765) < 65536:
        sys.exit(f"profile {name}: delay >= 0.2, workers >= 1, monitor_port 1..65535")
    env = {"data_dir": "SPIDER_DATA", "monitor_host": "SPIDER_MONITOR_HOST", "monitor_port": "SPIDER_MONITOR_PORT",
           "sites_dir": "SPIDER_SITES"}
    for k, var in env.items():
        if k in prof:
            v = str(prof[k])
            os.environ.setdefault(var, str((ROOT / os.path.expanduser(v)).resolve()) if k.endswith("_dir") else v)
    return prof


def load_env_files():
    """KEY=VALUE lines from ~/.config/spider/env and the lab's ~/.config/qrl/sec.env (SEC contact), without
    overriding anything already set. Values are never printed or written anywhere."""
    for f in (Path.home() / ".config/spider/env", Path.home() / ".config/qrl/sec.env"):
        try:
            lines = f.read_text().splitlines()
        except OSError:
            continue
        for line in lines:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.removeprefix("export ").split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip("'\""))


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    load_env_files()
    profile = os.environ.get("SPIDER_PROFILE", "dev")
    if argv[:1] == ["--profile"] and len(argv) > 1:
        profile, argv = argv[1], argv[2:]
    prof = load_profile(profile)
    if argv and argv[0].startswith(("http://", "https://")):
        argv = ["crawl", *argv]
    if argv[:1] == ["swarm"] and len(argv) > 2:  # spider swarm N URL... = spider crawl URL... --swarm N
        argv = ["crawl", *argv[2:], "--swarm", argv[1]]
    import commands
    return commands.run(argv, prof, profile)


if __name__ == "__main__":
    sys.exit(main())
