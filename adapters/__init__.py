"""SOURCE ADAPTERS. An adapter knows one source's URLs and formats; the crawler core (spider.Spider)
does all networking, robots.txt, SSRF checks, size/time limits and rate limiting.

An adapter is a module with:
    NAME, HOST, PARSER_VERSION, SCHEMA_VERSION   identity and versions stamped on every record
    ACCEPT_TYPES                                  content types the core may save for this source
    FAMILIES                                      {event family: forms/kinds it produces}
    user_agent() -> str                           request identity (may come from env; never stored)
    seeds(family, start, end) -> [url]
    handle(url, meta, body, retrieval, family, start, end) -> (children [(url, meta)], records [dict])
    validate(record) -> [reason]                  source-specific identifier/timestamp checks
"""
from adapters import sec

ADAPTERS = {sec.NAME: sec}
PLANNED = {"fed": "FOMC statements/minutes: not implemented", "finra": "not implemented; FINRA terms not reviewed"}
