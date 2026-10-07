"""Per-site configuration and declarative extraction.

    sites/<host>.toml      (optional; a site with no file uses the defaults)

        delay = 1.0                     # min seconds between requests to this host
        concurrency = 1                 # parallel requests to this host
        render = false                  # fetch through headless Chromium (render.py)
        types = ["html", "pdf"]         # document kinds to save (docs.KINDS or "all")
        include = ["^/catalogue/"]      # path regexes to follow (default: everything)
        exclude = ["^/login"]           # path regexes never to follow
        prefer = ["/tag/"]              # path regexes crawled first
        max_bytes = { pdf = 50_000_000 }
        [auth]                          # only for sites you are allowed into
        type = "basic" | "bearer" | "cookie" | "form"
        username = "me"
        secret = "keyring:spider/example.com"   # or "env:VAR"; never the secret itself
        login_url = "https://example.com/login" # form only
        user_field = "username"
        pass_field = "password"
        [[rules]]                       # records extracted from matching pages
        name = "quote"
        match = "^/page/"               # optional path regex
        item = "css:div.quote"          # one record per matching element (omit: one per page)
        schema = "quote.v1"             # schemas/quote.v1.json; failures are quarantined
        [rules.fields]
        text = "css:span.text"
        author = "css:small.author"
        tags = { select = "css:a.tag", all = true }
        link = { select = "css:a", attr = "href" }
        price = { select = "xpath:.//p[@class='price']", type = "number" }
"""
import json
import os
import re
import subprocess
import tomllib
from pathlib import Path

import docs
from extract import text_of, typed

ROOT = Path(__file__).resolve().parent
SITES_DIR = Path(os.environ.get("SPIDER_SITES", ROOT / "sites"))
SCHEMA_DIR = ROOT / "schemas"
SITE_KEYS = {"delay": (int, float), "concurrency": int, "render": bool, "types": list, "include": list,
             "exclude": list, "prefer": list, "max_bytes": dict, "auth": dict, "rules": list, "host": str}


class ConfigError(ValueError):
    pass


def site_config(host, sites_dir=None):
    """The validated TOML for a host (www. ignored), or {}."""
    d = Path(sites_dir or SITES_DIR)
    h = host[4:] if host.startswith("www.") else host
    for name in (f"{h}.toml", f"www.{h}.toml"):
        p = d / name
        if p.exists():
            cfg = tomllib.loads(p.read_text())
            check_site(cfg, p.name)
            return cfg
    return {}


def check_site(cfg, where="site config"):
    for k, v in cfg.items():
        if k not in SITE_KEYS:
            raise ConfigError(f"{where}: unknown key {k!r} (known: {', '.join(sorted(SITE_KEYS))})")
        if not isinstance(v, SITE_KEYS[k]) or (SITE_KEYS[k] is int and isinstance(v, bool)):
            raise ConfigError(f"{where}: {k} has the wrong type ({type(v).__name__})")
    for k in ("include", "exclude", "prefer"):
        for rx in cfg.get(k, []):
            try:
                re.compile(rx)
            except re.error as e:
                raise ConfigError(f"{where}: {k} regex {rx!r}: {e}") from None
    if "types" in cfg:
        docs.types_for(cfg["types"])
    if (cfg.get("delay", 1) or 0) < 0.2:
        raise ConfigError(f"{where}: delay below 0.2s is not allowed")
    if not 1 <= cfg.get("concurrency", 1) <= 8:
        raise ConfigError(f"{where}: concurrency must be 1..8")
    a = cfg.get("auth")
    if a:
        if a.get("type") not in ("basic", "bearer", "cookie", "form"):
            raise ConfigError(f"{where}: auth.type must be basic, bearer, cookie or form")
        if not str(a.get("secret", "")).startswith(("keyring:", "env:")):
            raise ConfigError(f"{where}: auth.secret must be 'keyring:SERVICE' or 'env:VAR', never the secret itself")
        if a["type"] == "form" and not a.get("login_url"):
            raise ConfigError(f"{where}: form auth needs login_url")
    for r in cfg.get("rules", []):
        if "name" not in r or "fields" not in r:
            raise ConfigError(f"{where}: every [[rules]] needs name and fields")
        for spec in [r.get("item")] + [f if isinstance(f, str) else f.get("select") for f in r["fields"].values()]:
            if spec is not None and not str(spec).startswith(("css:", "xpath:")):
                raise ConfigError(f"{where}: selector {spec!r} must start with css: or xpath:")
            if spec and spec.startswith("css:"):
                parse_css(spec[4:])


# ---------- secrets ----------
def secret(spec):
    """Resolve 'env:VAR' or 'keyring:SERVICE' (libsecret via secret-tool). Never logged or stored."""
    kind, _, name = spec.partition(":")
    if kind == "env":
        v = os.environ.get(name)
    elif kind == "keyring":
        try:
            v = subprocess.run(["secret-tool", "lookup", "service", name], capture_output=True, text=True,
                               timeout=10).stdout.rstrip("\n")
        except (OSError, subprocess.TimeoutExpired):
            v = None
    else:
        raise ConfigError(f"unknown secret source {kind!r}")
    if not v:
        raise ConfigError(f"secret {spec} is not set (store it with: spider login HOST)")
    return v


def store_secret(service, value):
    subprocess.run(["secret-tool", "store", "--label", f"Research Spider {service}", "service", service],
                   input=value, text=True, check=True, timeout=30)


# ---------- CSS selectors (subset) ----------
_TOKEN = re.compile(r"""\s*(>|\+|~|,)\s*|\s+|([\w*-]+)|\#([\w-]+)|\.([\w-]+)|
    \[\s*([\w:-]+)\s*(?:([~^$*|]?=)\s*(?:"([^"]*)"|'([^']*)'|([^\]\s]+)))?\s*\]|:([\w-]+)(?:\(([^)]*)\))?""", re.X)


def parse_css(sel):
    """'div.a > p:first-child, span[x^=y]' -> [[(combinator, compound), ...], ...]."""
    groups, chain, comp, comb, pos = [], [], None, " ", 0
    sel = sel.strip()
    while pos < len(sel):
        m = _TOKEN.match(sel, pos)
        if not m or m.end() == pos:
            raise ConfigError(f"unsupported CSS selector near {sel[pos:pos + 20]!r}")
        pos = m.end()
        c, tag, idv, cls, attr, op, v1, v2, v3, pseudo, arg = m.groups()
        if c == "," or (c is None and not any(m.groups()) and m.group().strip() == ""):
            if comp is not None:
                chain.append((comb, comp))
                comp, comb = None, " "
            if c == ",":
                groups.append(chain)
                chain = []
            continue
        if c:
            if comp is not None:
                chain.append((comb, comp))
                comp = None
            comb = c
            continue
        comp = comp or {"tag": None, "id": None, "classes": [], "attrs": [], "pseudo": []}
        if tag:
            comp["tag"] = tag.lower()
        elif idv:
            comp["id"] = idv
        elif cls:
            comp["classes"].append(cls)
        elif attr:
            comp["attrs"].append((attr.lower(), op, next((v for v in (v1, v2, v3) if v is not None), None)))
        elif pseudo:
            if pseudo not in ("first-child", "last-child", "nth-child", "not-empty"):
                raise ConfigError(f"unsupported pseudo-class :{pseudo}")
            comp["pseudo"].append((pseudo, arg))
    if comp is not None:
        chain.append((comb, comp))
    if chain:
        groups.append(chain)
    if not groups:
        raise ConfigError("empty CSS selector")
    return groups


def _match(el, comp, parent):
    if comp["tag"] not in (None, "*") and el.tag != comp["tag"]:
        return False
    if comp["id"] and el.get("id") != comp["id"]:
        return False
    classes = el.get("class", "").split()
    if any(c not in classes for c in comp["classes"]):
        return False
    for name, op, v in comp["attrs"]:
        a = el.get(name)
        if a is None or (op == "=" and a != v) or (op == "^=" and not a.startswith(v)) or \
                (op == "$=" and not a.endswith(v)) or (op == "*=" and v not in a) or \
                (op == "~=" and v not in a.split()) or (op == "|=" and a != v and not a.startswith(v + "-")):
            return False
    for name, arg in comp["pseudo"]:
        sibs = [c for c in parent.get(el, el)] if el in parent else [el]
        i = sibs.index(el) + 1 if el in sibs else 1
        if (name == "first-child" and i != 1) or (name == "last-child" and i != len(sibs)) or \
                (name == "nth-child" and str(i) != (arg or "").strip()) or (name == "not-empty" and not text_of(el)):
            return False
    return True


def select(root, sel):
    """Elements under root matching a CSS selector, in document order."""
    parent = {c: p for p in root.iter() for c in p}
    order = {id(e): i for i, e in enumerate(root.iter())}
    hits = {}
    for chain in parse_css(sel):
        for el in root.iter():
            if el is not root and _match_chain(el, chain, parent, root):
                hits[id(el)] = el
    return sorted(hits.values(), key=lambda e: order[id(e)])


def _match_chain(el, chain, parent, root):
    comb, comp = chain[-1]
    if not _match(el, comp, parent):
        return False
    if len(chain) == 1:
        return True
    rest = chain[:-1]
    if comb == ">":
        p = parent.get(el)
        return p is not None and p is not root and _match_chain(p, rest, parent, root)
    if comb in ("+", "~"):
        p = parent.get(el)
        if p is None:
            return False
        sibs = list(p)
        before = sibs[:sibs.index(el)]
        cands = before[-1:] if comb == "+" else before
        return any(_match_chain(s, rest, parent, root) for s in cands)
    p = parent.get(el)
    while p is not None and p is not root:
        if _match_chain(p, rest, parent, root):
            return True
        p = parent.get(p)
    return False


# ---------- declarative extraction ----------
def find(el, spec):
    """'css:...' or 'xpath:...' (ElementTree XPath subset; a trailing /@attr or /text() is allowed)."""
    kind, _, expr = spec.partition(":")
    if kind == "css":
        return select(el, expr), None
    m = re.fullmatch(r"(.*?)/(@[\w:-]+|text\(\))", expr)
    path, tail = (m.group(1), m.group(2)) if m else (expr, None)
    try:
        hits = el.findall(path) if path else [el]
    except SyntaxError as e:
        raise ConfigError(f"xpath {expr!r}: {e}") from None
    return hits, tail


def field(el, spec):
    if isinstance(spec, str):
        spec = {"select": spec}
    hits, tail = find(el, spec["select"])
    attr = spec.get("attr") or (tail[1:] if tail and tail.startswith("@") else None)
    vals = [(h.get(attr) if attr else text_of(h)) for h in hits]
    vals = [v for v in vals if v not in (None, "")]
    if spec.get("type") == "number":
        vals = [typed(v) for v in vals]
    return vals if spec.get("all") else (vals[0] if vals else None)


def apply_rules(rules, root, path):
    """Records for this page: [(rule, record)]."""
    out = []
    for r in rules:
        if r.get("match") and not re.search(r["match"], path):
            continue
        items = find(root, r["item"])[0] if r.get("item") else [root]
        for it in items:
            out.append((r, {name: field(it, spec) for name, spec in r["fields"].items()}))
    return out


# ---------- schema validation (JSON Schema subset) ----------
_TYPES = {"string": str, "integer": int, "number": (int, float), "boolean": bool, "array": list, "object": dict,
          "null": type(None)}


def load_schema(name):
    if not re.fullmatch(r"[\w-]+\.v\d+", name or ""):
        raise ConfigError(f"schema name must look like NAME.vN, got {name!r}")
    p = SCHEMA_DIR / f"{name}.json"
    if not p.exists():
        raise ConfigError(f"schema {name} not found in {SCHEMA_DIR}")
    return json.loads(p.read_text())


def validate(value, schema, path="$"):
    """Problems as 'path: reason' strings (empty = valid). Supports type, required, properties,
    additionalProperties, items, enum, pattern, minimum, maximum, minLength, maxLength, minItems."""
    errs = []
    t = schema.get("type")
    if t:
        ts = t if isinstance(t, list) else [t]
        ok = any(isinstance(value, _TYPES[x]) and not (x in ("integer", "number") and isinstance(value, bool))
                 for x in ts)
        if not ok:
            return [f"{path}: expected {'/'.join(ts)}, got {type(value).__name__}"]
    if "enum" in schema and value not in schema["enum"]:
        errs.append(f"{path}: {value!r} not in {schema['enum']}")
    if isinstance(value, str):
        if "pattern" in schema and not re.search(schema["pattern"], value):
            errs.append(f"{path}: does not match {schema['pattern']}")
        if len(value) < schema.get("minLength", 0):
            errs.append(f"{path}: shorter than {schema['minLength']}")
        if "maxLength" in schema and len(value) > schema["maxLength"]:
            errs.append(f"{path}: longer than {schema['maxLength']}")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            errs.append(f"{path}: below {schema['minimum']}")
        if "maximum" in schema and value > schema["maximum"]:
            errs.append(f"{path}: above {schema['maximum']}")
    if isinstance(value, dict):
        for k in schema.get("required", []):
            if value.get(k) is None:
                errs.append(f"{path}.{k}: required")
        props = schema.get("properties", {})
        for k, v in value.items():
            if k in props:
                if v is not None or "null" in (props[k].get("type") if isinstance(props[k].get("type"), list) else [props[k].get("type")]):
                    errs += validate(v, props[k], f"{path}.{k}")
            elif schema.get("additionalProperties") is False:
                errs.append(f"{path}.{k}: not allowed")
    if isinstance(value, list):
        if len(value) < schema.get("minItems", 0):
            errs.append(f"{path}: fewer than {schema['minItems']} items")
        if "items" in schema:
            for i, v in enumerate(value):
                errs += validate(v, schema["items"], f"{path}[{i}]")
    return errs
