"""URL normalisation and SSRF guards. Every URL the spider touches passes through here."""
import ipaddress
import re
import socket
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

ALLOWED_SCHEMES = {"http", "https"}
QUIET_SCHEMES = {"mailto", "tel", "sms", "callto"}  # harmless non-web links: skipped without a BLOCKED alert
BLOCKED_HOSTNAMES = {"localhost", "metadata", "metadata.google.internal", "instance-data"}
BLOCKED_SUFFIXES = (".localhost", ".local", ".internal", ".localdomain", ".home.arpa")
_UNRESERVED = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
_SAFE = "%/:=&?~+!$,;'@()*[]"  # left as-is by quote(); existing %XX escapes survive
# Query keys that only track the visitor or carry a session: removed when strip_tracking is on.
TRACKING = re.compile(r"^(utm_\w+|gclid|gbraid|wbraid|fbclid|msclkid|dclid|yclid|mc_cid|mc_eid|_hsenc|_hsmi|"
                      r"ref_src|igshid|si|jsessionid|phpsessid|sid|sessionid|session_id|aspsessionid\w*|s_cid)$", re.I)


class Blocked(Exception):
    """The spider refused a URL on purpose (security or policy)."""

    def __init__(self, reason, url):
        super().__init__(f"{reason}: {url}")
        self.reason, self.url = reason, url


def _norm_pct(s):
    # Uppercase escapes and decode unreserved chars only; decoding reserved chars (/ ? & =) changes meaning.
    def fix(m):
        ch = chr(int(m.group(1), 16))
        return ch if ch in _UNRESERVED else "%" + m.group(1).upper()
    return re.sub(r"%([0-9A-Fa-f]{2})", fix, s)


def _remove_dots(path):
    out = []
    for seg in path.split("/"):
        if seg == "..":
            if len(out) > 1:
                out.pop()
        elif seg != ".":
            out.append(seg)
    res = "/".join(out)
    if path.endswith(("/.", "/..")):
        res += "/"
    return res or "/"


def strip_query(query):
    keep = [kv for kv in query.split("&") if kv and not TRACKING.match(kv.split("=", 1)[0])]
    return "&".join(keep)


def normalize(url, base=None, strip_tracking=False):
    """Canonical form used for dedup. Raises Blocked for non-http(s), userinfo, bad host or port.

    Drops the fragment, lowercases scheme/host, drops default ports, resolves dot segments, normalises
    percent-encoding, and maps an empty path to "/". Query order and other trailing slashes are kept:
    rewriting those can change what the server returns. strip_tracking also removes tracking and
    session parameters (TRACKING) and ;jsessionid-style path parameters.
    """
    url = (url or "").strip()
    if base:
        url = urljoin(base, url)
    p = urlsplit(url)
    scheme = p.scheme.lower()
    if scheme not in ALLOWED_SCHEMES:
        raise Blocked("scheme:" + (scheme or "none"), url[:200])
    if "@" in p.netloc:
        raise Blocked("userinfo-in-url", url[:200])
    host = p.hostname or ""
    if not host:
        raise Blocked("no-host", url[:200])
    if ":" not in host:  # IPv6 literals stay as they are
        try:
            host = host.encode("idna").decode("ascii").lower()
        except UnicodeError:
            raise Blocked("bad-host", url[:200]) from None
    try:
        port = p.port
    except ValueError:
        raise Blocked("bad-port", url[:200]) from None
    netloc = f"[{host}]" if ":" in host else host
    if port and port != {"http": 80, "https": 443}[scheme]:
        netloc += f":{port}"
    path = _norm_pct(quote(_remove_dots(p.path or "/"), safe=_SAFE))
    query = _norm_pct(quote(p.query, safe=_SAFE))
    if strip_tracking:
        path = re.sub(r";(jsessionid|phpsessid|sid)=[^/;?]*", "", path, flags=re.I)
        query = strip_query(query)
    return urlunsplit((scheme, netloc, path, query, ""))


def ip_blocked(ip):
    """Reason string if the address is not a public unicast destination, else None."""
    ip = ipaddress.ip_address(ip)
    candidates = [ip]
    if ip.version == 6:  # addresses that embed an IPv4 destination
        candidates += [a for a in (ip.ipv4_mapped, ip.sixtofour, ip.teredo and ip.teredo[1]) if a]
    for a in candidates:
        for attr in ("is_loopback", "is_private", "is_link_local", "is_multicast", "is_reserved",
                     "is_unspecified", "is_site_local"):
            if getattr(a, attr, False):
                return attr[3:].replace("_", "-")
        if not a.is_global:
            return "non-global"
    return None


def resolve(host, port, blocked=ip_blocked):
    """Resolve once and return an address that passed the SSRF check.

    The caller connects to exactly this address, so there is no second DNS lookup an attacker could
    rebind. Every resolved address must pass, not just the first.
    """
    h = host.strip("[]").lower().rstrip(".")
    if h in BLOCKED_HOSTNAMES or h.endswith(BLOCKED_SUFFIXES):
        raise Blocked("ssrf:blocked-hostname", host)
    infos = socket.getaddrinfo(h, port, type=socket.SOCK_STREAM)  # gaierror is an OSError: a failure, not a block
    ips = sorted({i[4][0] for i in infos})
    for ip in ips:
        reason = blocked(ip)
        if reason:
            raise Blocked("ssrf:" + reason, f"{host} -> {ip}")
    return ips[0]
