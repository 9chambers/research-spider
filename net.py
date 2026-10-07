"""Connections pinned to an SSRF-checked address: HTTP/1.1 keep-alive pool (one per worker thread) and
optional HTTP/2 (h2 library, negotiated by ALPN, falling back to HTTP/1.1 per host).

Nothing here resolves a hostname: the caller passes the IP that safety.resolve() already approved.
"""
import http.client
import socket
import ssl
import threading
import time


class PinnedHTTP(http.client.HTTPConnection):
    """Connects to an address that already passed the SSRF check, never re-resolving the name."""

    def __init__(self, host, port, ip, timeout):
        super().__init__(host, port, timeout=timeout)
        self.ip = ip

    def connect(self):
        self.sock = socket.create_connection((self.ip, self.port), self.timeout)


class PinnedHTTPS(http.client.HTTPSConnection):
    def __init__(self, host, port, ip, timeout, context=None):
        super().__init__(host, port, timeout=timeout, context=context or ssl.create_default_context())
        self.ip = ip

    def connect(self):
        sock = socket.create_connection((self.ip, self.port), self.timeout)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


class Pool:
    """Per-thread keep-alive connections keyed by (scheme, host, port, ip)."""

    def __init__(self):
        self._local = threading.local()

    def _conns(self):
        if not hasattr(self._local, "conns"):
            self._local.conns = {}
        return self._local.conns

    def get(self, scheme, host, port, ip, timeout):
        key = (scheme, host, port, ip)
        conn = self._conns().get(key)
        if conn is None or conn.sock is None:
            cls = PinnedHTTPS if scheme == "https" else PinnedHTTP
            conn = cls(host, port, ip, timeout)
            self._conns()[key] = conn
        conn.timeout = timeout
        return conn, key

    def drop(self, key):
        conn = self._conns().pop(key, None)
        if conn is not None:
            conn.close()

    def close_all(self):
        for key in list(self._conns()):
            self.drop(key)


class H2Unavailable(Exception):
    """The server did not negotiate h2, or the h2 library is missing: use HTTP/1.1."""


def h2_get(host, port, ip, path, headers, timeout, check, limit, on_bytes, deadline):
    """One GET over a fresh HTTP/2 connection. check(status, headers) may raise to refuse the body
    before it is read. Returns (status, headers, body). ponytail: one request per connection; pool
    streams if h2 throughput ever matters."""
    try:
        import h2.config
        import h2.connection
        import h2.events
    except ImportError:
        raise H2Unavailable("h2 library not installed") from None
    ctx = ssl.create_default_context()
    ctx.set_alpn_protocols(["h2", "http/1.1"])
    raw = socket.create_connection((ip, port), timeout)
    sock = ctx.wrap_socket(raw, server_hostname=host)
    try:
        if sock.selected_alpn_protocol() != "h2":
            raise H2Unavailable("server chose http/1.1")
        conn = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=True, header_encoding="utf-8"))
        conn.initiate_connection()
        sid = conn.get_next_available_stream_id()
        conn.send_headers(sid, [(":method", "GET"), (":authority", host if port == 443 else f"{host}:{port}"),
                                (":scheme", "https"), (":path", path)] +
                          [(k.lower(), v) for k, v in headers.items() if k.lower() not in ("connection", "host")],
                          end_stream=True)
        sock.sendall(conn.data_to_send())
        status, resp_headers, body, checked = None, {}, bytearray(), False
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("response took too long")
            sock.settimeout(min(timeout, left))
            data = sock.recv(65536)
            if not data:
                raise http.client.RemoteDisconnected("h2 connection closed")
            for ev in conn.receive_data(data):
                if isinstance(ev, h2.events.ResponseReceived) and ev.stream_id == sid:
                    for k, v in ev.headers:
                        k = k.decode() if isinstance(k, bytes) else k
                        v = v.decode() if isinstance(v, bytes) else v
                        if k == ":status":
                            status = int(v)
                        else:
                            resp_headers[k.lower()] = v
                    check(status, resp_headers)
                    checked = True
                elif isinstance(ev, h2.events.DataReceived) and ev.stream_id == sid:
                    body += ev.data
                    on_bytes(len(ev.data))
                    conn.acknowledge_received_data(ev.flow_controlled_length, sid)
                    if len(body) > limit:
                        raise OverflowError("response-size-limit")
                elif isinstance(ev, h2.events.StreamEnded) and ev.stream_id == sid:
                    if not checked:
                        raise http.client.HTTPException("h2 stream ended before headers")
                    return status, resp_headers, bytes(body)
                elif isinstance(ev, (h2.events.StreamReset, h2.events.ConnectionTerminated)):
                    raise http.client.HTTPException(f"h2 {type(ev).__name__}")
            out = conn.data_to_send()
            if out:
                sock.sendall(out)
    finally:
        sock.close()
