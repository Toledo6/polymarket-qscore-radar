"""Polymarket execution gateway (aws-hk, HK egress blocked=false).

old-gcp (TW) is Close-Only for CLOB writes; this stdlib-only forwarder lets the
bot on old-gcp place orders through an SSH tunnel (-L 8787:aws-hk:8788) without
touching the Lightsail firewall. Single listener, first path segment routes:

    /clob/*    -> https://clob.polymarket.com/*          (default)
    /relayer/* -> https://relayer-v2.polymarket.com/*
    /gamma/*   -> https://gamma-api.polymarket.com/*
    /builder/* -> https://combos-rfq-gateway-builder.polymarket.com/*

Forwards method, query, headers (minus hop-by-hop) and body (Content-Length or
chunked); returns upstream status/headers/raw body verbatim. WebSocket endpoints
are NOT proxied (Phase 2 order flow is REST-only).

Deploy: /home/admin/qscore-gw/execution_gateway.py on aws-hk
systemd: qscore-exec-gateway.service (MemoryMax=64M, Restart=always)
"""

from __future__ import annotations

import argparse
import http.client
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

UPSTREAMS = {
    "clob": "clob.polymarket.com",
    "relayer": "relayer-v2.polymarket.com",
    "gamma": "gamma-api.polymarket.com",
    "builder": "combos-rfq-gateway-builder.polymarket.com",
}
DEFAULT_UPSTREAM = "clob"
HOP_HEADERS = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade",
})
UPSTREAM_TIMEOUT_S = 30


def _read_body(handler: BaseHTTPRequestHandler) -> bytes:
    te = (handler.headers.get("Transfer-Encoding") or "").lower()
    if "chunked" in te:
        chunks: list[bytes] = []
        while True:
            line = handler.rfile.readline().strip()
            if not line:
                break
            try:
                n = int(line.split(b";")[0], 16)
            except ValueError:
                break
            if n == 0:
                handler.rfile.readline()  # trailing CRLF
                break
            chunks.append(handler.rfile.read(n))
            handler.rfile.readline()
        return b"".join(chunks)
    length = int(handler.headers.get("Content-Length") or 0)
    return handler.rfile.read(length) if length > 0 else b""


class GatewayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "qscore-exec-gateway/1.0"

    def _route(self) -> tuple[str, str]:
        parts = urlsplit(self.path)
        raw = parts.path.lstrip("/")
        head, _, rest = raw.partition("/")
        if head in UPSTREAMS:
            upstream = head
            path = "/" + rest if rest else "/"
        else:
            upstream = DEFAULT_UPSTREAM
            path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        return upstream, path

    def _forward(self, method: str) -> None:
        upstream, path = self._route()
        host = UPSTREAMS[upstream]
        body = _read_body(self)
        fwd = {
            k: v for k, v in self.headers.items() if k.lower() not in HOP_HEADERS
        }
        fwd["Host"] = host
        if body:
            fwd["Content-Length"] = str(len(body))
        conn = http.client.HTTPSConnection(
            host, 443, timeout=UPSTREAM_TIMEOUT_S,
            context=ssl.create_default_context(),
        )
        try:
            conn.request(method, path, body=body or None, headers=fwd)
            resp = conn.getresponse()
            data = resp.read()
            self.send_response(resp.status)
            sent_len = False
            for k, v in resp.getheaders():
                kl = k.lower()
                if kl in HOP_HEADERS or kl == "server":
                    continue
                self.send_header(k, v)
                if kl == "content-length":
                    sent_len = True
            if not sent_len:
                self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if data:
                self.wfile.write(data)
        except (OSError, http.client.HTTPException) as e:
            msg = f'{{"error":"gateway {type(e).__name__}: {e}"}}'.encode()
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(msg)))
            self.end_headers()
            self.wfile.write(msg)
        finally:
            conn.close()

    def do_GET(self) -> None:
        self._forward("GET")

    def do_POST(self) -> None:
        self._forward("POST")

    def do_PUT(self) -> None:
        self._forward("PUT")

    def do_DELETE(self) -> None:
        self._forward("DELETE")

    def do_OPTIONS(self) -> None:
        self._forward("OPTIONS")

    def do_PATCH(self) -> None:
        self._forward("PATCH")

    def do_HEAD(self) -> None:
        self._forward("HEAD")

    def log_message(self, fmt: str, *args) -> None:
        sys.stderr.write(
            "%s %s %s\n" % (self.log_date_time_string(), self.command, self.path)
        )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8788)
    args = ap.parse_args(argv)
    server = ThreadingHTTPServer((args.bind, args.port), GatewayHandler)
    sys.stderr.write(f"qscore exec gateway listening on {args.bind}:{args.port}\n")
    sys.stderr.flush()
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())