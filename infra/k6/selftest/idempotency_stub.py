"""The idempotency replay self-test stub (M6 T15, D-174): the API surface infra/k6/idempotency-replay.js uses, Python
standard library only, so the script's replay comparison can be exercised without the real stack (see README.md).

Implements POST /v1/accounts, POST /v1/deposits and POST /v1/transfers. A keyed write stores its request body and its
response; a repeat of the key with the same body returns the stored status and text unchanged, with a different body
422. With MODE=differs, replays are altered on four cadences, so each of the script's comparisons must count: every
7th replay's body gains one byte (a space before the closing brace), every 11th comes back with Content-Type
"application/json;charset=UTF-8", every 13th gains a Location header and every 17th has status 200.
An instrument check, never a result: exact must give 0 replays that differ and exit 0; differs must count them and
exit 99.
"""

import itertools
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCK = threading.Lock()
IDS = itertools.count(1000)
REPLAYS = itertools.count(1)
STORED: dict[str, tuple[bytes, int, bytes]] = {}
MODE = os.environ.get("MODE", "exact")


class Handler(BaseHTTPRequestHandler):
    # Keep-alive: each k6 VU keeps one connection, so few connects cross Docker Desktop's forwarding (PR #87).
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def send(self, status, data: bytes, content_type="application/json", location=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        if location:
            self.send_header("Location", location)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if not self.headers.get("X-Api-Key"):
            return self.send(401, b'{"code":"unauthorized"}')
        if self.path == "/v1/accounts":
            with LOCK:
                account = next(IDS)
            return self.send(201, json.dumps({"account_id": account}).encode())
        key = self.headers.get("Idempotency-Key")
        if not key:
            return self.send(400, b'{"code":"missing_idempotency_key"}')
        if self.path not in ("/v1/deposits", "/v1/transfers"):
            return self.send(404, b'{"code":"not_found"}')
        with LOCK:
            if key in STORED:
                body, status, text = STORED[key]
                if body != raw:
                    return self.send(422, b'{"code":"idempotency_key_reused"}')
                n = next(REPLAYS)
                content_type, location = "application/json", None
                if MODE == "differs":
                    if n % 7 == 0:
                        text = text[:-1] + b" }"
                    if n % 11 == 0:
                        content_type = "application/json;charset=UTF-8"
                    if n % 13 == 0:
                        location = "/v1/transfers/0"
                    if n % 17 == 0:
                        status = 200
                return self.send(status, text, content_type, location)
            text = json.dumps({"transaction_id": next(IDS), "request": json.loads(raw)}).encode()
            STORED[key] = (raw, 201, text)
        return self.send(201, text)


if __name__ == "__main__":
    port = int(sys.argv[1])
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
