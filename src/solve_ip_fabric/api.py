from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .search import hybrid_search
from .storage import Catalog


def make_handler(catalog: Catalog):
    class Handler(BaseHTTPRequestHandler):
        def _json(self, status: int, payload: object) -> None:
            data = json.dumps(payload, default=str).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                self._json(HTTPStatus.OK, {"status": "ok"})
            elif parsed.path == "/readyz":
                self._json(HTTPStatus.OK, {"status": "ready", "stats": catalog.stats()})
            elif parsed.path == "/search":
                params = parse_qs(parsed.query)
                query = params.get("q", [""])[0].strip()
                if not query:
                    self._json(HTTPStatus.BAD_REQUEST, {"error": "q is required"})
                    return
                limit = int(params.get("limit", [10])[0])
                source = params.get("source", [None])[0]
                self._json(HTTPStatus.OK, {"query": query, "results": hybrid_search(catalog, query, limit, source)})
            else:
                self._json(HTTPStatus.NOT_FOUND, {"error": "not found"})

        def log_message(self, format: str, *args: object) -> None:
            return

    return Handler


def create_server(catalog: Catalog, host: str = "127.0.0.1", port: int = 8080) -> ThreadingHTTPServer:
    return ThreadingHTTPServer((host, port), make_handler(catalog))


def serve(catalog: Catalog, host: str = "127.0.0.1", port: int = 8080) -> None:
    server = create_server(catalog, host, port)
    print(f"IP Fabric API listening on http://{host}:{port}")
    try:
        server.serve_forever()
    finally:
        server.server_close()
