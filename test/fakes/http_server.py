import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit


@dataclass(frozen=True)
class FakeHttpResponse:
    body: bytes | str = b""
    status: int = 200
    content_type: str = "text/html; charset=utf-8"
    headers: dict[str, str] = field(default_factory=dict)


class _Handler(BaseHTTPRequestHandler):
    server: "_Server"

    def do_GET(self):
        path = urlsplit(self.path).path
        self.server.requests.append(path)
        response = self.server.routes.get(path)
        if response is None:
            self.send_error(404)
            return
        if not isinstance(response, FakeHttpResponse):
            response = FakeHttpResponse(response)
        body = response.body.encode() if isinstance(response.body, str) else response.body
        self.send_response(response.status)
        self.send_header("Content-Type", response.content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in response.headers.items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format, *_args):
        pass


class _Server(ThreadingHTTPServer):
    def __init__(self, routes):
        self.routes = routes
        self.requests = []
        super().__init__(("127.0.0.1", 0), _Handler)


class FakeWebServer:
    def __init__(self, routes=None):
        self._routes = dict(routes or {})
        self._thread = None

    def __enter__(self):
        if self._thread is not None:
            raise RuntimeError("Fake web server has already been started")
        server = _Server(self._routes)
        try:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
        except BaseException:
            server.server_close()
            raise
        self._server, self._thread = server, thread
        return self

    def __exit__(self, *_exc):
        assert self._thread is not None
        try:
            self._server.shutdown()
            self._thread.join()
        finally:
            self._server.server_close()
            self._thread = None

    @property
    def port(self):
        return self._server.server_address[1]

    @property
    def requests(self):
        return self._server.requests

    def add(self, path, response):
        self._routes[path] = response

    def url(self, path="/"):
        return f"http://127.0.0.1:{self.port}{path}"
