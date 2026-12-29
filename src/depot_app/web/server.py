"""Serve one local web interface: its built files, the JSON routes given,
their OpenAPI description at /api/openapi.json, and the routes other services
ask (/v1/, depot_app.v1), which its workers answer.

The server listens on 127.0.0.1 unless told otherwise, and asks no login.
It answers only a request sent to one of its names (hosts.py), and reads a
body only of the type the routes declare, application/json, which a page of
another site cannot send without the server's leave, never given: so such a
page can neither write to a depot nor read it. No page of another site may
show it in a frame either. A query or a filter's condition only reads the
depot's file and runs in a process of its own, stopped at a time limit
and capped in memory (readers.py); the follow routes, which a clone or a
pull of this depot reads, send their answers as they are made (Stream);
the long work runs in the jobs' queue (depot_app.jobs); and a pull and a change of the
depot's maintainer or takedown contact are commands only. Each route declares the JSON
Schema of the body it takes and
of its answer: the server refuses a body that does not match with 400, and
the OpenAPI description is made from the same declarations, so it cannot
drift from the routes. An answer of the API is never kept by a browser; of
the built files, those under ASSETS, named by a hash of their content, are
kept for good, and the others read again each time. A connection carries one
request of the web app, and as many as its caller sends of /v1/, whose callers
may be far: it is closed after IDLE seconds without one.

A request has IDLE seconds to give its headers, and its body BODY_SECONDS
and the time RATE takes for its length; a caller takes each SENT bytes of an
answer within SEND seconds. At most limits.connections connections are open:
one more is answered 503 and closed.
"""

import io
import json
import mimetypes
import re
import socket
import sys
import threading
import time
import traceback
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Callable, Iterator
from urllib.parse import parse_qsl, unquote, urlsplit

import jsonschema

from depot.lines import ERROR, say

from ..limits import Limits
from ..readers import Encoded
from ..v1.routes import Asked, Problem, values
from ..v1.wire import refuse
from ..v1.workers import Workers
from ..version import VERSION
from .hosts import LOOPBACK, own_name

PROBLEMS = {"type": "object", "required": ["problems"],
            "properties": {"problems": {"type": "array", "items": {"type": "string"}}}}
# the built interface's folder of files whose names carry a hash of their content: a browser keeps them for good, and
# reads again every other file (index.html, which names them) each time
ASSETS = "assets"
SERVICE = "/v1/"  # what the paths of the routes other services ask begin with
IDLE = 75  # seconds a connection may wait for its next request and its headers, or for more of the body it is sending
BODY_SECONDS, RATE = 60, 16 << 10  # a body comes within so many seconds, and one more for each RATE bytes it holds
SEND, SENT = 100, 1 << 20  # the seconds a caller may take to accept SENT bytes of an answer
VALUES = 10_000_000  # values the JSON of a body of the pages holds at most, which bounds the memory it takes once read
BLOCK = 1 << 20  # bytes of a body read at a time
JSON = "application/json"
# what every answer to a browser says: its type is the one told, and no page of another site shows it or loads it
GUARDS = {"X-Content-Type-Options": "nosniff", "Content-Security-Policy": "frame-ancestors 'none'",
          "Cross-Origin-Resource-Policy": "same-origin"}
HASHED, REVALIDATED = "public, max-age=31536000, immutable", "no-cache"
REFUSALS = {"411": "the request gives no length of its body (Content-Length)",
            "413": "the body is longer than the service takes, or holds more values",
            "415": "the body is not sent as application/json",
            "421": "the request is sent to a name that is not one of the depot's (DEPOT_HOSTS)",
            "400": "the body does not match the route's schema, or a query is not one read of the depot",
            "404": "no such text, snapshot or erasure, or no such route",
            "422": "the depot's rules refuse it, or a person's SQL ran past its time or memory, or its answer past its "
                   "size; nothing was written",
            "500": "a failure the routes do not name, whose trace the server prints; nothing was written",
            "503": "what the route needs is missing on this machine (the dock), or Mozilla's translation models "
                   "cannot be read",
            "409": "a snapshot is being made already, or the same snapshot ordered by length, or an estimate "
                   "changed since it was shown"}


# what a connection past those the server keeps open gets, for a caller of either kind of route
_TOLD = json.dumps({"status": 503, "code": "unavailable", "detail": "too many connections at once: ask again later",
                    "problems": ["too many connections at once: ask again later"]}).encode()
FULL = (b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/problem+json\r\nContent-Length: %d\r\n"
        b"Connection: close\r\n\r\n" % len(_TOLD) + _TOLD)
DRAIN, DRAINED = 2, 32 << 20  # the seconds and the bytes a caller whose request is refused may go on sending


class _Timed(io.RawIOBase):
    """What a connection receives, until deadline (a time.monotonic() value)
    whatever it trickles, and at most IDLE seconds without a byte."""

    def __init__(self, connection: socket.socket):
        self.connection, self.deadline = connection, 0.0

    def readable(self):
        return True

    def readinto(self, buffer):
        left = self.deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("the request came too slowly")
        self.connection.settimeout(min(IDLE, left))
        return self.connection.recv_into(buffer)


@dataclass(frozen=True)
class Stream:
    """An answer sent as it is made, chunk by chunk, of the media type kind,
    so an answer of any size never sits whole in memory; with length, its
    bytes in all (Content-Length), and with headers, more headers to send
    (Cache-Control among them in place of no-store)."""
    kind: str
    chunks: Iterator[bytes]
    length: int | None = None
    headers: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Request:
    """What a route that asks for it (Route.request) gets of its request:
    the values of its query string (the last of each name)."""
    query: dict[str, str]


@dataclass(frozen=True)
class Route:
    """method and pattern ("/api/texts/{id}") select the handler, which
    gets the pattern's values and the request's JSON body (None for GET) and
    returns (HTTP status, JSON payload, an Encoded payload or a Stream). summary says what it does; body is
    the JSON Schema of the body it takes (None: no body); answer the JSON
    Schema of a successful answer; with request, the handler gets the
    Request too, as a third argument; query names the query string's
    values it reads, each with its description."""
    method: str
    pattern: str
    handler: Callable[..., tuple[int, object]]
    summary: str = ""
    body: dict | None = None
    answer: dict | None = None
    request: bool = False
    query: dict = field(default_factory=dict)

    def match(self, method, path):
        if method != self.method:
            return None
        regex = re.sub(r"\\\{(\w+)\\\}", r"(?P<\1>[^/]+)", re.escape(self.pattern))
        found = re.fullmatch(regex, path)
        return {k: unquote(v) for k, v in found.groupdict().items()} if found else None


def openapi(routes: list[Route]) -> dict:
    """The OpenAPI 3.1 description of the routes."""
    paths = {}
    for route in routes:
        operation = {"summary": route.summary,
                     "responses": {"200": {"description": "done",
                                           "content": {"application/json": {"schema": route.answer or {}}}},
                                   **{status: {"description": why,
                                               "content": {"application/json": {"schema": PROBLEMS}}}
                                      for status, why in REFUSALS.items()}}}
        names = re.findall(r"\{(\w+)\}", route.pattern)
        parameters = [{"name": name, "in": "path", "required": True, "schema": {"type": "string"},
                       "description": "percent-encoded; a path's '/' is %2F"} for name in names]
        parameters += [{"name": name, "in": "query", "required": False, "schema": {"type": "string"},
                        "description": why} for name, why in route.query.items()]
        if parameters:
            operation["parameters"] = parameters
        if route.body is not None:
            operation["requestBody"] = {"required": True, "content": {"application/json": {"schema": route.body}}}
        paths.setdefault(route.pattern, {})[route.method.lower()] = operation
    return {"openapi": "3.1.0",
            "info": {"title": "the depot's web app", "version": VERSION,
                     "description": "The depot DEPOT names, read and changed through depot, as the "
                                    "`depot` commands do: the depot applies its rules, and a refused change "
                                    "writes nothing."},
            "paths": paths}


def make_server(routes: list[Route], static: Path | None, port: int = 0, host: str = "127.0.0.1",
                workers: Workers | None = None, hosts: frozenset[str] = LOOPBACK, limits: Limits = Limits()
                ) -> ThreadingHTTPServer:
    """A server on host:port (0: any free port), not started yet:
    call serve_forever(). static: the folder of the built interface, None
    to serve no page. workers: what answers the routes other services ask,
    which are not served without it. hosts: the names it answers to
    (hosts.py). OSError if the port is taken."""
    static = None if static is None else Path(static).resolve()
    routes = [*routes, Route("GET", "/api/openapi.json", lambda values, body: (200, description),
                             "this description of every route", answer={"type": "object"})]
    description = openapi(routes)

    class Server(ThreadingHTTPServer):
        address_family = socket.AF_INET6 if ":" in host else socket.AF_INET
        request_queue_size = 128
        places = threading.BoundedSemaphore(limits.connections)

        def process_request(self, request, client_address):
            if not self.places.acquire(blocking=False):
                try:
                    request.setblocking(False)
                    request.send(FULL)
                except OSError:
                    pass
                return self.shutdown_request(request)
            try:
                super().process_request(request, client_address)
            except BaseException:  # no thread for it
                self.places.release()
                raise

        def process_request_thread(self, request, client_address):
            try:
                super().process_request_thread(request, client_address)
            finally:
                self.places.release()

        def handle_error(self, request, client_address):
            if not isinstance(sys.exception(), (ConnectionError, TimeoutError)):  # the caller went away
                say(traceback.format_exc().rstrip(), ERROR)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        disable_nagle_algorithm = True  # a short answer leaves at once
        timeout = IDLE
        server_version, sys_version = "wic-depot", ""

        def setup(self):
            super().setup()
            self._timed = _Timed(self.connection)
            self.rfile = io.BufferedReader(self._timed, 64 << 10)

        def handle_one_request(self):
            self._timed.deadline = time.monotonic() + IDLE
            super().handle_one_request()

        def parse_request(self):
            if super().parse_request():
                if self.request_version != "HTTP/0.9":
                    return True
                self.close_connection = True  # that version has no headers, so nothing says whom it asks
            return False

        def _misdirected(self) -> str | None:
            """Why the request is not for this depot, None when it is."""
            named = self.headers.get_all("Host", [])
            if len(named) > 1 or not self.path.startswith("/"):
                return "a request names one host, in its Host header"
            if not named and self.request_version != "HTTP/1.1":  # an old program: a browser always names it
                return None
            if not named or not own_name(named[0], hosts):
                return "this depot does not answer to that name: DEPOT_HOSTS lists its names besides localhost"
            return None

        def _length(self) -> int | None:
            """The length of the body the request gives, None when it gives none that can be read."""
            told = self.headers.get_all("Content-Length", ["0"])
            if "Transfer-Encoding" in self.headers or len(told) > 1 or not re.fullmatch(r"[0-9]{1,18}", told[0]):
                return None
            return int(told[0])

        def _is_json(self) -> bool:
            return self.headers.get_content_type() == JSON and "Content-Type" in self.headers

        def _read(self, length: int) -> bytes | None:
            """The body, None when it did not come whole in time."""
            self._timed.deadline = time.monotonic() + BODY_SECONDS + length / RATE
            found = bytearray()
            try:
                while len(found) < length:
                    block = self.rfile.read1(min(BLOCK, length - len(found)))
                    if not block:
                        return None
                    found += block
            except OSError:  # it went away, or was too slow
                return None
            return bytes(found)

        def do_GET(self):
            self._answer("GET")

        def do_PUT(self):
            self._answer("PUT")

        def do_POST(self):
            self._answer("POST")

        def _other(self):
            """A method the web app has no route for."""
            if workers is not None and self.path.startswith(SERVICE):
                return self._service(self.command)
            self.send_error(501, f"Unsupported method ({self.command!r})")

        do_HEAD = do_DELETE = do_PATCH = do_OPTIONS = _other

        def _service(self, method):
            """A request of another service: read here, answered by a worker on this connection."""
            path, _, query = self.path.partition("?")
            old = self.request_version != "HTTP/1.1"
            asked = Asked(method, path, query, b"", ", ".join(self.headers.get_all("Accept-Encoding", [])),
                          not old, self.close_connection or old, 0)
            length = self._length()
            if problem := self._misdirected():
                refused = Problem("misdirected", problem)
            elif length is None:
                refused = Problem("invalid", "a request gives the length of its body once (Content-Length)")
            elif length > limits.request_bytes:
                refused = Problem("too_large", f"the body of a request holds at most {limits.request_bytes} bytes")
            elif length and not self._is_json():
                refused = Problem("unsupported_media_type", f"a body is sent as {JSON}")
            elif not workers.room(length):
                refused = Problem("unavailable", "too many requests at once: ask again later")
            else:
                try:
                    body = self._read(length)
                    if body is None:
                        self.close_connection = True
                        return
                    status, keep = workers.answer(self.connection, asked._replace(
                        body=body, deadline=time.monotonic() + limits.request_seconds))
                finally:
                    workers.given(length)
                self.close_connection = not keep
                return self.log_request(status)
            self.close_connection = True  # what follows on the connection is a body nobody read
            self.log_request(refuse(self.connection, asked._replace(close=True), refused)[0])
            self._drained()

        def _drained(self):
            """Read a little of what the caller still sends, so that it gets the refusal rather than a connection
            reset."""
            try:
                self.connection.shutdown(socket.SHUT_WR)
                self._timed.deadline = time.monotonic() + DRAIN
                left = DRAINED
                while left > 0 and (block := self.rfile.read1(BLOCK)):
                    left -= len(block)
            except OSError:
                pass

        def _answer(self, method):
            if workers is not None and self.path.startswith(SERVICE):
                return self._service(method)
            self.close_connection = True
            if problem := self._misdirected():
                self._json(421, {"problems": [problem]})
                return self._drained()
            parts = urlsplit(self.path)
            path = parts.path
            if path.startswith("/api/"):
                return self._api(method, path, parts.query)
            if method != "GET":
                return self._json(405, {"problems": ["only GET outside /api/"]})
            self._file(path)

        def _api(self, method, path, query=""):
            body = None
            if method != "GET":
                length = self._length()
                refused = ((411, "a request gives the length of its body once (Content-Length)") if length is None
                           else (413, f"a body holds at most {limits.body_bytes} bytes") if length > limits.body_bytes
                           else (415, f"a body is sent as {JSON}") if not self._is_json() else None)
                if refused:
                    self._json(refused[0], {"problems": [refused[1]]})
                    return self._drained()
                sent = self._read(length)
                if sent is None:
                    return
                if values(sent, VALUES) > VALUES:
                    return self._json(413, {"problems": [f"the body holds more than {VALUES} values"]})
                try:
                    body = json.loads(sent or b"null")
                    del sent
                except (ValueError, RecursionError) as error:
                    return self._json(400, {"problems": [f"the body is not JSON: {error}"]})
            for route in routes:
                named = route.match(method, path)
                if named is not None:
                    if route.body is not None:
                        error = jsonschema.exceptions.best_match(
                            jsonschema.Draft202012Validator(route.body).iter_errors(body))
                        if error is not None:
                            where = "/".join(map(str, error.absolute_path)) or "(top level)"
                            return self._json(400, {"problems": [f"the body, at {where}: {error.message}"]})
                    try:
                        if route.request:
                            answer = route.handler(named, body, Request(dict(parse_qsl(query))))
                        else:
                            answer = route.handler(named, body)
                    except Exception as error:  # answered, so that the page shows it, and its trace printed
                        say(traceback.format_exc().rstrip(), ERROR)
                        return self._json(500, {"problems": [f"{type(error).__name__}: {error}"]})
                    if isinstance(answer[1], Stream):
                        return self._stream(*answer)
                    if isinstance(answer[1], Encoded):
                        return self._send(answer[0], answer[1].data, "application/json")
                    return self._json(*answer)
            self._json(404, {"problems": [f"no route {method} {path}"]})

        def _file(self, path):
            if static is None:
                return self._send(404, b"this depot serves no page: its log says why", "text/plain")
            try:
                target = (static / path.lstrip("/")).resolve()
                if target == static or target.is_dir():
                    target = target / "index.html"
                held = target.is_relative_to(static) and target.is_file()
            except (OSError, ValueError):  # a name no file can have
                held = False
            if not held:
                return self._send(404, b"not found", "text/plain")
            kind = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
            hashed = target.parent == static / ASSETS
            self._send(200, target.read_bytes(), kind, HASHED if hashed else REVALIDATED)

        def _json(self, status, payload):
            self._send(status, json.dumps(payload, ensure_ascii=False).encode(), "application/json")

        def _stream(self, status, stream: Stream):
            """Send the stream's chunks as they come, the connection closed at its end."""
            self.close_connection = True
            try:
                self.connection.settimeout(SEND)
                self.send_response(status)
                self.send_header("Content-Type", stream.kind)
                if "Cache-Control" not in stream.headers:
                    self.send_header("Cache-Control", "no-store")
                self.send_header("Connection", "close")
                if stream.length is not None:
                    self.send_header("Content-Length", str(stream.length))
                for name, value in stream.headers.items():
                    self.send_header(name, value)
                self._guarded()
                for chunk in stream.chunks:
                    self._write(chunk)
            except (ConnectionError, TimeoutError):  # the client went away, or stopped reading: the stream stops there
                pass
            except Exception:  # the headers are sent: the client sees the answer cut short
                say(traceback.format_exc().rstrip(), ERROR)
            finally:
                close = getattr(stream.chunks, "close", None)
                if close is not None:  # a generator's own cleanup runs now, not whenever it is collected
                    close()

        def _write(self, data):
            for at in range(0, len(data), SENT):
                self.wfile.write(data[at:at + SENT])

        def _guarded(self):
            for name, value in GUARDS.items():
                self.send_header(name, value)
            self.end_headers()

        def _send(self, status, data, kind, caching="no-store"):
            self.connection.settimeout(SEND)
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", caching)
            self.send_header("Connection", "close")
            self._guarded()
            self._write(data)

        def log_request(self, code="-", size="-"):  # the terminal shows only refused requests
            if str(code).isdigit() and int(code) >= 400:
                super().log_request(code, size)

        def log_error(self, format, *args):
            if not (args and isinstance(args[0], (TimeoutError, ConnectionError))):  # a connection left idle is closed, which is no error
                super().log_error(format, *args)

    return Server((host, port), Handler)
