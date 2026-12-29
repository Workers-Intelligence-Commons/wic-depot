"""One request of the pages answered: its body read as JSON and checked
against its route's schema, and its route's handler run.

The web app has this done by processes of its own (pages.py), since how long
it takes depends on what the caller sent; it does itself only the routes
marked `here`, which take no body.
"""

import json
import re
import traceback
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from urllib.parse import parse_qsl, unquote

import apsw
import jsonschema

from depot.checking import Validator, bounded
from depot.lines import ERROR, say

from ..v1.routes import values

JSON = "application/json"
VALUES = 10_000_000  # values the JSON of a body holds at most, which bounds the memory it takes once read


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
    values it reads, each with its description. here: the web app's own
    process answers it, a GET whose work no caller makes longer."""
    method: str
    pattern: str
    handler: Callable[..., tuple[int, object]]
    summary: str = ""
    body: dict | None = None
    answer: dict | None = None
    request: bool = False
    query: dict = field(default_factory=dict)
    here: bool = False

    def match(self, method, path):
        if method != self.method:
            return None
        regex = re.sub(r"\\\{(\w+)\\\}", r"(?P<\1>[^/]+)", re.escape(self.pattern))
        found = re.fullmatch(regex, path)
        return {k: unquote(v) for k, v in found.groupdict().items()} if found else None


def answered(routes: list[Route], method: str, path: str, query: str, sent: bytes) -> tuple[int, object]:
    """The answer of the route of that method and path: (HTTP status, a
    JSON payload, an Encoded one or a Stream)."""
    for route in routes:
        if (named := route.match(method, path)) is not None:
            break
    else:
        return 404, {"problems": [f"no route {method} {path}"]}
    body = None
    if method != "GET":
        if values(sent, VALUES) > VALUES:
            return 413, {"problems": [f"the body holds more than {VALUES} values"]}
        try:
            body = json.loads(sent or b"null")
        except (ValueError, RecursionError) as error:
            return 400, {"problems": [f"the body is not JSON: {error}"]}
        del sent
        if refused := bounded(body):
            return 400, {"problems": [f"the body is refused: {refused}"]}
    if route.body is not None:
        error = jsonschema.exceptions.best_match(Validator(route.body).iter_errors(body))
        if error is not None:
            where = "/".join(map(str, error.absolute_path)) or "(top level)"
            said = error.message if len(error.message) <= 1000 else (
                f"{error.message[:500]} ... {error.message[-300:]}")  # what is wrong comes after the value
            return 400, {"problems": [f"the body, at {where}: {said}"]}
    try:
        return route.handler(named, body, *([Request(dict(parse_qsl(query)))] if route.request else []))
    except (MemoryError, apsw.NoMemError):
        raise
    except Exception as error:  # answered, so that the page shows it, and its trace printed
        say(traceback.format_exc().rstrip(), ERROR)
        return 500, {"problems": [f"{type(error).__name__}: {error}"]}
