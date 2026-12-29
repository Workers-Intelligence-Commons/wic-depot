"""The dock, the service that keeps the depot's backups and the Translate
button's models, asked over HTTP: the few operations the depot needs of it,
over the client generated from the dock's OpenAPI description
(dock_client, made by scripts/generate_dock_client.py from
dock.openapi.yaml).

DOCK holds the dock's http:// or https:// address, and DOCK_TOKEN the token
that lets the depot write there; each comes from the environment, else from
the .env file. Reading needs no token.

A file of any size is sent from the disk and written to the disk as it
comes, never held whole in memory, and what is read is checked against the
sha256 it is known by. Before it is asked anything, and every CHECKED
seconds, the dock says its version, which must be one this client was made
for (served_by). Nothing is sent again by itself: a file the dock did
not receive whole changes nothing there, and the next backup sends it.
"""

import contextlib
import functools
import hashlib
import json
import os
import time
from collections.abc import Iterator
from compression import zstd
from pathlib import Path
from typing import BinaryIO
from urllib.parse import urlsplit

import httpx2

from depot.settings import read_env_file

from .dock_client import AuthenticatedClient, Client
from .dock_client.api.contents import head_content, put_content
from .dock_client.api.dock import get_health
from .dock_client.api.files import list_folders, put_file
from .dock_client.api.records import get_record, put_record
from .dock_client.models import Problem, ProblemCode, PutRecordBody, Record, Stored
from .dock_client.types import File
from .dock_client_version import MADE_FOR
from .version import HEADER

SETTING, TOKEN_SETTING = "DOCK", "DOCK_TOKEN"
BLOCK = 1 << 20  # bytes of a file read from the disk at a time
CONNECT = 30.0  # seconds the dock may take to accept a connection
SEND = 300.0  # seconds it may take to accept a block
CHECKED = 300.0  # seconds the version a dock told is relied on
ANSWER = 3600.0  # seconds it may take to answer once it has a whole file, which it then stores


class DockError(Exception):
    """The base of every failure below."""


class DockSettingError(DockError):
    """DOCK is not set, or is not the address of a service."""


class DockUnreachable(DockError):
    """The dock did not answer, or its answer was cut short."""


class DockRefused(DockError):
    """The dock answered that it did not do what was asked; code says why, as its description names it (None when
    the answer is none of its own, such as a proxy's)."""

    def __init__(self, message: str, code: str | None = None):
        super().__init__(message)
        self.code = code


class DockOfAnotherVersion(DockError):
    """The dock is of a version this depot does not know how to ask, or tells none; nothing was asked of it."""


class DockCorrupt(DockError):
    """What the dock gave does not match the sha256 it is known by; nothing of it is kept."""


def served_by(version: str) -> bool:
    """Whether a dock of that version answers a client made for MADE_FOR:
    the first two numbers are the same below 1.0, the first one from there."""
    try:
        theirs, ours = ([int(part) for part in one.split(".")] for one in (version, MADE_FOR))
    except ValueError:
        return False
    if len(theirs) != 3:
        return False
    return theirs[:1] == ours[:1] if ours[0] else theirs[:2] == ours[:2]


class Dock:
    """The dock at the web address url. answer: seconds it may take to
    answer a request once it has all of it."""

    def __init__(self, url: str, token: str | None = None, answer: float = ANSWER):
        settings = {"base_url": url, "timeout": httpx2.Timeout(answer, connect=CONNECT, write=SEND)}
        self.url, self._checked = url, None
        self._client = AuthenticatedClient(token=token, **settings) if token else Client(**settings)

    def folders(self, prefix: str) -> list[str]:
        """The names of the folders right under a key prefix that ends in '/', sorted."""
        return self._ask(list_folders, list, prefix=prefix)

    def get_json(self, key: str) -> dict | None:
        """The record under key, None without one."""
        try:
            return self._ask(get_record, Record, key=key).to_dict()
        except DockRefused as error:
            if error.code == ProblemCode.NOT_FOUND:
                return None
            raise

    def put_json(self, key: str, record: dict) -> dict:
        """Store a record under key: the record as stored."""
        return self._ask(put_record, Record, key=key, body=PutRecordBody.from_dict(record)).to_dict()

    def put_from(self, key: str, path) -> dict:
        """The local file at path stored under key, in place of any earlier one: {key, sha256, bytes}."""
        with open(path, "rb") as file:
            sha256 = hashlib.file_digest(file, "sha256").hexdigest()
            file.seek(0)
            return self._ask(put_file, Stored, key=key, sha256=sha256, body=File(payload=file)).to_dict()

    def fetch_into(self, reference: dict, path):
        """The file a reference {key, sha256} names written to path, whole or not at all."""
        path = Path(path)
        coming = path.with_name(path.name + ".coming")
        try:
            with open(coming, "wb") as file:
                self._read("/v1/file", {"key": reference["key"]}, reference["sha256"], file)
            coming.replace(path)
        finally:
            coming.unlink(missing_ok=True)

    def has_content(self, sha256: str) -> bool:
        """Whether the dock holds the content of that sha256."""
        self._known()
        with self._failures():
            found = head_content.sync_detailed(sha256, client=self._client)
        if found.status_code not in (200, 404):
            raise DockRefused(f"the dock {self.url} answered {int(found.status_code)}")
        return found.status_code == 200

    def put_content(self, sha256: str, file: BinaryIO):
        """The bytes of file from its start, whose sha256 is given, kept under it."""
        file.seek(0)
        self._ask(put_content, Stored, sha256, body=File(payload=file))

    def read_content(self, sha256: str, file: BinaryIO):
        """The content of that sha256 written into file."""
        self._read(f"/v1/contents/{sha256}", {}, sha256, file)

    def _ask(self, operation, kind: type, *args, **asked):
        """What an operation of the generated client answers, of that kind; its Problem raised as DockRefused."""
        self._known()
        with self._failures():
            found = operation.sync_detailed(*args, client=self._client, **asked).parsed
            if not isinstance(found, (kind, Problem)):
                raise TypeError(f"{type(found).__name__} in place of {kind.__name__}")
            if kind is list and isinstance(found, list) and not all(isinstance(one, str) for one in found):
                raise TypeError("a list of other things than names")
        if isinstance(found, Problem):
            raise self._refused(found.status, found.code, found.detail)
        return found

    def _read(self, route: str, params: dict, sha256: str, file: BinaryIO):
        """The bytes of a route written into file as they come, checked against sha256."""
        self._known()
        digest = hashlib.sha256()
        with self._failures(), self._client.get_httpx_client().stream(
                "GET", route, params=params, headers={"Accept-Encoding": "zstd"}) as answer:
            if answer.status_code != 200:
                answer.read()
                found = Problem.from_dict(answer.json())
                raise self._refused(found.status, found.code, found.detail)
            for block in _plain(answer):
                digest.update(block)
                file.write(block)
        if digest.hexdigest() != sha256:
            raise DockCorrupt(f"the dock {self.url} gave bytes of the sha256 {digest.hexdigest()} for {sha256}")

    def _known(self):
        """DockOfAnotherVersion unless the dock is of a version this client was made for."""
        if self._checked is not None and time.monotonic() - self._checked < CHECKED:
            return
        with self._failures():
            found = get_health.sync_detailed(client=self._client)
        if isinstance(found.parsed, Problem):
            raise self._refused(found.parsed.status, found.parsed.code, found.parsed.detail)
        version = found.headers.get(HEADER)
        if found.status_code != 204 or version is None or not served_by(version):
            told = f"is of version {version}" if version else f"tells no version ({HEADER})"
            older = version is None or not served_by(version) and _numbers(version) < _numbers(MADE_FOR)
            raise DockOfAnotherVersion(
                f"the dock {self.url} {told}, and this depot asks a dock of version {MADE_FOR}: update "
                f"{'the dock' if older else 'this depot'}, so that both follow the same version")
        self._checked = time.monotonic()

    def _refused(self, status: int, code: str, detail: str) -> DockRefused:
        told = f": set {TOKEN_SETTING} to a token this dock accepts" if code == ProblemCode.UNAUTHORIZED else ""
        return DockRefused(f"the dock {self.url} answered {status} ({code}): {detail}{told}", code)

    @contextlib.contextmanager
    def _failures(self) -> Iterator[None]:
        """What the HTTP client and its reading of an answer raise, as this module's failures."""
        try:
            yield
        except httpx2.HTTPError as error:
            raise DockUnreachable(f"the dock {self.url} cannot be reached, or its answer was cut short: "
                                  f"{type(error).__name__}: {error}") from None
        except (json.JSONDecodeError, KeyError, TypeError, AttributeError, ValueError, RecursionError,
                zstd.ZstdError) as error:
            raise DockRefused(f"the dock {self.url} answered what its description does not name "
                              f"({type(error).__name__})") from None


def _numbers(version: str) -> list[int]:
    return [int(part) if part.isdigit() else 0 for part in version.split(".")]


def _plain(answer) -> Iterator[bytes]:
    """The bytes of a streamed answer as they were before the dock compressed them."""
    if answer.headers.get("Content-Encoding") != "zstd":
        yield from answer.iter_raw()
        return
    decoder = zstd.ZstdDecompressor()
    for block in answer.iter_raw():
        while block:
            if decoder.eof:  # one answer may hold several frames
                decoder = zstd.ZstdDecompressor()
            yield decoder.decompress(block)
            block = decoder.unused_data
    if not decoder.eof:
        raise zstd.ZstdError("the compressed answer ends inside a frame")


def named(env_file, answer: float = ANSWER) -> Dock:
    """The dock DOCK names, with the token DOCK_TOKEN holds. DockSettingError
    without a web address there; nothing is asked of the dock."""
    kept = read_env_file(env_file)

    def setting(name: str) -> str | None:
        return os.environ.get(name) or kept.get(name)
    url = setting(SETTING)
    if not url:
        raise DockSettingError(f"{SETTING} is not set: put the dock's web address there, such as "
                               f"{SETTING}=http://127.0.0.1:8001, in the environment or in .env")
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise DockSettingError(f"{SETTING} no longer names a folder or a bucket: it is now the web address of the dock's "
                               f"service. Start the service on that folder or bucket (`dock serve`), then set {SETTING} "
                               "to its address, such as http://127.0.0.1:8001")
    return _opened(url.rstrip("/"), setting(TOKEN_SETTING), answer)


@functools.lru_cache(maxsize=4)
def _opened(url: str, token: str | None, answer: float) -> Dock:
    """The Dock of these settings, made once, so its connections serve again."""
    return Dock(url, token, answer)
