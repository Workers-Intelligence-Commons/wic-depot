"""The processes that answer the pages' requests, so that nothing a caller
sends makes the web app itself wait: a request's body is read, checked and
carried out by one of them, which answers one request at a time.

A request takes seconds at most (readers.SECONDS), the wait for a free
process included, and stops when its caller leaves: its process is ended,
and the next request gets another. A write goes to its end once it holds
the depot's write lock, whether its caller waits or not, for
Limits.write_seconds at most; the process asks before it starts writing
(depot.database, Database.beginning), so a request told as stopped wrote
nothing. Each process holds at most its pool's memory more than it does once
started (on Linux), and one that goes past it is replaced.

The processes are in pools, each with its own places, so that a kind of
request waits only for its own kind:

    quick    what a page asks. A request that lasts more than QUICK seconds
             moves to a place of long, and is stopped when none is free
             while another request waits for the one it holds
    long     the bodies of more than LARGE bytes, and what quick moved there
    written  a person's SQL: a query, or a filter's condition. A process of
             another pool that finds one in its request says so (Elsewhere)
             before it did anything, and the request starts again here
    follow   what the clones and the pulls of this depot read, sent as it is
             made: a caller takes at least RATE bytes a second of it on
             average, else its answer is cut
"""

import contextlib
import json
import multiprocessing
import socket
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field

import apsw

from depot import Depot, errors
from depot.errors import TimeLimitReached

from .. import readers
from ..jobs import Jobs
from ..limits import Limits
from ..processes import bound, capped
from ..readers import AnswerTooLarge, Encoded, NoReaderFree, ReaderLost, Reads, by_hand
from ..v1.wire import left_by_its_caller
from .asking import JSON, Stream, answered

QUICK = 5.0  # seconds a request of the pool quick may last while others wait
LARGE = 1 << 20  # bytes of a body past which its request is one of the pool long
LOOK = 0.1  # seconds between two looks at whether the caller is still there
RATE = 64 << 10  # bytes of a stream a second its caller takes at least, on average
CACHE = 256 << 10  # KiB of page cache of a process's writing connection
FOLLOWED, QUERY = "/api/follow/", "/api/sql"


class Elsewhere(BaseException):
    """The request holds a person's SQL, which the pool written runs."""


class Gone(Exception):
    """The caller left before its answer."""


class _Here:
    """What the routes read a person's words through (readers.Reads), in the process that answers."""

    def __init__(self, reads: Reads, written: bool):
        self._reads, self._written = reads, written

    def _allowed(self, texts):
        if not self._written and (isinstance(texts, str) or (texts.where or "").strip()):
            raise Elsewhere

    def run(self, job: str, *args) -> Encoded:
        self._allowed(args[0])
        return self._reads.run(job, *args)

    def selected(self, texts):
        self._allowed(texts)
        return self._reads.selected(texts)


def _serve(address: str, limits: Limits, memory: int, bounds: tuple[int, int], written: bool, connection):
    """A process of a pool: each request the connection gives answered,
    until it closes. It tells ("began",) once it holds the write lock and
    waits for the word to go on; ("wake", lane) for a job it queued; then
    ("answer", status), followed by the JSON as bytes, or ("stream",
    status, media type, length, headers), its chunks as bytes and an empty
    one at its end; or ("elsewhere",), ("lost",) past its memory."""
    from .routes import STATUSES, routes
    bound()
    depot, reads = Depot.open(address), Reads(address, bounds)
    depot.db.cache = CACHE
    jobs = Jobs(address, STATUSES, limits.choice_seconds)
    jobs.queued = lambda lane: connection.send(("wake", lane))
    here = _Here(reads, written)
    depot.selector = lambda texts: here.selected(texts) if by_hand(texts) else depot.selected(texts)
    served = routes(depot, jobs, here)
    reads.warm()
    depot.change()

    def beginning():
        connection.send(("began",))
        connection.recv()
    depot.db.beginning = beginning
    capped(memory)
    while True:
        try:
            method, path, query, seconds = connection.recv()
            sent = connection.recv_bytes()
        except EOFError:
            return
        reads.until(time.monotonic() + seconds)
        try:
            status, payload = answered(served, method, path, query, sent)
            del sent
            if isinstance(payload, Stream):
                connection.send(("stream", status, payload.kind, payload.length, payload.headers))
                for chunk in payload.chunks:
                    if chunk:
                        connection.send_bytes(chunk)
                connection.send_bytes(b"")
                continue
            data = payload.data if isinstance(payload, Encoded) else json.dumps(payload, ensure_ascii=False).encode()
            connection.send(("answer", status))
            connection.send_bytes(data)
        except Elsewhere:
            connection.send(("elsewhere",))
        except (MemoryError, apsw.NoMemError):
            connection.send(("lost",))
            return
        finally:
            reads.until(None)


class _Process:
    def __init__(self, context, *settings):
        self.connection, theirs = context.Pipe()
        self.process = context.Process(target=_serve, args=(*settings, theirs), daemon=True)
        self.process.start()
        theirs.close()

    def kill(self):
        self.process.kill()
        self.process.join()
        self.connection.close()


@dataclass
class _Pool:
    """Places for that many requests at once, and its processes that wait for one, at most kept of them."""
    places: int
    kept: int
    large: bool = False  # whether its processes hold a body of any size a deployment allows
    written: bool = False
    waiting: int = 0
    free: list = field(default_factory=list)

    def __post_init__(self):
        self.left, self.lock = self.places, threading.Condition()

    def take(self, until: float, connection: socket.socket) -> None:
        with self.lock:
            self.waiting += 1
            try:
                while not self.left:
                    if time.monotonic() >= until:
                        raise NoReaderFree("the depot is busy with other requests: send the request again later")
                    if left_by_its_caller(connection):
                        raise Gone
                    self.lock.wait(LOOK)
                self.left -= 1
            finally:
                self.waiting -= 1

    def try_take(self) -> bool:
        with self.lock:
            if self.left:
                self.left -= 1
                return True
            return False

    def give(self):
        with self.lock:
            self.left += 1
            self.lock.notify()


class Pages:
    """The processes that answer the pages of the depot at address, under those limits. on_job(lane) is called when
    one of them queued a job in that lane."""

    def __init__(self, address: str, limits: Limits = Limits(), on_job=lambda lane: None):
        self.address, self.limits, self._on_job = address, limits, on_job
        self._context = multiprocessing.get_context("spawn")
        self._stopped = False
        self.quick = _Pool(4, 4)
        self.long = _Pool(2, 1, large=True)
        self.written = _Pool(3, 1, written=True)
        self.follow = _Pool(2, 1)
        self._pools = (self.quick, self.long, self.written, self.follow)

    def start(self):
        """Start the processes a page's first requests need."""
        for _ in range(2):
            self._keep(self.quick, self._new(self.quick))

    def stop(self):
        self._stopped = True
        for pool in self._pools:
            with pool.lock:
                free, pool.free[:] = list(pool.free), []
            for one in free:
                one.kill()

    def _new(self, pool: _Pool) -> _Process:
        return _Process(self._context, self.address, self.limits, self._memory(pool),
                        (readers.ANSWER_ROWS, readers.ANSWER_BYTES), pool.written)

    def _memory(self, pool: _Pool) -> int:
        """The bytes of data a process of the pool may hold more than it does once started."""
        return max(2 * readers.MEMORY, 16 * self.limits.body_bytes) if pool.large else readers.MEMORY

    def _process(self, pool: _Pool) -> _Process:
        with pool.lock:
            while pool.free:
                found = pool.free.pop()
                if found.process.is_alive():
                    return found
                found.kill()
        return self._new(pool)

    def _keep(self, pool: _Pool, process: _Process):
        with pool.lock:
            if len(pool.free) < pool.kept and not self._stopped:
                pool.free.append(process)
                return
        process.kill()

    @contextlib.contextmanager
    def answer(self, connection: socket.socket, method: str, path: str, query: str, body: bytes
               ) -> Iterator[tuple[int, object]]:
        """The answer of the request, whose caller is on connection: (HTTP
        status, an Encoded payload or a Stream), its process given back when
        the block ends. The failures of the request are answered too; Gone
        when its caller left."""
        until = time.monotonic() + readers.SECONDS
        pool = (self.written if path == QUERY else self.follow if path.startswith(FOLLOWED)
                else self.long if len(body) > LARGE else self.quick)
        asked = (method, path, query)
        try:
            found = self._asked(pool, connection, asked, body, until)
            told = next(found)
            if told is None:
                found.close()
                found = self._asked(self.written, connection, asked, body, until)
                told = next(found)
        except (TimeLimitReached, NoReaderFree, ReaderLost, AnswerTooLarge) as error:
            yield 422, Encoded(json.dumps({"problems": [f"{type(error).__name__}: {error}"]}).encode())
            return
        with contextlib.closing(found):
            yield (told[0], Stream(told[1], found, *told[2:])) if len(told) > 2 else told

    def _asked(self, pool: _Pool, connection: socket.socket, asked: tuple, body: bytes, until: float) -> Iterator:
        """What a process of pool answers: None when the request belongs to
        the pool written; (status, Encoded); or (status, media type, length,
        headers), then each chunk of the stream."""
        pool.take(until, connection)
        held, process = pool, None  # the pool whose place the request holds, and its process
        try:
            process = self._process(pool)
            began, writing, moved = time.monotonic(), False, pool is not self.quick
            try:
                process.connection.send((*asked, max(0.0, until - began)))
                process.connection.send_bytes(body)
                while True:
                    while not process.connection.poll(LOOK):
                        now = time.monotonic()
                        if now > until:
                            raise TimeLimitReached(
                                f"the write ran past its limit of {self.limits.write_seconds} seconds and was stopped: "
                                "nothing was written" if writing else
                                f"the request ran past its limit of {readers.SECONDS:g} seconds and was stopped")
                        if writing:
                            continue
                        if left_by_its_caller(connection):
                            raise Gone
                        if not moved and now - began > QUICK:
                            if self.long.try_take():
                                held.give()
                                held, moved = self.long, True
                            elif held.waiting:
                                raise NoReaderFree("the depot is busy with other requests, and this one takes long: "
                                                   "send it again later")
                    told = process.connection.recv()
                    if told[0] == "wake":
                        self._on_job(told[1])
                    elif told[0] == "began":
                        writing, until = True, time.monotonic() + self.limits.write_seconds
                        process.connection.send(None)
                    else:
                        break
                if told[0] == "lost":
                    raise EOFError
                if told[0] == "elsewhere":
                    answer = None
                elif told[0] == "answer":
                    answer = told[1], Encoded(process.connection.recv_bytes())
                else:
                    yield told[1:]
                    yield from self._chunks(process, connection)
                    answer = ()
            except (EOFError, OSError):
                raise ReaderLost("the process of the request ended before it answered: it went past "
                                 f"{self._memory(pool)} bytes of memory; nothing was written") from None
            self._keep(pool, process)
            process = None
            held.give()  # before the answer is sent, which its caller may take slowly
            held = None
            if answer != ():
                yield answer
        finally:
            if process is not None:
                process.kill()
            if held is not None:
                held.give()

    def _chunks(self, process: _Process, connection: socket.socket) -> Iterator[bytes]:
        began, sent = time.monotonic(), 0
        while True:
            made = time.monotonic()
            while not process.connection.poll(LOOK):
                if left_by_its_caller(connection) or time.monotonic() - made > readers.SECONDS:
                    raise Gone
            chunk = process.connection.recv_bytes()
            if not chunk:
                return
            if time.monotonic() - began > readers.SECONDS + sent / RATE:
                raise Gone
            sent += len(chunk)
            yield chunk
