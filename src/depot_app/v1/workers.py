"""The processes that answer other services, so that a long read never
makes the web app wait.

The web app's process gives a worker the request and its connection, and
waits for the worker to say that it answered; the answer's bytes go from the
worker to the caller. Workers run at a lower priority than the web app.

One worker answers the listings, so a snapshot's order, which takes about 10
bytes a text and some time to make, is made and kept once (depot.api.keep).
READERS others answer the rest, each request going to the one that has the
fewest. A worker answers THREADS requests at a time, so callers slow to
read their answers do not hold it, and past WAITING requests in all, a
request is refused as unavailable at once.

The bodies of the requests under way take at most BODIES bytes together. A
worker's memory is capped (depot_app.limits): a request that goes past it is
refused, and the worker is replaced once it answered the others. Whether the
depot answers (HEALTH) is said by the web app's process itself, so it never
waits behind that work.

A worker that dies closes the connections it was answering, and is started
again at the next request.
"""

import itertools
import multiprocessing
import os
import socket
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor

from depot import api
from depot.lines import WARNING, say

from ..limits import Limits
from ..processes import bound, capped
from . import wire
from .routes import Asked, Problem
from .wire import refuse, respond

READERS = 4
THREADS = 16  # requests a worker answers at a time
WAITING = 256  # requests being answered or waiting for a worker, at most
PRIORITY = 5  # what the workers add to their niceness, where the system has one
PARTS = 64 << 20  # bytes of long texts' parts a reader keeps
LISTINGS = 1 << 30  # bytes of snapshots' orders the listing worker keeps, past the one asked last
BODIES = 256 << 20  # bytes the bodies of the requests under way hold together at most
HEALTH, HEALTH_SECONDS = "/v1/health", 10
LISTED = ("/listing", "/listing-size")  # what the paths of the requests of the listing worker end with


def _work(depot: str, parts: int, listings: int, memory: int, requests):
    """A worker: each request the connection requests gives answered, until it closes."""
    bound()
    if hasattr(os, "nice"):
        os.nice(PRIORITY)
    api.keep(parts, listings)
    pool, telling = ThreadPoolExecutor(THREADS), threading.Lock()
    capped(memory)

    def one(number: int, connection: socket.socket, asked: Asked):
        done = (500, False)
        try:
            with connection:
                done = respond(depot, connection, asked)
        finally:
            with telling:
                requests.send((number, *done, wire.starved.is_set()))
    while True:
        try:
            pool.submit(one, *requests.recv())
        except (EOFError, OSError):  # the web app ended: so do the answers under way
            os._exit(0)


class _Worker:
    """One worker process, started again when it died, and the requests it has."""

    def __init__(self, context, *settings):
        self._context, self._settings = context, settings
        self._lock = threading.Lock()
        self._numbers = itertools.count()
        self._process = self._requests = None
        self._asked: dict[int, Future] = {}
        self._replaced = []  # the processes that ran out of memory, each ending the answers it has

    def __len__(self) -> int:
        return len(self._asked)

    def start(self):
        with self._lock:
            self._started()

    def _started(self):
        if self._process is not None and self._process.is_alive():
            return
        self._requests, theirs = self._context.Pipe()
        self._process = self._context.Process(target=_work, args=(*self._settings, theirs), daemon=True)
        self._process.start()
        theirs.close()
        self._asked = {}
        threading.Thread(target=self._listen, args=(self._process, self._requests, self._asked), daemon=True).start()

    def _listen(self, process, requests, asked: dict[int, Future]):
        """Hand each answer's end to the thread that waits for it, until the process ends."""
        try:
            while True:
                number, status, keep, starved = requests.recv()
                with self._lock:
                    ended = asked.pop(number)
                    if starved and self._process is process:  # the next request starts another one
                        self._process = None
                        self._replaced.append(process)
                    done = starved and not asked
                ended.set_result((status, keep))
                if done:
                    process.kill()
                    process.join()
                    with self._lock:
                        self._replaced.remove(process)
                    return
        except (EOFError, OSError):
            with self._lock:
                left = list(asked.values())
                asked.clear()
            for one in left:
                one.set_result((500, False))

    def answer(self, connection: socket.socket, asked: Asked) -> tuple[int, bool]:
        done = Future()
        with self._lock:
            self._started()
            number = next(self._numbers)
            self._asked[number] = done
            try:
                self._requests.send((number, connection, asked))
            except OSError:  # it died just now
                self._asked.pop(number, None)
                done.set_result((500, False))
        return done.result()

    def stop(self):
        with self._lock:
            for process in (self._process, *self._replaced):
                if process is not None:
                    process.kill()
                    process.join()


class Workers:
    """The workers of the depot at that address, under those limits."""

    def __init__(self, depot: str, limits: Limits = Limits()):
        context = multiprocessing.get_context("spawn")
        self.depot, self.limits = depot, limits
        self._lister = _Worker(context, depot, PARTS, LISTINGS, limits.listing_bytes)
        self._readers = [_Worker(context, depot, PARTS, 0, limits.worker_bytes) for _ in range(READERS)]
        self._bodies, self._lock = 0, threading.Lock()

    def start(self):
        """Start every worker now, rather than at its first request."""
        for one in (self._lister, *self._readers):
            one.start()

    def room(self, size: int) -> bool:
        """Take size of the BODIES bytes, before a body is read, until given(size): whether they were free."""
        with self._lock:
            if self._bodies + size > max(BODIES, self.limits.request_bytes):
                return False
            self._bodies += size
            return True

    def given(self, size: int):
        with self._lock:
            self._bodies -= size

    def answer(self, connection: socket.socket, asked: Asked) -> tuple[int, bool]:
        """Have the request answered on its connection: (the answer's status,
        whether the connection can carry another request)."""
        if asked.path == HEALTH:
            return respond(self.depot, connection, asked._replace(deadline=time.monotonic() + HEALTH_SECONDS))
        if len(self._lister) + sum(map(len, self._readers)) >= WAITING:
            say(f"{WAITING} requests of other services wait already: {asked.method} {asked.path} is refused", WARNING)
            return refuse(connection, asked, Problem("unavailable", "too many requests at once: ask again later"))
        chosen = self._lister if asked.path.endswith(LISTED) else min(self._readers, key=len)
        return chosen.answer(connection, asked)

    def stop(self):
        for one in (self._lister, *self._readers):
            one.stop()
