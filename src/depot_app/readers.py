"""A person's SQL, run by the web app in processes of their own: the
query of POST /api/sql and the condition of a filter (search, passages,
count, blocked, the estimate of a change of tags, and the choice of the
texts of a write, which a job asks too: chosen_by).

A reader process opens the depot's file read-only (Depot.view): every
statement of a person runs on a connection that opens the file with
mode=ro and whose authorizer lets it only read (depot.database), so a
statement that writes, attaches another file, runs a pragma or loads an
extension is refused. Each job sets the connection's deadline SECONDS from
when the reader takes it, and SQLite stops the statement there. The
process's memory is capped at MEMORY bytes more than it holds once started
(on Linux, through the limit the system puts on a process's data), and the
server waits for its answer at most SECONDS from the request's start,
waiting for a free reader included: then it kills the process and answers
TimeLimitReached. A request that finds no free reader within SECONDS
answers NoReaderFree, its reads never started, so the same request can be
sent again later. A reader that dies (past its memory) answers ReaderLost.
Either way the server's own process goes on, and the next request gets a
new reader. At most READERS run at a time, and every one that answered
waits for the next request (KEPT), since starting a reader takes longer
than most reads. A query's answer holds at most ANSWER_ROWS rows and
ANSWER_BYTES bytes of JSON, counted as its rows are read. A reader encodes
its answer as JSON itself, and the server sends those bytes as they are.
"""

import json
import multiprocessing
import threading
import time
import weakref
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime

from depot import Depot, errors
from depot.errors import TimeLimitReached
from depot.filters import Filter

from .processes import bound, capped

SECONDS = 60  # a request's whole time, under the 100 seconds a proxy in front waits
MEMORY = 2 << 30  # bytes of data a reader process may hold more than it holds once started
# reader processes running at a time: a page reads a search, a count step and the blocked texts at once, and a
# fourth request finds one free; each holds up to MEMORY more than it starts with
READERS = 4
KEPT = 4  # idle reader processes kept for the next requests
ANSWER_ROWS = 100_000  # rows a query's answer holds at most
SLACK = 100_000  # ids a choice may give past the texts the depot counts, which another write may add meanwhile
ANSWER_BYTES = 16 << 20  # bytes of JSON a query's answer holds at most


@dataclass(frozen=True)
class Encoded:
    """A JSON answer encoded already, sent as these bytes."""
    data: bytes


class ReaderLost(errors.DepotError):
    """The process that ran the reads ended before it answered: it went past MEMORY."""


class NoReaderFree(errors.DepotError):
    """Every reader process stayed busy for SECONDS: the request's reads never started."""


class AnswerTooLarge(errors.DepotError):
    """A query's answer holds more than ANSWER_ROWS rows or ANSWER_BYTES bytes of JSON."""


def _sql(depot: Depot, query: str, most_rows: int, most_bytes: int) -> dict:
    """{columns, rows} of the query; AnswerTooLarge past most_rows rows or
    most_bytes bytes of JSON, counted as the rows are read."""
    columns, found = depot.answer(query)
    rows, size = [], 0
    for one in found:
        if len(rows) == most_rows:
            raise AnswerTooLarge(f"the query's answer holds more than {most_rows} rows: narrow it, or add LIMIT and "
                                 "OFFSET")
        row = dict(zip(columns, one))
        size += len(json.dumps(row, default=_plain))
        if size > most_bytes:
            raise AnswerTooLarge(f"the query's answer holds more than {most_bytes} bytes of JSON: narrow it, or "
                                 "add LIMIT and OFFSET")
        rows.append(row)
    return {"columns": columns, "rows": rows}


def _plain(value):
    """What JSON holds of a value it has no form for: a byte string as hexadecimal text, a time as ISO 8601 text."""
    if isinstance(value, bytes):
        return value.hex()
    return value.isoformat() if isinstance(value, (datetime, date)) else str(value)


def _selected(depot: Depot, connection, texts: str | Filter):
    """The choice of a write's texts sent as it is read: ("at", the change
    number before it), ("ids", a list of them) as often as needed, then
    ("done", None). A condition can give no more ids than the depot has
    texts: past that, it is none, and is refused."""
    at, blocks = depot.selected(texts)
    connection.send(("at", at))
    left = depot.rows("SELECT coalesce(sum(texts), 0) AS n FROM counts WHERE facet = 'texts'")[0]["n"] + SLACK
    for block in blocks:
        left -= len(block)
        if left < 0:
            raise errors.BadQuery("the condition gives more ids than the depot has texts")
        connection.send(("ids", block))
    connection.send(("done", None))


def _serve(address: str, memory: int, answer: tuple[int, int], seconds: float, connection):
    """A reader process: the depot at address viewed, its data capped (on
    Linux) at memory bytes more than it holds once started, then each job
    the connection sends answered within seconds, a query's answer bounded
    by answer (rows, bytes), until it closes. The limits come as arguments,
    since the process imports this module anew. It first reads once with
    each kind of job, a read that matches nothing, so the cap is set on top
    of what reading holds."""
    bound()
    depot = Depot.view(address)
    depot.sql("SELECT 1")
    depot.search("false")
    depot.passages("false")
    depot.count("false", texts=[])
    depot.blocked("false")
    capped(memory)
    jobs = {"sql": lambda query: _sql(depot, query, *answer), "search": depot.search, "passages": depot.passages,
            "count": depot.count, "blocked": depot.blocked, "retag_estimate": depot.retag_estimate}
    while True:
        try:
            job, args = connection.recv()
        except EOFError:
            return
        depot.db.deadline = time.monotonic() + seconds
        try:
            if job == "selected":
                _selected(depot, connection, *args)
                continue
            found = jobs[job](*args)
            connection.send(("done", json.dumps(found, ensure_ascii=False, default=_plain).encode()))
        except errors.DepotError as error:
            connection.send(("refused", type(error).__name__, str(error)))
        except MemoryError:
            connection.send(("refused", ReaderLost.__name__, f"the reads went past {memory} bytes of memory"))
        finally:
            depot.db.deadline = None


class Reader:
    """One reader process and the connection to it."""

    def __init__(self, context, address: str, seconds: float):
        self.connection, theirs = context.Pipe()
        self.process = context.Process(target=_serve, args=(address, MEMORY, (ANSWER_ROWS, ANSWER_BYTES), seconds,
                                                            theirs), daemon=True)
        self.process.start()
        theirs.close()

    def kill(self):
        self.process.kill()
        self.process.join()
        self.connection.close()


def _stop(readers: list[Reader]):
    for reader in readers:
        reader.kill()


class Readers:
    """The reader processes of the depot at address, each answering within
    seconds (SECONDS by default)."""

    def __init__(self, address: str, seconds: float | None = None):
        self.address, self._seconds = address, seconds
        self._context = multiprocessing.get_context("spawn")
        self._running = threading.BoundedSemaphore(READERS)
        self._kept: list[Reader] = []
        self._lock = threading.Lock()
        weakref.finalize(self, _stop, self._kept)  # the kept readers end with the routes that use them

    @property
    def seconds(self) -> float:
        return SECONDS if self._seconds is None else self._seconds

    def run(self, job: str, *args) -> Encoded:
        """The answer of job (sql, search, passages, count, blocked or
        retag_estimate) over the depot with args, within seconds, as JSON
        the reader encoded: the depot's failure as it is; NoReaderFree when
        no reader was free within seconds; TimeLimitReached or ReaderLost
        when the reader was stopped or ended."""
        [(_, answer)] = self._answers(job, args)
        return Encoded(answer)

    def selected(self, texts: str | Filter) -> tuple[int, Iterator[list[str]]]:
        """What Depot.selected gives, matched by a reader; its failures are those of run."""
        answers = self._answers("selected", (texts,))
        _, at = next(answers)
        return at, (found for kind, found in answers if kind == "ids")

    def _answers(self, job: str, args: tuple) -> Iterator[tuple]:
        """What a reader answers to the job, one after the other until it is done."""
        deadline = time.monotonic() + self.seconds
        if not self._running.acquire(timeout=self.seconds):
            raise NoReaderFree(f"no reader was free within {self.seconds:g} seconds: send the request again later")
        reader = None
        try:
            reader = self._take()
            try:
                reader.connection.send((job, args))
                while True:
                    if not reader.connection.poll(max(0.0, deadline - time.monotonic())):
                        raise TimeLimitReached(f"the reads ran past their limit of {self.seconds:g} seconds and were "
                                               "stopped")
                    answer = reader.connection.recv()
                    if answer[0] in ("done", "refused"):
                        break
                    yield answer
            except (EOFError, OSError):
                raise ReaderLost(f"the process of the reads ended before it answered: they went past {MEMORY} "
                                 "bytes of memory") from None
            self._keep(reader)
            reader = None
        finally:
            if reader is not None:  # stopped, ended, or its answer no longer read
                reader.kill()
            self._running.release()
        if answer[0] == "refused":
            kinds = {one.__name__: one for one in (ReaderLost, AnswerTooLarge)}
            raise (kinds.get(answer[1]) or getattr(errors, answer[1], errors.DepotError))(answer[2])
        if answer[1] is not None:
            yield answer

    def _take(self) -> Reader:
        with self._lock:
            while self._kept:
                reader = self._kept.pop()
                if reader.process.is_alive():
                    return reader
                reader.kill()
        return Reader(self._context, self.address, self.seconds)

    def _keep(self, reader: Reader):
        with self._lock:
            if len(self._kept) < KEPT:
                self._kept.append(reader)
                return
        reader.kill()


def chosen_by(depot: Depot, readers: Readers):
    """What chooses the texts of a write over depot (Depot.selector): a
    reader of readers when a person wrote what is matched, a condition or
    the words of a search, else the depot itself, whose own queries read
    its indexes."""
    def selected(texts: str | Filter):
        own = isinstance(texts, Filter) and not (texts.where or "").strip() and not (texts.search or "").strip()
        return depot.selected(texts) if own else readers.selected(texts)
    return selected
