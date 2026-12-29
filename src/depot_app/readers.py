"""What a person writes to choose texts, run so that it can only read, and
stops: the query of POST /api/sql, the condition of a filter, and the words
of a search.

Every statement of a person runs on a connection that opens the depot's file
with mode=ro and whose authorizer lets it only read (depot.database), so a
statement that writes, attaches another file, runs a pragma or loads an
extension is refused. SQLite stops it at its deadline. A query's answer
holds at most ANSWER_ROWS rows and ANSWER_BYTES bytes of JSON, counted as
its rows are read, and is encoded as JSON where it is read.

The web app runs these reads in the processes that answer its pages
(depot_app.web.pages), each for SECONDS at most. A job that writes over the
texts a person's words choose has them chosen by a process of its own
(chosen, chosen_by), whose memory is capped at MEMORY bytes more than it
holds once started (on Linux, through the limit the system puts on a
process's data) and which is ended at its limit of time: the job goes on
either way, and says why (TimeLimitReached, ReaderLost).
"""

import json
import multiprocessing
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime

import apsw

from depot import Depot, errors
from depot.errors import TimeLimitReached
from depot.filters import Filter

from .processes import bound, capped

SECONDS = 60  # a request's whole time, under the 100 seconds a proxy in front waits
MEMORY = 2 << 30  # bytes of data such a process may hold more than it holds once started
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
    """Every process that answers such requests stayed busy for SECONDS: the request never started."""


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


class Reads:
    """The reads a person's words may make long, run in this process on a
    view of the depot at address (Depot.view): each stops at deadline (a
    time.monotonic() value, set before each request), and a query's answer
    is bounded by answer (rows, bytes)."""

    def __init__(self, address: str, answer: tuple[int, int]):
        self.depot = Depot.view(address)
        self._jobs = {"sql": lambda query: _sql(self.depot, query, *answer), "search": self.depot.search,
                      "passages": self.depot.passages, "count": self.depot.count, "blocked": self.depot.blocked,
                      "retag_estimate": self.depot.retag_estimate}

    def warm(self):
        """Read once with each kind of job, a read that matches nothing, so that a cap on this process's memory is
        set on top of what reading holds."""
        self.depot.sql("SELECT 1")
        for one in (self.depot.search, self.depot.passages, self.depot.blocked):
            one("false")
        self.depot.count("false", texts=[])

    def until(self, deadline: float | None):
        self.depot.db.deadline = deadline

    def run(self, job: str, *args) -> Encoded:
        """The answer of job over the depot with args, as JSON."""
        return Encoded(json.dumps(self._jobs[job](*args), ensure_ascii=False, default=_plain).encode())

    def selected(self, texts: str | Filter) -> tuple[int, Iterator[list[str]]]:
        """What Depot.selected gives. A condition can give no more ids than
        the depot has texts: past that, it is none, and is refused."""
        at, blocks = self.depot.selected(texts)
        held = self.depot.rows("SELECT coalesce(sum(texts), 0) AS n FROM counts WHERE facet = 'texts'")[0]["n"] + SLACK

        def counted() -> Iterator[list[str]]:
            left = held
            for block in blocks:
                left -= len(block)
                if left < 0:
                    raise errors.BadQuery("the condition gives more ids than the depot has texts")
                yield block
        return at, counted()


def _choose(address: str, memory: int, texts: str | Filter, seconds: float, connection):
    """The process that chooses the texts of one write: ("at", the change
    number before the choice), ("ids", a list of them) as often as needed,
    then ("done", None), or ("refused", the failure's class, its words)."""
    bound()
    reads = Reads(address, (ANSWER_ROWS, ANSWER_BYTES))
    reads.warm()
    capped(memory)
    reads.until(time.monotonic() + seconds)
    try:
        at, blocks = reads.selected(texts)
        connection.send(("at", at))
        for block in blocks:
            connection.send(("ids", block))
        connection.send(("done", None))
    except errors.DepotError as error:
        connection.send(("refused", type(error).__name__, str(error)))
    except (MemoryError, apsw.NoMemError):
        connection.send(("refused", ReaderLost.__name__, f"the reads went past {memory} bytes of memory"))


def failure(name: str, words: str) -> errors.DepotError:
    """The failure another process told by the name of its class and its words."""
    own = {one.__name__: one for one in (ReaderLost, NoReaderFree, AnswerTooLarge)}
    return (own.get(name) or getattr(errors, name, errors.DepotError))(words)


def chosen(address: str, texts: str | Filter, seconds: float) -> tuple[int, Iterator[list[str]]]:
    """What Depot.selected gives, matched by a process of its own within
    seconds: the depot's failure as it is; TimeLimitReached or ReaderLost
    when the process was stopped or ended."""
    answers = _answers(address, texts, seconds)
    _, at = next(answers)
    return at, (found for _, found in answers)


def _answers(address: str, texts: str | Filter, seconds: float) -> Iterator[tuple]:
    context = multiprocessing.get_context("spawn")
    ours, theirs = context.Pipe()
    deadline = time.monotonic() + seconds
    process = context.Process(target=_choose, args=(address, MEMORY, texts, seconds, theirs), daemon=True)
    process.start()
    theirs.close()
    try:
        while True:
            if not ours.poll(max(0.0, deadline - time.monotonic())):
                raise TimeLimitReached(f"the reads ran past their limit of {seconds:g} seconds and were stopped")
            answer = ours.recv()
            if answer[0] == "done":
                return
            if answer[0] == "refused":
                raise failure(*answer[1:])
            yield answer
    except (EOFError, OSError):
        raise ReaderLost(f"the process of the reads ended before it answered: they went past {MEMORY} bytes of "
                         "memory") from None
    finally:
        process.kill()
        process.join()
        ours.close()


def by_hand(texts: str | Filter) -> bool:
    """Whether a person wrote what is matched: a condition, or the words of a search."""
    return not isinstance(texts, Filter) or bool((texts.where or "").strip() or (texts.search or "").strip())


def chosen_by(depot: Depot, seconds: float):
    """What chooses the texts of a job's write over depot (Depot.selector):
    a process of its own when a person wrote what is matched, else the depot
    itself, whose own queries read its indexes."""
    def selected(texts: str | Filter):
        return chosen(depot.address, texts, seconds) if by_hand(texts) else depot.selected(texts)
    return selected
