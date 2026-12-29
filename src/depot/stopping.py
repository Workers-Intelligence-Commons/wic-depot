"""When a read stops before its end: past its time, or once nobody waits for
its answer.

A caller that bounds its reads runs them inside limited(Limit(...)), which
holds for the thread. A read that may last looks at it: check() between two
steps of a loop, and SQLite between two steps of a statement (due(), the
progress handler of a depot opened to read, depot.database). A read
outside any limit runs to its end.
"""

import contextlib
import threading
import time
from collections.abc import Callable, Iterator

LOOK = 0.1  # seconds between two looks at whether somebody still waits
LATE, GONE = "late", "gone"

_thread = threading.local()


class Stopped(Exception):
    """The read was stopped, for the reason LATE or GONE; it wrote nothing."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class Limit:
    """Until when a read may go on: a deadline (a time.monotonic() value,
    None for none), and gone, which says that nobody waits any more."""

    def __init__(self, deadline: float | None, gone: Callable[[], bool] | None = None):
        self.deadline, self._gone, self._looked = deadline, gone, 0.0
        self.reason: str | None = None  # why the read stops, once it does

    def over(self) -> bool:
        """Whether the read stops now."""
        if self.reason is None:
            now = time.monotonic()
            if self.deadline is not None and now > self.deadline:
                self.reason = LATE
            elif self._gone is not None and now - self._looked >= LOOK:
                self._looked = now
                if self._gone():
                    self.reason = GONE
        return self.reason is not None


@contextlib.contextmanager
def limited(limit: Limit) -> Iterator[Limit]:
    """The reads of this thread stop when limit says so, until the block ends."""
    before = current()
    _thread.limit = limit
    try:
        yield limit
    finally:
        _thread.limit = before


def current() -> Limit | None:
    """The limit of this thread's reads, None without one."""
    return getattr(_thread, "limit", None)


def due() -> bool:
    """Whether this thread's read stops now."""
    limit = current()
    return limit is not None and limit.over()


def check():
    """Stopped when this thread's read stops now."""
    if due():
        raise Stopped(current().reason)
