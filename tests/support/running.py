"""The real program: `depot serve` in a process of its own, as a person
starts it, with a page of one line in place of the built interface, unless
the test asks for the interface itself."""

import contextlib
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path

PERSON = {"name": "Ada Lovelace", "email": "ada@example.org", "accepted": True}
JSON = {"Content-Type": "application/json"}
SERVE = """import sys
from pathlib import Path
sys.path.insert(0, {support!r})
from depot_app import main
from depot_app.web import ui
{pages}
{more}
if __name__ == "__main__":
    sys.exit(main(["serve", "--port", {port!r}]))
"""
PAGES = 'ui.built = lambda: Path(__file__).parent / "pages"'
# a recursion that never ends, as a person's SQL could hold one
FOREVER = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT count(*) FROM n"


def until(what: Callable, seconds: float = 30, every: float = 0.02):
    """What what() answers once it is true, asked again until then; AssertionError past seconds."""
    deadline = time.monotonic() + seconds
    while not (found := what()):
        assert time.monotonic() < deadline, "it did not come to be in time"
        time.sleep(every)
    return found


def children(pid: int) -> list[int]:
    """Every process under pid, its children's children too (Linux)."""
    found = []
    for task in Path(f"/proc/{pid}/task").glob("*/children"):
        with contextlib.suppress(OSError):
            for one in map(int, task.read_text().split()):
                found += [one, *children(one)]
    return found


def alive(pid: int) -> bool:
    """Whether the process runs (Linux): one that ended and waits for its parent does not."""
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


class Running:
    """A service that runs: its port, its process and its log."""

    def __init__(self, folder: Path, address: str, port: str = "0", more: str = "",
                 interface: bool = False, **settings: str):
        pages = folder / "pages"
        pages.mkdir(exist_ok=True)
        (pages / "index.html").write_text("<!doctype html><title>pages</title>")
        script = folder / "serve.py"
        script.write_text(SERVE.format(support=str(Path(__file__).parent), port=port, more=more,
                                       pages="" if interface else PAGES), encoding="utf-8")
        environ = {name: value for name, value in os.environ.items() if not name.startswith(("DEPOT", "DOCK"))}
        self.log = folder / "log"
        before = len(self.log.read_text()) if self.log.exists() else 0
        with open(self.log, "a") as log:
            self.process = subprocess.Popen([sys.executable, str(script)], cwd=folder, text=True, stdout=log,
                                            stderr=log, env={**environ, "DEPOT": address, "PYTHONUNBUFFERED": "1",
                                                             **settings})

        def told():
            assert self.process.poll() is None, self.log.read_text()
            return [one for one in self.log.read_text()[before:].splitlines() if "http://127.0.0.1:" in one]
        self.port = int(until(told, 60)[0].split("http://127.0.0.1:")[1].split("/")[0])

    def ask(self, method: str, target: str, body=None, headers=None, timeout: float = 60):
        """(status, headers, bytes) of one request on a connection of its own."""
        own = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            sent = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
            own.request(method, target, sent, {**(JSON if body is not None else {}), **(headers or {})})
            answer = own.getresponse()
            return answer.status, answer.headers, answer.read()
        finally:
            own.close()

    def json(self, method: str, target: str, body=None, timeout: float = 60):
        """(status, value) of one request."""
        status, _, answer = self.ask(method, target, body, timeout=timeout)
        return status, json.loads(answer) if answer else None

    def raw(self, sent: bytes, timeout: float = 30) -> bytes:
        """Everything the service answers to those bytes until it closes the connection, or timeout."""
        with self.socket(timeout) as one:
            one.sendall(sent)
            return received(one)

    def socket(self, timeout: float = 30) -> socket.socket:
        return socket.create_connection(("127.0.0.1", self.port), timeout=timeout)

    def add(self, text: str, **more) -> str:
        """The id of a text added through the pages' route."""
        status, answer = self.json("POST", "/api/texts", {"text": text, "licenses": ["CC0-1.0"], "declaration": PERSON,
                                                          **more})
        assert status == 200, answer
        return answer["id"]

    def stop(self, sent: int = signal.SIGTERM, seconds: float = 30) -> int:
        """The exit code once the signal ended it."""
        self.process.send_signal(sent)
        return self.process.wait(seconds)


def received(one: socket.socket) -> bytes:
    """What the connection still gives until it is closed or silent past its timeout."""
    found = b""
    with contextlib.suppress(TimeoutError, ConnectionError):
        while block := one.recv(1 << 16):
            found += block
    return found


@contextlib.contextmanager
def running(folder: Path, address: str, **given) -> Iterator[Running]:
    """A service that runs until the block ends, and leaves no process behind."""
    one = Running(folder, address, **given)
    guard = threading.Timer(300, one.process.kill)
    guard.daemon = True
    guard.start()
    try:
        yield one
    finally:
        guard.cancel()
        left = children(one.process.pid) if one.process.poll() is None else []
        one.process.kill()
        one.process.wait()
        for pid in left:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)
