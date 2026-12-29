"""What the depot does when a service it asks, its dock or its upstream, is
down, slow, cut or answers nonsense, and when its own disk is full."""

import itertools
import json
import resource
import socket
import threading
import time

import pytest
from running import PERSON, children, running

from depot import About, Depot, NewText, follow
from depot.errors import DepotError, UpstreamUnreachable
from depot.follow import Upstream, clone
from depot_app import dock as docks
from depot_app.dock import Dock

ABOUT = About("mine", "Ada Lovelace", "ada@example.org")


def head(status: str = "200 OK", *more: str, length: int | None = None) -> bytes:
    lines = [f"HTTP/1.1 {status}", *more, *([] if length is None else [f"Content-Length: {length}"]),
             "Connection: close"]
    return ("\r\n".join(lines) + "\r\n\r\n").encode()


def whole(body: bytes, status: str = "200 OK", *more: str) -> bytes:
    return head(status, *more, length=len(body)) + body


ANSWERS = {
    "nothing": b"",
    "no HTTP": b"\x00\xff\x16\x03\x01 what is this\r\n\r\n",
    "a head cut short": b"HTTP/1.1 200 O",
    "a body cut short": head(length=1000) + b'{"a": ',
    "chunks cut short": head("200 OK", "Transfer-Encoding: chunked") + b"5\r\n[1, 2",
    "a chunk of no size": head("200 OK", "Transfer-Encoding: chunked") + b"zz\r\nabc\r\n0\r\n\r\n",
    "no JSON": whole(b"<html>It works!</html>", "200 OK", "Content-Type: text/html"),
    "not UTF-8": whole(b'{"a": "\xff\xfe"}', "200 OK", "Content-Type: application/json"),
    "a list": whole(b"[1, 2]", "200 OK", "Content-Type: application/json"),
    "a number": whole(b"7", "200 OK", "Content-Type: application/json"),
    "null": whole(b"null", "200 OK", "Content-Type: application/json"),
    "another object": whole(b'{"next": 3, "id": 4}', "200 OK", "Content-Type: application/json"),
    "nested too deep": whole(b"[" * 200_000, "200 OK", "Content-Type: application/json"),
    "a page of a proxy": whole(b"<h1>502</h1>", "502 Bad Gateway", "Content-Type: text/html"),
    "an error with no body": whole(b"", "500 Internal Server Error"),
    "an error of another shape": whole(b"[]", "400 Bad Request", "Content-Type: application/json"),
    "false zstd": whole(b"not zstd", "200 OK", "Content-Encoding: zstd", "Content-Type: application/octet-stream"),
}


@pytest.fixture
def neighbour():
    """neighbour(answer, first): the web address of a service that gives these bytes to every request, after those
    of `first` to the first ones; None keeps the connection open and says nothing."""
    opened = []

    def start(answer: bytes | None, *first: bytes) -> str:
        server = socket.create_server(("127.0.0.1", 0))
        opened.append(server)
        answers = itertools.chain(first, itertools.repeat(answer))

        def one(connection, given):
            with connection:
                connection.settimeout(20)
                try:
                    asked = b""
                    while b"\r\n\r\n" not in asked:
                        more = connection.recv(65536)
                        if not more:
                            return
                        asked += more
                    if given is None:
                        connection.recv(1 << 20)
                        while connection.recv(1 << 20):
                            pass
                        return
                    connection.sendall(given)
                    connection.shutdown(socket.SHUT_WR)
                    while connection.recv(1 << 20):
                        pass
                except OSError:
                    pass

        def serve():
            while True:
                try:
                    connection, _ = server.accept()
                except OSError:
                    return
                threading.Thread(target=one, args=(connection, next(answers)), daemon=True).start()
        threading.Thread(target=serve, daemon=True).start()
        return f"http://127.0.0.1:{server.getsockname()[1]}"
    yield start
    for server in opened:
        server.shutdown(socket.SHUT_RDWR)
        server.close()


def asked_every_way(dock: Dock, folder):
    """Each thing the depot asks a dock, as (name, call)."""
    (folder / "file").write_bytes(b"bytes")
    return {
        "folders": lambda: dock.folders("backups/"),
        "get_json": lambda: dock.get_json("backups/d/record.json"),
        "put_json": lambda: dock.put_json("backups/d/record.json", {"a": 1}),
        "put_from": lambda: dock.put_from("backups/d/file", folder / "file"),
        "fetch_into": lambda: dock.fetch_into({"key": "backups/d/file", "sha256": "0" * 64}, folder / "got"),
        "has_content": lambda: dock.has_content("0" * 64)}


@pytest.mark.parametrize("answer", ANSWERS.values(), ids=ANSWERS)
def test_a_dock_that_answers_nonsense_is_a_failure_of_the_dock_and_leaves_no_file(neighbour, tmp_path, answer):
    healthy = head("204 No Content", f"{docks.HEADER}: {docks.MADE_FOR}")
    for known in (True, False):  # whether its health answers well
        names = asked_every_way(Dock("http://127.0.0.1:1"), tmp_path)
        for name in names:
            if known and (name == "has_content" and answer.startswith(b"HTTP/1.1 200")
                          or name.endswith("json") and answer == ANSWERS["another object"]):
                continue  # these are answers: a HEAD has no body, and a record is any object
            dock = Dock(neighbour(answer, *([healthy] if known else [])))
            with pytest.raises((docks.DockUnreachable, docks.DockRefused, docks.DockCorrupt,
                                docks.DockOfAnotherVersion)):
                asked_every_way(dock, tmp_path)[name]()
                raise AssertionError(f"{name} took it for an answer")
            assert sorted(path.name for path in tmp_path.iterdir()) == ["file"], name


def test_a_dock_that_never_answers_is_left_after_its_time(neighbour, tmp_path):
    began = time.monotonic()
    with pytest.raises(docks.DockUnreachable):
        Dock(neighbour(None), answer=0.5).get_json("backups/d/record.json")
    assert time.monotonic() - began < 10


@pytest.mark.parametrize("answer", ANSWERS.values(), ids=ANSWERS)
def test_an_upstream_that_answers_nonsense_leaves_no_depot(neighbour, tmp_path, answer):
    upstream = Upstream(neighbour(answer))
    for ask in (upstream.head, lambda: upstream.page("texts_revisions", None, None),
                lambda: list(upstream.parts([("d-1", b"\1" * 32)]))):
        with pytest.raises(DepotError):
            ask()
            raise AssertionError("it was taken for an answer")
    with pytest.raises(DepotError):
        clone(neighbour(answer), str(tmp_path / "mine.sqlite"), ABOUT)
    assert not (tmp_path / "mine.sqlite").exists()


def test_a_part_said_larger_than_any_or_of_no_size_is_refused(neighbour):
    for size in (-1, 1 << 60, "7", None):
        line = json.dumps({"id": "d-1", "hash": "01" * 32, "change": 1, "size": size}).encode() + b"\n"
        with pytest.raises(DepotError):
            list(Upstream(neighbour(whole(line + b"abc"))).parts([("d-1", b"\1" * 32)]))


def test_a_part_said_too_large_is_refused_before_any_of_it_is_waited_for(monkeypatch):
    monkeypatch.setattr(follow, "TIMEOUT", 15)
    with socket.create_server(("127.0.0.1", 0)) as server:
        def serve():
            connection, _ = server.accept()
            held.append(connection)
            line = json.dumps({"id": "d-1", "hash": "01" * 32, "change": 1, "size": 1 << 40}).encode() + b"\n"
            connection.sendall(head() + line)
        held = []
        threading.Thread(target=serve, daemon=True).start()
        began = time.monotonic()
        with pytest.raises(UpstreamUnreachable, match="a size no part has"):
            list(Upstream(f"http://127.0.0.1:{server.getsockname()[1]}").parts([("d-1", b"\1" * 32)]))
        assert time.monotonic() - began < 10
        held[0].close()


def test_an_upstream_that_stops_during_a_pull_leaves_the_follower_as_it_was_and_the_next_pull_takes_all(
        make_depot, me, serve, neighbour, tmp_path, monkeypatch):
    source = make_depot("source")
    source.add([NewText(text="one", licenses=("CC0-1.0",))], me)
    address = serve(source)
    mine = clone(address, str(tmp_path / "mine.sqlite"), ABOUT)
    source.add([NewText(text="two", licenses=("CC0-1.0",))], me)

    def texts():
        return [row["text"] for row in mine.sql("SELECT text FROM texts ORDER BY id")]
    before = mine.change()
    told = json.dumps(Upstream(address).head()).encode()
    for answer in (b"", ANSWERS["a body cut short"], ANSWERS["a page of a proxy"]):
        broken = Upstream(neighbour(answer, whole(told)))
        with monkeypatch.context() as patched, pytest.raises(UpstreamUnreachable):
            patched.setattr(follow, "Upstream", lambda _, broken=broken: broken)
            follow.pull(mine)
        assert texts() == ["one"] and mine.change() == before
    follow.pull(mine)
    assert texts() == ["one", "two"] and mine.change() > before


def test_a_full_disk_refuses_writes_keeps_reads_and_loses_nothing_said_done(make_depot, tmp_path):
    """The size a file may have stands for the room left: the system refuses the bytes past it, at any point of a
    write, as it does on a full disk."""
    depot = make_depot()
    kept = []
    with running(tmp_path, depot.address) as service:
        kept.append(service.add("before"))
        size = max(path.stat().st_size for path in tmp_path.glob("depot.sqlite*") if path.is_file())
        _, hard = resource.prlimit(service.process.pid, resource.RLIMIT_FSIZE)
        refused = 0
        for room in range(0, 60_000, 4_000):
            for pid in (service.process.pid, *children(service.process.pid)):  # those that write among them
                resource.prlimit(pid, resource.RLIMIT_FSIZE, (size + room, hard))
            for number in range(3):
                status, _, answer = service.ask("POST", "/api/texts", {
                    "text": f"{room} {number} " + "x" * 3000, "licenses": ["CC0-1.0"], "declaration": PERSON})
                if status == 200:
                    kept.append(json.loads(answer)["id"])
                else:
                    refused += 1
                    assert status >= 500 and json.loads(answer)["problems"], answer
            assert service.ask("GET", "/v1/health")[0] == 204
            assert service.ask("GET", f"/api/texts/{kept[0]}")[0] == 200
        assert refused, "the disk was never full"
        for pid in (service.process.pid, *children(service.process.pid)):
            resource.prlimit(pid, resource.RLIMIT_FSIZE, (hard, hard))
        kept.append(service.add("after"))
    after = Depot.open(depot.address)
    assert {row["id"] for row in after.sql("SELECT id FROM texts")} == set(kept)
    assert after.db.reader().execute("PRAGMA integrity_check").fetchall() == [("ok",)]
