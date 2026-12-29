"""What a caller reads of a snapshot over /v1/, page after page and while
others write: each entry once, the end told, an answer cut never taken for a
whole one. Asked of the real program."""

import contextlib
import json
import random
import socket
import sys
import threading
import time

import apsw
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pyroaring import BitMap

from depot import About, Declaration, Depot, NewText, api, stopping
from depot.schema import LONG
from depot.snapshots import digest_of
from depot.stopping import Limit, limited
from depot_app.v1 import wire
from depot_app.v1.routes import Asked
from running import received, running

ME = Declaration("Ada Lovelace", "ada@example.org", True)


def depot_of(folder, texts: list[str]) -> tuple[Depot, list[str]]:
    depot = Depot.new(str(folder / "depot.sqlite"), About("read", "Ada Lovelace", "ada@example.org"))
    depot.add_license("CC0-1.0", "Creative Commons Zero v1.0 Universal", "The CC0 text.")
    ids = depot.add([NewText(text=text, licenses=("CC0-1.0",)) for text in texts], ME)
    depot.decide("admitted", "true", ME)
    return depot, ids


@pytest.fixture(scope="module")
def service(tmp_path_factory):
    folder = tmp_path_factory.mktemp("reading")
    long = "".join(f"line {n} of a long text\n" for n in range(LONG // 7))
    depot, ids = depot_of(folder, [*(f"text number {n}" for n in range(30)), long])
    snapshot = depot.create_snapshot()["id"]
    with running(folder, depot.address) as found:
        found.depot, found.snapshot, found.ids = depot, snapshot, ids
        found.whole = found.json("POST", f"/v1/snapshots/{snapshot}/listing", {})[1]["entries"]
        yield found


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(limit=st.integers(1, 40))
def test_pages_of_any_size_give_each_entry_once_and_say_when_the_last_was_given(service, limit):
    held = len(service.whole)
    assert held > 32 and {one["id"] for one in service.whole} == set(service.ids)
    pages, after = [], None
    while True:
        status, page = service.json("POST", f"/v1/snapshots/{service.snapshot}/listing",
                                    {"limit": limit, **({} if after is None else {"after": after})})
        assert status == 200
        pages.append(page["entries"])
        if (after := page["after"]) is None:
            break
    assert [one for page in pages for one in page] == service.whole
    assert len(pages) == -(-held // limit)  # no empty page follows the last entry, a full last page included


@pytest.mark.parametrize("parts", [1, 2, 5, 11, 33])
def test_a_last_page_that_is_full_says_it_is_the_last(service, parts):
    held = len(service.whole)
    for limit in {held // parts, held}:
        asked = {"limit": limit}
        if held % limit == 0 and held != limit:
            before = service.whole[held - limit - 1]
            asked["after"] = [before["key"], before["owner"], before["number"],
                              -1 if before["piece"] is None else before["piece"]]
        page = service.json("POST", f"/v1/snapshots/{service.snapshot}/listing", asked)[1]
        assert (page["after"] is None) == (page["entries"][-1] == service.whole[-1])


def test_a_snapshot_of_several_parts_reads_each_text_at_the_bound_of_the_lowest_part_that_holds_it(tmp_path):
    depot, [fox, dog, cat, bee] = depot_of(tmp_path, ["a fox", "a dog", "a cat", "a bee"])
    early = depot.change()
    depot.retag([fox, dog, cat], ["later"], [], ME)
    made = depot.create_snapshot()
    late = made["at_change"]
    numbers = {one: int(one.rsplit("-", 1)[1]) for one in (fox, dog, cat, bee)}
    # as the upgrade from an older format made them: a set at an earlier change, then others at a later one
    parts = [(0, "read", early, BitMap([numbers[fox], numbers[dog]])),
             (1, "read", late, BitMap([numbers[dog], numbers[cat]]))]
    with depot.db.write("legacy snapshot") as (con, _):
        con.execute("DELETE FROM snapshot_sets WHERE snapshot = ?", (made["id"],))
        con.executemany("INSERT INTO snapshot_sets (snapshot, part, owner, bound, bitmap, texts) VALUES (?, ?, ?, ?, ?, ?)",
                        [(made["id"], part, owner, bound, bitmap.serialize(), len(bitmap))
                         for part, owner, bound, bitmap in parts])
        con.execute("UPDATE snapshots SET texts = 4, digest = ? WHERE id = ?", (digest_of(parts, late), made["id"]))
    with running(tmp_path, depot.address) as service:
        asked = {"ids": [bee, cat, dog, fox]}
        target = f"/v1/snapshots/{made['id']}"
        assert service.json("POST", f"{target}/held", asked) == (200, [cat, dog, fox])
        found = service.json("POST", f"{target}/texts", asked)[1]
        assert {one: found[one]["tags"] for one in found} == {fox: [], dog: [], cat: ["later"]}
        entries = service.json("POST", f"{target}/listing", {})[1]["entries"]
        assert {(one["id"], tuple(one["tags"])) for one in entries} >= {(fox, ()), (dog, ()), (cat, ("later",))}
        for one in entries:
            if one["id"] in (fox, cat):
                assert one["revision"] == found[one["id"]]["revision"]


def test_an_erasure_that_shortens_a_long_text_is_seen_by_the_listing_kept_in_memory(tmp_path):
    long = "".join(f"line {n} of a long text\n" for n in range(LONG // 4))
    depot, [text, _] = depot_of(tmp_path, [long, "a fox"])
    snapshot = depot.create_snapshot()["id"]
    with running(tmp_path, depot.address) as service:
        def listed():
            return service.json("POST", f"/v1/snapshots/{snapshot}/listing", {})[1]["entries"]
        before = [one["piece"] for one in listed() if one["id"] == text]
        assert len(before) > 3 and listed()
        depot.decide_erasure(depot.ask_erasure("asked", [(text, 1000, len(long) - 1000)], ME), "admitted", ME)
        after = listed()
        assert [one["piece"] for one in after if one["id"] == text] != before
        for one in after:  # everything it lists can be read
            piece = "" if one["piece"] is None else f"?piece={one['piece']}"
            assert service.ask("GET", f"/v1/texts/{one['id']}/revisions/{one['revision']}/content{piece}")[0] == 200
        assert after == list(api.listing(depot.address, snapshot))


@pytest.mark.parametrize("encoding", ["identity", "zstd"])
def test_an_answer_an_erasure_cuts_ends_its_connection_without_the_end_of_a_whole_one(tmp_path, encoding):
    numbers = random.Random(5)
    text = "".join(f"{numbers.getrandbits(300):x}\n" for _ in range(700_000))  # 50 MB, hard to compress
    depot, [one] = depot_of(tmp_path, [text])
    with running(tmp_path, depot.address) as service, socket.socket() as caller:
        caller.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 16)
        caller.settimeout(20)
        caller.connect(("127.0.0.1", service.port))
        caller.sendall(f"GET /v1/texts/{one}/revisions/1/content HTTP/1.1\r\nHost: localhost\r\n"
                       f"Accept-Encoding: {encoding}\r\n\r\n".encode())
        first = caller.recv(1 << 16)
        assert first.startswith(b"HTTP/1.1 200")
        end = len(text)
        depot.decide_erasure(depot.ask_erasure("asked", [(one, end - 100, end - 1)], ME), "admitted", ME)
        rest = b""
        with contextlib.suppress(ConnectionError):  # not TimeoutError: it would have been left waiting
            while block := caller.recv(1 << 16):
                rest += block
        assert not rest.endswith(b"0\r\n\r\n") and len(rest) < len(text)
        # asked again, it is the text without the passage
        status, _, whole = service.ask("GET", f"/v1/texts/{one}/revisions/1/content")
        assert status == 200 and len(whole) < len(text) and whole[:1000].decode() == text[:1000]


def test_a_read_an_erasure_cuts_before_its_first_byte_is_made_again(tmp_path, monkeypatch):
    depot, [first, second] = depot_of(tmp_path, ["a fox", "a dog and a cat and a hen"])
    together, cuts = api._together, [(15, 21), (5, 9)]  # each carried out once a read knows the parts it needs

    def cut(view, texts):
        if cuts:
            depot.decide_erasure(depot.ask_erasure("asked", [(second, *cuts.pop(0))], ME), "admitted", ME)
        yield from together(view, texts)
    monkeypatch.setattr(api, "_together", cut)
    body = json.dumps({"asked": [{"id": one, "revision": 1} for one in (first, second)]}).encode()
    ours, theirs = socket.socketpair()
    with ours:
        with theirs:
            asked = Asked("POST", "/v1/contents", "", body, "", False, True, time.monotonic() + 60)
            assert wire.respond(depot.address, theirs, asked)[0] == 200
        ours.settimeout(10)
        assert received(ours).endswith(b"\r\n\r\n5\na fox9\na dog hen") and cuts == []


def test_a_listing_nobody_waits_for_any_more_stops_being_made(tmp_path, monkeypatch):
    depot, _ = depot_of(tmp_path, ["a fox"])
    snapshot = depot.create_snapshot()["id"]
    began, ended = threading.Event(), threading.Event()

    def endless(*_):
        began.set()
        try:
            for _ in range(3000):  # thirty seconds, were nobody to stop it
                stopping.check()
                time.sleep(0.01)
        finally:
            ended.set()
    monkeypatch.setattr(api.order, "of", endless)
    monkeypatch.setattr(api, "LINGER", 0.3)
    with pytest.raises(stopping.Stopped), limited(Limit(None, began.is_set)):  # its caller leaves once it began
        api.listing_size(depot.address, snapshot)
    assert ended.wait(10), "it goes on for nobody"


@pytest.mark.skipif(sys.platform == "win32", reason="the service runs under POSIX signals here")
def test_readers_among_writers_and_erasures_see_one_moment_each(tmp_path):
    """Four readers page a snapshot while others add, decide, tag and erase: what a snapshot lists is its texts less
    those erased whole, at every moment, and each content it names is what was added."""
    texts = {f"text number {n} of many": None for n in range(60)}
    depot, ids = depot_of(tmp_path, list(texts))
    kept = dict(zip(ids, texts))
    snapshot = depot.create_snapshot()["id"]
    erased, wrong, stop = [], [], threading.Event()
    with running(tmp_path, depot.address) as service:
        def read():
            while not stop.is_set():
                gone = set(erased)
                page = service.json("POST", f"/v1/snapshots/{snapshot}/listing", {})[1]
                listed = {one["id"] for one in page["entries"]}
                if listed & gone or not listed >= set(ids) - set(erased) - pending:
                    wrong.append(("listing", listed ^ set(ids)))
                for one in page["entries"][:5]:
                    status, _, content = service.ask("GET", f"/v1/texts/{one['id']}/revisions/{one['revision']}/content")
                    if not (status == 200 and content.decode() == kept[one["id"]] or
                            status == 404 and one["id"] in set(erased) | pending):
                        wrong.append((one["id"], status, content[:50]))

        def write(n: int):
            for turn in range(8):
                service.add(f"added {n} {turn}")
                service.json("POST", "/api/decisions", {
                    "status": "admitted", "declaration": {"name": "Ada", "email": "a@b.c", "accepted": True},
                    "selection": {"filter": {"where": f"length(id) > {n}"}}})
        pending: set = set()
        readers = [threading.Thread(target=read) for _ in range(4)]
        writers = [threading.Thread(target=write, args=(n,)) for n in range(3)]
        for one in (*readers, *writers):
            one.start()
        for one in ids[:10]:
            pending.add(one)
            depot.decide_erasure(depot.ask_erasure("asked", [(one, None, None)], ME), "admitted", ME)
            erased.append(one)
        for one in writers:
            one.join()
        stop.set()
        for one in readers:
            one.join()
    assert wrong == []
    assert depot.rows("SELECT count(*) AS n FROM texts")[0]["n"] == 60 - 10 + 24


@pytest.mark.parametrize("deadline, gone", [(0.3, None), (None, lambda: True)])
def test_one_long_statement_stops_with_the_time_or_the_caller_of_its_read(make_depot, deadline, gone):
    view = Depot.view(make_depot().address)
    began = time.monotonic()
    with limited(Limit(None if deadline is None else began + deadline, gone)) as limit:
        with pytest.raises(apsw.InterruptError):
            view.db.query("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n LIMIT 300000000) "
                          "SELECT count(*) FROM n")
    assert limit.reason is not None and time.monotonic() - began < 10
    assert view.db.query("SELECT 1 AS one") == [{"one": 1}]  # outside the limit, reads go on
