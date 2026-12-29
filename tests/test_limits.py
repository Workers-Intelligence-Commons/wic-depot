"""What the service allows a request to take, and what a hostile or broken
caller gets: each limit openapi.yaml says, measured on the real program."""

import json
import re
import socket
import struct
import sys

import time
from compression import zstd
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from depot import About, Declaration, Depot, NewText
from described import Description
from running import FOREVER, PERSON, children, received, running, until

ME = Declaration("Ada Lovelace", "ada@example.org", True)
DESCRIPTION = Path(__file__).parents[1] / "openapi.yaml"
LINUX = pytest.mark.skipif(sys.platform != "linux", reason="it reads the memory and the processes in /proc")
# a text whose passages are slow to look for: each word of the search is almost there, everywhere
SLOW = "a" * 3_000_000


def depot_of(folder: Path, *texts: str) -> tuple[Depot, list[str]]:
    depot = Depot.new(str(folder / "depot.sqlite"), About("limits", "Ada Lovelace", "ada@example.org"))
    depot.add_license("CC0-1.0", "Creative Commons Zero v1.0 Universal", "The CC0 text.")
    ids = depot.add([NewText(text=text, licenses=("CC0-1.0",)) for text in texts], ME)
    depot.decide("admitted", "true", ME)
    depot.create_snapshot()
    return depot, ids


@pytest.fixture(scope="module")
def service(tmp_path_factory):
    """The real program with its own limits, over three texts: one short, one slow to search, one of 40 MB."""
    folder = tmp_path_factory.mktemp("limits")
    depot, ids = depot_of(folder, "the quick fox", SLOW, "a line of a long text\n" * 1_900_000)
    with running(folder, depot.address) as found:
        found.depot, (found.fox, found.slow, found.long) = depot, ids
        found.snapshot = found.json("GET", "/v1/snapshots")[1][0]["id"]
        yield found
        assert "Traceback" not in found.log.read_text()  # nothing a caller sent was a failure of the service


def head(method: str, target: str, *lines: str, host: str = "localhost") -> bytes:
    return "\r\n".join([f"{method} {target} HTTP/1.1", f"Host: {host}", *lines, "", ""]).encode()


def body_of(size: int, target: str = "/v1/contents", kind: str = "application/json") -> bytes:
    """The head of a request whose body holds size bytes."""
    return head("POST", target, f"Content-Type: {kind}", f"Content-Length: {size}")


def told(answer: bytes) -> tuple[int, dict]:
    """The status and the JSON of a raw answer."""
    first, _, rest = answer.partition(b"\r\n\r\n")
    return int(first.split()[1]), json.loads(rest)


def slow_search(service, passages: int = 60_000) -> dict:
    """A search in the text that is slow, whose every passage is almost there."""
    return {"asked": [{"id": service.slow, "revision": 1, "selectors": [
        {"exact": "a" * 200 + f"b{n}"} for n in range(passages)]}]}


def problem(service, status: int, code: str, method: str, target: str, body=None, **given) -> dict:
    """The problem a request gets, checked: its status, its code and its type."""
    found, headers, answer = service.ask(method, target, body, **given)
    assert (found, headers["Content-Type"]) == (status, "application/problem+json"), answer[:300]
    value = json.loads(answer)
    assert (value["status"], value["code"]) == (status, code) and value["detail"]
    return value


# Sizes

def test_a_body_past_its_limit_is_refused_before_it_is_read(service):
    status, value = told(service.raw(body_of((16 << 20) + 1)))
    assert (status, value["code"]) == (413, "too_large")
    status, value = told(service.raw(body_of(1 << 50)))
    assert (status, value["code"]) == (413, "too_large")
    whole = json.dumps({"asked": [{"id": service.fox, "revision": 1}]}).encode().ljust(16 << 20)  # exactly the limit: read, and answered
    assert service.ask("POST", "/v1/contents", whole)[0] == 200


def test_a_body_sent_whole_past_its_limit_gets_the_refusal_and_not_a_reset(service):
    for target in ("/v1/contents", "/api/texts/search"):
        size = (17 if target.startswith("/v1") else 257) << 20
        with service.socket(60) as one:
            one.sendall(body_of(size, target))
            try:
                for _ in range(size >> 20):
                    one.sendall(b" " * (1 << 20))
            except OSError:
                pass  # it stopped listening, after it answered
            assert received(one).startswith(b"HTTP/1.1 413 ")


def test_a_body_of_more_values_than_allowed_is_refused_whatever_its_shape(service):
    many = 1_000_001
    for body in (b'{"asked": [' + b"0," * many + b"0]}", b"[" * many, b'{"asked":[' + b"{}," * many + b"{}]}",
                 b'{"asked":[' + b'"\\"",' * many + b"0]}"):
        problem(service, 413, "too_large", "POST", "/v1/contents", body)
    long = json.dumps({"ids": ["," * 2_000_000]}).encode()  # commas inside a string are no values
    assert service.ask("POST", f"/v1/snapshots/{service.snapshot}/texts", long)[0] == 200
    deep = b'{"asked":' + b"[" * 200_000
    problem(service, 400, "invalid", "POST", "/v1/contents", deep)
    status, answer = service.json("POST", "/api/texts/search", b"[" * 10_000_001)
    assert status == 413 and answer["problems"]


def test_passages_past_their_number_are_refused(service):
    asked = {"asked": [{"id": service.fox, "revision": 1, "selectors": [{"exact": "zebra"}] * 32_769}] * 2}
    problem(service, 413, "too_large", "POST", "/v1/matches", asked)
    asked["asked"][1]["selectors"] = asked["asked"][1]["selectors"][:32_767]
    asked["asked"][0]["selectors"] = asked["asked"][0]["selectors"][:32_768]
    assert service.ask("POST", "/v1/matches", asked)[0] == 200


@LINUX
def test_the_memory_a_worker_takes_is_bounded_and_it_still_answers_after(tmp_path):
    depot, [text, fox] = depot_of(tmp_path, "word" * 30_000_000, "the quick fox")  # one part is up to 64 MB
    with running(tmp_path, depot.address, DEPOT_WORKER_BYTES=str(60 << 20)) as small:
        named = {"asked": [{"id": fox, "revision": 1}]}
        asked = {"asked": [{"id": text, "revision": 1, "selectors": [{"exact": "zebra"}]}]}
        before = set(until(lambda: len(found := children(small.process.pid)) >= 6 and found))  # each worker is there
        problem(small, 413, "too_large", "POST", "/v1/matches", asked)
        until(lambda: before - set(children(small.process.pid)))  # the worker that ran out is replaced
        for _ in range(8):  # every worker answers
            assert small.ask("GET", "/v1/about")[0] == 200
            assert small.ask("POST", "/v1/contents", named)[2] == b"13\nthe quick fox"


@LINUX
def test_a_worker_out_of_memory_ends_the_answers_it_has_before_it_is_replaced(tmp_path):
    long = "a line of a long text\n" * 1_000_000
    depot, [heavy, text] = depot_of(tmp_path, "word" * 30_000_000, long)
    with running(tmp_path, depot.address, more="from depot_app.v1 import workers\nworkers.READERS = 1",
                 DEPOT_WORKER_BYTES=str(100 << 20)) as small, small.socket(60) as slow:
        slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 16)
        slow.sendall(head("GET", f"/v1/texts/{text}/revisions/1/content", "Connection: close"))
        first = slow.recv(1 << 10)
        assert first.startswith(b"HTTP/1.1 200")
        asked = {"asked": [{"id": heavy, "revision": 1, "selectors": [{"exact": "zebra"}]}]}
        problem(small, 413, "too_large", "POST", "/v1/matches", asked)
        assert small.ask("GET", "/v1/about")[0] == 200  # the one that replaces it
        assert (first + received(slow)).endswith(b"0\r\n\r\n")  # told as whole


def test_the_place_a_body_took_is_given_back_however_its_request_ends(tmp_path):
    depot, [text] = depot_of(tmp_path, "a fox")
    more = "from depot_app.v1 import workers\nworkers.BODIES = 1 << 20"
    with running(tmp_path, depot.address, more=more, DEPOT_REQUEST_BYTES=str(1 << 20)) as service:
        whole = json.dumps({"asked": [{"id": text, "revision": 1}]}).encode().ljust(1 << 20)  # it takes every place
        for _ in range(3):
            assert service.ask("POST", "/v1/contents", whole)[0] == 200
            assert service.ask("POST", "/v1/contents", b"{".ljust(1 << 20))[0] == 400
            with service.socket() as one:  # a caller that leaves in the middle of its body
                one.sendall(body_of(1 << 20) + whole[:1000])
            until(lambda: service.ask("POST", "/v1/contents", whole)[0] == 200, 10)


@LINUX
def test_many_long_texts_read_at_once_fit_in_the_memory_a_worker_has(service):
    """Sixty readers of a text of 40 MB, more than the workers' threads: each gets it whole."""
    with ThreadPoolExecutor(60) as pool:
        sizes = list(pool.map(lambda _: len(service.ask("GET", f"/v1/texts/{service.long}/revisions/1/content")[2]),
                              range(60)))
    assert set(sizes) == {22 * 1_900_000}


# Time, and a caller that leaves

def test_an_answer_that_does_not_begin_in_time_is_a_problem_and_its_work_stops(tmp_path):
    depot, [text] = depot_of(tmp_path, SLOW)
    with running(tmp_path, depot.address, DEPOT_REQUEST_SECONDS="2") as service:
        service.slow = text
        began = time.monotonic()
        problem(service, 504, "timeout", "POST", "/v1/matches", slow_search(service))
        assert 1.5 < time.monotonic() - began < 6
        idle(service)


def busy_seconds(service) -> float:
    """The processor time the service's helpers took (Linux)."""
    ticks = 0
    for pid in children(service.process.pid):
        try:
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        except OSError:
            continue
        ticks += int(fields[11]) + int(fields[12])
    return ticks / 100


def idle(service, seconds: float = 10):
    """The helpers stop working within seconds: half a second without processor time."""
    def quiet():
        before = busy_seconds(service)
        time.sleep(0.5)
        return busy_seconds(service) - before < 0.1
    until(quiet, seconds)


@LINUX
def test_the_work_of_a_caller_that_left_stops_and_health_answers_under_it(service):
    sent = json.dumps(slow_search(service, 5_000)).encode()
    request = body_of(len(sent), "/v1/matches") + sent
    waiting = []

    def left(n: int):
        with service.socket() as one:
            one.sendall(request)
            if n % 2:  # half of them reset the connection
                one.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    with ThreadPoolExecutor(16) as pool:
        done = pool.map(left, range(300))
        for _ in range(20):
            began = time.monotonic()
            assert service.ask("GET", "/v1/health", timeout=10)[0] == 204
            waiting.append(time.monotonic() - began)
        list(done)
    assert sorted(waiting)[-1] < 2, waiting
    idle(service, 20)
    assert service.ask("GET", "/v1/about")[0] == 200


@LINUX
def test_health_answers_while_every_place_is_taken_by_long_work(service):
    sent = json.dumps(slow_search(service)).encode()
    held = [service.socket() for _ in range(270)]
    try:
        for one in held:
            one.sendall(body_of(len(sent), "/v1/matches") + sent) if held.index(one) < 40 else one.sendall(
                body_of(2, "/v1/matches") + b"{}")
        began = time.monotonic()
        assert service.ask("GET", "/v1/health", timeout=10)[0] == 204
        assert time.monotonic() - began < 5
    finally:
        for one in held:
            one.close()
    idle(service, 20)


def test_a_long_answer_goes_on_past_the_time_its_beginning_has_while_it_is_read(tmp_path):
    size = 60 << 20
    depot, [text] = depot_of(tmp_path, "0123456789abcdef" * (size // 16))
    with running(tmp_path, depot.address, DEPOT_REQUEST_SECONDS="1") as service, service.socket(60) as one:
        one.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 16)
        one.sendall(head("GET", f"/v1/texts/{text}/revisions/1/content", "Connection: close"))
        began, found = time.monotonic(), 0
        while block := one.recv(1 << 20):
            found += len(block)
            if time.monotonic() - began < 3:  # it reads slowly at first, longer than the limit
                time.sleep(0.01)
        assert found > size and time.monotonic() - began > 2


def test_a_caller_that_stops_reading_its_answer_is_let_go(tmp_path):
    depot, [text] = depot_of(tmp_path, "0123456789abcdef" * (2 << 20))
    more = "from depot_app.v1 import wire\nwire.SEND = 1\nfrom depot_app.web import server\nserver.SEND = 1"
    with running(tmp_path, depot.address, more=more) as service, service.socket(3) as one:
        one.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 14)
        one.sendall(head("GET", f"/v1/texts/{text}/revisions/1/content"))
        time.sleep(4)  # the time it does not read, past the limit
        cut = received(one)
        assert 0 < len(cut) < 32 << 20 and not cut.endswith(b"0\r\n\r\n")  # cut, never told as whole
        assert service.ask("GET", "/v1/about")[0] == 200


SLOWLY = "from depot_app.web import server\nserver.IDLE = 1\nserver.BODY_SECONDS = 1\nserver.RATE = 1 << 20"


@pytest.mark.parametrize("sent", [
    b"", b"GET /v1/ab", b"GET /v1/about HTTP/1.1\r\nHost: localhost\r\nX-A: ", b"\r\n",
    body_of(100), body_of(100) + b'{"asked": ', body_of(100, "/api/texts/search") + b"{"])
def test_a_request_that_never_ends_is_closed(tmp_path_factory, slow_service, sent):
    for trickle in (False, True):  # silent, then a byte at a time, which keeps no connection open either
        with slow_service.socket(20) as one:
            one.sendall(sent)
            began, answer = time.monotonic(), None
            one.settimeout(0.2)
            while time.monotonic() - began < 10:
                try:
                    if trickle:
                        one.sendall(b"a")
                    if (answer := one.recv(1000)) == b"":
                        break
                except TimeoutError:
                    continue
                except ConnectionError:
                    answer = b""
                    break
            assert answer == b"", "the connection stayed open"


@pytest.fixture(scope="module")
def slow_service(tmp_path_factory):
    folder = tmp_path_factory.mktemp("slow")
    depot, _ = depot_of(folder, "a fox")
    with running(folder, depot.address, more=SLOWLY) as found:
        yield found


# Connections

def test_connections_past_their_number_are_told_so_and_the_service_comes_back(tmp_path):
    depot, _ = depot_of(tmp_path, "a fox")
    with running(tmp_path, depot.address, DEPOT_CONNECTIONS="20") as service:
        held = [service.socket() for _ in range(20)]
        for one in held:
            one.sendall(b"GET /v1/about HTTP/1.1\r\n")
        status, value = until(lambda: (answer := service.raw(b"")) and told(answer))
        assert (status, value["code"]) == (503, "unavailable") and value["problems"]
        for one in held:
            one.close()
        until(lambda: service.raw(head("GET", "/v1/health", "Connection: close")).startswith(b"HTTP/1.1 204"))


def test_many_callers_at_once_each_get_their_own_answer(service):
    def one(n: int):
        exact = "quick" if n % 2 else "absent"
        status, answer = service.json("POST", "/v1/matches", {"asked": [
            {"id": service.fox, "revision": 1, "selectors": [{"exact": exact}] * (n % 7 + 1)}]})
        return status == 200 and answer == [[[] if n % 2 else None] * (n % 7 + 1)]
    with ThreadPoolExecutor(64) as pool:
        assert all(pool.map(one, range(400)))


# What a request names, and how

def test_only_the_names_of_the_depot_are_answered(service):
    port = service.port
    for host in ("localhost", f"localhost:{port}", "LOCALHOST", "localhost.", "127.0.0.1", f"127.0.0.1:{port}",
                 "127.8.9.1", "[::1]", f"[::1]:{port}"):
        assert service.raw(head("GET", "/v1/about", "Connection: close", host=host)).startswith(b"HTTP/1.1 200"), host
    for host in ("evil.example", f"evil.example:{port}", "localhost.evil.example", "127.0.0.1.evil.example", "",
                 "localhost@evil.example", "evil.example#localhost", "localhost, evil.example", "192.168.1.4", "0.0.0.0",
                 "[::1", "::1x", "2130706433", "localhost/", "[fe80::1]", "localhost\x00"):
        for target in ("/v1/about", "/v1/health", "/api/about", "/"):
            answer = service.raw(head("GET", target, "Connection: close", host=host))
            assert answer.startswith((b"HTTP/1.1 421", b"HTTP/1.1 400")), (host, target, answer[:80])
            assert b"Ada" not in answer
    # none, two, or the name in the target
    for sent in (b"GET /v1/about HTTP/1.1\r\n\r\n", b"GET /v1/about HTTP/1.1\r\nHost: localhost\r\nHost: evil\r\n\r\n",
                 b"GET http://evil.example/v1/about HTTP/1.1\r\nHost: localhost\r\n\r\n",
                 b"GET http://localhost/api/about HTTP/1.1\r\nHost: evil.example\r\n\r\n"):
        assert service.raw(sent, 5).startswith(b"HTTP/1.1 421"), sent
    assert told(service.raw(head("GET", "/v1/about", host="evil.example")))[1]["code"] == "misdirected"
    assert service.raw(b"GET /v1/about HTTP/1.0\r\n\r\n").startswith(b"HTTP/1.1 200")  # an old program


def test_a_deployment_names_the_hosts_its_depot_answers_to(tmp_path):
    depot, _ = depot_of(tmp_path, "a fox")
    with running(tmp_path, depot.address, DEPOT_HOSTS="depot.lan, 192.168.1.4 ,[fe80::1]",
                 DEPOT_URL="https://Depot.example/") as service:
        for host in ("depot.lan", "depot.lan:8411", "192.168.1.4", "[fe80::1]:80", "depot.example", "localhost"):
            assert service.raw(head("GET", "/api/about", "Connection: close", host=host)).startswith(b"HTTP/1.1 200")
        for host in ("lan", "a.depot.lan", "depot.example.org", "192.168.1.5"):
            assert service.raw(head("GET", "/api/about", host=host)).startswith(b"HTTP/1.1 421"), host


ADD = json.dumps({"text": "from elsewhere", "licenses": ["CC0-1.0"], "declaration": PERSON})


@pytest.mark.parametrize("kind", ["text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x",
                                  "text/plain; application/json", "", "application/jsonp", "text/json", None])
def test_a_body_a_page_of_another_site_may_send_writes_nothing(service, kind):
    before = service.depot.change()
    lines = [f"Content-Length: {len(ADD)}", "Origin: http://evil.example"]
    lines += [f"Content-Type: {kind}"] if kind is not None else []
    for method, target in (("POST", "/api/texts"), ("POST", "/api/decisions"), ("POST", "/v1/contents")):
        answer = service.raw(head(method, target, *lines) + ADD.encode())
        assert answer.startswith(b"HTTP/1.1 415"), answer[:200]
        assert b"access-control" not in answer.lower()
    assert service.depot.change() == before


def test_a_write_with_no_body_and_no_type_writes_nothing(service):
    routes = json.loads(service.ask("GET", "/api/openapi.json")[2])["paths"]
    before = service.depot.change()
    for path, methods in routes.items():
        for method in set(methods) - {"get"}:
            target = re.sub(r"\{\w+\}", "1", path)
            answer = service.raw(head(method.upper(), target, "Content-Length: 0", "Connection: close"))
            assert answer.startswith(b"HTTP/1.1 415"), (method, path, answer[:100])
    assert service.depot.change() == before


def test_the_leave_to_send_json_from_another_site_is_never_given(service):
    answer = service.raw(head("OPTIONS", "/api/texts", "Origin: http://evil.example",
                              "Access-Control-Request-Method: POST", "Access-Control-Request-Headers: content-type",
                              "Connection: close"))
    assert not answer.startswith(b"HTTP/1.1 2") and b"access-control" not in answer.lower()


def test_a_program_with_no_account_still_contributes(service):
    assert service.add("from a program") and service.ask(
        "POST", "/api/texts", ADD.encode(), {"Content-Type": "Application/JSON; charset=utf-8"})[0] == 200


def test_every_answer_to_a_browser_says_how_it_may_be_used(service):
    for target in ("/", "/api/about", "/nowhere", "/api/texts/none"):
        headers = service.ask("GET", target)[1]
        assert headers["X-Content-Type-Options"] == "nosniff"
        assert "frame-ancestors 'none'" in headers["Content-Security-Policy"]
        assert headers["Cross-Origin-Resource-Policy"] == "same-origin"
        assert "Python" not in headers["Server"]


# Framing: what one request is, whatever the bytes

SMUGGLED = b"GET /v1/snapshots HTTP/1.1\r\nHost: localhost\r\n\r\n"


@pytest.mark.parametrize("lines", [
    ["Transfer-Encoding: chunked"], ["Transfer-Encoding: chunked", "Content-Length: 4"], ["Transfer-Encoding: identity"],
    ["Content-Length: 4", "Content-Length: 60"], ["Content-Length: +4"], ["Content-Length: -1"],
    ["Content-Length: 0x4"], ["Content-Length: 4, 4"], ["Content-Length: ٤"], ["Content-Length:"],
    ["Content-Length: 1_0"], ["Content-Length: " + "9" * 40], ["Content-Length: 4 4"]])
@pytest.mark.parametrize("target", ["/v1/contents", "/api/texts/search"])
def test_a_request_whose_length_is_not_plain_is_refused_and_nothing_after_it_is_a_request(service, lines, target):
    sent = "\r\n".join([f"POST {target} HTTP/1.1", "Host: localhost", "Content-Type: application/json", *lines, "",
                        ""]).encode()
    answer = service.raw(sent + b"0\r\n\r\n" + SMUGGLED)
    assert re.match(rb"HTTP/1\.1 (400|411|413) ", answer), answer[:200]
    assert answer.count(b"HTTP/1.1 ") == 1 and b"at_change" not in answer


@pytest.mark.parametrize("lengths", [(2, 2 + len(SMUGGLED)), (2 + len(SMUGGLED), 2), (2, 2)])
def test_a_body_of_two_lengths_is_read_by_neither(service, lengths):
    """A proxy that reads the other one would take what follows for a request of somebody else."""
    sent = head("POST", "/v1/contents", "Content-Type: application/json",
                *(f"Content-Length: {one}" for one in lengths))
    answer = service.raw(sent + b"{}" + SMUGGLED)
    assert answer.count(b"HTTP/1.1 ") == 1 and b"the length of its body once" in answer, answer


def test_a_refused_request_leaves_none_of_its_body_to_be_read_as_a_request(service):
    for kind, host in (("text/plain", "localhost"), ("application/json", "evil.example")):
        for target in ("/v1/contents", "/api/texts"):
            sent = head("POST", target, f"Content-Type: {kind}", f"Content-Length: {len(SMUGGLED)}", host=host)
            assert service.raw(sent + SMUGGLED).count(b"HTTP/1.1 ") == 1


def test_a_body_said_compressed_is_not_expanded(service):
    bomb = zstd.compress(b" " * (1 << 28))
    assert len(bomb) < 1 << 20
    before = busy_seconds(service) if sys.platform == "linux" else 0
    status, _, _ = service.ask("POST", "/v1/contents", bomb, {"Content-Encoding": "zstd"})
    assert status == 400
    if sys.platform == "linux":
        assert busy_seconds(service) - before < 1


PATHS = ["/../../etc/passwd", "/%2e%2e/%2e%2e/etc/passwd", "/..%2f..%2fetc/passwd", "/%00", "/a%00.html", "/" + "a" * 5000,
         "//etc/passwd", "/./index.html/..", "/%ff%fe", "/%", "/index.html/x", "/..\\..\\x", "/%5c..%5c"]


@pytest.mark.parametrize("path", PATHS)
def test_no_path_leads_out_of_the_pages(service, path):
    (service.log.parent / "secret").write_text("root:x:0")
    for target in (path, path + "/../secret", "/..%2fsecret"):
        answer = service.raw(head("GET", target, "Connection: close"))
        assert re.match(rb"HTTP/1\.1 (200|404|400|421) ", answer), answer[:100]
        assert b"root:" not in answer


BYTES = st.binary(max_size=300)
TARGETS = st.sampled_from(["/v1/contents", "/v1/matches", "/v1/quotes", "/v1/credits", "/v1/licenses", "/v1/notices",
                           "/api/texts/search", "/api/texts", "/api/sql", "/api/decisions", "/api/erasures"])


@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(sent=st.one_of(BYTES, BYTES.map(lambda one: b"GET /" + one + b"\r\n\r\n"),
                      BYTES.map(lambda one: b"GET /v1/about HTTP/1.1\r\n" + one + b"\r\n\r\n"),
                      BYTES.map(lambda one: b"GET /v1/texts/" + one.replace(b"\n", b"") +
                                b"/revisions/1/content HTTP/1.1\r\nHost: localhost\r\n\r\n")))
def test_no_bytes_make_the_service_fail(service, sent):
    with service.socket(5) as one:
        one.sendall(sent)
        one.shutdown(socket.SHUT_WR)
        answer = received(one)
    assert not re.match(rb"HTTP/1\.\d 5(?!05)", answer), (sent, answer[:200])


JSONS = st.recursive(st.none() | st.booleans() | st.integers() | st.floats() | st.text(max_size=20),
                     lambda inner: st.lists(inner, max_size=4) | st.dictionaries(
                         st.sampled_from(["asked", "ids", "id", "revision", "selectors", "exact", "after", "limit", "text",
                                          "filter", "where", "selection", "query", "declaration", "status"]) |
                         st.text(max_size=5), inner, max_size=5), max_leaves=15)


@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(target=TARGETS, body=st.one_of(BYTES, JSONS.map(lambda one: json.dumps(one).encode())))
def test_no_body_makes_the_service_fail(service, target, body):
    status, _, answer = service.ask("POST", target, body)
    assert status < 500, (target, body, answer[:300])


# What the description says

def test_the_description_says_each_limit_and_each_code_as_they_are(service):
    from depot_app.limits import Limits
    from depot_app.v1 import routes, wire, workers
    from depot_app.web import server
    said = " ".join(Description(DESCRIPTION).whole["info"]["description"].split())
    limits = Limits()
    for phrase in (f"within {limits.request_seconds} seconds (`DEPOT_REQUEST_SECONDS`)",
                   f"at most {limits.request_bytes >> 20} MiB (`DEPOT_REQUEST_BYTES`)", f"{routes.VALUES:,} JSON values",
                   f"reads {wire.RATE >> 10} KiB of content a second", f"Past {workers.WAITING} requests at once",
                   f"{limits.connections} connections (`DEPOT_CONNECTIONS`)", f"after {server.IDLE} seconds without",
                   f"within {server.BODY_SECONDS} seconds and one more for each {server.RATE >> 10} KiB",
                   "`DEPOT_WORKER_BYTES`", "`DEPOT_LISTING_BYTES`", "`DEPOT_URL`", "`DEPOT_HOSTS`"):
        assert phrase in said, phrase
    schema = Description(DESCRIPTION).whole["components"]["schemas"]["Problem"]
    assert set(schema["properties"]["code"]["enum"]) == set(routes.STATUSES)


def test_a_limit_that_is_no_number_stops_the_service_before_it_serves(tmp_path):
    from depot_app.limits import BadLimit, Limits, read
    for wrong in ("0", "-1", "1.5", "many", "1e3", "٣", " "):
        with pytest.raises(BadLimit):
            read(environ={"DEPOT_REQUEST_SECONDS": wrong})
    assert read(environ={"DEPOT_CONNECTIONS": "7", "DEPOT_BODY_BYTES": ""}) == Limits(connections=7)
    (tmp_path / ".env").write_text("DEPOT_REQUEST_BYTES=1000\n")
    assert read(tmp_path / ".env", {}).request_bytes == 1000
