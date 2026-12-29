"""What a request of the pages may cost the others: whatever a caller sends,
the web app answers the others, and their writes go through."""

import contextlib
import json
import math
import time

import apsw
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from jsonschema import Draft202012Validator

from depot import Declaration, Depot, NewText, errors
from depot.checking import DEPTH, Validator, bounded
from depot.depot import location
from running import FOREVER, JSON, PERSON, running, until

ME = Declaration("Ada Lovelace", "ada@example.org", True)
CC0 = ("CC0-1.0",)
TASK = {"task": {"answered_by": []}, "files": {}, "check": {}}  # the check of its fields comes with that of its items
MANY = 60_000


def sent(service, target: str, body, method: str = "POST"):
    """A connection that sent the request whole, its answer not read."""
    body = json.dumps(body).encode()
    one = service.socket(60)
    one.sendall("\r\n".join([f"{method} {target} HTTP/1.1", "Host: localhost", f"Content-Type: {JSON['Content-Type']}",
                             f"Content-Length: {len(body)}", "", ""]).encode() + body)
    return one


def said(one) -> bool:
    """Whether the connection has an answer to read, or was closed."""
    one.settimeout(0)
    try:
        return one.recv(1) is not None
    except BlockingIOError:
        return False
    finally:
        one.settimeout(60)


def quotes(source: str, count: int) -> dict:
    """A conversation of count excerpts of source, each of a passage it holds nowhere, so all of it is read for each."""
    return {"messages": [{"role": "user", "content": [
        {"type": "excerpt", "source": source, "selector": {"type": "TextQuoteSelector", "exact": "a" * 50 + f"b{n}"}} for n in range(count)]}]}


@pytest.fixture
def long_checks(make_depot):
    """A depot, and requests of the pages whose checks last minutes, by name."""
    depot = make_depot("asked")
    large, erased, item = depot.add([
        NewText(text="a" * 30_000_000, licenses=CC0), NewText(text="b" * 400_000 + "a fox", licenses=CC0),
        NewText(kind="conversation", content=json.dumps({"messages": [{"role": "user", "content": [
            {"type": "text", "text": "Hello?"}]}]}), licenses=CC0)], ME)
    request = depot.ask_erasure("private", [(erased, 0, 400_000)], ME)
    depot.decide_erasure(request, "admitted", ME)
    needles = [{"text": large, "start": 10 * n, "end": 10 * n + 3} for n in range(5000)]
    other = "".join(chr(0x4e00 + n % 20_000) for n in range(2_000_000))  # each window of it is hashed and compared
    return depot, {
        "a new conversation": ("/api/texts", {"kind": "conversation", "content": quotes(large, 5000), "licenses": [*CC0],
                                              "declaration": PERSON}),
        "a new content of a conversation": (f"/api/texts/{item}/content", {"content": quotes(large, 5000),
                                                                           "declaration": PERSON}),
        "a new content of a text": (f"/api/texts/{erased}/content", {"text": other, "declaration": PERSON}),
        "new contents of texts": ("/api/texts/content", {"texts": [{"id": erased, "text": other}],
                                                         "declaration": PERSON}),
        "an erasure": ("/api/erasures", {"reason": "private", "needles": needles, "declaration": PERSON})}


@pytest.mark.parametrize("name", ["a new conversation", "a new content of a conversation", "a new content of a text",
                                  "new contents of texts", "an erasure"])
def test_a_check_that_lasts_holds_back_no_other_write_and_stops_at_its_limit(long_checks, tmp_path, name):
    depot, checks = long_checks
    with running(tmp_path, depot.address, more="from depot_app import readers\nreaders.SECONDS = 8") as service:
        with contextlib.closing(sent(service, *checks[name])) as one:
            for n in range(2):
                service.add(f"another {n}")
                assert service.ask("GET", "/v1/health")[0] == 204
            assert not said(one)  # it is still being checked
            change = Depot.open(depot.address).change()
            answer = b"".join(iter(lambda: one.recv(1 << 16), b""))
        assert b"422" in answer.split(b"\r\n")[0] and b"TimeLimitReached" in answer, answer[:500]
        assert Depot.open(depot.address).change() == change


def test_a_decided_erasure_is_worked_out_before_the_write_lock_is_taken(make_depot, monkeypatch):
    depot = make_depot("cut")
    text, item = depot.add([NewText(text="a fox and a dog", licenses=CC0), NewText(kind="conversation", licenses=CC0,
                                                                                     content=json.dumps({
        "messages": [{"role": "user", "content": [{"type": "text", "text": "a fox"}]}]}))], ME)
    requests = [depot.ask_erasure("private", [(text, 10, 15)], ME), depot.ask_erasure("private", [(text, 0, 5)], ME),
                depot.ask_erasure("private", [(item, 0, 5, "/messages/0/content/0/text")], ME)]
    from depot import erasure, kinds
    for module, name in ((erasure, "carried_out"), (kinds, "check_content")):
        made = getattr(module, name)

        def free(*args, made=made):
            with contextlib.closing(apsw.Connection(str(location(depot.address)))) as other:
                other.execute("BEGIN IMMEDIATE")  # BusyError at once when a write is under way
                other.execute("ROLLBACK")
            return made(*args)
        monkeypatch.setattr(module, name, free)
    assert depot.decide_erasures(requests, "admitted", ME) == dict.fromkeys(requests, True)
    assert depot.content(text) == " and "


def test_an_erasure_whose_passage_another_one_moved_is_refused_and_erases_nothing_else(make_depot):
    depot = make_depot("cut")
    text, other = depot.add([NewText(text="a fox and a dog and more", licenses=CC0),
                             NewText(text="a fox and a dog", licenses=CC0)], ME)
    first, second = (depot.ask_erasure("private", [(text, *place)], ME) for place in ((0, 5), (10, 15)))
    at_the_end = [depot.ask_erasure("private", [(other, *place)], ME) for place in ((0, 5), (10, 15))]
    for together in ([first, second], at_the_end):
        with pytest.raises(errors.Refused, match="cut that text since"):
            depot.decide_erasures(together, "admitted", ME)
        assert depot.content(text) == "a fox and a dog and more"
    depot.decide_erasure(first, "admitted", ME)
    with pytest.raises(errors.Refused, match="cut that text since"):
        depot.decide_erasure(second, "admitted", ME)
    depot.decide_erasure(second, "refused", ME)
    depot.decide_erasure(depot.ask_erasure("private", [(text, 5, 10)], ME), "admitted", ME)
    assert depot.content(text) == " and  and more"


def test_many_bodies_that_nobody_waits_for_leave_the_service_answering(make_depot, tmp_path):
    depot = make_depot("asked")
    with running(tmp_path, depot.address) as service:
        for target, body in (("/api/erasures/decisions", {"erasures": [{"a": n} for n in range(MANY)],
                                                          "status": "admitted", "declaration": PERSON}),
                             ("/api/texts", {"kind": "task", "content": {**TASK, "task": {"answered_by": [
                                 {"a": n} for n in range(MANY)]}}, "licenses": [*CC0], "declaration": PERSON})):
            for one in [sent(service, target, body) for _ in range(40)]:
                one.close()
            for path, status in (("/v1/health", 204), ("/", 200)):
                assert service.ask("GET", path, timeout=30)[0] == status
            service.add("another")


def test_endless_queries_leave_the_search_and_the_writes_chosen_by_one(make_depot, tmp_path):
    depot = make_depot("asked")
    depot.add([NewText(text="a fox", title="a fox", licenses=CC0)], ME)
    with running(tmp_path, depot.address) as service, contextlib.ExitStack() as held:
        for _ in range(8):
            held.enter_context(contextlib.closing(sent(service, "/api/sql", {"query": FOREVER})))
            held.enter_context(contextlib.closing(sent(service, "/api/texts/search", {
                "filter": {"where": f"({FOREVER}) > 0"}})))
        for _ in range(3):  # each a job, whose texts are being chosen
            assert service.json("POST", "/api/decisions", {"status": "refused", "reason": "no", "selection": {
                "filter": {"where": f"({FOREVER}) > 0"}}, "declaration": PERSON})[0] == 202
        assert len(service.json("POST", "/api/texts/search", {"filter": {"search": "fox"}}, timeout=20)[1]["rows"]) == 1
        status, job = service.json("POST", "/api/decisions", {
            "status": "admitted", "selection": {"filter": {"search": "fox"}}, "declaration": PERSON}, timeout=20)
        assert status in (200, 202), job
        until(lambda: service.json("GET", f"/api/jobs/{job['id']}")[1]["state"] == "done")
        service.add("another")


def test_a_query_stops_when_its_caller_leaves(make_depot, tmp_path):
    depot = make_depot("asked")
    with running(tmp_path, depot.address) as service:
        for one in [sent(service, "/api/sql", {"query": FOREVER}) for _ in range(12)]:
            one.close()
        assert service.json("POST", "/api/sql", {"query": "SELECT 1 AS n"}, timeout=30)[1]["rows"] == [{"n": 1}]


def test_a_write_that_began_ends_whether_its_caller_waits_or_not(make_depot, tmp_path):
    depot = make_depot("asked")
    ids = depot.add([NewText(text=f"text {n}", licenses=CC0) for n in range(3000)], ME)
    other = apsw.Connection(str(location(depot.address)))

    def writing() -> bool:
        try:
            other.execute("BEGIN IMMEDIATE")
        except apsw.BusyError:
            return True
        other.execute("ROLLBACK")
        return False
    slower = ("import time\nfrom depot import crediting\nreal = crediting.check\n"
              "def slow(*given):\n    time.sleep(3)\n    return real(*given)\ncrediting.check = slow")
    with running(tmp_path, depot.address, more=slower) as service:
        one = sent(service, "/api/texts/credits", {"texts": [{"id": one, "title": f"title of {one}"} for one in ids],
                                                   "declaration": PERSON})
        until(writing, every=0.2)  # seldom, as each look takes the lock itself
        one.close()
        until(lambda: depot.rows("SELECT count(*) AS n FROM texts WHERE title IS NOT NULL")[0]["n"] == len(ids))


def test_a_value_past_the_bounds_is_refused_by_the_route_and_by_the_depot(make_depot, tmp_path):
    depot = make_depot("asked")
    deep = json.loads("[" * (DEPTH + 5) + "]" * (DEPTH + 5))
    with running(tmp_path, depot.address) as service:
        for content in (deep, {**TASK, "metadata": deep}):
            status, answer = service.json("POST", "/api/texts", {"kind": "task", "content": content, "licenses": [*CC0],
                                                                 "declaration": PERSON})
            assert status == 400 and "one inside the other" in answer["problems"][0]
        raw = b'{"filter": ' + b"[" * 200_000 + b"]" * 200_000 + b"}"
        assert service.ask("POST", "/api/texts/search", raw)[0] == 400
        for body in ({"tags": ["a"] * 1001}, {"ids": ["a-1"] * 350_001}):
            status, answer = service.json("POST", "/api/texts/search", {"filter": body})
            assert status == 400 and "too long" in answer["problems"][0], answer
        assert service.json("GET", "/api/about")[0] == 200
    with pytest.raises(Exception, match="one inside the other"):
        depot.add([NewText(kind="task", content=json.dumps({**TASK, "metadata": deep}), licenses=CC0)], ME)


def test_the_bounds_are_reached_exactly():
    def nested(depth: int):
        return json.loads("[" * depth + "]" * depth)
    assert bounded(nested(DEPTH)) is None and bounded(nested(DEPTH + 1))
    assert bounded({"a": nested(DEPTH - 1)}) is None and bounded({"a": nested(DEPTH)})


VALUES = st.recursive(st.none() | st.booleans() | st.integers(-2, 2) | st.sampled_from([0.0, 1.0, -1.0, 0.5, "", "1", "a"]),
                      lambda inner: st.lists(inner, max_size=2) | st.dictionaries(st.sampled_from("ab"), inner, max_size=2),
                      max_leaves=4)


@settings(max_examples=500, deadline=None)
@given(st.lists(VALUES, max_size=5))
def test_two_items_are_the_same_as_json_schema_says(items):
    schema = {"uniqueItems": True}
    assert Validator(schema).is_valid(items) == Draft202012Validator(schema).is_valid(items)


def test_unique_items_take_a_time_in_proportion_to_their_number():
    def seconds(count: int) -> float:
        items = [{"a": n * (2 ** 61 - 1)} for n in range(count)]  # numbers whose hashes are all the same in Python
        began = time.process_time()
        assert Validator({"uniqueItems": True}).is_valid(items)
        return time.process_time() - began
    few = min(seconds(5_000) for _ in range(3))
    assert min(seconds(50_000) for _ in range(2)) < 40 * max(few, 1e-3) and math.isfinite(few)
