"""How a write takes the texts a person's SQL or a filter names: matched
before the write holds the depot, under limits, and meaning the same
whatever others write meanwhile."""

import itertools
import json
import threading
import time

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from depot import About, Declaration, Depot, NewText
from depot.errors import BadQuery, DepotError, NotFound
from depot.depot import CHANGED_SINCE
from depot.filters import Filter
from depot_app.readers import Readers, chosen_by
from running import FOREVER, PERSON, running, until

ME = Declaration("Ada Lovelace", "ada@example.org", True)
ENDLESS = f"({FOREVER}) > 0"


@pytest.fixture
def served(make_depot, tmp_path):
    """A depot of three texts, served by the real program: the depot, the ids, the service."""
    depot = make_depot("served")
    ids = depot.add([NewText(text=text, licenses=("CC0-1.0",)) for text in ("a fox", "a dog", "a zebra")], ME)
    with running(tmp_path, depot.address) as service:
        yield depot, ids, service


def writes(where: str) -> dict[str, dict]:
    """Every route that writes over the texts a condition matches, with a body that names them by it."""
    selection = {"filter": {"where": where}}
    return {"/api/decisions": {"status": "admitted", "selection": selection, "declaration": PERSON},
            "/api/texts/licenses": {"licenses": ["CC0-1.0"], "selection": selection, "declaration": PERSON},
            "/api/texts/score": {"name": "rank", "value": 3, "selection": selection, "declaration": PERSON}}


@pytest.mark.parametrize("route", writes(""))
def test_an_endless_condition_of_a_write_holds_back_no_other_write(served, route):
    depot, _, service = served
    status, job = service.json("POST", route, writes(ENDLESS)[route])
    assert status == 202, job
    until(lambda: service.json("GET", f"/api/jobs/{job['id']}")[1]["state"] == "running")
    for n in range(3):  # others add, and decide on what they name
        began = time.monotonic()
        added = service.add(f"text {n}")
        status, answer = service.json("POST", "/api/decisions", {
            "status": "admitted", "selection": {"filter": {"ids": [added]}}, "declaration": PERSON})
        assert status == 200 and answer["answer"]["texts"] == 1, answer
        assert time.monotonic() - began < 10
    # a write over many texts, a job of its own, is not held back either
    status, job = service.json("POST", "/api/decisions", {
        "status": "admitted", "selection": {"filter": {"statuses": ["under review"]}}, "declaration": PERSON})
    assert status in (200, 202), job
    until(lambda: depot.count(Filter(statuses=("under review",)))["texts"] == 0)


def test_an_endless_condition_ends_at_its_limit_and_writes_nothing(make_depot, tmp_path):
    depot = make_depot("limited")
    depot.add([NewText(text="a fox", licenses=("CC0-1.0",))], ME)
    before = depot.change()
    with running(tmp_path, depot.address, DEPOT_CHOICE_SECONDS="2") as service:
        status, job = service.json("POST", "/api/decisions", writes(ENDLESS)["/api/decisions"])
        assert status == 202
        ended = until(lambda: (one := service.json("GET", f"/api/jobs/{job['id']}")[1])["state"] == "refused"
                      and one)
    assert "limit of 2 seconds" in str(ended) and depot.change() == before


def test_the_estimate_of_a_change_of_tags_is_stopped_and_the_service_answers_meanwhile(make_depot, tmp_path):
    depot = make_depot("estimated")
    [text] = depot.add([NewText(text="a fox", licenses=("CC0-1.0",))], ME)
    with running(tmp_path, depot.address, more="from depot_app import readers\nreaders.SECONDS = 3") as service:
        body = {"selection": {"filter": {"where": ENDLESS}}, "add": ["en"], "remove": []}
        asked = [threading.Thread(target=lambda: answers.append(service.json("POST", "/api/texts/retag/estimate", body,
                                                                             timeout=30))) for _ in range(3)]
        answers = []
        for one in asked:
            one.start()
        began = time.monotonic()
        assert service.json("GET", f"/api/texts/{text}")[0] == 200 and time.monotonic() - began < 2
        for one in asked:
            one.join()
    assert len(answers) == 3 and all(status in (422, 503) for status, _ in answers), answers


def test_a_condition_that_fills_the_memory_ends_its_job_and_nothing_else(make_depot, tmp_path):
    depot = make_depot("hungry")
    [text] = depot.add([NewText(text="a fox", licenses=("CC0-1.0",))], ME)
    hungry = ("(WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n LIMIT 500) "
              "SELECT count(DISTINCT randomblob(2000000)) FROM n) > 0")
    with running(tmp_path, depot.address, more="from depot_app import readers\nreaders.MEMORY = 200 << 20") as service:
        _, job = service.json("POST", "/api/decisions", writes(hungry)["/api/decisions"])
        if "id" in job:  # it lasted long enough to be a job
            ended = until(lambda: (one := service.json("GET", f"/api/jobs/{job['id']}")[1])["state"] != "running"
                          and one, 90)
            assert ended["state"] == "refused" and "emory" in ended["problem"], ended
        else:
            assert "emory" in str(job["problems"]), job
        assert service.json("GET", f"/api/texts/{text}")[0] == 200


def limited(depot: Depot) -> Readers:
    readers = Readers(depot.address, 60)
    depot.selector = chosen_by(depot, readers)
    return readers


HOSTILE = [
    "1) UNION ALL SELECT 'served-999' WHERE (1",  # an id the depot never gave
    "1) UNION ALL SELECT id FROM texts_revisions WHERE (1",  # each id as often as it has revisions
    "1) UNION ALL SELECT NULL WHERE (1", "1) UNION ALL SELECT 5 WHERE (1", "1) UNION ALL SELECT x'00' WHERE (1",
]


@pytest.mark.parametrize("where", HOSTILE)
@pytest.mark.parametrize("elsewhere", [False, True])
def test_a_condition_that_gives_ids_of_its_own_reaches_only_texts_each_once(make_depot, where, elsewhere):
    depot = make_depot("served")
    ids = depot.add([NewText(text=text, licenses=("CC0-1.0",)) for text in ("a fox", "a dog")], ME)
    if elsewhere:
        limited(depot)
    decision, texts, _ = depot.decide("admitted", where, ME)
    assert texts == 2
    assert {one["status"] for one in depot.rows("SELECT status FROM texts")} == {"admitted"}
    assert sorted(one["text"] for one in depot.rows(
        "SELECT text FROM text_decisions WHERE decision = ?", (decision,))) == sorted(ids)


def test_a_condition_that_gives_ids_without_end_is_refused_before_it_fills_the_disk(make_depot):
    depot = make_depot("served")
    [text] = depot.add([NewText(text="a fox", licenses=("CC0-1.0",))], ME)
    limited(depot)
    with pytest.raises(BadQuery, match="more ids than the depot has texts"):
        depot.decide("admitted", "1) UNION ALL SELECT * FROM (WITH RECURSIVE n(i) AS (SELECT '" + text + "' UNION ALL "
                     "SELECT i FROM n) SELECT i FROM n) WHERE (1", ME)
    assert depot.show(text)["status"] == "under review"


@pytest.mark.parametrize("where", ["1); DELETE FROM about_revisions; --", "id = ", "no_such_column = 1", "",
                                   "1; SELECT 1", "load_extension('x')", "(SELECT 1 FROM temp.chosen)", "\0"])
def test_a_condition_that_is_none_writes_nothing(make_depot, where):
    depot = make_depot("served")
    depot.add([NewText(text="a fox", licenses=("CC0-1.0",))], ME)
    before = depot.change()
    for _ in range(2):  # by the depot itself, then by a reader
        with pytest.raises((BadQuery, NotFound)):
            depot.decide("admitted", where, ME)
        limited(depot)
    assert depot.change() == before


class Meanwhile:
    """A selector that lets something happen between the choice of the texts and the write."""

    def __init__(self, depot: Depot, *happenings):
        self.depot, self.happenings, self.times = depot, list(happenings), 0

    def __call__(self, texts):
        at, blocks = self.depot.selected(texts)
        blocks = list(blocks)
        self.times += 1
        if self.happenings:
            self.happenings.pop(0)()
        return at, iter(blocks)


def test_a_text_that_no_longer_matches_when_the_write_begins_is_left_alone(make_depot):
    depot = make_depot("served")
    fox, dog = depot.add([NewText(text=text, licenses=("CC0-1.0",), tags=("en",)) for text in ("fox", "dog")], ME)
    depot.selector = Meanwhile(depot, lambda: Depot.open(depot.address).retag([fox], [], ["en"], ME))
    _, texts, _ = depot.decide("admitted", "EXISTS (SELECT 1 FROM json_each(tags) WHERE value = 'en')", ME)
    assert texts == 1 and depot.selector.times == 2  # chosen again
    assert [one["id"] for one in depot.rows("SELECT id FROM texts WHERE status = 'admitted'")] == [dog]


def test_a_text_that_matches_only_when_the_write_begins_is_taken(make_depot):
    depot = make_depot("served")
    fox, dog = depot.add([NewText(text=text, licenses=("CC0-1.0",)) for text in ("fox", "dog")], ME)
    depot.retag([fox], ["en"], [], ME)
    depot.selector = Meanwhile(depot, lambda: Depot.open(depot.address).retag([dog], ["en"], [], ME))
    _, texts, _ = depot.decide("admitted", "EXISTS (SELECT 1 FROM json_each(tags) WHERE value = 'en')", ME)
    assert texts == 2


def test_a_depot_that_never_stops_changing_still_gets_the_write_without_the_texts_changed_meanwhile(make_depot):
    depot = make_depot("served")
    fox, dog = depot.add([NewText(text=text, licenses=("CC0-1.0",)) for text in ("fox", "dog")], ME)
    other, turn = Depot.open(depot.address), itertools.count()

    def moved():
        other.retag([fox], [f"t{next(turn)}"], [], ME)
    depot.selector = Meanwhile(depot, *[moved] * 50)
    left = {}
    depot.score("rank", 3, "true", ME, left=left) if False else None
    _, texts, left = depot.decide("admitted", "true", ME)
    assert texts == 1 and left == {CHANGED_SINCE: 1} and depot.selector.times < 10
    assert [one["id"] for one in depot.rows("SELECT id FROM texts WHERE status = 'admitted'")] == [dog]


def test_a_text_an_erasure_cut_meanwhile_is_not_taken_as_it_was(make_depot):
    depot = make_depot("served")
    fox, dog = depot.add([NewText(text=text, licenses=("CC0-1.0",)) for text in ("the quick fox", "the dog")], ME)
    other, words = Depot.open(depot.address), iter([(0, 1), (1, 2), (2, 3), (4, 5), (5, 6)])

    def cut():
        first, last = next(words)
        other.decide_erasure(other.ask_erasure("asked", [(fox, first, last)], ME), "admitted", ME)
    depot.selector = Meanwhile(depot, *[cut] * 5)
    _, texts, left = depot.decide("admitted", "true", ME)
    assert texts == 1 and left == {CHANGED_SINCE: 1}


def test_a_filter_leaves_out_what_changed_since_the_number_it_was_shown_at(make_depot):
    depot = make_depot("served")
    fox, dog = depot.add([NewText(text=text, licenses=("CC0-1.0",)) for text in ("fox", "dog")], ME)
    shown = depot.change()
    depot.retag([fox], ["en"], [], ME)
    limited(depot)
    _, texts, left = depot.decide("admitted", Filter(where="length(id) > 0", change=shown), ME)
    assert texts == 1 and left == {CHANGED_SINCE: 1}


def test_a_choice_larger_than_the_memory_kept_for_it_is_whole(make_depot, monkeypatch):
    monkeypatch.setattr("depot.depot.HELD_IDS", 100)
    monkeypatch.setattr("depot.depot.BLOCK", 7)
    depot = make_depot("served")
    ids = depot.add([NewText(text=f"text {n}", licenses=("CC0-1.0",)) for n in range(500)], ME)
    _, texts, _ = depot.decide("admitted", "true", ME)
    assert texts == len(ids)


TAGS = ("en", "fr", "old")
STEPS = st.lists(st.one_of(
    st.tuples(st.just("add"), st.sets(st.sampled_from(TAGS))),
    st.tuples(st.just("tag"), st.integers(0, 5), st.sampled_from(TAGS)),
    st.tuples(st.just("untag"), st.integers(0, 5), st.sampled_from(TAGS)),
    st.tuples(st.just("decide"), st.sampled_from(TAGS), st.sampled_from(["admitted", "refused"])),
    st.tuples(st.just("filter"), st.sampled_from(TAGS), st.sampled_from(["admitted", "refused"])),
    st.tuples(st.just("review"), st.integers(0, 5))), max_size=12)


@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(steps=STEPS)
def test_any_series_of_writes_leaves_what_a_simple_model_of_it_says(tmp_path_factory, steps):
    depot = Depot.new(str(tmp_path_factory.mktemp("model") / "depot.sqlite"), About("m", "Ada", "ada@example.org"))
    depot.add_license("CC0-1.0", "Creative Commons Zero", "The CC0 text.")
    model: dict[str, tuple[str, set]] = {}  # each text: its status and its tags

    def tried(write, *args, **kwargs):
        try:
            write(*args, **kwargs)
            return True
        except DepotError:
            return False
    for step in steps:
        ids = list(model)
        match step:
            case ("add", tags):
                [one] = depot.add([NewText(text=f"text {len(model)}", licenses=("CC0-1.0",), tags=tuple(tags))], ME)
                model[one] = ("under review", set(tags))
            case ("tag", at, tag) if at < len(ids):
                tried(depot.retag, [ids[at]], [tag], [], ME)
                model[ids[at]][1].add(tag)
            case ("untag", at, tag) if at < len(ids):
                tried(depot.retag, [ids[at]], [], [tag], ME)
                model[ids[at]][1].discard(tag)
            case ("decide" | "filter" as how, tag, status):
                named = [one for one in model if tag in model[one][1]]
                texts = (Filter(tags=(tag,)) if how == "filter" else
                         f"EXISTS (SELECT 1 FROM json_each(tags) WHERE value = '{tag}')")
                assert tried(depot.decide, status, texts, ME) == bool(named)
                for one in named:
                    if model[one][0] != "refused":  # one refusal outweighs every admission until a new review
                        model[one] = (status, model[one][1])
            case ("review", at) if at < len(ids):
                put_back = model[ids[at]][0] != "under review"
                assert tried(depot.decide, "under review", [ids[at]], ME) == put_back
                model[ids[at]] = ("under review", model[ids[at]][1])

    found = {one["id"]: (one["status"], set(json.loads(one["tags"]) if isinstance(one["tags"], str) else one["tags"]))
             for one in depot.rows("SELECT id, status, tags FROM texts")}
    assert found == model
    depot.db.close()
