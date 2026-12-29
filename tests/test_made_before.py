"""What was made before opens and answers as it did: the depot and the queue
of tests/data/before, made by the code of their time (its make.py says how)."""

import hashlib
import json
from compression import zstd
from pathlib import Path

import pytest

from depot import Depot
from running import running, until

BEFORE = Path(__file__).parent / "data" / "before"
ANSWERS = json.loads((BEFORE / "answers.json").read_text(encoding="utf-8"))


@pytest.fixture
def made(tmp_path):
    """The folder where the depot and its queue lie, as they were."""
    for one in BEFORE.glob("*.zst"):
        (tmp_path / one.name.removesuffix(".zst")).write_bytes(zstd.decompress(one.read_bytes()))
    return tmp_path


def test_a_depot_made_before_answers_every_read_as_it_did(made):
    (made / "temoin.sqlite.jobs").unlink()
    held = (made / "temoin.sqlite").read_bytes()
    with running(made, str(made / "temoin.sqlite")) as service:
        def answer(method, target, body=None):
            status, value = service.json(method, target, body)
            assert status == 200, value
            return value
        snapshot = ANSWERS["snapshot"]["id"]
        ids = list(ANSWERS["texts"])
        assert answer("GET", "/v1/about") == ANSWERS["about"]
        assert answer("GET", f"/v1/snapshots/{snapshot}") == ANSWERS["snapshot"]
        entries = answer("POST", f"/v1/snapshots/{snapshot}/listing", {})["entries"]
        assert entries == ANSWERS["listing"]
        assert answer("GET", f"/v1/snapshots/{snapshot}/listing-size") == ANSWERS["listing_size"]
        assert answer("GET", f"/v1/snapshots/{snapshot}/sample?points=5") == ANSWERS["sampled"]
        assert answer("POST", f"/v1/snapshots/{snapshot}/texts", {"ids": ids}) == ANSWERS["texts"]
        assert answer("POST", f"/v1/snapshots/{snapshot}/held", {"ids": ids}) == ANSWERS["holds"]
        assert answer("POST", "/v1/credits", {"asked": [{"id": one, "revision": 1} for one in ids]}) == ANSWERS["credits"]
        assert answer("GET", "/v1/erasures") == ANSWERS["erasures"]
        contents = []
        for one in entries:
            piece = "" if one["piece"] is None else f"?piece={one['piece']}"
            status, _, content = service.ask("GET", f"/v1/texts/{one['id']}/revisions/{one['revision']}/content{piece}")
            assert status == 200
            contents.append(hashlib.sha256(content).hexdigest())
        assert contents == ANSWERS["contents"]
    assert (made / "temoin.sqlite").read_bytes() == held  # reading it changed nothing


def test_a_queue_filled_before_is_carried_out(made):
    with running(made, str(made / "temoin.sqlite")) as service:
        listed = until(lambda: (jobs := service.json("GET", "/api/jobs")[1]) and
                       all(one["state"] not in ("queued", "running") for one in jobs) and jobs, 60)
    assert {one["title"]: (one["state"], one["answer"]["texts"], one["restarts"]) for one in listed} == {
        "write 0": ("done", 1, 0), "write 1": ("done", 3, 0), "write 2": ("done", 41, 1)}
    status = "SELECT status, count(*) AS n FROM texts GROUP BY status ORDER BY status"
    assert Depot.view(str(made / "temoin.sqlite")).rows(status) == [
        {"status": "admitted", "n": 37}, {"status": "refused", "n": 4}]
