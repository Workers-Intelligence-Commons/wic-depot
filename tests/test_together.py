"""Several writers and readers at once on one depot: pages over HTTP and a
program of its own on the same file. Each writer keeps what the depot told
it was done, and that a refusal holds against an admission (depot.policy); at the end the depot holds that, no more and no less."""

import json
import random
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

from running import PERSON, running

from depot import Depot

from .conftest import sizes_apart, tags_apart

WRITERS, STEPS = 6, 25
BESIDE = """
import json, random, sys
from depot import Declaration, Depot, NewText
depot, me, rng, model = Depot.open(sys.argv[1]), Declaration("Beside", "beside@example.org", True), random.Random(7), {}
for step in range(int(sys.argv[2])):
    if not model or rng.random() < 0.5:
        [one] = depot.add([NewText(text=f"beside {step}", licenses=("CC0-1.0",))], me)
        model[one] = ["under review", f"beside {step}"]
    else:
        one = rng.choice(sorted(model))
        status = rng.choice(["admitted", "refused"])
        depot.decide(status, [one], me)
        model[one][0] = "refused" if "refused" in (status, model[one][0]) else status
print(json.dumps(model))
"""


def writer(service, seed: int) -> dict[str, list]:
    """Random writes on texts of its own: {id: [status, text]} as the depot answered them."""
    rng, model = random.Random(seed), {}
    for step in range(STEPS):
        done = rng.random()
        if not model or done < 0.4:
            text = f"writer {seed} step {step}"
            model[service.add(text)] = ["under review", text]
            continue
        one = rng.choice(sorted(model))
        if done < 0.7:
            status = rng.choice(["admitted", "refused"])
            code, answer = service.json("POST", "/api/decisions", {
                "status": status, "selection": {"filter": {"ids": [one]}}, "declaration": PERSON})
            assert code == 200, answer
            model[one][0] = "refused" if "refused" in (status, model[one][0]) else status
        else:
            _, shown = service.json("GET", f"/api/texts/{one}")
            assert [shown["status"], shown["text"]["text"]] == model[one]  # its own writes are there at once
    return model


def reader(service, stop) -> int:
    seen, last = 0, -1
    while not stop.done():
        status, about = service.json("GET", "/v1/about")
        assert status == 200 and about["change"] >= last  # the depot never goes back
        last, seen = about["change"], seen + 1
        assert service.json("GET", "/api/counts")[0] == 200
    return seen


def test_what_many_writers_were_told_is_what_the_depot_holds(make_depot, tmp_path):
    depot = make_depot()
    with running(tmp_path, depot.address) as service, ThreadPoolExecutor(WRITERS + 3) as pool:
        beside = pool.submit(subprocess.run, [sys.executable, "-c", BESIDE, depot.address, str(STEPS)],
                             capture_output=True, text=True, timeout=120)
        writers = [pool.submit(writer, service, seed) for seed in range(WRITERS)]
        readers = [pool.submit(reader, service, writers[0]) for _ in range(2)]
        expected = {}
        for one in writers:
            expected |= one.result()
        assert all(one.result() for one in readers)
        done = beside.result()
        assert done.returncode == 0, done.stderr
        expected |= json.loads(done.stdout)
    after = Depot.open(depot.address)
    held = {row["id"]: [row["status"], row["text"]] for row in after.sql("SELECT id, status, text FROM texts")}
    assert held == expected
    numbers = [row["id"] for row in after.sql("SELECT id FROM changes ORDER BY id")]
    assert numbers == list(range(numbers[0], numbers[-1] + 1)), "a change was lost"
    assert tags_apart(after) == [] and sizes_apart(after) == []
    assert after.db.reader().execute("PRAGMA integrity_check").fetchall() == [("ok",)]
