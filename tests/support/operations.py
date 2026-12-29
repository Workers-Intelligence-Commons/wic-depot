"""Operations the tests queue as jobs. A job's process imports its
operation by name, from this folder, which conftest.py puts on the path."""

import os
import sys
import time
from pathlib import Path

from depot import Declaration, NewText

ME = Declaration("Ada Lovelace", "ada@example.org", True)


def slow_once(depot, marker: str, *, progress, job):
    """A job that runs for a minute the first time and answers at once the next: how many times it started."""
    path = Path(marker)
    starts = int(path.read_text()) + 1 if path.exists() else 1
    path.write_text(str(starts))
    if starts == 1:
        time.sleep(60)
    return {"starts": starts}


def endless(depot, marker: str, stage: str | None = None, *, progress):
    """A write past the choice of its texts, or at that stage, that never ends; the file marker says it began."""
    if stage is not None:
        progress(stage)
    Path(marker).touch()
    while True:
        time.sleep(1)


def from_a_worker(depot, *, progress, job):
    """A job that starts a worker process of its own: the worker's exit code."""
    import multiprocessing
    worker = multiprocessing.get_context("spawn").Process(target=time.sleep, args=(0,))
    worker.start()
    worker.join()
    return {"exit": worker.exitcode}


def answered(depot, *, progress):
    """A write that ends at once."""
    return {"done": True}


def written_once(depot, text: str, *, progress) -> dict:
    """A write job: the text admitted."""
    decision, texts, _ = depot.decide("admitted", f"id = '{text}'", ME)
    return {"texts": texts}


def breathing(depot, path: str, *, progress):
    """A write that leaves a line in the file at path each time it runs."""
    with open(path, "a") as file:
        file.write("ran\n")
    return {}


def decided(depot):
    """Every text admitted."""
    depot.decide("admitted", "true", ME)


def erased(depot):
    """A passage of the first text asked to be erased, then erased."""
    first = depot.rows("SELECT min(id) AS id FROM texts")[0]["id"]
    depot.decide_erasure(depot.ask_erasure("asked", [(first, 0, 3)], ME), "admitted", ME)


def snapped(depot):
    """A snapshot."""
    depot.create_snapshot()


def tagged(depot):
    """A tag given to every text."""
    depot.retag("true", ["en"], [], ME)


def added(depot):
    """Three texts added."""
    depot.add([NewText(text=f"new {n}", licenses=("CC0-1.0",)) for n in range(3)], ME)


def backed_up(depot):
    """The depot backed up onto the dock DOCK names."""
    from depot import backup
    from depot_app.dock import Dock

    class Told(Dock):
        """The dock, whose calls are steps where a test may cut the operation (cutting)."""

        def put_from(self, *asked):
            sys.audit("dock")
            answer = super().put_from(*asked)
            sys.audit("dock")
            return answer

        def put_json(self, *asked):
            sys.audit("dock")
            answer = super().put_json(*asked)
            sys.audit("dock")
            return answer
    backup(depot, Told(os.environ["DOCK"], os.environ["DOCK_TOKEN"]))


def made(address: str):
    """A new depot."""
    from depot import About, Depot
    Depot.new(address, About("made", "Ada Lovelace", "ada@example.org"))


def restored(address: str):
    """The backups of the dock DOCK names restored into a new file."""
    from depot import restore
    from depot_app.dock import Dock
    restore(Dock(os.environ["DOCK"], os.environ["DOCK_TOKEN"]), address)
