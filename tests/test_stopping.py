"""How the service ends: at a signal, at a kill, and what it leaves for the
next one. Nothing it started outlives it."""

import json
import multiprocessing
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from depot import Depot, NewText
from depot_app.jobs import Jobs, _lock, _unlock, _work, connected, work_folder
from cutting import cut
from operations import ME, added, answered, breathing, decided, erased, made, snapped, tagged
from running import FOREVER, PERSON, alive, children, running, until

from .conftest import sizes_apart, tags_apart

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="it reads the processes in /proc and sends signals")
ENDLESS = {"filter": {"where": f"({FOREVER}) > 0"}}


def busy(service) -> list[int]:
    """The service with each kind of helper at work: every process under it."""
    def quietly(*asked):
        try:
            service.json(*asked)
        except OSError:  # the service ended under it
            pass
    status, job = service.json("POST", "/api/decisions", {"status": "admitted", "selection": ENDLESS,
                                                          "declaration": PERSON})
    assert status == 202, job
    for body in ({"query": FOREVER}, {"query": FOREVER}):
        threading.Thread(target=quietly, args=("POST", "/api/sql", body), daemon=True).start()
    assert service.ask("GET", "/v1/about")[0] == 200  # a worker of the other services' routes
    # five workers, the job and the reader of its condition, two readers, and Python's own helper of spawned processes
    return until(lambda: len(found := children(service.process.pid)) >= 9 and found)


@pytest.fixture
def service(make_depot, tmp_path):
    depot = make_depot("stopped")
    depot.add([NewText(text="a fox", licenses=("CC0-1.0",))], ME)
    with running(tmp_path, depot.address) as found:
        found.depot = depot
        yield found


@pytest.mark.parametrize("sent", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_ends_the_service_and_every_helper_at_work(service, sent):
    helpers = busy(service)
    assert service.stop(sent) == 0, service.log.read_text()
    until(lambda: not any(map(alive, helpers)), 5)
    with pytest.raises(OSError):
        socket.create_connection(("127.0.0.1", service.port), timeout=2)
    assert "Traceback" not in service.log.read_text()


@pytest.mark.skipif(sys.platform != "linux", reason="it reads the signals a process ignores in /proc")
def test_ctrl_c_which_a_terminal_sends_to_every_process_is_answered_by_the_service_alone(service):
    helpers = [one for one in busy(service) if b"resource_tracker" not in Path(f"/proc/{one}/cmdline").read_bytes()]

    def started(one: int) -> bool:  # Python has read the process's code, which ignores Ctrl+C first
        [ignored] = [line for line in Path(f"/proc/{one}/status").read_text().splitlines() if line.startswith("SigIgn")]
        return bool(int(ignored.split()[1], 16) >> signal.SIGINT - 1 & 1)
    until(lambda: all(map(started, helpers)), 20)
    for one in helpers:
        os.kill(one, signal.SIGINT)
    assert service.ask("GET", "/v1/about")[0] == 200
    assert all(map(alive, helpers))
    assert service.stop(signal.SIGINT) == 0
    assert "Traceback" not in service.log.read_text()


def test_signals_that_insist_do_not_cut_the_stop_short(service):
    helpers = busy(service)
    for _ in range(20):
        service.process.send_signal(signal.SIGTERM)
        service.process.send_signal(signal.SIGINT)
    assert service.process.wait(30) == 0
    until(lambda: not any(map(alive, helpers)), 5)


def test_a_signal_before_the_service_answers_ends_it_too(make_depot, tmp_path):
    script = tmp_path / "early.py"
    script.write_text("import sys, time\nfrom depot_app import main\nfrom depot_app.web import ui\n"
                      "def slow():\n    print('building', flush=True)\n    time.sleep(60)\n"
                      "ui.built = slow\nif __name__ == '__main__':\n    sys.exit(main(['serve', '--port', '0']))\n")
    process = subprocess.Popen([sys.executable, str(script)], cwd=tmp_path, stdout=subprocess.PIPE, text=True,
                               env={**os.environ, "DEPOT": make_depot("early").address})
    assert process.stdout.readline() == "building\n"
    process.terminate()
    assert process.wait(10) == 0


def test_a_kill_of_the_service_ends_every_helper_at_work(service):
    helpers = busy(service)
    service.process.kill()
    service.process.wait()
    until(lambda: not any(map(alive, helpers)), 5)


def test_a_kill_of_a_job_s_process_ends_the_reader_of_its_condition(service):
    before = set(children(service.process.pid))
    _, job = service.json("POST", "/api/decisions", {"status": "admitted", "selection": ENDLESS, "declaration": PERSON})
    until(lambda: len(set(children(service.process.pid)) - before) >= 2)
    ours = set(children(service.process.pid)) - before
    worker = next(pid for pid in ours if children(pid))
    os.kill(worker, signal.SIGKILL)
    until(lambda: not any(alive(pid) for pid in ours if pid != worker and pid in children(worker)), 5)
    ended = until(lambda: (one := service.json("GET", f"/api/jobs/{job['id']}")[1])["state"] == "failed" and one)
    assert ended["problem"]
    service.add("another text")  # nothing holds the depot


def test_a_write_cut_by_a_kill_is_carried_out_once_by_the_next_service(make_depot, tmp_path):
    depot = make_depot("again")
    depot.add([NewText(text=f"text {n}", licenses=("CC0-1.0",)) for n in range(300)], ME)
    decisions = depot.rows("SELECT count(*) AS n FROM decisions")[0]["n"]
    more = ("import time\nfrom depot.depot import Depot\nreal = Depot.selected\n"
            "def slow(self, texts):\n    at, blocks = real(self, texts)\n    time.sleep(1.5)\n    return at, blocks\n"
            "Depot.selected = slow")
    body = {"status": "admitted", "selection": {"filter": {"where": "length(id) > 0"}}, "declaration": PERSON}
    with running(tmp_path, depot.address, more=more) as first:
        _, job = first.json("POST", "/api/decisions", body)
        assert job["state"] == "running"
        first.process.kill()
        first.process.wait()
    assert depot.rows("SELECT count(*) AS n FROM decisions")[0]["n"] == decisions
    with running(tmp_path, depot.address) as second:
        ended = until(lambda: (one := second.json("GET", f"/api/jobs/{job['id']}")[1])["state"] == "done" and one)
    assert ended["restarts"] == 1 and ended["answer"]["texts"] == 300
    assert depot.rows("SELECT count(*) AS n FROM decisions")[0]["n"] == decisions + 1


def test_a_job_whose_process_still_lives_is_not_run_beside_it(make_depot, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr("depot_app.jobs.ENDING", 0.2)
    depot = make_depot("beside")
    jobs = Jobs(depot.address)
    job = jobs.add("write", "a write", breathing, str(tmp_path / "beats"))["id"]
    with connected(jobs.path, write=True) as con:
        con.execute("UPDATE jobs SET state = 'running' WHERE id = ?", (job,))
    living = _lock(depot.address, job, 0)  # stands for the process of a web app that is gone, which still lives
    assert living is not None and _lock(depot.address, job, 0) is None
    jobs.start()
    try:
        other = jobs.add("write", "another", answered)["id"]
        assert jobs.wait(other, 30)["state"] == "done"
        assert jobs.state(job)["state"] == "running" and not (tmp_path / "beats").exists()
    finally:
        jobs.stop()
    _unlock(depot.address, job, living)
    again = Jobs(depot.address)
    again.start()  # the process is gone now
    try:
        assert again.wait(job, 30)["state"] == "done"
    finally:
        again.stop()
    assert list(work_folder(depot.address).glob("*.lock")) == []


@pytest.mark.long
def test_the_process_of_a_job_another_one_still_carries_leaves_it_alone(make_depot, tmp_path):
    """Two web apps on one depot, the second started while the first one's process began the job."""
    depot = make_depot("twice")
    jobs = Jobs(depot.address)
    job = jobs.add("write", "a write", breathing, str(tmp_path / "beats"))["id"]
    with connected(jobs.path, write=True) as con:
        con.execute("UPDATE jobs SET state = 'running' WHERE id = ?", (job,))
    living = _lock(depot.address, job, 0)
    late = multiprocessing.get_context("spawn").Process(
        target=_work, args=(str(jobs.path), depot.address, job, jobs.statuses, 60))
    late.start()
    late.join(60)
    assert late.exitcode == 0 and not (tmp_path / "beats").exists()
    _unlock(depot.address, job, living)


def state(depot) -> str:
    """What the depot holds, as anyone reads it, but the times."""
    return json.dumps([depot.rows(f"SELECT {columns} FROM {table} ORDER BY {order}") for columns, table, order in (
        ("id, revision, status, tags, text", "texts", "id"), ("id, status", "decisions", "id"),
        ("id, decisions, needles, erased", "erasures", "id"), ("id, texts, characters, digest", "snapshots", "id"),
        ("facet, name, texts, characters", "counts", "facet, name"))], default=str)


def cuts(make_depot, name: str, operation, points):
    """The operation killed at each of the points of its work leaves the depot as before it or as after it, whole,
    and it can be run again."""
    depot = make_depot(name)
    depot.add([NewText(text=f"text number {n}", licenses=("CC0-1.0",), tags=("fr",)) for n in range(5)], ME)
    depot.decide("admitted", "true", ME)
    before = state(depot)
    depot.db.close()
    folder = os.path.dirname(depot.address)

    def copy(to: str) -> str:
        for one in os.listdir(folder):
            if one.startswith(f"{name}.sqlite"):
                source, target = os.path.join(folder, one), os.path.join(folder, to + one.removeprefix(name))
                (shutil.copytree if os.path.isdir(source) else shutil.copy)(source, target)
        return os.path.join(folder, f"{to}.sqlite")
    whole = copy("whole")
    steps = 1_000_000 - cut(whole, operation, 1_000_000)
    after = state(type(depot).open(whole))
    seen = set()
    for at in points(steps):
        address = copy(f"cut{at}")
        assert cut(address, operation, at) is None
        found = type(depot).open(address)
        assert found.db.query("PRAGMA integrity_check") == [{"integrity_check": "ok"}]
        held = state(found)
        assert held in (before, after) or operation is erased, at  # an erasure is asked, then decided: two writes
        seen.add(held == before)
        assert sizes_apart(found) == [] and tags_apart(found) == []
        operation(found)  # nothing is left in its way
        found.db.close()
    return steps, seen


@pytest.mark.parametrize("operation", [decided, erased, snapped, tagged, added])
def test_a_write_killed_on_its_way_leaves_the_depot_whole(make_depot, operation):
    _, seen = cuts(make_depot, "cut", operation, lambda steps: sorted({max(1, steps * n // 6) for n in range(1, 7)}))
    assert True in seen


@pytest.mark.long
@pytest.mark.parametrize("operation", [decided, erased, snapped, tagged, added])
def test_a_write_killed_at_every_step_leaves_the_depot_whole(make_depot, operation):
    cuts(make_depot, "cut", operation, lambda steps: range(1, steps + 1))


@pytest.mark.parametrize("some", [True, pytest.param(False, marks=pytest.mark.long)])
def test_a_new_depot_killed_on_its_way_is_whole_or_can_be_made(tmp_path, some):
    count = 1_000_000 - cut(str(tmp_path / "whole.sqlite"), made, 1_000_000, opened=False)
    for at in [1, count // 2, *range(count - 6, count + 1)] if some else range(1, count + 1):
        path = tmp_path / f"at{at}.sqlite"
        assert cut(str(path), made, at, opened=False) is None
        if not path.exists():
            made(str(path))
        depot = Depot.open(str(path))
        assert depot.name() == "made" and depot.db.recording()
        depot.add_license("CC0-1.0", "Creative Commons Zero", "The CC0 text.")
        depot.add([NewText(text="a fox", licenses=("CC0-1.0",))], ME)
        assert len(list(depot.db.waiting.glob("*.changeset"))) == 2  # and the first backup sends a full copy
