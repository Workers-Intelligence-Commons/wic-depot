import sys
from pathlib import Path

import apsw
import pytest

from depot import About, Depot, NewText, backup, restore, upgrade
from depot.backup import check
from depot.database import ASIDE, FULL_COPY_NEXT, PENDING
from depot.errors import BackupRefused, DepotExists, OtherFormat
from depot.filters import Filter
from depot.schema import KEYS
from cutting import cut
from operations import backed_up, restored

READ = "SELECT id, revision, text, decisions FROM texts ORDER BY id"


def plain(text):
    return NewText(text=text, licenses=("CC0-1.0",))


def table_rows(path) -> dict[str, list[tuple]]:
    """Every row of every table of the file, in the order of the table's key: what a depot holds, its internal
    row numbers aside."""
    con = apsw.Connection(f"file:{Path(path).as_posix()}?mode=ro", flags=apsw.SQLITE_OPEN_READONLY | apsw.SQLITE_OPEN_URI)
    try:
        return {table: con.execute(f"SELECT * FROM {table} ORDER BY {', '.join(keys)}").fetchall()
                for table, keys in KEYS.items()}
    finally:
        con.close()


def test_a_restore_holds_every_row_the_depot_held_after_a_full_copy_and_its_changes(make_depot, me, tmp_path,
                                                                                        dock):
    depot = make_depot()
    texts = depot.add([plain("one"), plain("two")], me)
    first = backup(depot, dock)
    depot.decide("admitted", texts, me)
    depot.retag(texts, ["all"], [], me)
    depot.edit_credits(texts[0], {"title": "One"}, me)
    second = backup(depot, dock)

    restored = restore(dock, str(tmp_path / "restored.sqlite"))

    assert first["full"] is not None and second["full"] is None and len(second["changes"]) == 3
    assert table_rows(restored.address) == table_rows(depot.address)
    assert list(depot.db.waiting.glob("*.changeset")) == []


def test_a_restore_holds_the_taggings_of_tags_given_and_taken_after_the_full_copy(make_depot, me, tmp_path, dock):
    depot = make_depot()
    texts = depot.add([NewText(text="one", licenses=("CC0-1.0",), tags=("a",)), plain("two")], me)
    backup(depot, dock)
    depot.retag(texts, ["b"], ["a"], me)
    depot.edit_credits_many([{"id": texts[1], "tags": ["c"]}], me)  # b, given by the retag, taken back
    at = depot.change()
    depot.retag(texts, ["d"], [], me)
    backup(depot, dock)

    restored = restore(dock, str(tmp_path / "restored.sqlite"))
    then = restore(dock, str(tmp_path / "then.sqlite"), at=str(at))

    assert table_rows(restored.address)["taggings"] == table_rows(depot.address)["taggings"]
    assert [restored.show(one)["text"]["tags"] for one in texts] == [["b", "d"], ["c", "d"]]
    assert [then.show(one)["text"]["tags"] for one in texts] == [["b"], ["c"]]
    assert then.search(Filter(tags=("d",)))["rows"] == []


def test_a_restore_holds_the_title_index_the_depot_held(make_depot, me, tmp_path, dock, title_index):
    # the index is an FTS5 table, whose own tables the change files carry like any other
    depot = make_depot()
    texts = depot.add([NewText(text=n, licenses=("CC0-1.0",), title=f"Old title {n}") for n in ("one", "two")], me)
    backup(depot, dock)
    depot.edit_credits_many([{"id": texts[0], "title": "New name"}, {"id": texts[1], "title": None}], me)
    depot.add([NewText(text="three", licenses=("CC0-1.0",), title="Another name")], me)
    backup(depot, dock)

    restored = restore(dock, str(tmp_path / "restored.sqlite"))

    assert title_index(restored) == title_index(depot) and title_index(restored)["unfound"] == []
    assert [one["id"] for one in restored.search(Filter(search="name"))["rows"]] == [texts[0], "depot-3"]
    assert restored.search(Filter(search="old"))["rows"] == []


def test_a_restore_at_a_change_number_holds_the_depot_as_it_was_then(make_depot, me, tmp_path, dock):
    depot = make_depot()
    texts = depot.add([plain("one")], me)
    backup(depot, dock)
    held = depot.sql(READ)
    then = depot.change()
    depot.decide("refused", texts, me)
    backup(depot, dock)

    restored = restore(dock, str(tmp_path / "then.sqlite"), at=str(then))

    assert restored.sql(READ) == held
    assert restored.change() == then


def test_a_restored_depot_backs_up_on_a_timeline_of_its_own(make_depot, me, tmp_path, dock):
    # the restored depot numbers its changes on from an earlier one, as its origin did: the restore never mixes them
    depot = make_depot()
    depot.add([plain("text 1")], me)
    early = depot.change()
    backup(depot, dock)
    depot.add([plain("text 2")], me)
    depot.add([plain("text 3")], me)
    backup(depot, dock)

    branch = restore(dock, str(tmp_path / "branch.sqlite"), at=str(early))
    branch.add([plain("only in the branch")], me)
    backup(branch, dock)
    latest = restore(dock, str(tmp_path / "latest.sqlite"))

    assert branch.change() < depot.change()
    assert table_rows(latest.address) == table_rows(branch.address)


OLD_CONVERSATION = '{"type": "object", "description": "the conversation kind of format 14, which takes no field of a harness"}'


def conversation_schema(path) -> str:
    con = apsw.Connection(f"file:{Path(path).as_posix()}?mode=ro", flags=apsw.SQLITE_OPEN_READONLY | apsw.SQLITE_OPEN_URI)
    try:
        return con.execute("SELECT schema FROM kinds WHERE id = 'conversation'").fetchall()[0][0]
    finally:
        con.close()


def test_the_step_to_format_15_is_a_change_the_backups_carry_and_restore(make_depot, me, tmp_path, dock, monkeypatch):
    # the step changes no layout, so a depot backed up onto the dock goes on with change files: its next backup
    # sends no full copy of a file that may weigh terabytes, and its backups still give the depot back as it is after
    # the step, at format 15 with the new conversation schema, and as it was before it, at format 14, for the wic-depot of
    # that format; run as the wic-depot of format 15 runs it, the step to format 16 after it changing the layout
    for module in ("depot.upgrade", "depot.depot", "depot.backup"):
        monkeypatch.setattr(sys.modules[module], "FORMAT", 15)
    depot = make_depot()
    depot.add([plain("one")], me)
    with depot.db.bulk() as con:  # the depot as a depot of format 14 holds it: the conversation schema of format 14
        con.execute("UPDATE kinds SET schema = ? WHERE id = 'conversation'", (OLD_CONVERSATION,))
        con.execute("UPDATE about_revisions SET format = 14")
    assert backup(depot, dock)["full"] is not None
    depot.add([plain("two")], me)
    before, at_14, timeline = depot.change(), table_rows(depot.address), depot.db.timeline()
    depot.db.close()

    upgraded, start = upgrade.upgrade(depot.address, log=lambda line: None)

    assert start == 14 and upgraded.format() == 15 and not (upgraded.db.waiting / FULL_COPY_NEXT).exists()
    sent = backup(upgraded, dock)
    assert sent["full"] is None and sent["timeline"] == timeline
    assert [one["number"] for one in sent["changes"]] == [before, upgraded.change()]
    restored = restore(dock, str(tmp_path / "after.sqlite"))
    assert table_rows(restored.address) == table_rows(upgraded.address)
    assert restored.format() == 15 and conversation_schema(restored.address) == upgrade.CONVERSATION_15
    with pytest.raises(OtherFormat, match="restore it with the wic-depot of format 14"):
        restore(dock, str(tmp_path / "before.sqlite"), at=str(before))
    assert list(tmp_path.glob("before.sqlite*")) == []

    # the wic-depot of format 14 restores that moment: the same chain, its format and its opening those of format 14
    restoring = sys.modules["depot.backup"]
    monkeypatch.setattr(restoring, "FORMAT", 14)
    monkeypatch.setattr(restoring, "Depot", type("Format14", (), {"open": staticmethod(str)}))
    restore(dock, str(tmp_path / "before.sqlite"), at=str(before))
    assert table_rows(tmp_path / "before.sqlite") == at_14
    assert conversation_schema(tmp_path / "before.sqlite") == OLD_CONVERSATION


def test_a_restore_keeps_no_copy_of_a_passage_erased_after_the_full_copy(make_depot, me, tmp_path, dock):
    depot = make_depot()
    [text] = depot.add([plain("alpha secret beta " * 50)], me)
    backup(depot, dock)
    depot.decide_erasure(depot.ask_erasure("asked", [(text, 6, 12)], me), "admitted", me)
    backup(depot, dock)

    restored = restore(dock, str(tmp_path / "restored.sqlite"))
    restored.db.close()

    assert table_rows(restored.address) == table_rows(depot.address)
    assert b"secret" not in Path(restored.address).read_bytes()


def test_a_restore_without_a_change_of_the_chain_is_refused_and_writes_nothing(make_depot, me, tmp_path, dock,
                                                                              monkeypatch):
    depot = make_depot()
    depot.add([plain("one")], me)
    backup(depot, dock)
    depot.add([plain("two")], me)
    lost = depot.change()
    depot.add([plain("three")], me)
    [missing] = [path for path in depot.db.waiting_files() if path.name.startswith(f"{lost:012d}-")]
    missing.unlink()
    monkeypatch.setattr(sys.modules["depot.backup"], "_reach", lambda *_: True)  # a version that did not look
    backup(depot, dock)

    with pytest.raises(BackupRefused):
        restore(dock, str(tmp_path / "restored.sqlite"))
    assert not (tmp_path / "restored.sqlite").exists()

    monkeypatch.undo()
    assert backup(depot, dock)["full"] is not None  # the next backup sees what is missing, and sends the whole depot
    assert table_rows(restore(dock, str(tmp_path / "restored.sqlite")).address) == table_rows(depot.address)


def moved(path: Path, target: Path):
    """The depot's file alone given another name, as a person does with mv."""
    con = apsw.Connection(str(path))
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    con.close()
    path.rename(target)


def set_aside(depot: Depot) -> list[bytes]:
    return sorted(path.read_bytes() for path in (depot.db.waiting / ASIDE).rglob("*") if path.is_file())


@pytest.mark.parametrize("unsent", [0, 2])
@pytest.mark.parametrize("how", ["restored elsewhere then moved", "restored at its place", "an earlier moment moved",
                                 "a new depot at its place"])
def test_a_depot_put_where_a_lost_one_was_backs_up_its_own_changes_alone(make_depot, me, tmp_path, dock, how, unsent,
                                                                             capsys):
    lost = make_depot()
    path = Path(lost.address)
    lost.add([plain("sent")], me)
    backup(lost, dock)
    early = lost.change()
    lost.add([plain("sent later")], me)
    backup(lost, dock)
    for n in range(unsent):
        lost.add([plain(f"never sent {n}")], me)
    left = sorted(one.read_bytes() for one in lost.db.waiting_files())
    lost.db.close()
    for suffix in ("", "-wal", "-shm"):
        path.with_name(path.name + suffix).unlink(missing_ok=True)

    at = str(early) if "earlier" in how else None
    if how == "restored at its place":
        depot = restore(dock, str(path))
    elif how == "a new depot at its place":
        depot = Depot.new(str(path), About(lost.name(), "Ada", "ada@example.org"))
        depot.add_license("CC0-1.0", "Creative Commons Zero v1.0 Universal", "The CC0 text.")
    else:
        elsewhere = restore(dock, str(tmp_path / "elsewhere.sqlite"), at)
        elsewhere.db.close()
        moved(tmp_path / "elsewhere.sqlite", path)
        depot = Depot.open(str(path))
    for n in range(3):
        depot.add([plain(f"new {n}")], me)
        backup(depot, dock)
        assert table_rows(restore(dock, str(tmp_path / f"again{n}.sqlite")).address) == table_rows(depot.address), n
    assert not list(tmp_path.glob("*.restoring*"))
    assert set_aside(depot) == left  # every change nobody sent is still there
    assert bool(left) == ("are not of this depot" in capsys.readouterr().err)
    assert check(depot, dock) == depot.change()


def test_backups_that_do_not_give_the_depot_back_are_told_by_the_check(make_depot, me, tmp_path, dock):
    depot = make_depot()
    [text] = depot.add([plain("one")], me)
    assert check(depot, dock) == depot.change()
    con = apsw.Connection(depot.address)
    con.execute("UPDATE texts_revisions SET title = 'written by another program'")  # no change file says it
    con.close()
    with pytest.raises(BackupRefused, match="texts_revisions differ"):
        check(depot, dock)
    backup(depot, dock, full=True)
    assert check(depot, dock) == depot.change()
    assert [one.name for one in Path(depot.address).parent.glob(".*check*")] == []


def test_a_timeline_two_depots_wrote_before_backups_were_checked_is_refused(make_depot, me, tmp_path, dock,
                                                                               monkeypatch):
    lost = make_depot()
    path = Path(lost.address)
    lost.add([plain("sent")], me)
    backup(lost, dock)
    elsewhere = restore(dock, str(tmp_path / "elsewhere.sqlite"))
    lost.add([plain("old")], me)
    backup(lost, dock)
    elsewhere.db.close()
    lost.db.close()
    moved(path, tmp_path / "lost.sqlite")
    moved(tmp_path / "elsewhere.sqlite", path)
    depot = Depot.open(str(path))
    module = sys.modules["depot.backup"]
    monkeypatch.setattr(module, "_of", lambda *_: True)
    monkeypatch.setattr(module, "_reach", lambda *_: True)
    for n in range(2):
        depot.add([plain(f"new {n}")], me)
    backup(depot, dock)
    with pytest.raises(BackupRefused, match="of two depots"):
        restore(dock, str(tmp_path / "mixed.sqlite"))
    monkeypatch.undo()
    backup(depot, dock)  # the next backup starts again
    assert table_rows(restore(dock, str(tmp_path / "whole.sqlite")).address) == table_rows(depot.address)


def test_a_restore_never_overwrites_a_file(make_depot, me, tmp_path, dock):
    depot = make_depot()
    depot.add([plain("one")], me)
    backup(depot, dock)
    taken = tmp_path / "taken.sqlite"
    taken.write_text("mine", encoding="utf-8")

    with pytest.raises(DepotExists):
        restore(dock, str(taken))
    assert taken.read_text(encoding="utf-8") == "mine"


def test_a_pending_change_file_stays_when_its_change_is_in_the_depot_and_goes_otherwise(make_depot, me):
    # a crash between writing the change file and the commit, or between the commit and the rename
    depot = make_depot()
    depot.add([plain("one")], me)
    [held] = [path for path in depot.db.waiting_files() if path.name.startswith(f"{depot.change():012d}-")]
    kept = held.rename(held.with_name(held.name.removesuffix(".changeset") + PENDING))
    never = depot.db.waiting / f"{depot.change() + 1:012d}-{depot.change():012d}-20260101T000000.000000Z{PENDING}"
    never.write_bytes(b"never committed")

    again = Depot.open(depot.address)

    assert held.exists() and not kept.exists() and not never.exists()
    assert again.change() == depot.change()


def test_a_depot_backed_up_by_nothing_records_no_change_file_until_its_next_backup_sends_a_full_copy(
        make_depot, me, tmp_path, dock):
    depot = make_depot()
    texts = depot.add([plain("one")], me)
    assert depot.db.waiting_files()
    depot.db.backup_off()
    assert depot.db.waiting_files() == []  # no backup will send them
    depot.decide("admitted", texts, me)
    depot.add([plain("two")], me)
    assert depot.db.waiting_files() == []

    record = backup(depot, dock)
    assert record["full"] is not None and record["full"]["change"] == depot.change()
    assert depot.db.recording()
    depot.add([plain("three")], me)
    assert len(depot.db.waiting_files()) == 1
    backup(depot, dock)
    restored = restore(dock, str(tmp_path / "restored.sqlite"))
    assert table_rows(restored.db.path) == table_rows(depot.db.path)


def steps_of(count: int) -> list[int]:
    """Five steps: one on the way, and the last ones, where the record is written and the files go."""
    return [count // 2, *range(count - 3, count + 1)]


@pytest.mark.skipif(sys.platform == "win32", reason="it kills a process with a POSIX signal")
@pytest.mark.parametrize("points", [
    steps_of, pytest.param(lambda count: range(1, count + 1), marks=pytest.mark.long)], ids=["some", "every"])
def test_a_backup_killed_at_any_step_loses_no_change(make_depot, me, tmp_path, dock, points):
    depot = make_depot()
    [one] = depot.add([plain("one")], me)
    backup(depot, dock)

    def written(n: int):
        depot.retag([one], [f"tag{n}"], [], me)
        depot.add([plain(f"text {n}")], me)
    written(0)
    count = 1_000_000 - cut(depot.address, backed_up, 1_000_000)
    for at in points(count):
        written(at)
        cut(depot.address, backed_up, at)  # killed, or done just before that step
        copy = str(tmp_path / f"after{at}.sqlite")
        backup(depot, dock)
        assert table_rows(restore(dock, copy).address) == table_rows(depot.address), at
        assert list(depot.db.waiting.glob("*.changeset")) == []


@pytest.mark.skipif(sys.platform == "win32", reason="it kills a process with a POSIX signal")
@pytest.mark.parametrize("some", [True, pytest.param(False, marks=pytest.mark.long)])
def test_a_restore_killed_at_any_step_leaves_a_whole_depot_or_none(make_depot, me, tmp_path, dock, some):
    depot = make_depot()
    [one] = depot.add([plain("one")], me)
    backup(depot, dock)
    depot.retag([one], ["en"], [], me)
    backup(depot, dock)
    count = 1_000_000 - cut(str(tmp_path / "whole.sqlite"), restored, 1_000_000, opened=False)
    for at in [count // 3, *range(count - 3, count + 1)] if some else range(1, count + 1, 4):
        to = tmp_path / f"to{at}.sqlite"
        cut(str(to), restored, at, opened=False)
        found = Depot.open(str(to)) if to.exists() else restore(dock, str(to))
        assert table_rows(found.address) == table_rows(depot.address), at
        found.retag([one], ["fr"], [], me)
        again = backup(found, dock)  # on a timeline of its own, a full copy first
        assert again["full"] is not None, at
        assert table_rows(restore(dock, str(tmp_path / f"again{at}.sqlite")).address) == table_rows(found.address)
        # the next restore reads the first depot's timeline: its next backup makes it the latest again
        depot.add([plain(f"after {at}")], me)
        backup(depot, dock)
