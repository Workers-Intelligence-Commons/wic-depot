"""The depot's backups, on the dock (depot_app.dock), under
backups/<the depot's name>/.

Every change of the depot leaves a change file in the folder next to its
file (depot.database): the rows it changed, as a session of SQLite
records them. `depot backup` (backup) sends each change file waiting
there onto the dock, under changes/, and deletes it from the folder once
the dock holds it; its first run for the file's timeline
(depot.database: a new depot, a clone, an upgrade step that changes the
layout and a restore each start one), and a run asked for one (`--full`),
also send a full copy of
the file, under full/, made with SQLite's backup into a temporary file
beside the depot's file while the depot goes on being written. Each run
then writes its record under runs/: its timeline, the full copy and the
change files it sent, each with its change number, the number of the
change before it, and the time it was made. How often it runs is not the
app's business: a timer of the machine runs it. The dock compresses what
it holds, and the app never removes a backup.

`depot restore TO --at MOMENT` (restore) makes a new depot file at TO
from the backups of one timeline: the latest one by default; for a change
number, the latest one that reaches it; for a UTC time, the one that made
the latest change or full copy at or before it. From that timeline it takes
the last full copy at or before MOMENT, then every change file after it, in
order, up to MOMENT (the latest change sent, by default), each change
following the one before it. A change that does not apply exactly (a
conflict, a missing link) stops the restore, which leaves nothing at TO;
so does a depot whose format at that moment is not the code's. A
timeline keeps one layout, since every upgrade step that changes the
layout starts a new one, but it may hold a step that changes none, such as
the step to format 15 (depot.upgrade), recorded as a change: its full
copies and the depot at a moment after that change may then be of two
formats, and the format that counts is the moment's;
the file is written as `<TO>.restoring`, with the depot's own writer
settings (a deleted row's bytes overwritten), and renamed once whole. The
restored depot starts a timeline of its own, and its next backup sends a
full copy.

A person may put a depot's file where another one was, whose waiting folder
is still there with its timeline. So each run first checks what it is about
to say done: that every change file and full copy the timeline sent is of
this depot (_of), else it starts another timeline, and that the last full
copy with the change files after it, sent and waiting, reaches the depot's
last change (_reach), else it sends a full copy. A run that ends can then be
restored to the depot's content. A restore refuses a timeline in which two
depots sent a change of the same number, as the versions before did not
check it. `depot backup --check` (check) restores the backups beside the
depot and compares every row.

`depot backup --off` (depot.database: Database.backup_off) marks a
depot that nothing backs up: its writes record no change file and its
waiting change files are deleted. Its next backup turns the recording back
on before anything else, then sends a full copy.

A change file holds the rows its change removed as they were, so an
erased passage stays in the waiting folder until the next backup sends it,
and in the backups for good.

The depot knows nothing of the dock: backup and restore take `dock`, the
place the backups go, which answers put_from(key, path) (giving the
reference {key, sha256} of what it stored), put_json(key, record) (the
record as stored), get_json(key), folders(prefix) (the folders right under a key prefix) and
fetch_into(reference, path) (a stored file into a local file, checked).
The depot's command gives one over HTTP (depot_app.dock.Dock).
"""

import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import apsw

from .database import FULL_COPY_NEXT, WAITING, WRITER, Database, now, parse_waiting
from .depot import Depot, format_of, location
from .errors import BackupRefused, DepotExists, NotFound, OtherFormat
from .lines import WARNING, say
from .schema import FORMAT, KEYS

FOLDER = "backups"
RESTORING = ".restoring"
READ = 1 << 20  # bytes of a change file read at a time while it applies


def backup(depot: Depot, dock, full: bool = False) -> dict:
    """Send the depot's waiting change files, and a full copy when one is
    due, onto the dock: the run's record (the module's docstring)."""
    name = depot.name()
    base = f"{FOLDER}/{name}"
    db = depot.db
    if not db.recording():
        db.backup_on()  # before the full copy, so every change after the copy has its change file
        full = True
    timeline = db.timeline()
    waiting, held = db.standing()
    sent = [one for one in _records(dock, name) if one["timeline"] == timeline]
    if sent and not _of(sent, held):
        db.mark_full_copy()
        timeline = db.timeline()
        say(f"what the dock holds of the timeline of {db.path} is not all of this depot: this backup starts another "
            "timeline, with a full copy", WARNING)
    marker = db.waiting / FULL_COPY_NEXT
    full = full or marker.exists() or not sent or not _reach(sent, waiting, max(held))
    made_at = now()
    stamp = _stamp(made_at)
    record = {"depot": name, "timeline": timeline, "made_at": made_at, "full": None, "changes": []}
    if full:
        with tempfile.TemporaryDirectory(prefix=f".{db.path.name}.backup-", dir=db.path.parent) as folder:
            copy = Path(folder) / "depot.sqlite"
            change, at = db.copy_to(copy)
            stored = dock.put_from(f"{base}/full/{change:012d}-{stamp}.sqlite", copy)
            record["full"] = {"key": stored["key"], "sha256": stored["sha256"], "change": change, "made_at": made_at,
                              "at": at}
    for path in waiting:
        number, previous, at = parse_waiting(path.name)
        stored = dock.put_from(f"{base}/changes/{path.name}", path)
        record["changes"].append({"key": stored["key"], "sha256": stored["sha256"], "number": number, "previous": previous,
                                  "made_at": at.isoformat()})
    record = dock.put_json(f"{base}/runs/{stamp}/record.json", record)
    for path in waiting:
        path.unlink()
    if full:
        marker.unlink(missing_ok=True)
    return record


def _of(sent: list[dict], held: dict[int, str]) -> bool:
    """Whether everything the runs of a timeline sent is of the depot whose
    changes are held ({number: time}): each change file by its number and its
    time, each full copy by those of its last change. A copy sent before
    records said that time is known by the change file of the same number, or
    by the one that followed it."""
    changes = {one["number"]: one for record in sent for one in record["changes"]}
    if any(one["number"] not in held or _time(held[one["number"]]) != _time(one["made_at"])
           for record in sent for one in record["changes"]):
        return False
    after = {one["previous"] for one in changes.values()}
    return all(held.get(full["change"]) == full["at"] if full.get("at") else full["change"] in after | set(changes)
               for full in (record["full"] for record in sent) if full is not None)


def _reach(sent: list[dict], waiting: list[Path], last: int) -> bool:
    """Whether the last full copy of a timeline, then the change files sent and waiting, each following the one
    before it, give the change last."""
    current = max((record["full"]["change"] for record in sent if record["full"] is not None), default=None)
    if current is None:
        return False
    follow = {one["number"]: one["previous"] for record in sent for one in record["changes"]}
    follow |= {number: previous for number, previous, _ in (parse_waiting(path.name) for path in waiting)}
    for number in sorted(one for one in follow if one > current):
        if follow[number] != current:
            return False
        current = number
    return current == last


def check(depot: Depot, dock) -> int:
    """Whether the dock's backups give this depot back: a backup, then a
    restore beside the depot's file of a moment the depot was copied at, and
    every row of the two compared. The change number compared; BackupRefused
    when they differ. It takes the room of the depot's file twice."""
    backup(depot, dock)
    with tempfile.TemporaryDirectory(prefix=f".{depot.db.path.name}.check-", dir=depot.db.path.parent) as folder:
        copy = Path(folder) / "copy.sqlite"
        change, _ = depot.db.copy_to(copy)
        backup(depot, dock)
        found = restore(dock, str(Path(folder) / "restored.sqlite"), str(change), depot.name())
        con = found.db.connect()
        try:
            con.execute("ATTACH ? AS copy", (str(copy),))
            apart = [table for table in KEYS if _differ(con, table)]
        finally:
            con.close()
            found.db.close()
    if apart:
        raise BackupRefused(f"the backups of {depot.name()} at its change {change} do not give the depot back: "
                            f"{', '.join(apart)} differ; run `depot backup --full`, then check again")
    return change


def _differ(con: apsw.Connection, table: str) -> bool:
    """Whether the table is not the same, row for row, in the connection's file and in the one attached as copy."""
    columns = [f'"{name}"' for (name,) in con.execute("SELECT name FROM pragma_table_info(?)", (table,)).fetchall()]
    [(ours, theirs)] = con.execute(
        f"SELECT (SELECT count(*) FROM main.{table}), (SELECT count(*) FROM copy.{table})").fetchall()
    return ours != theirs or bool(con.execute(
        f"SELECT 1 FROM main.{table} a LEFT JOIN copy.{table} b "
        f"ON {' AND '.join(f'a.{key} = b.{key}' for key in KEYS[table])} "
        f"WHERE {' OR '.join(f'a.{one} IS NOT b.{one}' for one in columns)} LIMIT 1").fetchall())


def restore(dock, to: str, at: str | None = None, name: str | None = None) -> Depot:
    """A new depot at `to` made from the backups of the depot called name
    (the only one the dock holds backups of, by default) as of at: a
    change number, a UTC time (ISO 8601), or None for the latest change
    sent. DepotExists when `to` holds a file; NotFound without backups of
    that name; BackupRefused when no full copy is at or before the moment,
    a change is missing from the chain, or a change does not apply."""
    target = location(to)
    if target.exists():
        raise DepotExists(f"{target} already exists: a restore writes a new file")
    name = name or _only_name(dock)
    records = _records(dock, name)
    if not records:
        raise NotFound(f"the dock holds no backup of a depot called {name}")
    number, moment = _moment(at)
    records = _timeline(records, number, moment)
    fulls = [one["full"] for one in records if one["full"] is not None]
    changes, twice = {}, set()
    for one in records:
        for change in one["changes"]:
            if changes.setdefault(change["number"], change)["made_at"] != change["made_at"]:
                twice.add(change["number"])

    def before(one, key="change"):
        return one[key] <= number if number is not None else (moment is None or _time(one["made_at"]) <= moment)
    chosen = max((one for one in fulls if before(one)), key=lambda one: (one["change"], one["made_at"]), default=None)
    if chosen is None:
        raise BackupRefused(f"the backups of {name} hold no full copy at or before {at}")
    chain, current = [], chosen["change"]
    for found in sorted(changes):
        change = changes[found]
        if found <= current:
            continue
        if not before(change, "number"):
            break
        if found in twice:
            raise BackupRefused(f"the backups of {name} hold two changes {found}, of two depots that sent theirs as "
                                f"one: nothing past the change {current} can be told apart, so nothing is restored")
        if change["previous"] != current:
            raise BackupRefused(f"the backups of {name} lack the change after {current} (the next one sent is "
                                f"{found}, which follows {change['previous']}): nothing is restored")
        chain.append(change)
        current = found
    if number is not None and current != number:
        raise BackupRefused(f"the backups of {name} reach the change {current}, not {number}: nothing is restored")
    working = target.with_name(target.name + RESTORING)
    copies = target.with_name(target.name + RESTORING + "-copies")
    _remove(working, copies)
    shutil.rmtree(working.with_name(working.name + WAITING), ignore_errors=True)
    try:
        copies.mkdir(parents=True)
        dock.fetch_into(chosen, working)
        con = apsw.Connection(str(working))
        try:
            for pragma in WRITER:
                con.execute(f"PRAGMA {pragma}").fetchall()
            for change in chain:
                local = copies / f"{change['number']}"
                dock.fetch_into(change, local)
                with open(local, "rb") as file, con:
                    apsw.Changeset.apply(file.read, con, conflict=_conflict)
                local.unlink()
            con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
        except apsw.Error as error:
            raise BackupRefused(f"a change of the backups of {name} does not apply: {error}") from None
        finally:
            con.close()
        found_format = format_of(str(working))
        if found_format != FORMAT:
            raise OtherFormat(f"the backups of {name} give a depot of format {found_format} at that moment, and this "
                              f"depot restores format {FORMAT}: restore it with the wic-depot of format {found_format}")
    except BaseException:
        _remove(working, copies)
        raise
    shutil.rmtree(copies, ignore_errors=True)
    made = Database(working)
    made.checkpoint()  # a connection that writes, so the files format_of left beside this one go with its end
    made.mark_full_copy()
    made.rename(target)
    return Depot.open(str(target))


def _remove(working: Path, copies: Path):
    """Remove what a restore cut short left: its file, the file's WAL, which
    SQLite would otherwise replay onto the next attempt's file, and its
    copies of the dock's files."""
    for suffix in ("", "-wal", "-shm", "-journal"):
        working.with_name(working.name + suffix).unlink(missing_ok=True)
    shutil.rmtree(copies, ignore_errors=True)


def _timeline(records: list[dict], number: int | None, moment: datetime | None) -> list[dict]:
    """The records of the timeline a restore reads (the module's docstring), in order."""
    order = []
    for one in records:  # the timelines in the order of their latest run
        if one["timeline"] in order:
            order.remove(one["timeline"])
        order.append(one["timeline"])
    if number is not None:
        for timeline in reversed(order):
            held = [one for one in records if one["timeline"] == timeline]
            if any(one["full"] is not None and one["full"]["change"] == number for one in held) or any(
                    change["number"] == number for one in held for change in one["changes"]):
                return held
        raise BackupRefused(f"no timeline of the backups holds the change {number}: nothing is restored")
    chosen = order[-1]
    if moment is not None:
        made = [(_time(item["made_at"]), one["timeline"]) for one in records
                for item in ([one["full"]] if one["full"] is not None else []) + one["changes"]
                if _time(item["made_at"]) <= moment]
        if made:
            chosen = max(made)[1]
    return [one for one in records if one["timeline"] == chosen]


def _conflict(kind, change):
    raise BackupRefused(f"a change of the backups does not apply exactly ({_KINDS.get(kind, kind)} on {change.op} "
                        f"of {change.name})")


_KINDS = {apsw.SQLITE_CHANGESET_DATA: "a row that differs", apsw.SQLITE_CHANGESET_NOTFOUND: "a row missing",
          apsw.SQLITE_CHANGESET_CONFLICT: "a row there already", apsw.SQLITE_CHANGESET_CONSTRAINT: "a constraint",
          apsw.SQLITE_CHANGESET_FOREIGN_KEY: "a foreign key"}


def _records(dock, name: str) -> list[dict]:
    """The record of every backup run of the depot called name, in order."""
    found = []
    for run in dock.folders(f"{FOLDER}/{name}/runs/"):
        if (record := dock.get_json(f"{FOLDER}/{name}/runs/{run}/record.json")) is not None:
            found.append(record)
    return sorted(found, key=lambda one: one["made_at"])


def _only_name(dock) -> str:
    names = dock.folders(f"{FOLDER}/")
    if len(names) != 1:
        raise BackupRefused(f"the dock holds backups of {len(names)} depots ({', '.join(sorted(names)) or 'none'}): "
                            "name the one to restore")
    return names[0]


def _moment(at: str | None) -> tuple[int | None, datetime | None]:
    """(a change number, a time) from what --at says: one of them, or neither for the latest."""
    if at is None:
        return None, None
    if at.isdigit():
        return int(at), None
    try:
        found = datetime.fromisoformat(at)
    except ValueError:
        raise BackupRefused(f"--at takes a change number or a UTC time (ISO 8601), not {at!r}") from None
    return None, found if found.tzinfo else found.replace(tzinfo=UTC)


def _time(text: str) -> datetime:
    return datetime.fromisoformat(text)


def _stamp(made_at: str) -> str:
    return datetime.fromisoformat(made_at).strftime("%Y%m%dT%H%M%S.%fZ")

