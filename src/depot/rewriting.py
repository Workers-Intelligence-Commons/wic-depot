"""A change of the content of many plain texts (Depot.change_content_many),
made over temporary tables of its connection, so its cost in memory stays
that of one text whatever the number of texts it names. The lines are read
and checked, and the new content cut into parts, before the change's
transaction opens: under the write lock the depot only looks whether a text
moved meanwhile, and writes what is ready.

A change names each text on one JSON object: {"id": ID, "text": T, "was":
V}, T the text's new plain text and V, optional, the content version its
writer read: the line changes the text only while that is still its
current content version, so a line written from an earlier reading never
undoes a later change. Python reads the lines one at a time, checks the
shape of each, and writes it into the temporary table `content_changes`
(id, text, was); the rules across texts are then queries. The depot then
reads the lines back one at a time with each text's current content
(`current`), stores each new content version as `depot content` does,
and records each text it changes in the temporary table `rewritten` (id,
its content version before, the new one), which the new revisions read.

Only plain texts: an item's content keeps its kind's rules, and changes
one item at a time (Depot.change_content). One change names at most MOST
texts, as a change of credits does (depot.crediting): a larger change
is sent as several.
"""

import json
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from typing import NamedTuple

from .errors import NotFound, Refused
from .kinds import PLAIN

SHAPE = ('a change is {"id": ID, "text": T, "was": V}: T the new plain text, V the content version the line was '
         'written from, optional')
MOST = 350_000  # the texts one change names at most
BATCH = 1000  # the lines written into the temporary table at a time
READY = ("content_now", "rewritten", "ready_parts", "ready_lists")  # what the checks of a change fill
TABLES = ("content_changes", *READY, "rewritten_ids", "rewritten_group")


class Rewritten(NamedTuple):
    """What a change of the content of many texts did: each decision it
    recorded (its id, its reason, how many texts it is on), how many texts
    changed, how many were left out because their content is that already,
    how many because their content version is no longer the one their
    line's was names, and the first of those by id."""
    decisions: list[tuple[str, str, int]]
    changed: int
    unchanged: int
    stale: int
    stale_ids: list[str]


def open_changes(con, changes: str | Path | Iterable[dict]):
    """The temporary table content_changes, filled from changes: a
    JSON-lines file (blank lines skipped) or the lines as objects (a web
    request's). Refused for a file that cannot be read or is not JSON
    lines, for a change of another shape (_checked), or for more than MOST
    lines."""
    con.execute("CREATE TEMP TABLE content_changes (id TEXT NOT NULL, text TEXT NOT NULL, was INTEGER)")
    batch, count = [], 0
    for one in _lines(changes):
        count += 1
        if count > MOST:
            raise Refused(f"a change of content names at most {MOST:,} texts: split the lines into several "
                          "changes")
        batch.append(_checked(one))
        if len(batch) == BATCH:
            con.executemany("INSERT INTO temp.content_changes VALUES (?, ?, ?)", batch)
            batch = []
    if batch:
        con.executemany("INSERT INTO temp.content_changes VALUES (?, ?, ?)", batch)
    con.execute("CREATE INDEX temp.content_changes_id ON content_changes (id)")


def versions(con) -> list[tuple]:
    """The current and the last content version now of each text the lines name."""
    return con.execute("SELECT c.id, t.content_version, (SELECT max(v.version) FROM content_lists v WHERE v.id = c.id) "
                       "FROM temp.content_changes c CROSS JOIN texts_revisions t ON t.id = c.id AND t.latest").fetchall()


def clear_ready(con):
    """The tables the new versions are made ready in, empty."""
    for name in READY:
        con.execute(f"DROP TABLE IF EXISTS temp.{name}")
    con.execute("CREATE TEMP TABLE rewritten (id TEXT PRIMARY KEY, old INTEGER NOT NULL, new INTEGER NOT NULL)")
    con.execute("CREATE TEMP TABLE ready_parts (id TEXT NOT NULL, hash BLOB NOT NULL, value BLOB NOT NULL, "
                "PRIMARY KEY (id, hash))")
    con.execute("CREATE TEMP TABLE ready_lists (id TEXT PRIMARY KEY, version INTEGER NOT NULL, parts TEXT NOT NULL, "
                "length INTEGER NOT NULL, bytes INTEGER NOT NULL)")


def make_ready(con, text: str, old: int, new: int, parts: Iterable[tuple[bytes, int, int, bytes]], listed: Callable):
    """Keep the new version of a text, in place of its version old, made of
    parts ((hash, characters, bytes, stored value) each), until
    write_ready; listed gives the parts' column of content_lists."""
    found = []
    for hash_, length, size, stored in parts:
        found.append((hash_, length, size))
        con.execute("INSERT OR IGNORE INTO temp.ready_parts VALUES (?, ?, ?)", (text, hash_, stored))
    con.execute("INSERT INTO temp.ready_lists VALUES (?, ?, ?, ?, ?)",
                (text, new, listed([(hash_, length) for hash_, length, _ in found]),
                 sum(length for _, length, _ in found), sum(size for _, _, size in found)))
    con.execute("INSERT INTO temp.rewritten VALUES (?, ?, ?)", (text, old, new))


def write_ready(con, number: int):
    """Write the versions made ready, at the change number: the parts their texts do not hold yet, then their lists."""
    con.execute("INSERT INTO parts (id, hash, change, value) SELECT r.id, r.hash, ?, r.value FROM temp.ready_parts r "
                "WHERE NOT EXISTS (SELECT 1 FROM parts p WHERE p.id = r.id AND p.hash = r.hash)", (number,))
    con.execute("INSERT INTO content_lists (id, version, change, kind, parts, length, bytes) "
                f"SELECT id, version, ?, '{PLAIN}', parts, length, bytes FROM temp.ready_lists", (number,))


def close(con):
    """Drop the temporary tables of a change of content."""
    for name in TABLES:
        con.execute(f"DROP TABLE IF EXISTS temp.{name}")


def _lines(changes) -> Iterator[tuple[object, str]]:
    """(each change as an object, its line as shown in a refusal)."""
    if not isinstance(changes, (str, Path)):
        for one in changes:
            yield one, json.dumps(one, ensure_ascii=False)
        return
    try:
        with Path(changes).open(encoding="utf-8") as file:
            for line in file:
                if line.strip():
                    try:
                        yield json.loads(line), line.strip()
                    except ValueError as error:
                        raise Refused(f"the changes of content are not JSON lines: {error}") from None
    except (OSError, UnicodeDecodeError) as error:
        raise Refused(f"the changes of content are not JSON lines: {error}") from None


def _checked(given: tuple[object, str]) -> tuple[str, str, int | None]:
    """A change as the row of content_changes. Refused for a change that is
    not of the shape the module says: a key other than id, text and was, an
    id or a text that is not text, a was that is not a content version (a
    whole number from 1)."""
    one, line = given
    problem = None
    if not isinstance(one, dict):
        problem = "is not a JSON object"
    elif not set(one) <= {"id", "text", "was"}:
        problem = "holds a key other than id, text and was"
    elif not isinstance(one.get("id"), str):
        problem = "has no id that is text"
    elif not isinstance(one.get("text"), str):
        problem = "has no text that is text"
    elif one.get("was") is not None and (isinstance(one["was"], bool) or not isinstance(one["was"], int)
                                         or one["was"] < 1):
        problem = "has a was that is not a content version, a whole number from 1"
    if problem:
        shown = line if len(line) <= 200 else line[:200] + "..."
        raise Refused(f"a change of content {problem} ({SHAPE}): {shown}")
    return one["id"], one["text"], one.get("was")


def check(con, upstream_sql: str, named: int) -> tuple[int, list[str]]:
    """Refused or NotFound for the first rule the changes break, each a
    query: no line, a text named twice, a text the depot does not hold, an
    item; (how many texts named the upstream owns, upstream_sql over id
    holding, and the first `named` of them by id), for the caller to
    refuse: (0, []) when none is."""
    if not con.execute("SELECT 1 FROM temp.content_changes LIMIT 1").fetchall():
        raise Refused("no text is named: no content changes")
    twice = con.execute("SELECT id FROM temp.content_changes GROUP BY id HAVING count(*) > 1 ORDER BY id "
                        "LIMIT 1").fetchall()
    if twice:
        raise Refused(f"a change names each text once, not {twice[0][0]} several times")
    missing = con.execute("SELECT count(*), min(c.id) FROM temp.content_changes c WHERE NOT EXISTS "
                          "(SELECT 1 FROM texts_revisions t WHERE t.id = c.id AND t.latest)").fetchall()
    if missing[0][0]:
        raise NotFound(f"{missing[0][0]} of the texts named are no text of the depot (the first: {missing[0][1]})")
    # every join here and in current() goes from the lines' side: a CROSS JOIN fixes that order, which
    # SQLite would otherwise turn around and read the whole depot's texts for a few lines
    items = con.execute("SELECT count(*), min(c.id) FROM temp.content_changes c CROSS JOIN texts_revisions t "
                        "ON t.id = c.id AND t.latest CROSS JOIN content_lists l ON l.id = t.id "
                        f"AND l.version = t.content_version WHERE l.kind <> '{PLAIN}'").fetchall()
    if items[0][0]:
        raise Refused(f"a change of the content of many texts takes texts of kind plain only, and {items[0][0]} of "
                      f"the texts named are items, of another kind (the first: {items[0][1]}): an item's content "
                      "changes one item at a time")
    total = con.execute(f"SELECT count(*) FROM temp.content_changes WHERE {upstream_sql}").fetchall()[0][0]
    if total:
        return total, [one for (one,) in con.execute(
            f"SELECT id FROM temp.content_changes WHERE {upstream_sql} ORDER BY id LIMIT {int(named)}").fetchall()]
    return 0, []


def current(con) -> Iterator[tuple[str, str, int | None, int, list[tuple[bytes, int]], int]]:
    """(id, the new text, the was its line names, the text's current
    content version, that version's parts as (hash, length), the text's
    last content version) of each line, one at a time. What the texts hold
    now is copied first into the temporary table content_now, so the
    content versions the caller writes as it reads are never read back."""
    con.execute("CREATE TEMP TABLE content_now (id TEXT PRIMARY KEY, version INTEGER NOT NULL, parts TEXT NOT NULL, "
                "last INTEGER NOT NULL)")
    con.execute("INSERT INTO temp.content_now SELECT c.id, t.content_version, l.parts, "
                "(SELECT max(v.version) FROM content_lists v WHERE v.id = c.id) FROM temp.content_changes c "
                "CROSS JOIN texts_revisions t ON t.id = c.id AND t.latest "
                "CROSS JOIN content_lists l ON l.id = t.id AND l.version = t.content_version")
    for text, new, was, version, parts, last in con.cursor().execute(
            "SELECT c.id, c.text, c.was, n.version, n.parts, n.last FROM temp.content_changes c "
            "JOIN temp.content_now n ON n.id = c.id"):
        yield text, new, was, version, [(bytes.fromhex(one["hash"]), one["length"]) for one in json.loads(parts)], last
