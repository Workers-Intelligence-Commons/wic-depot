"""Read-only public /v1/ use-cases backing openapi.yaml HTTP routes."""

import json
from collections.abc import Sequence

import psycopg
from pyroaring import FrozenBitMap

from ..domain import ids, pieces, quotes
from ..domain.errors import NotFound, Refused
from ..domain.status import LONG as LONG_CHARS
from ..ports.segment_store import SegmentStore
from ..repositories import catalog as catalog_repo
from ..repositories import changes as changes_repo
from ..repositories import database as db_repo
from ..repositories import erasures as erasures_repo
from ..repositories import snapshot_freeze as snapshot_freeze_repo
from ..repositories.lookups import get_about, kind_names, owner_names, parse_entity_id
from ..repositories.segment_reader import ContentReader
from .snapshot_freeze import SnapshotFreezeInProgress, _read_parquet_rows, read_frozen_manifest
from .snapshots import TRAINED, get_snapshot, get_snapshot_sets, list_snapshots, resolve_texts_at_bound



def health_check(conn: psycopg.Connection) -> None:
    """Verify PostgreSQL connectivity for /v1/health."""
    db_repo.ping(conn)


def format_snapshot(snap: dict) -> dict:
    """Format a snapshot record according to openapi.yaml."""
    return {
        "id": snap["id"],
        "owner": snap["owner"],
        "name": snap["name"],
        "change": snap["change_id"],
        "at_change": snap["at_change_id"],
        "made_at": snap["made_at"],
        "origin": snap["origin"],
        "note": snap["note"],
        "texts": snap["texts"],
        "characters": snap["characters"],
        "bytes": snap["bytes"],
        "digest": snap["digest"],
        "summary": snap.get("summary") or {},
    }


def get_public_about(conn: psycopg.Connection, public_key: bytes) -> dict:
    """Return /v1/about payload with latest change id, and the public key that checks this depot's decisions."""
    info = get_about(conn)
    latest_change = changes_repo.latest_change_id(conn)
    return {
        "name": info["name"],
        "maintainer": info["maintainer"],
        "takedown_contact": info["takedown_contact"],
        "upstream": info["upstream_url"],
        "format": 2,
        "revision": 1,
        "change": latest_change,
        "public_key": public_key.hex(),
    }


def list_public_snapshots(
    conn: psycopg.Connection,
    *,
    owner: str | None = None,
    name: str | None = None,
    limit: int = 100,
) -> list[dict]:
    """Return newest-first formatted snapshots matching owner and optional name."""
    depot_name = get_about(conn)["name"]
    target_owner = depot_name if owner is None else owner
    items = [s for s in list_snapshots(conn) if s["owner"] == target_owner]
    if name is not None:
        items = [s for s in items if s["name"] == name]
    items.reverse()
    return [format_snapshot(get_snapshot(conn, s["id"])) for s in items[:limit]]


def get_public_snapshot(conn: psycopg.Connection, snapshot_id: str) -> dict:
    """Return one formatted snapshot matching openapi.yaml."""
    return format_snapshot(get_snapshot(conn, snapshot_id))


def _frozen(conn: psycopg.Connection, store: SegmentStore, snapshot_id: str) -> dict | None:
    """The manifest of a snapshot's ready frozen archive, or None."""
    try:
        return read_frozen_manifest(conn, store, snapshot_id)
    except (NotFound, SnapshotFreezeInProgress):
        return None


def _entries_for_item(
    *,
    owner_name: str,
    num: int,
    tid: str,
    revision: int,
    kind: str,
    tags: list[str],
    content_length: int,
    content_bytes: int,
) -> tuple[list[dict], int, int]:
    if kind == "plain" and content_length > LONG_CHARS:
        count = pieces.count(content_length)
        out: list[dict] = []
        for p_idx in range(count):
            p_name = pieces.name(tid, p_idx)
            ek = ids.export_key(p_name)
            share = content_bytes // count + (1 if p_idx < content_bytes % count else 0)
            out.append(
                {
                    "key": str(ek),
                    "owner": owner_name,
                    "number": num,
                    "id": tid,
                    "piece": p_idx,
                    "name": p_name,
                    "revision": revision,
                    "kind": kind,
                    "tags": tags,
                    "bytes": share,
                }
            )
        return out, 1, count
    ek = ids.export_key(tid)
    return (
        [
            {
                "key": str(ek),
                "owner": owner_name,
                "number": num,
                "id": tid,
                "piece": None,
                "name": tid,
                "revision": revision,
                "kind": kind,
                "tags": tags,
                "bytes": content_bytes,
            }
        ],
        0,
        0,
    )


def _iter_snapshot_listing_entries(
    conn: psycopg.Connection,
    store: SegmentStore,
    snapshot_id: str,
    *,
    min_export_key: int | None = None,
    part: int = TRAINED,
):
    """Yield export_key-ordered listing entries of one part from frozen Parquet shards, which hold only the texts
    a snapshot is made with, or PostgreSQL.

    Never writes monolithic caches/listings JSON blobs to SegmentStore so erased metadata
    and stale partial-cut sizes can never linger on disk.
    """
    removed_ids = erasures_repo.list_admitted_removed_ids(conn)

    frozen_manifest = _frozen(conn, store, snapshot_id) if part == TRAINED else None

    if frozen_manifest is not None:
        # Pieces of long plain texts have their own export_key, which may differ from the
        # parent text's export_key, so only skip whole shards when min_export_key is absent
        # or collect & sort when a shard boundary is reached.
        if min_export_key is None:
            piece_entries: list[dict] = []
            for sh in frozen_manifest["shards"]:
                rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
                for r in rows:
                    tid = r["id"]
                    if tid in removed_ids:
                        continue
                    built, is_long, p_cnt = _entries_for_item(
                        owner_name=r["owner"],
                        num=int(r["text_num"]),
                        tid=tid,
                        revision=int(r["revision"]),
                        kind=r["kind"],
                        tags=list(r["tags"]),
                        content_length=int(r["content_length"]),
                        content_bytes=int(r["content_bytes"]),
                    )
                    if is_long:
                        piece_entries.extend(built)
                    else:
                        yield built[0], is_long, p_cnt
            if piece_entries:
                piece_entries.sort(
                    key=lambda e: (int(e["key"]), e["owner"].encode(), e["number"], -1 if e["piece"] is None else e["piece"])
                )
                for e in piece_entries:
                    yield e, 0, 0
            return

    sets = get_snapshot_sets(conn, snapshot_id, part)
    o_id_by_name = {v: k for k, v in owner_names(conn).items()}
    entries: list[dict] = []
    seen: set[tuple[str, int]] = set()

    if frozen_manifest is not None:
        for sh in frozen_manifest["shards"]:
            rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
            for r in rows:
                tid = r["id"]
                if tid in removed_ids:
                    continue
                built, _, _ = _entries_for_item(
                    owner_name=r["owner"],
                    num=int(r["text_num"]),
                    tid=tid,
                    revision=int(r["revision"]),
                    kind=r["kind"],
                    tags=list(r["tags"]),
                    content_length=int(r["content_length"]),
                    content_bytes=int(r["content_bytes"]),
                )
                entries.extend(built)
    else:
        for _part_no, owner_name, bound, bm in sets:
            owner_id = o_id_by_name[owner_name]
            nums = [int(n) for n in bm if (owner_name, int(n)) not in seen]
            for n in nums:
                seen.add((owner_name, n))
            for offset in range(0, len(nums), 5000):
                batch = nums[offset : offset + 5000]
                resolved = resolve_texts_at_bound(conn, owner_id, bound, batch)
                for num in batch:
                    item = resolved.get(num)
                    if item is None or item["id"] in removed_ids:
                        continue
                    built, _, _ = _entries_for_item(
                        owner_name=owner_name,
                        num=num,
                        tid=item["id"],
                        revision=item["revision"],
                        kind=item["kind"],
                        tags=item["tags"],
                        content_length=item["content_length"],
                        content_bytes=item["content_bytes"],
                    )
                    entries.extend(built)

    entries.sort(
        key=lambda e: (int(e["key"]), e["owner"].encode(), e["number"], -1 if e["piece"] is None else e["piece"])
    )
    for e in entries:
        yield e, 0, 0


def load_snapshot_entries(
    conn: psycopg.Connection,
    store: SegmentStore,
    snapshot_id: str,
    part: int = TRAINED,
) -> tuple[list[dict], int, int]:
    """Compute fresh export_key-sorted listing entries without storing a monolithic JSON cache."""
    entries: list[dict] = []
    long_seen: set[str] = set()
    total_pieces = 0
    for entry, _is_long, _p_cnt in _iter_snapshot_listing_entries(conn, store, snapshot_id, part=part):
        entries.append(entry)
        if entry["piece"] is not None:
            total_pieces += 1
            long_seen.add(entry["id"])
    entries.sort(
        key=lambda e: (int(e["key"]), e["owner"].encode(), e["number"], -1 if e["piece"] is None else e["piece"])
    )
    return entries, len(long_seen), total_pieces


def _place_of(entry: dict) -> list:
    return [entry["key"], entry["owner"], entry["number"], -1 if entry["piece"] is None else entry["piece"]]


def _place_key(place: Sequence) -> tuple:
    return (int(place[0]), str(place[1]).encode(), int(place[2]), int(place[3]))


def get_snapshot_listing_page(
    conn: psycopg.Connection,
    store: SegmentStore,
    snapshot_id: str,
    *,
    after: Sequence | None = None,
    limit: int = 4096,
    part: int = TRAINED,
) -> dict:
    """Return one cursor-paginated page of the listing entries of one part of a snapshot.

    When a ready frozen Parquet archive has no long plain texts (so shard export_key ranges
    are strictly monotonic across every listing entry), prune earlier shards and stop
    reading as soon as limit + 1 entries after the cursor are collected.
    """
    after_key = None
    if after is not None:
        if len(after) != 4:
            raise ValueError("after place must contain exactly 4 elements")
        after_key = _place_key(after)

    removed_ids = erasures_repo.list_admitted_removed_ids(conn)
    frozen_manifest = _frozen(conn, store, snapshot_id) if part == TRAINED else None

    if frozen_manifest is not None and not frozen_manifest.get("has_long_plain", True):
        page: list[dict] = []
        for sh in frozen_manifest["shards"]:
            if after_key is not None and int(sh["max_export_key"]) < after_key[0]:
                continue
            rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
            for r in rows:
                tid = r["id"]
                if tid in removed_ids:
                    continue
                built, _, _ = _entries_for_item(
                    owner_name=r["owner"],
                    num=int(r["text_num"]),
                    tid=tid,
                    revision=int(r["revision"]),
                    kind=r["kind"],
                    tags=list(r["tags"]),
                    content_length=int(r["content_length"]),
                    content_bytes=int(r["content_bytes"]),
                )
                entry = built[0]
                if after_key is not None and _place_key(_place_of(entry)) <= after_key:
                    continue
                page.append(entry)
                if len(page) > limit:
                    break
            if len(page) > limit:
                break
        has_more = len(page) > limit
        page = page[:limit]
        next_after = _place_of(page[-1]) if has_more and page else None
        return {"entries": page, "after": next_after}

    entries, _, _ = load_snapshot_entries(conn, store, snapshot_id, part)
    if after_key is not None:
        entries = [e for e in entries if _place_key(_place_of(e)) > after_key]
    page = entries[:limit]
    next_after = _place_of(page[-1]) if len(entries) > limit and page else None
    return {"entries": page, "after": next_after}


def get_snapshot_listing_size(conn: psycopg.Connection, store: SegmentStore, snapshot_id: str) -> dict:
    """Return total entry, long-text, and piece counts without holding the full listing in RAM."""
    removed_ids = erasures_repo.list_admitted_removed_ids(conn)
    frozen_manifest = None
    try:
        frozen_manifest = read_frozen_manifest(conn, store, snapshot_id)
    except (NotFound, SnapshotFreezeInProgress):
        frozen_manifest = None

    if frozen_manifest is not None:
        total_entries = 0
        long_texts = 0
        total_pieces = 0
        for sh in frozen_manifest["shards"]:
            rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
            for r in rows:
                if r["id"] in removed_ids:
                    continue
                c_len = int(r["content_length"])
                if r["kind"] == "plain" and c_len > LONG_CHARS:
                    cnt = pieces.count(c_len)
                    long_texts += 1
                    total_pieces += cnt
                    total_entries += cnt
                else:
                    total_entries += 1
        return {
            "entries": total_entries,
            "long_texts": long_texts,
            "pieces": total_pieces,
            "piece_characters": LONG_CHARS,
        }

    entries, long_texts, total_pieces = load_snapshot_entries(conn, store, snapshot_id)
    return {
        "entries": len(entries),
        "long_texts": long_texts,
        "pieces": total_pieces,
        "piece_characters": LONG_CHARS,
    }


def get_snapshot_sample(
    conn: psycopg.Connection,
    store: SegmentStore,
    snapshot_id: str,
    points: int,
) -> list[dict]:
    """Return evenly sampled whole-text entries, streaming frozen shards when available."""
    removed_ids = erasures_repo.list_admitted_removed_ids(conn)
    frozen_manifest = None
    try:
        frozen_manifest = read_frozen_manifest(conn, store, snapshot_id)
    except (NotFound, SnapshotFreezeInProgress):
        frozen_manifest = None

    if frozen_manifest is not None:
        # First pass counts whole texts, second picks only target indices (keeps <= points entries in RAM).
        whole_total = 0
        for sh in frozen_manifest["shards"]:
            rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
            for r in rows:
                if r["id"] in removed_ids:
                    continue
                if r["kind"] == "plain" and int(r["content_length"]) > LONG_CHARS:
                    continue
                whole_total += 1
        if whole_total == 0:
            return []
        if whole_total <= points:
            targets = set(range(whole_total))
        else:
            step = (whole_total - 1) / (points - 1) if points > 1 else 0
            targets = {round(i * step) for i in range(points)}
        picked: list[dict] = []
        seen_idx = 0
        for sh in frozen_manifest["shards"]:
            rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
            for r in rows:
                tid = r["id"]
                if tid in removed_ids:
                    continue
                if r["kind"] == "plain" and int(r["content_length"]) > LONG_CHARS:
                    continue
                if seen_idx in targets:
                    built, _, _ = _entries_for_item(
                        owner_name=r["owner"],
                        num=int(r["text_num"]),
                        tid=tid,
                        revision=int(r["revision"]),
                        kind=r["kind"],
                        tags=list(r["tags"]),
                        content_length=int(r["content_length"]),
                        content_bytes=int(r["content_bytes"]),
                    )
                    picked.append(built[0])
                seen_idx += 1
        return picked

    entries, _, _ = load_snapshot_entries(conn, store, snapshot_id)
    whole = [e for e in entries if e["piece"] is None]
    if len(whole) <= points:
        return whole
    step = (len(whole) - 1) / (points - 1) if points > 1 else 0
    idxs = sorted({round(i * step) for i in range(points)})
    return [whole[i] for i in idxs]


def get_snapshot_texts(
    conn: psycopg.Connection,
    snapshot_id: str,
    text_ids: Sequence[str],
    *,
    store: SegmentStore | None = None,
) -> dict[str, dict]:
    """Return snapshot metadata for requested text IDs that belong to snapshot_id.

    Falls back to export_key-pruned frozen Parquet shards when a ready archive exists
    (so requests still succeed after old history partitions are dropped).
    """
    if store is not None:
        snap = get_snapshot(conn, snapshot_id)
        frozen_state = snapshot_freeze_repo.fetch_frozen_snapshot_state(conn, snap["pk"])
        if frozen_state is not None and frozen_state[2] == "ready":
            removed_ids = erasures_repo.list_admitted_removed_ids(conn)
            wanted = {tid for tid in text_ids if tid not in removed_ids and ids.number(tid) is not None}
            if not wanted:
                return {}
            ek_list = [ids.export_key(tid) for tid in wanted]
            shards = snapshot_freeze_repo.find_snapshot_shards_covering_keys(conn, snap["pk"], ek_list)
            out: dict[str, dict] = {}
            for obj_key, byte_size in shards:
                for r in _read_parquet_rows(store, obj_key, byte_size):
                    tid = r["id"]
                    if tid in wanted:
                        out[tid] = {
                            "revision": int(r["revision"]),
                            "kind": r["kind"],
                            "tags": list(r["tags"]),
                            "bytes": int(r["content_bytes"]),
                        }
            return out

    sets = get_snapshot_sets(conn, snapshot_id)
    o_id_by_name = {v: k for k, v in owner_names(conn).items()}
    wanted_by_owner: dict[str, set[int]] = {}
    for tid in text_ids:
        oname = ids.owner(tid)
        num = ids.number(tid)
        if num is not None:
            wanted_by_owner.setdefault(oname, set()).add(num)

    out = {}
    for _part_no, owner_name, bound, bm in sets:
        nums = [n for n in wanted_by_owner.get(owner_name, ()) if n in bm]
        if not nums:
            continue
        resolved = resolve_texts_at_bound(conn, o_id_by_name[owner_name], bound, nums)
        for _n, item in resolved.items():
            out[item["id"]] = {
                "revision": item["revision"],
                "kind": item["kind"],
                "tags": item["tags"],
                "bytes": item["content_bytes"],
            }
    return out


def get_snapshot_held(conn: psycopg.Connection, snapshot_id: str, text_ids: Sequence[str]) -> list[str]:
    """Return the subset of text_ids held by snapshot_id."""
    sets = get_snapshot_sets(conn, snapshot_id)
    by_owner: dict[str, list[FrozenBitMap]] = {}
    for _part_no, owner_name, _bound, bm in sets:
        by_owner.setdefault(owner_name, []).append(bm)
    held: list[str] = []
    for tid in text_ids:
        oname = ids.owner(tid)
        num = ids.number(tid)
        if num is None:
            continue
        if any(num in bm for bm in by_owner.get(oname, ())):
            held.append(tid)
    return held


def _lookup_live_frozen_revision_row(
    conn: psycopg.Connection,
    store: SegmentStore,
    owner_id: int,
    text_num: int,
    text_id: str,
    revision: int,
) -> dict | None:
    """Look up a historical revision from ready frozen Parquet shards only if the text is still live."""
    if (owner_id, text_num) not in snapshot_freeze_repo.fetch_live_text_pairs(conn, [(owner_id, text_num)]):
        return None
    ek = ids.export_key(text_id)
    for obj_key, byte_size in snapshot_freeze_repo.find_ready_shards_covering_export_key(conn, ek):
        for r in _read_parquet_rows(store, obj_key, byte_size):
            if r["id"] == text_id and int(r["revision"]) == revision:
                return r
    return None


def load_content_bytes(
    conn: psycopg.Connection,
    reader: ContentReader,
    text_id: str,
    revision: int,
) -> tuple[str, int, bytes]:
    """Load (kind_name, char_length, raw_utf8_bytes) for one text revision."""
    owner_id, text_num = parse_entity_id(conn, text_id)
    try:
        kind_name, char_len, parts_json = catalog_repo.load_content_version_parts(
            conn, owner_id, text_num, revision, text_id
        )
    except NotFound:
        frozen_row = _lookup_live_frozen_revision_row(conn, reader.store, owner_id, text_num, text_id, revision)
        if frozen_row is None:
            raise
        c_ver = int(frozen_row["content_version"])
        cv_row = erasures_repo.fetch_content_version_kind_and_parts(conn, owner_id, text_num, c_ver)
        if cv_row is None:
            raise
        kind_name = str(frozen_row["kind"])
        char_len = int(cv_row[1])
        parts_json = cv_row[2] or []
    if not parts_json:
        return kind_name, char_len, b""
    part_keys = [(owner_id, text_num, bytes.fromhex(p["hash"])) for p in parts_json]
    raw_map = reader.read_batch(conn, part_keys)
    return kind_name, char_len, b"".join(raw_map[k] for k in part_keys)


def read_text_content(
    conn: psycopg.Connection,
    reader: ContentReader,
    text_id: str,
    revision: int,
    *,
    piece: int | None = None,
    start: int | None = None,
    end: int | None = None,
) -> bytes:
    """Read a whole revision, a single piece, or a character range of a text."""
    _kind, _char_len, raw = load_content_bytes(conn, reader, text_id, revision)
    if piece is not None:
        decoded = raw.decode("utf-8")
        if piece >= pieces.count(len(decoded)):
            raise LookupError(f"piece {piece} not found for {text_id}")
        return pieces.read(decoded, piece).encode("utf-8")
    if start is not None and end is not None:
        return raw.decode("utf-8")[start:end].encode("utf-8")
    return raw


def read_contents_batch(
    conn: psycopg.Connection,
    reader: ContentReader,
    asked: Sequence[tuple[str, int, int | None]],
) -> bytes:
    """Return length-prefixed raw bytes for a batch of (text_id, revision, piece) requests."""
    chunks: list[bytes] = []
    for text_id, revision, piece in asked:
        _kind, _char_len, raw = load_content_bytes(conn, reader, text_id, revision)
        if piece is not None:
            decoded = raw.decode("utf-8")
            if piece >= pieces.count(len(decoded)):
                raise LookupError(f"piece {piece} not found for {text_id}")
            raw = pieces.read(decoded, piece).encode("utf-8")
        chunks.append(f"{len(raw)}\n".encode("ascii"))
        chunks.append(raw)
    return b"".join(chunks)


def find_matches(
    conn: psycopg.Connection,
    reader: ContentReader,
    asked: Sequence[tuple[str, int, list[dict], bool]],
) -> list[list[list[int] | None]]:
    """Locate unique quote selector matches and optional piece indices."""
    results: list[list[list[int] | None]] = []
    for text_id, revision, sel_dicts, pieced in asked:
        _kind, _char_len, raw = load_content_bytes(conn, reader, text_id, revision)
        doc = raw.decode("utf-8")
        found_lists = quotes.find_each(doc, sel_dicts, most=2)
        row_out: list[list[int] | None] = []
        for sel, places in zip(sel_dicts, found_lists):
            if len(places) != 1:
                row_out.append(None)
            elif not pieced:
                row_out.append([])
            else:
                at = places[0]
                row_out.append(pieces.holding(doc, at, at + len(sel["exact"])))
        results.append(row_out)
    return results


def find_quotes(
    conn: psycopg.Connection,
    reader: ContentReader,
    asked: Sequence[tuple[str, int]],
) -> list[list[str]]:
    """Return quoted source text IDs for each requested (text_id, revision)."""
    out: list[list[str]] = []
    for text_id, revision in asked:
        kind_name, _char_len, raw = load_content_bytes(conn, reader, text_id, revision)
        if kind_name != "conversation":
            out.append([])
        else:
            out.append(quotes.quoted(json.loads(raw.decode("utf-8"))))
    return out


def find_credits(
    conn: psycopg.Connection,
    asked: Sequence[tuple[str, int]],
    *,
    store: SegmentStore | None = None,
) -> list[dict]:
    """Return public credit metadata and scores for each requested (text_id, revision)."""
    k_names = kind_names(conn)
    tag_names, lic_codes = catalog_repo.load_credits_lookup_maps(conn)
    out: list[dict] = []
    for text_id, revision in asked:
        oid, tnum = parse_entity_id(conn, text_id)
        try:
            kind_id, title, authors, address, lic_ids, tag_ids, notice_id, score_rows = (
                catalog_repo.load_text_credit_row(conn, oid, tnum, revision, text_id)
            )
            scores = [
                {"name": sname, "value": float(val), "content_version": int(cver)}
                for sname, val, cver in score_rows
            ]
            out.append(
                {
                    "kind": k_names[int(kind_id)],
                    "title": title,
                    "authors": authors,
                    "address": address,
                    "licenses": sorted(lic_codes[int(lid)] for lid in lic_ids),
                    "tags": sorted(tag_names[int(tid)] for tid in tag_ids),
                    "notice": None if notice_id is None else str(int(notice_id)),
                    "scores": scores,
                }
            )
        except NotFound:
            if store is None:
                raise
            frozen_row = _lookup_live_frozen_revision_row(conn, store, oid, tnum, text_id, revision)
            if frozen_row is None:
                raise
            raw_authors = frozen_row["authors"]
            parsed_authors = json.loads(raw_authors) if isinstance(raw_authors, str) else raw_authors
            score_rows = catalog_repo.fetch_text_scores(conn, oid, tnum)
            scores = [
                {"name": sname, "value": float(val), "content_version": int(cver)}
                for sname, val, cver in score_rows
            ]
            out.append(
                {
                    "kind": str(frozen_row["kind"]),
                    "title": frozen_row["title"],
                    "authors": parsed_authors,
                    "address": frozen_row["address"],
                    "licenses": sorted(frozen_row["licenses"]),
                    "tags": sorted(frozen_row["tags"]),
                    "notice": None if frozen_row["notice_id"] is None else str(int(frozen_row["notice_id"])),
                    "scores": scores,
                }
            )
    return out


def find_licenses(conn: psycopg.Connection, codes: Sequence[str]) -> list[dict]:
    """Return license payloads for existing codes in requested order."""
    by_code = catalog_repo.load_licenses_by_codes(conn, codes)
    return [by_code[c] for c in codes if c in by_code]


def find_notices(conn: psycopg.Connection, raw_ids: Sequence[str]) -> list[dict]:
    """Return notice payloads for existing numeric ids in requested order."""
    num_ids = [int(raw_id) for raw_id in raw_ids if raw_id.isdigit()]
    by_id = catalog_repo.load_notices_by_ids(conn, num_ids)
    return [{"id": raw_id, "text": by_id[raw_id]} for raw_id in raw_ids if raw_id in by_id]


def list_public_erasures(conn: psycopg.Connection, *, since: int = 0) -> dict:
    """Return admitted erasures strictly after monotonic admitted_seq."""
    if since < 0:
        raise Refused("since must be >= 0")
    owners = owner_names(conn)
    rows = erasures_repo.list_admitted_erasures_since(conn, since)
    mark = int(rows[-1][0]) if rows else since
    erasures_out = []
    for _seq, oid, e_num, chg_id, needles, removed_texts, cut_texts in rows:
        touched = sorted({n["text"] for n in (needles or [])} | set(removed_texts or []) | set(cut_texts or []))
        erasures_out.append(
            {
                "id": ids.make(owners[int(oid)], int(e_num)),
                "change": int(chg_id),
                "texts": touched,
            }
        )
    return {"mark": mark, "erasures": erasures_out}
