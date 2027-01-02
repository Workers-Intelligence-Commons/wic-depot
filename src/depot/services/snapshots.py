"""REPEATABLE READ snapshot creation, verification, and historical text resolution (zero SQL)."""

import time
from collections.abc import Sequence
from datetime import UTC, datetime

import psycopg
from pyroaring import BitMap, FrozenBitMap

from ..domain import ids
from ..domain.digest import LARGEST, digest_of
from ..domain.errors import NotFound, Refused
from ..domain.status import ADMITTED, RESERVED
from ..repositories import snapshots as repo
from ..repositories.accounts import account_exists
from ..repositories.changes import record_change
from ..repositories.lookups import get_about, kind_names, next_id, owner_id_by_name, owner_names, parse_entity_id

NAMED_FORMAT = "%Y-%m-%dT%H-%M-%SZ"
# A snapshot's texts in two parts: those it is made with, and those reserved for testing it holds apart.
TRAINED, RESERVED_PART = 0, 1


def _add_triplet(bucket: dict[str, list[int]], key: str, char_len: int, byte_len: int) -> None:
    entry = bucket.get(key)
    if entry is None:
        bucket[key] = [1, char_len, byte_len]
    else:
        entry[0] += 1
        entry[1] += char_len
        entry[2] += byte_len


def _row_to_snapshot(row: tuple, owner_name: str, *, include_summary: bool = True) -> dict:
    data = {
        "pk": int(row[0]),
        "id": ids.make(owner_name, int(row[1])),
        "owner": owner_name,
        "name": row[2],
        "change_id": int(row[3]),
        "at_change_id": int(row[4]),
        "made_at": row[5].isoformat(),
        "origin": row[6],
        "note": row[7],
        "texts": int(row[8]),
        "characters": int(row[9]),
        "bytes": int(row[10]),
        "digest": row[11],
    }
    if include_summary:
        data["summary"] = row[12]
    return data


def create_snapshot(
    conn: psycopg.Connection,
    account_id: int,
    *,
    note: str | None = None,
    name: str | None = None,
) -> dict:
    """Create one immutable snapshot inside a REPEATABLE READ read phase."""
    if not account_exists(conn, account_id):
        raise NotFound(f"account {account_id} not found")
    about = get_about(conn)
    owner_name = about["name"]

    with conn.transaction():
        repo.set_repeatable_read_readonly(conn)
        at_change_id = repo.fetch_max_change_id(conn)
        o_names = owner_names(conn)
        k_names = kind_names(conn)
        tag_names, lic_codes = repo.fetch_lookup_maps(conn)

        sets_by_owner: dict[int, BitMap] = {}
        reserved_by_owner: dict[int, BitMap] = {}
        reserved_sum = [0, 0, 0]
        kinds_sum: dict[str, list[int]] = {}
        tags_sum: dict[str, list[int]] = {}
        plain_tagsets_sum: dict[str, list[int]] = {}
        licenses_sum: dict[str, list[int]] = {}
        total_texts = 0
        total_chars = 0
        total_bytes = 0

        for o_id, t_num, _k, c_len, c_bytes, _t, _l in repo.iter_texts_of_status(conn, RESERVED):
            num = int(t_num)
            if num > LARGEST:
                raise Refused(f"text {o_names[int(o_id)]}-{num} exceeds {LARGEST}, which snapshots cannot hold")
            reserved_by_owner.setdefault(int(o_id), BitMap()).add(num)
            reserved_sum[0] += 1
            reserved_sum[1] += int(c_len)
            reserved_sum[2] += int(c_bytes)

        for o_id, t_num, k_id, c_len, c_bytes, tag_ids, lic_ids in repo.iter_texts_of_status(conn, ADMITTED):
            owner_id = int(o_id)
            num = int(t_num)
            if num > LARGEST:
                raise Refused(f"text {o_names[owner_id]}-{num} exceeds {LARGEST}, which snapshots cannot hold")
            sets_by_owner.setdefault(owner_id, BitMap()).add(num)
            chars = int(c_len)
            bcount = int(c_bytes)
            total_texts += 1
            total_chars += chars
            total_bytes += bcount

            kind_name = k_names[int(k_id)]
            _add_triplet(kinds_sum, kind_name, chars, bcount)
            sorted_tags = sorted(tag_names[int(tid)] for tid in tag_ids)
            for tname in sorted_tags:
                _add_triplet(tags_sum, tname, chars, bcount)
            if kind_name == "plain":
                _add_triplet(plain_tagsets_sum, "\x1f".join(sorted_tags), chars, bcount)
            for lid in lic_ids:
                _add_triplet(licenses_sum, lic_codes[int(lid)], chars, bcount)

    parts: list[tuple[int, str, int, BitMap]] = []
    owners_sum: dict[str, int] = {}
    for part, by_owner in ((TRAINED, sets_by_owner), (RESERVED_PART, reserved_by_owner)):
        for owner_id in sorted(by_owner, key=lambda oid: o_names[oid].encode()):
            bm = by_owner[owner_id]
            bm.run_optimize()
            parts.append((part, o_names[owner_id], at_change_id, bm))
            if part == TRAINED:
                owners_sum[o_names[owner_id]] = len(bm)

    digest = digest_of(parts, at_change_id)
    summary = {
        "version": 1,
        "kinds": dict(sorted(kinds_sum.items())),
        "tags": dict(sorted(tags_sum.items())),
        "plain_tagsets": dict(sorted(plain_tagsets_sum.items())),
        "licenses": dict(sorted(licenses_sum.items())),
        "owners": owners_sum,
    }
    if reserved_sum[0]:
        summary["reserved"] = reserved_sum

    while True:
        made = datetime.now(UTC)
        snap_name = name.strip() if name is not None else made.strftime(NAMED_FORMAT)
        if not snap_name:
            raise Refused("snapshot name must be non-empty")
        try:
            with conn.transaction(), conn.cursor() as cur:
                depot_owner_id = owner_id_by_name(cur, owner_name)
                if repo.snapshot_name_exists(cur, depot_owner_id, snap_name):
                    if name is not None:
                        raise Refused(f"snapshot named {snap_name!r} already exists")
                    sleep_for = max(0.01, 1.0 - made.microsecond / 1_000_000)
                    time.sleep(sleep_for)
                    continue
                change_id = record_change(cur, "snapshot")
                snap_num = next_id(cur, "snapshots")
                snap_pk = repo.insert_snapshot(
                    cur,
                    owner_id=depot_owner_id,
                    snapshot_num=snap_num,
                    name=snap_name,
                    change_id=change_id,
                    at_change_id=at_change_id,
                    made_at=made,
                    origin={"kind": "made"},
                    note=note,
                    texts=total_texts,
                    characters=total_chars,
                    byte_count=total_bytes,
                    digest=digest,
                    summary=summary,
                    account_id=account_id,
                )
                owner_id_by_str = {v: k for k, v in o_names.items()}
                for part, oname, bound, bm in parts:
                    repo.insert_snapshot_set(cur, snap_pk, part, owner_id_by_str[oname], bound, bm)
                return get_snapshot(cur, ids.make(owner_name, snap_num))
        except psycopg.errors.UniqueViolation:
            if name is not None:
                raise Refused(f"snapshot named {snap_name!r} already exists") from None
            time.sleep(0.05)


def get_snapshot(conn, snapshot_id: str) -> dict:
    owner_id, snap_num = parse_entity_id(conn, snapshot_id)
    o_names = owner_names(conn)
    row = repo.fetch_snapshot_row(conn, owner_id, snap_num)
    if row is None:
        raise NotFound(f"snapshot {snapshot_id} not found")
    return _row_to_snapshot(row, o_names[owner_id], include_summary=True)


def list_snapshots(conn) -> list[dict]:
    o_names = owner_names(conn)
    return [_row_to_snapshot(r[:13], o_names[int(r[13])], include_summary=False) for r in repo.fetch_all_snapshot_rows(conn)]


def get_snapshot_sets(conn, snapshot_id: str, part: int = TRAINED) -> list[tuple[int, str, int, FrozenBitMap]]:
    """Return verified (part, owner_name, bound_change_id, FrozenBitMap) sets of one part of snapshot_id: by default
    the texts it is made with, never those reserved for testing."""
    snap = get_snapshot(conn, snapshot_id)
    o_names = owner_names(conn)
    parts = [(p, o_names[oid], b, bm) for p, oid, b, bm in repo.fetch_snapshot_set_rows(conn, snap["pk"])]
    parts.sort(key=lambda item: (item[0], item[1].encode()))
    if digest_of(parts, snap["at_change_id"]) != snap["digest"]:
        raise Refused(f"snapshot {snapshot_id} sets do not match its digest")
    return [one for one in parts if one[0] == part]


def resolve_texts_at_bound(
    conn,
    owner_id: int,
    bound_change_id: int,
    text_nums: Sequence[int],
) -> dict[int, dict]:
    """Resolve texts of owner_id at bound_change_id using texts_current or texts_history."""
    if not text_nums:
        return {}
    nums = [int(n) for n in text_nums]
    k_names = kind_names(conn)
    tag_names, lic_codes = repo.fetch_lookup_maps(conn)
    owner_name = owner_names(conn)[owner_id]

    found: dict[int, dict] = {}
    need_history: list[int] = []

    for r in repo.fetch_current_texts_for_bound(conn, owner_id, nums):
        t_num, rev, chg_id, k_id, c_ver, c_len, c_bytes, tag_ids, lic_ids, n_id, title, authors, address = r
        t_num = int(t_num)
        if int(chg_id) <= bound_change_id:
            found[t_num] = {
                "id": ids.make(owner_name, t_num),
                "owner": owner_name,
                "owner_id": owner_id,
                "text_num": t_num,
                "revision": int(rev),
                "change_id": int(chg_id),
                "kind_id": int(k_id),
                "kind": k_names[int(k_id)],
                "content_version": int(c_ver),
                "content_length": int(c_len),
                "content_bytes": int(c_bytes),
                "tags": sorted(tag_names[int(tid)] for tid in tag_ids),
                "licenses": sorted(lic_codes[int(lid)] for lid in lic_ids),
                "notice_id": None if n_id is None else int(n_id),
                "title": title,
                "authors": authors,
                "address": address,
            }
        else:
            need_history.append(t_num)

    if need_history:
        hist_rows = repo.fetch_history_texts_at_bound(conn, owner_id, need_history, bound_change_id)
        tags_by_num = repo.fetch_tags_at_bound(conn, owner_id, need_history, bound_change_id, tag_names)
        for r in hist_rows:
            t_num, rev, chg_id, k_id, c_ver, c_len, c_bytes, lic_ids, n_id, title, authors, address = r
            t_num = int(t_num)
            found[t_num] = {
                "id": ids.make(owner_name, t_num),
                "owner": owner_name,
                "owner_id": owner_id,
                "text_num": t_num,
                "revision": int(rev),
                "change_id": int(chg_id),
                "kind_id": int(k_id),
                "kind": k_names[int(k_id)],
                "content_version": int(c_ver),
                "content_length": int(c_len),
                "content_bytes": int(c_bytes),
                "tags": sorted(set(tags_by_num.get(t_num, []))),
                "licenses": sorted(lic_codes[int(lid)] for lid in lic_ids),
                "notice_id": None if n_id is None else int(n_id),
                "title": title,
                "authors": authors,
                "address": address,
            }

    return found


def snapshot_texts(
    conn,
    snapshot_id: str,
    *,
    kinds: Sequence[str] | None = None,
    after: str | None = None,
    limit: int = 1000,
) -> dict:
    """Read one page of a snapshot's texts ordered by (owner, text_num), skipping erased texts."""
    if limit < 1:
        raise Refused("limit must be >= 1")
    parts = get_snapshot_sets(conn, snapshot_id)
    o_id_by_name = {v: k for k, v in owner_names(conn).items()}
    wanted = None if kinds is None else set(kinds)
    start_owner, start_num = (None, None) if after is None else (ids.owner(after), ids.number(after))

    rows: list[dict] = []
    erased = 0

    for part_no, owner_name, bound, bm in parts:
        if start_owner is not None and owner_name.encode() < start_owner.encode():
            continue
        nums_iter = bm.iter_equal_or_larger(start_num + 1) if owner_name == start_owner and start_num is not None else iter(bm)
        batch: list[int] = []
        owner_id = o_id_by_name[owner_name]

        def _flush(nums: list[int]) -> dict | None:
            nonlocal erased
            resolved = resolve_texts_at_bound(conn, owner_id, bound, nums)
            for num in nums:
                item = resolved.get(int(num))
                if item is None:
                    erased += 1
                    continue
                if wanted is not None and item["kind"] not in wanted:
                    continue
                item["part"] = part_no
                rows.append(item)
                if len(rows) >= limit:
                    return {"texts": rows, "erased": erased, "after": item["id"]}
            return None

        for num in nums_iter:
            batch.append(int(num))
            if len(batch) >= 2000:
                done = _flush(batch)
                if done is not None:
                    return done
                batch = []
        if batch:
            done = _flush(batch)
            if done is not None:
                return done

    return {"texts": rows, "erased": erased, "after": None}
