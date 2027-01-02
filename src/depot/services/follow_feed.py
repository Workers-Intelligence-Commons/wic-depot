"""Upstream read-only follow feed ordered by sealed commit_seq (zero SQL)."""

import base64
from collections.abc import Sequence

import psycopg
from pyroaring import FrozenBitMap

from ..domain import ids
from ..repositories import follow_feed as repo
from ..repositories.changes import advance_commit_seq, current_commit_seq
from ..repositories.lookups import get_about, kind_names, owner_names
from ..repositories.segment_reader import ContentReader

FOLLOW_FORMAT_VERSION = 2
DEFAULT_MAX_TOUCHED_TEXTS = 5_000
DEFAULT_MAX_PARTS_RESPONSE_BYTES = 32 << 20  # 32 MiB


def feed_head(conn: psycopg.Connection, *, seal: bool = False) -> dict:
    """Return the upstream's follow head (read-only unless seal=True)."""
    if seal:
        advance_commit_seq(conn)
    about = get_about(conn)
    seq = current_commit_seq(conn)
    latest_change = repo.fetch_latest_change_id(conn)
    return {
        "name": about["name"],
        "format": FOLLOW_FORMAT_VERSION,
        "commit_seq": seq,
        "latest_change_id": latest_change,
    }


def feed_changes(
    conn: psycopg.Connection,
    *,
    since_seq: int = 0,
    limit: int = 200,
    seal: bool = False,
    max_touched_texts: int = DEFAULT_MAX_TOUCHED_TEXTS,
) -> dict:
    """Return sealed changes strictly after since_seq in monotonic commit_seq order."""
    if seal:
        advance_commit_seq(conn)
    limit = max(1, min(limit, 1000))

    sealed_rows = repo.fetch_sealed_changes_page(conn, since_seq, limit + 1)
    if not sealed_rows:
        return {"events": [], "next_seq": int(since_seq), "has_more": False}

    # Bound page size by total touched texts so one large mass decision cannot exceed HTTP limits.
    selected_rows = []
    touched_pairs: set[tuple[int, int]] = set()
    truncated = False
    for idx, row in enumerate(sealed_rows):
        if len(selected_rows) >= limit:
            truncated = True
            break
        cid = int(row[0])
        ev_pairs = set(repo.fetch_touched_pairs_for_changes(conn, [cid]))
        ev_decs = repo.fetch_decisions_for_changes(conn, [cid])
        ev_dec_ids = [int(d[0]) for d in ev_decs]
        for _did, oid, blob, _tc in repo.fetch_decision_targets_for_ids(conn, ev_dec_ids):
            oid_i = int(oid)
            for tnum in FrozenBitMap.deserialize(bytes(blob)):
                ev_pairs.add((oid_i, int(tnum)))
        if idx > 0 and len(touched_pairs | ev_pairs) > max_touched_texts:
            truncated = True
            break
        selected_rows.append(row)
        touched_pairs.update(ev_pairs)

    has_more = truncated or len(sealed_rows) > len(selected_rows)
    page = selected_rows
    change_ids = [int(r[0]) for r in page]
    next_seq = int(page[-1][3])

    o_names = owner_names(conn)
    k_names = kind_names(conn)
    tag_names, lic_codes, score_names, licenses_out, kinds_out = repo.fetch_reference_lookups(conn)

    dec_rows = repo.fetch_decisions_for_changes(conn, change_ids)
    dec_ids = [int(r[0]) for r in dec_rows]
    dec_targets_by_id: dict[int, list[dict]] = {}
    referenced_account_ids: set[int] = set()

    for did, oid, blob, tcount in repo.fetch_decision_targets_for_ids(conn, dec_ids):
        did_i, oid_i = int(did), int(oid)
        dec_targets_by_id.setdefault(did_i, []).append(
            {
                "owner": o_names[oid_i],
                "bitmap_b64": base64.b64encode(bytes(blob)).decode("ascii"),
                "text_count": int(tcount),
            }
        )

    decisions_out = []
    for did, oid, dnum, chg_id, acct_id, status_code, made_at, reason, s_account, s_key, s_bytes in dec_rows:
        referenced_account_ids.add(int(acct_id))
        decisions_out.append(
            {
                "owner": o_names[int(oid)],
                "decision_num": int(dnum),
                "change_id": int(chg_id),
                "account_id": int(acct_id),
                "status": int(status_code),
                "made_at": made_at.isoformat(),
                "reason": reason,
                "signed_account": s_account,
                "signed_by": s_key,
                "signature": None if s_bytes is None else bytes(s_bytes).hex(),
                "targets": dec_targets_by_id.get(int(did), []),
            }
        )

    accounts_out = [
        {"id": int(aid), "created_at": cat.isoformat()}
        for aid, cat in repo.fetch_opaque_accounts(conn, list(referenced_account_ids))
    ]

    texts_out = []
    content_versions_out = []
    notices_needed: set[int] = set()
    if touched_pairs:
        t_rows, score_rows, cv_rows = repo.fetch_texts_and_scores_and_versions(conn, list(touched_pairs))
        scores_by_pair: dict[tuple[int, int], list[dict]] = {}
        for oid, tnum, sid, val, cver in score_rows:
            scores_by_pair.setdefault((int(oid), int(tnum)), []).append(
                {"name": score_names[int(sid)], "value": float(val), "content_version": int(cver)}
            )
        for r in t_rows:
            oid, tnum = int(r[0]), int(r[1])
            nid = None if r[11] is None else int(r[11])
            if nid is not None:
                notices_needed.add(nid)
            texts_out.append(
                {
                    "id": ids.make(o_names[oid], tnum),
                    "owner": o_names[oid],
                    "text_num": tnum,
                    "revision": int(r[2]),
                    "change_id": int(r[3]),
                    "status": int(r[4]),
                    "kind": k_names[int(r[5])],
                    "content_version": int(r[6]),
                    "content_length": int(r[7]),
                    "content_bytes": int(r[8]),
                    "tags": sorted(tag_names[int(tid)] for tid in r[9]),
                    "licenses": sorted(lic_codes[int(lid)] for lid in r[10]),
                    "notice_id": nid,
                    "title": r[12],
                    "authors": r[13],
                    "address": r[14],
                    "scores": scores_by_pair.get((oid, tnum), []),
                }
            )
        for oid, tnum, ver, chg_id, kid, parts_json, c_len, c_bytes in cv_rows:
            content_versions_out.append(
                {
                    "id": ids.make(o_names[int(oid)], int(tnum)),
                    "owner": o_names[int(oid)],
                    "text_num": int(tnum),
                    "version": int(ver),
                    "change_id": int(chg_id),
                    "kind": k_names[int(kid)],
                    "parts": parts_json,
                    "char_length": int(c_len),
                    "byte_length": int(c_bytes),
                }
            )

    notices_out = [
        {
            "id": int(nid),
            "owner": o_names[int(oid)],
            "notice_num": int(nnum),
            "change_id": int(chg_id),
            "text": ntext,
        }
        for oid, nnum, nid, chg_id, ntext in repo.fetch_notices_by_pks(conn, list(notices_needed))
    ]

    erasures_out = [
        {
            "id": ids.make(o_names[int(r[0])], int(r[1])),
            "owner": o_names[int(r[0])],
            "erasure_num": int(r[1]),
            "change_id": int(r[2]),
            "status": int(r[3]),
            "physical_state": r[4],
            "reason": r[5],
            "needles": r[6],
            "erased": r[7],
            "removed_texts": r[8],
            "cut_texts": r[11],
            "asked_at": r[9].isoformat(),
            "decided_at": None if r[10] is None else r[10].isoformat(),
        }
        for r in repo.fetch_erasures_for_changes(conn, change_ids)
    ]

    snapshots_out = []
    for sr in repo.fetch_snapshots_for_changes(conn, change_ids):
        spk = int(sr[0])
        ss_rows = repo.fetch_snapshot_sets_by_pk(conn, spk)
        snapshots_out.append(
            {
                "id": ids.make(o_names[int(sr[1])], int(sr[2])),
                "owner": o_names[int(sr[1])],
                "snapshot_num": int(sr[2]),
                "name": sr[3],
                "change_id": int(sr[4]),
                "at_change_id": int(sr[5]),
                "made_at": sr[6].isoformat(),
                "origin": sr[7],
                "note": sr[8],
                "texts": int(sr[9]),
                "characters": int(sr[10]),
                "bytes": int(sr[11]),
                "digest": sr[12],
                "summary": sr[13],
                "sets": [
                    {
                        "part": int(p),
                        "owner": o_names[int(oid)],
                        "bound_change_id": int(b),
                        "bitmap_b64": base64.b64encode(bytes(blob)).decode("ascii"),
                        "text_count": int(tc),
                    }
                    for p, oid, b, blob, tc in ss_rows
                ],
            }
        )

    events = [
        {"change_id": int(cid), "kind": kind, "made_at": made_at.isoformat(), "commit_seq": int(seq)}
        for cid, kind, made_at, seq in page
    ]
    return {
        "events": events,
        "next_seq": next_seq,
        "has_more": has_more,
        "licenses": licenses_out,
        "kinds": kinds_out,
        "accounts": accounts_out,
        "notices": notices_out,
        "decisions": decisions_out,
        "texts": texts_out,
        "content_versions": content_versions_out,
        "erasures": erasures_out,
        "snapshots": snapshots_out,
    }


def feed_parts(
    conn: psycopg.Connection,
    reader: ContentReader,
    keys: Sequence[tuple[str, str]],
    *,
    max_response_bytes: int = DEFAULT_MAX_PARTS_RESPONSE_BYTES,
) -> list[dict]:
    """Return base64 raw UTF-8 bytes of requested (text_id, sha256_hex) parts via read_batch."""
    if not keys:
        return []
    o_id_by_name = {v: k for k, v in owner_names(conn).items()}
    parsed_keys: list[tuple[str, str, tuple[int, int, bytes] | None]] = []
    batch_keys: list[tuple[int, int, bytes]] = []
    for text_id, sha_hex in keys:
        oname = ids.owner(text_id)
        tnum = ids.number(text_id)
        oid = o_id_by_name.get(oname)
        if oid is None or tnum is None:
            parsed_keys.append((text_id, sha_hex, None))
            continue
        try:
            digest = bytes.fromhex(sha_hex)
        except ValueError:
            parsed_keys.append((text_id, sha_hex, None))
            continue
        pk = (oid, tnum, digest)
        parsed_keys.append((text_id, sha_hex, pk))
        batch_keys.append(pk)

    raw_map = reader.read_batch(conn, batch_keys, ignore_missing=True) if batch_keys else {}
    results: list[dict] = []
    accumulated_bytes = 0
    for text_id, sha_hex, pk in parsed_keys:
        if pk is None or pk not in raw_map:
            results.append({"id": text_id, "hash": sha_hex, "missing": True})
            continue
        raw = raw_map[pk]
        b64_data = base64.b64encode(raw).decode("ascii")
        if results and accumulated_bytes + len(b64_data) > max_response_bytes:
            break
        accumulated_bytes += len(b64_data)
        results.append({"id": text_id, "hash": sha_hex, "data_b64": b64_data})
    return results
