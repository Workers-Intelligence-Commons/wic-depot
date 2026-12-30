"""Erasure request recording and transactional logical erasure orchestration (zero SQL)."""

from collections import defaultdict
from collections.abc import Callable, Sequence

import psycopg

from ..domain import erasure, ids, kinds, parts, policy
from ..domain.errors import NotFound, Refused
from ..domain.policy import combine_status
from ..domain.status import ADMITTED, UNDER_REVIEW, status_to_int, status_to_str
from ..ports.segment_store import SegmentStore
from ..repositories import catalog as catalog_repo
from ..repositories import erasures as repo
from ..repositories.changes import record_change
from ..repositories.counts import CountDelta, record_deltas
from ..repositories.jobs import enqueue_job
from ..repositories.lookups import get_about, kind_map, kind_names, next_id, owner_id_by_name, owner_names, parse_entity_id
from ..repositories.segment_compactor import stage_part, write_dedicated_segment
from ..repositories.segment_dicts import ZstdDictStore
from ..repositories.segment_reader import ContentReader

ERASURE_CHANNEL = "wic_depot_erasure"

SnapshotFinder = Callable[
    [psycopg.Cursor, list[tuple[int, int]], list[tuple[int, int]], list[int]],
    list[str],
]


def _serialize_needles(needles: Sequence[erasure.Needle]) -> list[dict]:
    return [
        {"text": n.text, "start": n.start, "end": n.end, "field": n.field, "version": int(n.version)}
        for n in needles
    ]


def _deserialize_needles(raw: list[dict]) -> list[erasure.Needle]:
    return [
        erasure.Needle(
            text=item["text"],
            start=item["start"],
            end=item["end"],
            field=item.get("field"),
            version=int(item["version"]),
        )
        for item in raw
    ]


def _load_version_text(
    conn: psycopg.Connection,
    reader: ContentReader,
    owner_id: int,
    text_num: int,
    parts_json: list[dict],
) -> str:
    if not parts_json:
        return ""
    part_keys = [(owner_id, text_num, bytes.fromhex(p["hash"])) for p in parts_json]
    raw_map = reader.read_batch(conn, part_keys)
    return b"".join(raw_map[k] for k in part_keys).decode("utf-8")


def _load_all_versions(
    conn: psycopg.Connection,
    reader: ContentReader,
    owner_id: int,
    text_num: int,
) -> tuple[dict[int, str], dict[int, int]]:
    rows = repo.fetch_content_versions_for_text(conn, owner_id, text_num)
    docs: dict[int, str] = {}
    version_kinds: dict[int, int] = {}
    for ver, kind_id, parts_json in rows:
        docs[int(ver)] = _load_version_text(conn, reader, owner_id, text_num, parts_json)
        version_kinds[int(ver)] = int(kind_id)
    return docs, version_kinds


def ask_erasure(
    conn: psycopg.Connection,
    reader: ContentReader,
    needles: Sequence[erasure.Needle],
    *,
    reason: str | None = None,
) -> str:
    """Validate and record an erasure request without copying any raw text or titles."""
    if not needles:
        raise Refused("an erasure request must include at least one needle")

    k_names = kind_names(conn)
    for needle in needles:
        owner_id, text_num = parse_entity_id(conn, needle.text)
        row = repo.fetch_content_version_kind_and_parts(conn, owner_id, text_num, int(needle.version))
        if row is None:
            raise NotFound(f"content version {needle.version} of {needle.text} not found")
        kind_name = k_names[int(row[0])]
        full_text = _load_version_text(conn, reader, owner_id, text_num, row[1])
        check_row = {
            "kind": kind_name,
            "text": full_text if kind_name == kinds.PLAIN else None,
            "content": full_text if kind_name != kinds.PLAIN else None,
        }
        erasure.check_needle(check_row, needle)

    about = get_about(conn)
    owner_name = about["name"]
    stored_reason = None if reason is None else reason.strip()

    with conn.transaction(), conn.cursor() as cur:
        owner_id = owner_id_by_name(cur, owner_name)
        change_id = record_change(cur, "erasure_ask")
        e_num = next_id(cur, "erasures")
        repo.insert_erasure_request(
            cur,
            owner_id=owner_id,
            erasure_num=e_num,
            change_id=change_id,
            status_code=UNDER_REVIEW,
            reason=stored_reason,
            needles=_serialize_needles(needles),
        )
    return ids.make(owner_name, e_num)


def get_erasure(conn: psycopg.Connection, erasure_id: str) -> dict:
    owner_id, erasure_num = parse_entity_id(conn, erasure_id)
    row = repo.fetch_erasure_row(conn, owner_id, erasure_num)
    if row is None:
        raise NotFound(f"erasure {erasure_id} not found")
    return {
        "pk": int(row[0]),
        "id": erasure_id,
        "change_id": int(row[1]),
        "status": status_to_str(int(row[2])),
        "physical_state": row[3],
        "reason": row[4],
        "needles": row[5],
        "erased": row[6],
        "removed_texts": row[7],
        "decision_ids": [int(x) for x in (row[8] or [])],
        "asked_at": row[9].isoformat(),
        "decided_at": None if row[10] is None else row[10].isoformat(),
        "physical_completed_at": None if row[11] is None else row[11].isoformat(),
    }


def list_erasures(conn: psycopg.Connection, *, limit: int = 50) -> list[dict]:
    owners = owner_names(conn)
    return [
        {
            "pk": int(r[0]),
            "id": ids.make(owners[int(r[1])], int(r[2])),
            "status": status_to_str(int(r[3])),
            "physical_state": r[4],
            "reason": r[5],
            "asked_at": r[6].isoformat(),
            "decided_at": None if r[7] is None else r[7].isoformat(),
            "physical_completed_at": None if r[8] is None else r[8].isoformat(),
        }
        for r in repo.list_erasure_rows(conn, limit)
    ]


def _store_rewritten_version(
    conn: psycopg.Connection,
    cur: psycopg.Cursor,
    store: SegmentStore | None,
    dict_store: ZstdDictStore | None,
    *,
    owner_id: int,
    text_num: int,
    export_key: int,
    new_text: str,
    dict_id: int | None,
) -> tuple[list[dict], int, int, set[bytes]]:
    listed: list[dict] = []
    total_chars = 0
    total_bytes = 0
    kept_hashes: set[bytes] = set()
    for part in parts.parted(new_text):
        raw = part.value.encode("utf-8")
        if len(raw) >= catalog_repo.DEDICATED_PART_THRESHOLD and store is not None:
            sha, raw_len, _ = write_dedicated_segment(
                conn,
                store,
                owner_id=owner_id,
                text_num=text_num,
                export_key=export_key,
                data=raw,
                codec="none",
            )
        else:
            sha, raw_len = stage_part(
                cur,
                owner_id=owner_id,
                text_num=text_num,
                export_key=export_key,
                raw_data=raw,
                codec="zstd",
                dict_store=dict_store,
                dict_id=dict_id,
                conn_for_dict=conn,
            )
        listed.append({"hash": sha.hex(), "length": part.length})
        kept_hashes.add(sha)
        total_chars += part.length
        total_bytes += raw_len
    return listed, total_chars, total_bytes, kept_hashes


def decide_erasure(
    conn: psycopg.Connection,
    store: SegmentStore | None,
    dict_store: ZstdDictStore | None,
    reader: ContentReader,
    account_id: int,
    erasure_id: str,
    status_str: str,
    *,
    reason: str | None = None,
    snapshot_finder: SnapshotFinder | None = None,
    dict_id: int | None = None,
) -> dict:
    """Decide an erasure request; if admitted, logically cut/remove content and queue physical cleanup."""
    new_code = status_to_int(status_str)
    if reason is not None and policy.starts_over(reason):
        raise Refused("reason must not begin with a reserved depot prefix")
    stored_reason = (
        policy.review_again(reason) if new_code == UNDER_REVIEW else (None if reason is None else reason.strip())
    )

    e_owner_id, e_num = parse_entity_id(conn, erasure_id)
    about = get_about(conn)
    owner_name = about["name"]
    kind_schemas = kind_map(conn)
    k_names = kind_names(conn)
    o_names = owner_names(conn)

    row = repo.fetch_erasure_for_decision(conn, e_owner_id, e_num)
    if row is None:
        raise NotFound(f"erasure {erasure_id} not found")
    erasure_pk, old_status, raw_needles, _old_dec_ids, _phys_state = (
        int(row[0]), int(row[1]), row[2], list(row[3] or []), row[4]
    )
    resulting = combine_status(old_status, new_code, stored_reason)

    if resulting != ADMITTED or old_status == ADMITTED:
        with conn.transaction(), conn.cursor() as cur:
            depot_owner_id = owner_id_by_name(cur, owner_name)
            change_id = record_change(cur, "erasure_decide")
            dec_id, _dec_num = catalog_repo.insert_decision_row(
                cur,
                owner_id=depot_owner_id,
                change_id=change_id,
                account_id=account_id,
                status_code=new_code,
                reason=stored_reason,
            )
            repo.update_erasure_decision_only(cur, erasure_pk, resulting, dec_id)
        return get_erasure(conn, erasure_id)

    needles = _deserialize_needles(raw_needles)
    pair_by_id: dict[str, tuple[int, int]] = {}
    docs_by_id: dict[str, dict[int, str]] = {}
    kind_by_ver: dict[str, dict[int, int]] = {}
    item_ids: set[str] = set()
    plain_ids: set[str] = set()

    for n in needles:
        if n.text in docs_by_id:
            continue
        t_owner, t_num = parse_entity_id(conn, n.text)
        pair_by_id[n.text] = (t_owner, t_num)
        docs, kmap = _load_all_versions(conn, reader, t_owner, t_num)
        if not docs:
            continue
        docs_by_id[n.text] = docs
        kind_by_ver[n.text] = kmap
        sample_kind = k_names[next(iter(kmap.values()))]
        if sample_kind == kinds.PLAIN:
            plain_ids.add(n.text)
        else:
            item_ids.add(n.text)

    live_needles = [n for n in needles if n.text in docs_by_id]
    cut_map, removed_ids, passage_results = erasure.carried_out(docs_by_id, live_needles, items=item_ids)
    removed_set = set(removed_ids)

    rewritten_texts: dict[str, dict[int, str]] = defaultdict(dict)
    erased_spans_by_plain: dict[str, dict[int, list[tuple[int, int]]]] = {}
    for text_id, ver_map in cut_map.items():
        for ver, result in ver_map.items():
            k_name = k_names[kind_by_ver[text_id][ver]]
            if text_id in item_ids:
                new_text = result
                _, schema = kind_schemas[k_name]
                kinds.check_content(k_name, schema, new_text)
            else:
                orig = docs_by_id[text_id][ver]
                new_text = "".join(orig[a:b] for a, b in result)
                erased_spans_by_plain.setdefault(text_id, {})[ver] = erasure.erased_places(result, len(orig))
            rewritten_texts[text_id][ver] = new_text

    touched_plain_pairs = [pair_by_id[tid] for tid in plain_ids]
    quote_docs: dict[str, dict[int, str]] = {}
    quote_kinds: dict[str, dict[int, int]] = {}
    if touched_plain_pairs:
        for c_owner, c_num in repo.fetch_quoting_conversations(conn, touched_plain_pairs):
            cid = ids.make(o_names[c_owner], c_num)
            if cid in removed_set:
                continue
            pair_by_id[cid] = (c_owner, c_num)
            base_docs, base_kinds = _load_all_versions(conn, reader, c_owner, c_num)
            if cid in rewritten_texts:
                for ver, updated_str in rewritten_texts[cid].items():
                    base_docs[ver] = updated_str
            if base_docs:
                quote_docs[cid] = base_docs
                quote_kinds[cid] = base_kinds

    if quote_docs:
        partial_passages = [
            p_text for passage, p_text, _place in passage_results if passage.start is not None and isinstance(p_text, str)
        ]
        plain_versions = {tid: docs_by_id[tid] for tid in plain_ids if tid not in removed_set}
        gone_plain = plain_ids & removed_set
        quote_cuts = erasure.cut_quotes(quote_docs, plain_versions, erased_spans_by_plain, gone_plain, partial_passages)
        for cid, ver_map in quote_cuts.items():
            for ver, new_text in ver_map.items():
                k_name = k_names[quote_kinds[cid][ver]]
                _, schema = kind_schemas[k_name]
                kinds.check_content(k_name, schema, new_text)
                rewritten_texts[cid][ver] = new_text
                if cid not in kind_by_ver:
                    kind_by_ver[cid] = quote_kinds[cid]

    erased_entries: list[dict] = []
    for passage, p_text, place in passage_results:
        digest = erasure.named(p_text if isinstance(p_text, str) else str(p_text))
        erased_entries.append(
            {
                "needle": passage.needles[0],
                "at": place,
                "length": digest["length"],
                "hash_a": digest["hash_a"].hex(),
                "hash_b": digest["hash_b"].hex(),
            }
        )

    affected_segment_ids: set[int] = set()
    repack_tables: set[str] = set()
    invalidated_pairs: set[tuple[int, int]] = set()
    removed_pairs: list[tuple[int, int]] = []
    cut_pairs: list[tuple[int, int]] = []
    candidate_notice_ids: list[int] = []
    deltas: list[CountDelta] = []

    with conn.transaction(), conn.cursor() as cur:
        depot_owner_id = owner_id_by_name(cur, owner_name)
        change_id = record_change(cur, "erasure")
        dec_id, _dec_num = catalog_repo.insert_decision_row(
            cur,
            owner_id=depot_owner_id,
            change_id=change_id,
            account_id=account_id,
            status_code=new_code,
            reason=stored_reason,
        )
        lic_code_by_id, tag_name_by_id, score_name_by_id = repo.fetch_lookup_name_maps(cur)

        for tid in removed_ids:
            t_owner, t_num = pair_by_id[tid]
            invalidated_pairs.add((t_owner, t_num))
            removed_pairs.append((t_owner, t_num))
            cur_row, notices, segs, del_scores, tables = repo.delete_whole_text(cur, t_owner, t_num)
            candidate_notice_ids.extend(notices)
            affected_segment_ids.update(segs)
            repack_tables.update(tables)
            if cur_row is not None:
                c_status, c_kind, c_len, c_bytes, c_tags, c_lics, _c_decs, _c_notice = cur_row
                s_str = status_to_str(int(c_status))
                k_str = k_names[int(c_kind)]
                deltas.append(CountDelta("texts", "", -1, -int(c_len), -int(c_bytes)))
                deltas.append(CountDelta("status", s_str, -1, -int(c_len), -int(c_bytes)))
                deltas.append(CountDelta("kind", k_str, -1, -int(c_len), -int(c_bytes)))
                for tag_id in c_tags:
                    deltas.append(CountDelta("tag", tag_name_by_id[int(tag_id)], -1, -int(c_len), -int(c_bytes)))
                for lic_id in c_lics:
                    deltas.append(CountDelta("license", lic_code_by_id[int(lic_id)], -1, -int(c_len), -int(c_bytes)))
            for sid in del_scores:
                deltas.append(CountDelta("score", score_name_by_id[sid], -1, 0, 0))

        for tid, ver_updates in rewritten_texts.items():
            if tid in removed_set or not ver_updates:
                continue
            t_owner, t_num = pair_by_id[tid]
            invalidated_pairs.add((t_owner, t_num))
            cut_pairs.append((t_owner, t_num))
            ek = ids.export_key(tid)

            kept_hashes: set[bytes] = set()
            for ver, parts_json in repo.fetch_version_parts_for_text(cur, t_owner, t_num):
                if ver not in ver_updates:
                    for p in parts_json:
                        kept_hashes.add(bytes.fromhex(p["hash"]))

            latest_ver_stats: dict[int, tuple[int, int]] = {}
            for ver, new_text in ver_updates.items():
                part_list, char_len, byte_len, new_hashes = _store_rewritten_version(
                    conn,
                    cur,
                    store,
                    dict_store,
                    owner_id=t_owner,
                    text_num=t_num,
                    export_key=ek,
                    new_text=new_text,
                    dict_id=dict_id,
                )
                kept_hashes.update(new_hashes)
                latest_ver_stats[int(ver)] = (char_len, byte_len)
                repo.update_content_version_after_cut(
                    cur,
                    owner_id=t_owner,
                    text_num=t_num,
                    version=int(ver),
                    part_list=part_list,
                    char_len=char_len,
                    byte_len=byte_len,
                    change_id=change_id,
                )
                repack_tables.add("content_versions")
                k_name = k_names[kind_by_ver[tid][int(ver)]]
                if k_name == "conversation":
                    catalog_repo.index_quotes(cur, t_owner, t_num, int(ver), new_text)

            segs, tables = repo.delete_unreferenced_locations(cur, t_owner, t_num, kept_hashes)
            affected_segment_ids.update(segs)
            repack_tables.update(tables)

            synced = repo.sync_current_text_after_cut(cur, t_owner, t_num, change_id, latest_ver_stats)
            if synced is not None:
                cur_row, new_chars, new_bytes = synced
                _c_rev, c_status, c_kind, _c_ver, c_len, c_bytes, c_tags, c_lics = cur_row
                repack_tables.add("texts_current")
                d_chars = new_chars - int(c_len)
                d_bytes = new_bytes - int(c_bytes)
                if d_chars or d_bytes:
                    s_str = status_to_str(int(c_status))
                    k_str = k_names[int(c_kind)]
                    deltas.append(CountDelta("texts", "", 0, d_chars, d_bytes))
                    deltas.append(CountDelta("status", s_str, 0, d_chars, d_bytes))
                    deltas.append(CountDelta("kind", k_str, 0, d_chars, d_bytes))
                    for tag_id in c_tags:
                        deltas.append(CountDelta("tag", tag_name_by_id[int(tag_id)], 0, d_chars, d_bytes))
                    for lic_id in c_lics:
                        deltas.append(CountDelta("license", lic_code_by_id[int(lic_id)], 0, d_chars, d_bytes))

        orphaned_notice_ids = repo.delete_orphaned_notices(cur, candidate_notice_ids)
        if orphaned_notice_ids:
            repack_tables.add("notices")

        snapshot_ids = (
            snapshot_finder(cur, removed_pairs, cut_pairs, orphaned_notice_ids)
            if snapshot_finder is not None
            else []
        )
        repo.enqueue_erasure_followup_tasks(cur, erasure_pk, affected_segment_ids, snapshot_ids, repack_tables)
        repo.mark_erasure_admitted(
            cur,
            erasure_pk=erasure_pk,
            status_code=ADMITTED,
            erased_entries=erased_entries,
            removed_ids=removed_ids,
            decision_id=dec_id,
        )
        enqueue_job(
            cur,
            kind="erasure",
            spec={"erasure_id": erasure_pk},
            priority=1,
            dedup_key=f"erasure:{erasure_pk}",
            account_id=account_id,
        )
        record_deltas(cur, deltas)
        repo.notify_erasure(cur, ERASURE_CHANNEL, erasure_pk, invalidated_pairs)

    for t_owner, t_num in invalidated_pairs:
        reader.invalidate_text(t_owner, t_num)

    return get_erasure(conn, erasure_id)
