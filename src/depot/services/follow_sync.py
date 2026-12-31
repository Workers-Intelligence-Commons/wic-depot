"""Follower HTTP synchronization service ordered by commit_seq (zero SQL)."""

import base64
import json

import psycopg
from pyroaring import FrozenBitMap

from ..domain import erasure, ids, kinds, quotes
from ..domain.digest import digest_of
from ..domain.errors import UpstreamUnreachable
from ..domain.status import status_to_str
from ..ports.follow_transport import FollowTransport
from ..ports.segment_store import SegmentStore
from ..repositories import catalog as catalog_repo
from ..repositories import erasure_worker as erasure_worker_repo
from ..repositories import erasures as erasures_repo
from ..repositories import follow_sync as repo
from ..repositories.changes import record_change
from ..repositories.counts import CountDelta, record_deltas
from ..repositories.jobs import enqueue_job
from ..repositories.lookups import ensure_owner, get_about, kind_map, kind_names, owner_id_by_name, owner_names
from ..repositories.segment_compactor import stage_part, write_dedicated_segment
from ..repositories.segment_dicts import ZstdDictStore
from ..repositories.segment_reader import ContentReader
from .erasures import ERASURE_CHANNEL, _store_rewritten_version
from .snapshot_freeze import find_affected_frozen_snapshots

FOLLOW_PARTS_BATCH_SIZE = 4096


def _load_local_versions_best_effort(
    conn: psycopg.Connection,
    cur: psycopg.Cursor,
    reader: ContentReader,
    owner_id: int,
    text_num: int,
) -> tuple[dict[int, str], dict[int, int]]:
    docs: dict[int, str] = {}
    ver_kinds: dict[int, int] = {}
    for ver, kind_id, parts_json in erasures_repo.fetch_content_versions_for_text(cur, owner_id, text_num):
        if not parts_json:
            docs[int(ver)] = ""
            ver_kinds[int(ver)] = int(kind_id)
            continue
        part_keys = [(owner_id, text_num, bytes.fromhex(p["hash"])) for p in parts_json]
        raw_map = reader.read_batch(conn, part_keys, ignore_missing=True)
        if all(pk in raw_map for pk in part_keys):
            docs[int(ver)] = b"".join(raw_map[pk] for pk in part_keys).decode("utf-8")
            ver_kinds[int(ver)] = int(kind_id)
    return docs, ver_kinds


def pull_from_upstream(
    conn: psycopg.Connection,
    store: SegmentStore | None,
    dict_store: ZstdDictStore | None,
    transport: FollowTransport,
    *,
    page_limit: int = 200,
) -> dict:
    """Pull all sealed changes from upstream in commit_seq order."""
    about = get_about(conn)
    local_owner_name = about["name"]
    local_owner_id = owner_id_by_name(conn, local_owner_name)

    head = transport.head()
    upstream_name = head["name"]
    if upstream_name == local_owner_name:
        raise UpstreamUnreachable("follower depot name must differ from upstream depot name")

    since_seq = repo.last_pull_seq(conn, local_owner_id)
    events_applied = 0
    texts_removed = 0
    parts_fetched = 0
    current_seq = since_seq

    while True:
        batch = transport.changes(since_seq=current_seq, limit=page_limit)
        events = batch.get("events") or []
        if not events:
            break

        for snap in batch.get("snapshots", []):
            sets_for_digest = [
                (
                    int(s["part"]),
                    s["owner"],
                    int(s["bound_change_id"]),
                    FrozenBitMap.deserialize(base64.b64decode(s["bitmap_b64"])),
                )
                for s in snap["sets"]
            ]
            if digest_of(sets_for_digest, int(snap["at_change_id"])) != snap["digest"]:
                raise UpstreamUnreachable(f"upstream snapshot {snap['id']} failed digest verification")

        wanted_parts: list[tuple[str, str]] = []
        seen_keys: set[tuple[str, str]] = set()
        for cv in batch.get("content_versions", []):
            for p in cv["parts"]:
                pair = (cv["id"], p["hash"])
                if pair not in seen_keys:
                    seen_keys.add(pair)
                    wanted_parts.append(pair)

        fetched_map: dict[tuple[str, str], bytes] = {}
        if wanted_parts:
            missing_parts = [
                (text_id, sha_hex)
                for text_id, sha_hex in wanted_parts
                if not repo.part_exists_locally(conn, ids.owner(text_id), ids.number(text_id), bytes.fromhex(sha_hex))
            ]
            if missing_parts:
                remaining = list(missing_parts)
                while remaining:
                    chunk = remaining[:FOLLOW_PARTS_BATCH_SIZE]
                    returned = transport.parts(chunk)
                    if not returned:
                        break
                    returned_keys: set[tuple[str, str]] = set()
                    for item in returned:
                        k = (item["id"], item["hash"])
                        returned_keys.add(k)
                        if item.get("missing"):
                            continue
                        fetched_map[k] = base64.b64decode(item["data_b64"])
                        parts_fetched += 1
                    next_remaining = [k for k in remaining if k not in returned_keys]
                    if len(next_remaining) == len(remaining):
                        break
                    remaining = next_remaining

        uploaded_dedicated_keys: list[str] = []
        try:
            with conn.transaction(), conn.cursor() as cur:
                pull_change_id = record_change(cur, "pull")
                lic_id_by_code, kind_id_by_name = repo.sync_reference_lookups(
                    cur, batch.get("licenses", []), batch.get("kinds", [])
                )

                upstream_owner_id = ensure_owner(cur, upstream_name)
                account_id_map: dict[int, int] = {
                    int(acct["id"]): repo.map_upstream_account(cur, upstream_owner_id, int(acct["id"]))
                    for acct in batch.get("accounts", [])
                }
                notice_pk_by_upstream_id = repo.sync_notices(cur, batch.get("notices", []), pull_change_id)

                # Compute cuts on follower-local quoting conversations BEFORE deleting or overwriting upstream texts.
                admitted_erasures = [er for er in batch.get("erasures", []) if int(er["status"]) == 1]
                quote_docs: dict[str, dict[int, str]] = {}
                local_quote_cuts: dict[str, dict[int, str]] = {}
                local_quote_pairs: dict[str, tuple[int, int]] = {}
                local_quote_kinds: dict[str, dict[int, int]] = {}
                quoted_sources_by_cid: dict[str, set[str]] = {}
                if admitted_erasures:
                    gone_ids: set[str] = {
                        rem_id for er in admitted_erasures for rem_id in (er.get("removed_texts") or [])
                    }
                    all_erased_entries: list[dict] = [
                        entry
                        for er in admitted_erasures
                        for entry in (er.get("erased") or [])
                        if isinstance(entry, dict) and "length" in entry and "hash_a" in entry
                    ]
                    touched_upstream_ids = set(gone_ids)
                    for er in admitted_erasures:
                        for needle in er.get("needles") or []:
                            if isinstance(needle, dict) and "text" in needle:
                                touched_upstream_ids.add(needle["text"])
                    touched_pairs = repo.resolve_existing_pairs_by_ids(cur, touched_upstream_ids)
                    raw_quoting = erasures_repo.fetch_quoting_conversations(cur, touched_pairs) if touched_pairs else []
                    incoming_cv_pairs = {(cv["owner"], int(cv["text_num"])) for cv in batch.get("content_versions", [])}
                    o_names = owner_names(cur)
                    target_quoting: list[tuple[str, int, int]] = []
                    for c_oid, c_num in raw_quoting:
                        c_oname = o_names[c_oid]
                        cid = ids.make(c_oname, c_num)
                        if cid in gone_ids or (c_oname, c_num) in incoming_cv_pairs:
                            continue
                        target_quoting.append((cid, c_oid, c_num))
                    if target_quoting and (gone_ids or all_erased_entries):
                        local_reader = ContentReader(store, dict_store)
                        pre_erasure_versions: dict[str, dict[int, str]] = {}
                        for t_oid, t_num in touched_pairs:
                            tid = ids.make(o_names[t_oid], t_num)
                            if tid in gone_ids:
                                continue
                            t_docs, _t_kinds = _load_local_versions_best_effort(conn, cur, local_reader, t_oid, t_num)
                            if t_docs:
                                pre_erasure_versions[tid] = t_docs
                        # Any non-gone touched source lacking local pre-erasure text cannot be aligned;
                        # treat it conservatively as gone so overlapping excerpt fragments are cleared.
                        missing_pre_erasure_ids = {
                            tid
                            for tid in touched_upstream_ids
                            if tid not in gone_ids and tid not in pre_erasure_versions
                        }
                        quote_docs = {}
                        for cid, c_oid, c_num in target_quoting:
                            c_docs, c_kinds = _load_local_versions_best_effort(conn, cur, local_reader, c_oid, c_num)
                            if c_docs:
                                quote_docs[cid] = c_docs
                                local_quote_pairs[cid] = (c_oid, c_num)
                                local_quote_kinds[cid] = c_kinds
                                src_set: set[str] = set()
                                for doc_str in c_docs.values():
                                    src_set.update(quotes.quoted(json.loads(doc_str)))
                                quoted_sources_by_cid[cid] = src_set
                        if quote_docs:
                            local_quote_cuts = erasure.cut_hashed(
                                quote_docs,
                                pre_erasure_versions,
                                all_erased_entries,
                                gone_ids | missing_pre_erasure_ids,
                            )

                deltas: list[CountDelta] = []
                erasure_invalidated: set[tuple[int, int]] = set()
                admitted_erasure_pks: list[int] = []
                removed_by_er_pk: dict[int, set[str]] = {}
                needles_by_er_pk: dict[int, set[str]] = {}
                cut_texts_by_er_pk: dict[int, set[str]] = {}
                erased_by_er_pk: dict[int, list[dict]] = {}
                erasure_jobs_to_enqueue: set[int] = set()
                for er in batch.get("erasures", []):
                    er_pk = repo.upsert_follower_erasure(cur, er, pull_change_id)
                    if int(er["status"]) == 1:
                        admitted_erasure_pks.append(er_pk)
                        removed_by_er_pk[er_pk] = set(er.get("removed_texts") or [])
                        needles_by_er_pk[er_pk] = {
                            n["text"]
                            for n in (er.get("needles") or [])
                            if isinstance(n, dict) and "text" in n
                        }
                        cut_texts_by_er_pk[er_pk] = set(er.get("cut_texts") or [])
                        erased_by_er_pk[er_pk] = [
                            {"length": int(e["length"]), "hash_a": bytes.fromhex(e["hash_a"])}
                            for e in (er.get("erased") or [])
                            if isinstance(e, dict) and "length" in e and "hash_a" in e
                        ]
                        aff_segs: set[int] = set()
                        repack_tbls: set[str] = set()
                        rem_pairs: list[tuple[int, int]] = []
                        cand_notices: set[int] = set()
                        for rem_id in er.get("removed_texts") or []:
                            rem_oid = ensure_owner(cur, ids.owner(rem_id))
                            rem_num = ids.number(rem_id)
                            if rem_num is None:
                                continue
                            rem_pairs.append((rem_oid, rem_num))
                            erasure_invalidated.add((rem_oid, rem_num))
                            deleted, notices, segs, tables, del_deltas = repo.remove_text_for_follower_erasure(
                                cur, rem_oid, rem_num
                            )
                            texts_removed += deleted
                            cand_notices.update(notices)
                            aff_segs.update(segs)
                            repack_tbls.update(tables)
                            deltas.extend(del_deltas)
                        # Global lock order: erasures -> texts_current -> erasures_admitted.
                        repo.ensure_erasure_admitted_seq(cur, er_pk)
                        orphaned_n = erasures_repo.delete_orphaned_notices(cur, list(cand_notices))
                        if orphaned_n:
                            repack_tbls.add("notices")
                        aff_snaps = find_affected_frozen_snapshots(cur, rem_pairs, [], orphaned_n) if rem_pairs else []
                        erasures_repo.enqueue_erasure_followup_tasks(cur, er_pk, aff_segs, aff_snaps, repack_tbls)
                        if aff_segs or aff_snaps or repack_tbls:
                            repo.set_erasure_state(cur, er_pk, "pending")
                            erasure_jobs_to_enqueue.add(er_pk)
                        else:
                            rem_seg, rem_snap, rem_rep, rem_obs = erasure_worker_repo.count_remaining_tasks(cur, er_pk)
                            if rem_seg or rem_snap or rem_rep or rem_obs:
                                erasure_jobs_to_enqueue.add(er_pk)
                            else:
                                repo.set_erasure_state(cur, er_pk, "completed", completed=True)

                post_cut_pairs: list[tuple[int, int]] = []
                invalidated_cv_ids: set[str] = set()
                post_cut_segments: set[int] = set()
                post_cut_deleted_staging = False
                local_cut_ids: list[str] = []
                local_cut_repack_tables: set[str] = set()

                if local_quote_cuts:
                    kind_schemas = kind_map(cur)
                    k_names_map = kind_names(cur)
                    lic_code_by_id, tag_name_by_id, _ = erasures_repo.fetch_lookup_name_maps(cur)
                    for cid, ver_updates in sorted(local_quote_cuts.items()):
                        if not ver_updates:
                            continue
                        c_oid, c_num = local_quote_pairs[cid]
                        erasures_repo.lock_texts_for_update(cur, [(c_oid, c_num)])
                        ek = ids.export_key(cid)
                        kept_hashes: set[bytes] = set()
                        for ver, parts_json in erasures_repo.fetch_version_parts_for_text(cur, c_oid, c_num):
                            if ver not in ver_updates:
                                for p in parts_json:
                                    kept_hashes.add(bytes.fromhex(p["hash"]))
                        latest_ver_stats: dict[int, tuple[int, int]] = {}
                        for ver, new_text in ver_updates.items():
                            k_name = k_names_map[local_quote_kinds[cid][int(ver)]]
                            _, schema = kind_schemas[k_name]
                            kinds.check_content(k_name, schema, new_text)
                            part_list, char_len, byte_len, new_hashes = _store_rewritten_version(
                                conn,
                                cur,
                                store,
                                dict_store,
                                owner_id=c_oid,
                                text_num=c_num,
                                export_key=ek,
                                new_text=new_text,
                                dict_id=None,
                                uploaded_keys=uploaded_dedicated_keys,
                            )
                            kept_hashes.update(new_hashes)
                            latest_ver_stats[int(ver)] = (char_len, byte_len)
                            erasures_repo.update_content_version_after_cut(
                                cur,
                                owner_id=c_oid,
                                text_num=c_num,
                                version=int(ver),
                                part_list=part_list,
                                char_len=char_len,
                                byte_len=byte_len,
                                change_id=pull_change_id,
                            )
                            local_cut_repack_tables.add("content_versions")
                            catalog_repo.index_quotes(cur, c_oid, c_num, int(ver), new_text)
                        segs, tables = erasures_repo.delete_unreferenced_locations(cur, c_oid, c_num, kept_hashes)
                        post_cut_segments.update(segs)
                        local_cut_repack_tables.update(tables)
                        cur_row, new_chars, new_bytes, hist_updated = erasures_repo.sync_current_text_after_cut(
                            cur, c_oid, c_num, pull_change_id, latest_ver_stats
                        )
                        if hist_updated:
                            local_cut_repack_tables.add("texts_history")
                        if cur_row is not None:
                            _c_rev, c_status, c_kind, _c_ver, c_len, c_bytes, c_tags, c_lics = cur_row
                            local_cut_repack_tables.add("texts_current")
                            d_chars = new_chars - int(c_len)
                            d_bytes = new_bytes - int(c_bytes)
                            if d_chars or d_bytes:
                                s_str = status_to_str(int(c_status))
                                k_str = k_names_map[int(c_kind)]
                                deltas.append(CountDelta("texts", "", 0, d_chars, d_bytes))
                                deltas.append(CountDelta("status", s_str, 0, d_chars, d_bytes))
                                deltas.append(CountDelta("kind", k_str, 0, d_chars, d_bytes))
                                for tag_id in c_tags:
                                    deltas.append(CountDelta("tag", tag_name_by_id[int(tag_id)], 0, d_chars, d_bytes))
                                for lic_id in c_lics:
                                    deltas.append(
                                        CountDelta("license", lic_code_by_id[int(lic_id)], 0, d_chars, d_bytes)
                                    )
                        erasure_invalidated.add((c_oid, c_num))
                        post_cut_pairs.append((c_oid, c_num))
                        local_cut_ids.append(cid)

                for cv in batch.get("content_versions", []):
                    c_oid = ensure_owner(cur, cv["owner"])
                    c_num = int(cv["text_num"])
                    ek = ids.export_key(cv["id"])
                    for p in cv["parts"]:
                        raw = fetched_map.get((cv["id"], p["hash"]))
                        if raw is None:
                            continue
                        if len(raw) >= catalog_repo.DEDICATED_PART_THRESHOLD and store is not None:
                            write_dedicated_segment(
                                conn,
                                store,
                                owner_id=c_oid,
                                text_num=c_num,
                                export_key=ek,
                                data=raw,
                                codec="none",
                                uploaded_keys=uploaded_dedicated_keys,
                            )
                        else:
                            stage_part(
                                cur,
                                owner_id=c_oid,
                                text_num=c_num,
                                export_key=ek,
                                raw_data=raw,
                                codec="zstd",
                                dict_store=dict_store,
                                conn_for_dict=conn,
                            )
                    invalidated, stale_segments, deleted_staging = repo.upsert_content_version_and_find_stale(
                        cur,
                        c_oid=c_oid,
                        c_num=c_num,
                        version=int(cv["version"]),
                        pull_change_id=pull_change_id,
                        kind_id=kind_id_by_name[cv["kind"]],
                        parts_json=cv["parts"],
                        char_length=int(cv["char_length"]),
                        byte_length=int(cv["byte_length"]),
                    )
                    if invalidated:
                        erasure_invalidated.add((c_oid, c_num))
                        post_cut_pairs.append((c_oid, c_num))
                        invalidated_cv_ids.add(cv["id"])
                    if stale_segments:
                        post_cut_segments.update(stale_segments)
                    if deleted_staging:
                        post_cut_deleted_staging = True
                    if cv["kind"] == "conversation":
                        part_blobs: list[bytes] = []
                        complete = True
                        for p in cv["parts"]:
                            raw = fetched_map.get((cv["id"], p["hash"]))
                            if raw is None and store is not None:
                                try:
                                    raw = ContentReader(store, dict_store).read_part(
                                        conn, c_oid, c_num, bytes.fromhex(p["hash"])
                                    )
                                except Exception:
                                    raw = None
                            if raw is None:
                                complete = False
                                break
                            part_blobs.append(raw)
                        if complete and part_blobs:
                            catalog_repo.index_quotes(
                                cur, c_oid, c_num, int(cv["version"]), b"".join(part_blobs).decode("utf-8")
                            )

                if post_cut_pairs or post_cut_segments or local_cut_ids:
                    post_cut_snaps = find_affected_frozen_snapshots(cur, [], post_cut_pairs, []) if post_cut_pairs else []
                    cut_repack = {"content_versions", "content_locations", "texts_current"} | local_cut_repack_tables
                    if post_cut_deleted_staging:
                        cut_repack.add("content_staging")

                    matched_pks_by_cid: dict[str, list[int]] = {}
                    post_cut_erasure_pks: set[int] = set()
                    for cid in local_cut_ids:
                        cid_sources = quoted_sources_by_cid.get(cid, set())
                        pre_docs = quote_docs.get(cid, {})
                        pre_strings = [
                            s
                            for doc_str in pre_docs.values()
                            for s in erasure.conversation_texts(json.loads(doc_str))
                        ]
                        changed_sources: set[str] = set()
                        for ver, new_text in local_quote_cuts.get(cid, {}).items():
                            old_text = pre_docs.get(ver)
                            if old_text is None:
                                continue
                            pre_sels: dict[str, list[tuple[str, str, str]]] = {}
                            post_sels: dict[str, list[tuple[str, str, str]]] = {}
                            for blk in quotes.excerpts(json.loads(old_text)):
                                sel = blk["selector"]
                                pre_sels.setdefault(blk["source"], []).append(
                                    (sel.get("prefix", ""), sel.get("exact", ""), sel.get("suffix", ""))
                                )
                            for blk in quotes.excerpts(json.loads(new_text)):
                                sel = blk["selector"]
                                post_sels.setdefault(blk["source"], []).append(
                                    (sel.get("prefix", ""), sel.get("exact", ""), sel.get("suffix", ""))
                                )
                            for src in set(pre_sels) | set(post_sels):
                                if pre_sels.get(src) != post_sels.get(src):
                                    changed_sources.add(src)
                        matched_pks = [
                            er_pk
                            for er_pk in admitted_erasure_pks
                            if (cid_sources & removed_by_er_pk.get(er_pk, set()))
                            or (
                                erased_by_er_pk.get(er_pk)
                                and erasure.holds_erased(pre_strings, erased_by_er_pk[er_pk])
                            )
                            or (changed_sources & needles_by_er_pk.get(er_pk, set()))
                        ]
                        matched_pks_by_cid[cid] = matched_pks
                        post_cut_erasure_pks.update(matched_pks)

                    if invalidated_cv_ids:
                        for er_pk in admitted_erasure_pks:
                            if (needles_by_er_pk.get(er_pk, set()) | cut_texts_by_er_pk.get(er_pk, set())) & invalidated_cv_ids:
                                post_cut_erasure_pks.add(er_pk)

                    if not post_cut_erasure_pks:
                        if admitted_erasure_pks:
                            post_cut_erasure_pks.add(admitted_erasure_pks[-1])
                        else:
                            post_cut_erasure_pks.add(
                                repo.insert_post_cut_erasure_tasks(cur, local_owner_id, pull_change_id)
                            )

                    ordered_post_cut_pks = sorted(post_cut_erasure_pks)
                    for er_pk in ordered_post_cut_pks:
                        repo.set_erasure_state(cur, er_pk, "pending")
                        erasures_repo.enqueue_erasure_followup_tasks(
                            cur, er_pk, post_cut_segments, post_cut_snaps, cut_repack
                        )
                        erasure_jobs_to_enqueue.add(er_pk)

                    fallback_er_pk = ordered_post_cut_pks[-1]
                    for cid in local_cut_ids:
                        targets = matched_pks_by_cid.get(cid) or [fallback_er_pk]
                        for er_pk in targets:
                            repo.append_erasure_cut_texts(cur, er_pk, [cid])

                for eid in sorted(erasure_jobs_to_enqueue):
                    enqueue_job(
                        cur,
                        kind="erasure",
                        spec={"erasure_id": eid},
                        priority=1,
                        dedup_key=f"erasure:{eid}",
                        ignore_existing=True,
                    )

                for t in batch.get("texts", []):
                    deltas.extend(
                        repo.upsert_text_state(
                            cur,
                            t,
                            pull_change_id=pull_change_id,
                            lic_id_by_code=lic_id_by_code,
                            kind_id_by_name=kind_id_by_name,
                            notice_pk_by_upstream_id=notice_pk_by_upstream_id,
                        )
                    )

                for dec in batch.get("decisions", []):
                    up_aid = int(dec["account_id"])
                    local_aid = account_id_map.get(up_aid)
                    if local_aid is None:
                        local_aid = repo.map_upstream_account(cur, upstream_owner_id, up_aid)
                        account_id_map[up_aid] = local_aid
                    deltas.extend(repo.upsert_decision_and_targets(cur, dec, local_aid, pull_change_id))

                for snap in batch.get("snapshots", []):
                    repo.upsert_snapshot_with_sets(cur, snap, pull_change_id)

                record_deltas(cur, deltas)
                current_seq = int(batch["next_seq"])
                repo.record_pull(cur, local_owner_id, pull_change_id, upstream_name, current_seq)
                if erasure_invalidated:
                    erasures_repo.notify_erasure(cur, ERASURE_CHANNEL, 0, erasure_invalidated)
                events_applied += len(events)
        except BaseException:
            if store is not None:
                for key in uploaded_dedicated_keys:
                    try:
                        store.delete(key)
                    except Exception:
                        pass
            raise

        if not batch.get("has_more"):
            break

    return {
        "events_applied": events_applied,
        "new_commit_seq": current_seq,
        "texts_removed": texts_removed,
        "parts_fetched": parts_fetched,
    }
