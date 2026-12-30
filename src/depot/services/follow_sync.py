"""Follower HTTP synchronization service ordered by commit_seq (zero SQL)."""

import base64

import psycopg
from pyroaring import FrozenBitMap

from ..domain import ids
from ..domain.digest import digest_of
from ..domain.errors import UpstreamUnreachable
from ..ports.follow_transport import FollowTransport
from ..ports.segment_store import SegmentStore
from ..repositories import erasures as erasures_repo
from ..repositories import follow_sync as repo
from ..repositories.changes import record_change
from ..repositories.counts import CountDelta, record_deltas
from ..repositories.jobs import enqueue_job
from ..repositories.lookups import ensure_owner, get_about, owner_id_by_name
from ..repositories.segment_compactor import stage_part
from ..repositories.segment_dicts import ZstdDictStore
from .erasures import ERASURE_CHANNEL
from .snapshot_freeze import find_affected_frozen_snapshots

FOLLOW_PARTS_BATCH_SIZE = 4096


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
                for offset in range(0, len(missing_parts), FOLLOW_PARTS_BATCH_SIZE):
                    chunk = missing_parts[offset : offset + FOLLOW_PARTS_BATCH_SIZE]
                    for item in transport.parts(chunk):
                        if item.get("missing"):
                            continue
                        fetched_map[(item["id"], item["hash"])] = base64.b64decode(item["data_b64"])
                        parts_fetched += 1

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

            deltas: list[CountDelta] = []
            erasure_invalidated: set[tuple[int, int]] = set()
            for er in batch.get("erasures", []):
                er_pk = repo.upsert_follower_erasure(cur, er, pull_change_id)
                if int(er["status"]) == 1:
                    repo.ensure_erasure_admitted_seq(cur, er_pk)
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
                    orphaned_n = erasures_repo.delete_orphaned_notices(cur, list(cand_notices))
                    if orphaned_n:
                        repack_tbls.add("notices")
                    aff_snaps = find_affected_frozen_snapshots(cur, rem_pairs, [], orphaned_n) if rem_pairs else []
                    erasures_repo.enqueue_erasure_followup_tasks(cur, er_pk, aff_segs, aff_snaps, repack_tbls)
                    if aff_segs or aff_snaps or repack_tbls:
                        repo.set_erasure_state(cur, er_pk, "pending")
                        enqueue_job(cur, kind="erasure", spec={"erasure_id": er_pk}, priority=1, dedup_key=f"erasure:{er_pk}")
                    else:
                        repo.set_erasure_state(cur, er_pk, "completed", completed=True)

            post_cut_pairs: list[tuple[int, int]] = []
            post_cut_segments: set[int] = set()
            for cv in batch.get("content_versions", []):
                c_oid = ensure_owner(cur, cv["owner"])
                c_num = int(cv["text_num"])
                ek = ids.export_key(cv["id"])
                for p in cv["parts"]:
                    raw = fetched_map.get((cv["id"], p["hash"]))
                    if raw is None:
                        continue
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
                invalidated, stale_segments = repo.upsert_content_version_and_find_stale(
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
                if stale_segments:
                    post_cut_segments.update(stale_segments)

            if post_cut_pairs or post_cut_segments:
                post_cut_snaps = find_affected_frozen_snapshots(cur, [], post_cut_pairs, []) if post_cut_pairs else []
                if post_cut_segments or post_cut_snaps:
                    cut_repack = {"content_versions", "content_locations"}
                    cut_er_pk = repo.insert_post_cut_erasure_tasks(cur, local_owner_id, pull_change_id)
                    erasures_repo.enqueue_erasure_followup_tasks(
                        cur, cut_er_pk, post_cut_segments, post_cut_snaps, cut_repack
                    )
                    enqueue_job(
                        cur,
                        kind="erasure",
                        spec={"erasure_id": cut_er_pk},
                        priority=1,
                        dedup_key=f"erasure:{cut_er_pk}",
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

        if not batch.get("has_more"):
            break

    return {
        "events_applied": events_applied,
        "new_commit_seq": current_seq,
        "texts_removed": texts_removed,
        "parts_fetched": parts_fetched,
    }
