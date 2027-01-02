"""Catalog service: content creation, updates, decisions, credits, tags, and scores (zero SQL)."""

import json
import math
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass

import psycopg

from ..domain import erasure, ids, kinds, licenses, parts, policy, quotes
from ..domain.errors import NotFound, Refused
from ..domain.policy import combine_status
from ..domain.status import ADMITTED, RESERVED, UNDER_REVIEW, status_to_int, status_to_str
from ..ports.segment_store import SegmentStore
from ..repositories import catalog as repo
from ..repositories import erasures as erasures_repo
from ..repositories.changes import latest_change_id, record_change
from ..repositories.counts import CountDelta, record_deltas
from ..repositories.lookups import (
    ensure_score_name,
    ensure_tag,
    get_about,
    kind_map,
    kind_names,
    next_id,
    owner_id_by_name,
    owner_names,
    parse_entity_id,
)
from ..repositories.segment_dicts import ZstdDictStore
from ..repositories.segment_reader import ContentReader


def _screen_conversation_texts(parsed: dict, entries: list[dict]) -> None:
    """Reject a conversation if any text-carrying value holds an admitted erased passage."""
    if entries and erasure.holds_erased_fast(erasure.conversation_texts(parsed), entries):
        raise Refused("conversation contains an erased passage")


def _check_quoted_targets_against_erasures(
    conn: psycopg.Connection,
    cur: psycopg.Cursor,
    store: SegmentStore | None,
    dict_store: ZstdDictStore | None,
    parsed: dict,
) -> None:
    """Reject conversations quoting erased texts or referencing stale/ambiguous cut excerpts.

    Must run inside the write transaction AFTER locking quoted target texts FOR SHARE so
    PostgreSQL EvalPlanQual re-reads cannot silently bypass a concurrent erasure.
    """
    target_ids = quotes.quoted(parsed)
    if not target_ids:
        return
    erasure_rows = erasures_repo.fetch_admitted_erasures_for_texts(cur, target_ids)
    if not erasure_rows:
        return
    removed_set = {tid for rem, _cut in erasure_rows for tid in (rem or [])}
    cut_set = {tid for _rem, cut in erasure_rows for tid in (cut or [])}
    for tid in target_ids:
        if tid in removed_set:
            raise Refused(f"cannot quote erased text {tid}")

    hit_cuts = {tid for tid in target_ids if tid in cut_set}
    if not hit_cuts:
        return

    reader = ContentReader(store, dict_store)
    live_texts_cache: dict[str, list[str]] = {}
    for block in quotes.excerpts(parsed):
        source = block["source"]
        if source not in hit_cuts:
            continue
        selector = block["selector"]
        if not any(selector.get(k) for k in ("exact", "prefix", "suffix")):
            continue
        if source not in live_texts_cache:
            s_oid, s_num = parse_entity_id(cur, source)
            versions_out: list[str] = []
            for _ver, _kid, parts_json in erasures_repo.fetch_content_versions_for_text(cur, s_oid, s_num):
                if not parts_json:
                    versions_out.append("")
                    continue
                part_keys = [(s_oid, s_num, bytes.fromhex(p["hash"])) for p in parts_json]
                raw_map = reader.read_batch(conn, part_keys)
                versions_out.append(b"".join(raw_map[k] for k in part_keys).decode("utf-8"))
            live_texts_cache[source] = versions_out
        if not any(len(quotes.find(ver_text, selector)) == 1 for ver_text in live_texts_cache[source]):
            raise Refused(f"excerpt selector no longer matches cut text {source}")


@dataclass(frozen=True)
class NewTextInput:
    text: str
    licenses: tuple[str, ...]
    kind: str = kinds.PLAIN
    title: str | None = None
    authors: tuple[str, ...] | None = None
    tags: tuple[str, ...] = ()
    address: str | None = None
    notice: str | None = None


@dataclass(frozen=True)
class CreditsPatch:
    title: str | None = None
    clear_title: bool = False
    authors: tuple[str, ...] | None = None
    clear_authors: bool = False
    tags: tuple[str, ...] | None = None
    clear_tags: bool = False
    address: str | None = None
    clear_address: bool = False
    notice: str | None = None
    clear_notice: bool = False


def add_texts(
    conn: psycopg.Connection,
    store: SegmentStore | None,
    dict_store: ZstdDictStore | None,
    account_id: int,
    items: Sequence[NewTextInput],
    *,
    dict_id: int | None = None,
) -> list[str]:
    """Add one or more texts under review in a single transaction, returning their IDs."""
    if not items:
        return []

    about = get_about(conn)
    owner_name = about["name"]
    kind_schemas = kind_map(conn)

    parsed_conversations: dict[int, dict] = {}
    pre_erasure_seq = 0
    for idx, item in enumerate(items):
        if item.kind not in kind_schemas:
            raise Refused(f"unknown kind {item.kind!r}")
        _, schema = kind_schemas[item.kind]
        kinds.check_content(item.kind, schema, item.text)
        if item.kind == "conversation":
            parsed_conversations[idx] = json.loads(item.text)

    # Pre-lock vectorized erased-passage scan (holds zero DB locks during scanning).
    if parsed_conversations:
        pre_erasure_seq, pre_entries = erasures_repo.fetch_admitted_erased_entries_since(conn, 0)
        for parsed_conv in parsed_conversations.values():
            _screen_conversation_texts(parsed_conv, pre_entries)

    created_ids: list[str] = []
    deltas: list[CountDelta] = []

    with conn.transaction(), conn.cursor() as cur:
        # Global lock DAG: erasures -> texts_current (asc) -> texts -> decisions -> notices -> erasures_admitted.
        if parsed_conversations:
            all_quoted_pairs: set[tuple[int, int]] = set()
            for idx in parsed_conversations:
                all_quoted_pairs.update(repo.resolve_quote_target_pairs(cur, items[idx].text))
            if all_quoted_pairs:
                repo.lock_texts_for_share(cur, sorted(all_quoted_pairs))
            for parsed_conv in parsed_conversations.values():
                _check_quoted_targets_against_erasures(conn, cur, store, dict_store, parsed_conv)

        owner_id = owner_id_by_name(cur, owner_name)
        change_id = record_change(cur, "add")
        first_num = next_id(cur, "texts", len(items))
        targets: list[int] = []

        decision_id, dec_num = repo.insert_decision_row(
            cur,
            owner_id=owner_id,
            change_id=change_id,
            account_id=account_id,
            status_code=UNDER_REVIEW,
            reason=None,
        )

        for offset, item in enumerate(items):
            text_num = first_num + offset
            text_id = ids.make(owner_name, text_num)
            ek = ids.export_key(text_id)
            kind_id, _ = kind_schemas[item.kind]
            lic_ids = repo.license_ids(cur, item.licenses)
            tag_ids = sorted({ensure_tag(cur, t) for t in item.tags})

            notice_id = None
            if item.notice is not None:
                notice_id = repo.insert_notice(cur, owner_id, change_id, item.notice)

            part_list, char_len, byte_len = repo.store_content_parts(
                conn,
                cur,
                store,
                dict_store,
                owner_id=owner_id,
                text_num=text_num,
                export_key=ek,
                text=item.text,
                dict_id=dict_id,
            )

            repo.insert_content_version(
                cur,
                owner_id=owner_id,
                text_num=text_num,
                version=1,
                change_id=change_id,
                kind_id=kind_id,
                part_list=part_list,
                char_len=char_len,
                byte_len=byte_len,
            )
            repo.insert_new_text(
                cur,
                owner_id=owner_id,
                text_num=text_num,
                change_id=change_id,
                status_code=UNDER_REVIEW,
                kind_id=kind_id,
                char_len=char_len,
                byte_len=byte_len,
                tag_ids=tag_ids,
                lic_ids=lic_ids,
                decision_id=decision_id,
                notice_id=notice_id,
                title=item.title,
                authors=list(item.authors) if item.authors is not None else None,
                address=item.address,
            )

            if item.kind == "conversation":
                repo.index_quotes(cur, owner_id, text_num, 1, item.text)

            created_ids.append(text_id)
            targets.append(text_num)

            status_str = status_to_str(UNDER_REVIEW)
            deltas.append(CountDelta("texts", "", 1, char_len, byte_len))
            deltas.append(CountDelta("status", status_str, 1, char_len, byte_len))
            deltas.append(CountDelta("kind", item.kind, 1, char_len, byte_len))
            for tag_name in dict.fromkeys(t.strip() for t in item.tags):
                deltas.append(CountDelta("tag", tag_name, 1, char_len, byte_len))
            for lic_code in dict.fromkeys(item.licenses):
                deltas.append(CountDelta("license", lic_code, 1, char_len, byte_len))

        if parsed_conversations:
            erasures_repo.lock_erasures_admitted_for_share(cur)
            _new_seq, delta_entries = erasures_repo.fetch_admitted_erased_entries_since(cur, pre_erasure_seq)
            if delta_entries:
                for parsed_conv in parsed_conversations.values():
                    _screen_conversation_texts(parsed_conv, delta_entries)

        repo.insert_decision_target_bitmap(cur, decision_id, owner_id, targets)
        deltas.append(CountDelta("decision", ids.make(owner_name, dec_num), len(targets), 0, 0))
        record_deltas(cur, deltas)

    return created_ids


def show_text(
    conn: psycopg.Connection,
    reader: ContentReader,
    text_id: str,
    *,
    characters: int | None = None,
) -> dict:
    """Return one text's current state, opaque decisions, scores, and content via ContentReader."""
    owner_id, text_num = parse_entity_id(conn, text_id)
    row = repo.fetch_show_text_row(conn, owner_id, text_num)
    if row is None:
        raise NotFound(f"text {text_id} not found")

    (
        revision, change_id, status_code, kind_name, content_ver,
        char_len, byte_len, tag_ids, lic_ids, dec_ids,
        notice_id, notice_text, title, authors, address, parts_json,
    ) = row

    tag_names = repo.fetch_tag_names_by_ids(conn, list(tag_ids)) if tag_ids else []
    lic_codes = repo.fetch_license_codes_by_ids(conn, list(lic_ids)) if lic_ids else []
    owners = owner_names(conn)
    decisions = [
        {
            "id": ids.make(owners[int(d_owner)], int(d_num)),
            "change_id": int(d_chg),
            "account_id": int(d_acct),
            "status": status_to_str(d_status),
            "made_at": d_made.isoformat(),
            "reason": d_reason,
        }
        for _did, d_owner, d_num, d_chg, d_acct, d_status, d_made, d_reason in repo.fetch_decisions_by_ids(
            conn, list(dec_ids or [])
        )
    ]
    scores = [
        {"name": s_name, "value": float(s_val), "content_version": int(s_ver)}
        for s_name, s_val, s_ver in repo.fetch_text_scores(conn, owner_id, text_num)
    ]

    part_keys = [(owner_id, text_num, bytes.fromhex(p["hash"])) for p in parts_json]
    raw_map = reader.read_batch(conn, part_keys) if part_keys else {}
    full_text = b"".join(raw_map[k] for k in part_keys).decode("utf-8")
    shown_text = full_text if characters is None else full_text[:characters]

    return {
        "id": text_id,
        "revision": int(revision),
        "change_id": int(change_id),
        "status": status_to_str(status_code),
        "kind": kind_name,
        "content_version": int(content_ver),
        "length": int(char_len),
        "bytes": int(byte_len),
        "tags": tag_names,
        "licenses": lic_codes,
        "decisions": decisions,
        "notice_id": None if notice_id is None else int(notice_id),
        "notice": notice_text,
        "title": title,
        "authors": authors,
        "address": address,
        "scores": scores,
        "text": shown_text if kind_name == kinds.PLAIN else None,
        "content": shown_text if kind_name != kinds.PLAIN else None,
    }


def decide_texts(
    conn: psycopg.Connection,
    account_id: int,
    status_str: str,
    text_ids: Sequence[str],
    *,
    reason: str | None = None,
) -> str:
    """Apply one decision (admitted, refused, reserved for testing, or back-to-review) to the named texts."""
    new_code = status_to_int(status_str)
    if reason is not None and policy.starts_over(reason):
        raise Refused("reason must not begin with a reserved depot prefix")
    stored_reason = (
        policy.review_again(reason) if new_code == UNDER_REVIEW else (None if reason is None else reason.strip())
    )

    about = get_about(conn)
    owner_name = about["name"]

    with conn.transaction(), conn.cursor() as cur:
        rows = repo.fetch_current_rows(cur, text_ids)
        if not rows:
            raise Refused("no matching texts to decide")

        if new_code in (ADMITTED, RESERVED):  # both go into snapshots, which are published
            lic_code_by_id = repo.fetch_license_code_map(cur)
            for r in rows:
                codes = [lic_code_by_id[int(lid)] for lid in r[9]]
                if not licenses.any_allowed(codes):
                    o_map = owner_names(cur)
                    tid = ids.make(o_map[int(r[0])], int(r[1]))
                    raise Refused(f"cannot decide {status_str} for {tid}: no allowed license among {codes}")

        owner_id = owner_id_by_name(cur, owner_name)
        change_id = record_change(cur, "decide")
        repo.archive_rows(cur, rows)

        decision_id, dec_num = repo.insert_decision_row(
            cur,
            owner_id=owner_id,
            change_id=change_id,
            account_id=account_id,
            status_code=new_code,
            reason=stored_reason,
        )

        targets: dict[int, list[int]] = defaultdict(list)
        deltas: list[CountDelta] = []
        updates = []
        for r in rows:
            t_owner, t_num, rev, _old_chg, old_status = int(r[0]), int(r[1]), int(r[2]), int(r[3]), int(r[4])
            char_len, byte_len = int(r[7]), int(r[8])
            dec_ids = list(r[15]) + [decision_id]
            resulting = combine_status(old_status, new_code, stored_reason)
            updates.append((rev + 1, change_id, resulting, dec_ids, t_owner, t_num))
            targets[t_owner].append(t_num)
            if resulting != old_status:
                deltas.append(CountDelta("status", status_to_str(old_status), -1, -char_len, -byte_len))
                deltas.append(CountDelta("status", status_to_str(resulting), 1, char_len, byte_len))

        repo.update_texts_decisions(cur, updates)
        for target_owner, nums in targets.items():
            repo.insert_decision_target_bitmap(cur, decision_id, target_owner, nums)
        deltas.append(CountDelta("decision", ids.make(owner_name, dec_num), len(rows), 0, 0))
        record_deltas(cur, deltas)
        return ids.make(owner_name, dec_num)


def change_content(
    conn: psycopg.Connection,
    store: SegmentStore | None,
    dict_store: ZstdDictStore | None,
    account_id: int,
    text_id: str,
    new_text: str,
    *,
    dict_id: int | None = None,
) -> str | None:
    """Write a new content version for text_id and reset its status to under review."""
    about = get_about(conn)
    owner_name = about["name"]
    kind_schemas = kind_map(conn)
    k_names = kind_names(conn)

    info = repo.fetch_text_kind_name(conn, text_id)
    if info is None:
        raise NotFound(f"text {text_id} not found")
    pre_owner, pre_num, pre_kind = info
    parsed_new_conv: dict | None = None
    pre_erasure_seq = 0
    if pre_kind == "conversation":
        _, pre_schema = kind_schemas[pre_kind]
        kinds.check_content(pre_kind, pre_schema, new_text)
        parsed_new_conv = json.loads(new_text)
        pre_erasure_seq, pre_entries = erasures_repo.fetch_admitted_erased_entries_since(conn, 0)
        _screen_conversation_texts(parsed_new_conv, pre_entries)

    with conn.transaction(), conn.cursor() as cur:
        if parsed_new_conv is not None:
            quoted_pairs = repo.resolve_quote_target_pairs(cur, new_text)
            rows = repo.lock_text_and_quoted_targets(cur, (pre_owner, pre_num), quoted_pairs)
            if not rows:
                raise NotFound(f"text {text_id} not found")
            _check_quoted_targets_against_erasures(conn, cur, store, dict_store, parsed_new_conv)
        else:
            rows = repo.fetch_current_rows_by_pairs(cur, [(pre_owner, pre_num)])
            if not rows:
                raise NotFound(f"text {text_id} not found")
        r = rows[0]
        t_owner, t_num, rev, _old_chg, old_status, kind_id = (
            int(r[0]), int(r[1]), int(r[2]), int(r[3]), int(r[4]), int(r[5])
        )
        old_ver, old_chars, old_bytes = int(r[6]), int(r[7]), int(r[8])
        kind_name = k_names[kind_id]
        _, schema = kind_schemas[kind_name]
        kinds.check_content(kind_name, schema, new_text)

        old_parts = repo.fetch_content_version_parts(cur, t_owner, t_num, old_ver)
        candidate_parts = [{"hash": p.hash.hex(), "length": p.length} for p in parts.parted(new_text)]
        if candidate_parts == old_parts:
            return None

        new_ver = old_ver + 1
        ek = ids.export_key(text_id)
        part_list, char_len, byte_len = repo.store_content_parts(
            conn,
            cur,
            store,
            dict_store,
            owner_id=t_owner,
            text_num=t_num,
            export_key=ek,
            text=new_text,
            dict_id=dict_id,
        )

        change_id = record_change(cur, "content")
        repo.archive_rows(cur, rows)
        reason = policy.content_change(old_ver, new_ver)
        dec_id, dec_num = repo.record_decision(
            cur,
            owner_id=owner_id_by_name(cur, owner_name),
            change_id=change_id,
            account_id=account_id,
            status_code=UNDER_REVIEW,
            reason=reason,
            targets={t_owner: [t_num]},
        )

        repo.insert_content_version(
            cur,
            owner_id=t_owner,
            text_num=t_num,
            version=new_ver,
            change_id=change_id,
            kind_id=kind_id,
            part_list=part_list,
            char_len=char_len,
            byte_len=byte_len,
        )
        repo.update_text_content_row(
            cur,
            revision=rev + 1,
            change_id=change_id,
            status_code=UNDER_REVIEW,
            content_version=new_ver,
            char_len=char_len,
            byte_len=byte_len,
            decision_id=dec_id,
            owner_id=t_owner,
            text_num=t_num,
        )
        if kind_name == "conversation":
            if parsed_new_conv is not None:
                erasures_repo.lock_erasures_admitted_for_share(cur)
                _new_seq, delta_entries = erasures_repo.fetch_admitted_erased_entries_since(cur, pre_erasure_seq)
                if delta_entries:
                    _screen_conversation_texts(parsed_new_conv, delta_entries)
            repo.index_quotes(cur, t_owner, t_num, new_ver, new_text)

        deltas = [
            CountDelta("texts", "", 0, char_len - old_chars, byte_len - old_bytes),
            CountDelta("status", status_to_str(old_status), -1, -old_chars, -old_bytes),
            CountDelta("status", status_to_str(UNDER_REVIEW), 1, char_len, byte_len),
            CountDelta("kind", kind_name, 0, char_len - old_chars, byte_len - old_bytes),
            CountDelta("decision", ids.make(owner_name, dec_num), 1, 0, 0),
        ]
        record_deltas(cur, deltas)
        return ids.make(owner_name, dec_num)


def relicense_texts(
    conn: psycopg.Connection,
    account_id: int,
    text_ids: Sequence[str],
    new_licenses: Sequence[str],
) -> str:
    """Replace licenses on texts and reset their status to under review."""
    about = get_about(conn)
    owner_name = about["name"]
    new_codes = sorted(dict.fromkeys(new_licenses))

    with conn.transaction(), conn.cursor() as cur:
        new_lic_ids = repo.license_ids(cur, new_codes)
        lic_code_by_id = repo.fetch_license_code_map(cur)
        rows = repo.fetch_current_rows(cur, text_ids)
        changed = [r for r in rows if sorted(r[9]) != new_lic_ids]
        if not changed:
            raise Refused("all selected texts already have those licenses")

        change_id = record_change(cur, "relicense")
        repo.archive_rows(cur, changed)
        old_codes_sample = sorted({lic_code_by_id[int(lid)] for r in changed for lid in r[9]})
        reason = policy.license_change(old_codes_sample, new_codes)

        targets: dict[int, list[int]] = defaultdict(list)
        for r in changed:
            targets[int(r[0])].append(int(r[1]))

        dec_id, dec_num = repo.record_decision(
            cur,
            owner_id=owner_id_by_name(cur, owner_name),
            change_id=change_id,
            account_id=account_id,
            status_code=UNDER_REVIEW,
            reason=reason,
            targets=targets,
        )

        deltas: list[CountDelta] = [CountDelta("decision", ids.make(owner_name, dec_num), len(changed), 0, 0)]
        updates = []
        for r in changed:
            t_owner, t_num, rev, _old_chg, old_status = int(r[0]), int(r[1]), int(r[2]), int(r[3]), int(r[4])
            char_len, byte_len = int(r[7]), int(r[8])
            old_lic_ids = list(r[9])
            updates.append((rev + 1, change_id, UNDER_REVIEW, new_lic_ids, dec_id, t_owner, t_num))
            deltas.append(CountDelta("status", status_to_str(old_status), -1, -char_len, -byte_len))
            deltas.append(CountDelta("status", status_to_str(UNDER_REVIEW), 1, char_len, byte_len))
            for lid in old_lic_ids:
                deltas.append(CountDelta("license", lic_code_by_id[int(lid)], -1, -char_len, -byte_len))
            for code in new_codes:
                deltas.append(CountDelta("license", code, 1, char_len, byte_len))

        repo.update_texts_licenses(cur, updates)
        record_deltas(cur, deltas)
        return ids.make(owner_name, dec_num)


def edit_credits(
    conn: psycopg.Connection,
    account_id: int,
    text_id: str,
    patch: CreditsPatch,
) -> str | None:
    """Update credits on one text without resetting status. Updates text_titles only if title changes."""
    about = get_about(conn)
    owner_name = about["name"]

    with conn.transaction(), conn.cursor() as cur:
        rows = repo.fetch_current_rows(cur, [text_id])
        if not rows:
            raise NotFound(f"text {text_id} not found")
        r = rows[0]
        t_owner, t_num, rev, _old_chg, _status, _kind_id = (
            int(r[0]), int(r[1]), int(r[2]), int(r[3]), int(r[4]), int(r[5])
        )
        char_len, byte_len = int(r[7]), int(r[8])
        old_notice_id, old_title, old_authors, old_address, old_tag_ids = r[10], r[11], r[12], r[13], list(r[14])

        new_title = None if patch.clear_title else (old_title if patch.title is None else patch.title)
        new_authors = (
            None
            if patch.clear_authors
            else (old_authors if patch.authors is None else list(patch.authors))
        )
        new_address = None if patch.clear_address else (old_address if patch.address is None else patch.address)
        title_changed = new_title != old_title

        tags_changed = patch.clear_tags or patch.tags is not None
        new_tag_ids = list(old_tag_ids)
        if patch.clear_tags:
            new_tag_ids = []
        elif patch.tags is not None:
            new_tag_ids = sorted({ensure_tag(cur, t) for t in patch.tags})
        if tags_changed and new_tag_ids == sorted(old_tag_ids):
            tags_changed = False

        notice_changed = patch.clear_notice or patch.notice is not None
        changed_fields = []
        if title_changed:
            changed_fields.append("title")
        if new_authors != old_authors:
            changed_fields.append("authors")
        if new_address != old_address:
            changed_fields.append("address")
        if tags_changed:
            changed_fields.append("tags")
        if notice_changed:
            changed_fields.append("notice")

        if not changed_fields:
            return None

        change_id = record_change(cur, "credits")
        repo.archive_rows(cur, rows)

        # Global id_counters lock order: decisions before notices (matches add_texts).
        owner_id = owner_id_by_name(cur, owner_name)
        dec_id, dec_num = repo.record_decision(
            cur,
            owner_id=owner_id,
            change_id=change_id,
            account_id=account_id,
            status_code=UNDER_REVIEW,
            reason=policy.credits_change(changed_fields),
            targets={t_owner: [t_num]},
        )

        new_notice_id = old_notice_id
        if patch.clear_notice:
            new_notice_id = None
        elif patch.notice is not None:
            new_notice_id = repo.insert_notice(cur, owner_id, change_id, patch.notice)

        repo.update_text_credits_row(
            cur,
            revision=rev + 1,
            change_id=change_id,
            notice_id=new_notice_id,
            title=new_title,
            authors=new_authors,
            address=new_address,
            tag_ids=new_tag_ids,
            decision_id=dec_id,
            owner_id=t_owner,
            text_num=t_num,
        )

        if title_changed:
            repo.upsert_text_title(cur, t_owner, t_num, new_title)

        deltas: list[CountDelta] = [CountDelta("decision", ids.make(owner_name, dec_num), 1, 0, 0)]
        if tags_changed:
            repo.apply_tag_diff(cur, t_owner, t_num, set(old_tag_ids), set(new_tag_ids), change_id, char_len, byte_len, deltas)

        record_deltas(cur, deltas)
        return ids.make(owner_name, dec_num)


def retag_texts(
    conn: psycopg.Connection,
    account_id: int,
    text_ids: Sequence[str],
    *,
    add_tags: Sequence[str] = (),
    remove_tags: Sequence[str] = (),
) -> str | None:
    """Add and/or remove tags on texts while keeping their status and text_titles untouched."""
    add_clean = sorted({t.strip() for t in add_tags if t.strip()})
    rem_clean = sorted({t.strip() for t in remove_tags if t.strip()})
    overlap = set(add_clean) & set(rem_clean)
    if overlap:
        raise Refused(f"cannot add and remove the same tag(s): {', '.join(sorted(overlap))}")
    if not add_clean and not rem_clean:
        return None

    about = get_about(conn)
    owner_name = about["name"]

    with conn.transaction(), conn.cursor() as cur:
        rows = repo.fetch_current_rows(cur, text_ids)
        if not rows:
            return None
        add_ids = {ensure_tag(cur, t) for t in add_clean}
        rem_ids = repo.fetch_tag_ids_by_names(cur, rem_clean)

        changed = []
        for r in rows:
            old_set = set(r[14])
            new_set = (old_set | add_ids) - rem_ids
            if new_set != old_set:
                changed.append((r, old_set, new_set))
        if not changed:
            return None

        change_id = record_change(cur, "retag")
        targets: dict[int, list[int]] = defaultdict(list)
        for r, _, _ in changed:
            targets[int(r[0])].append(int(r[1]))

        dec_id, dec_num = repo.record_decision(
            cur,
            owner_id=owner_id_by_name(cur, owner_name),
            change_id=change_id,
            account_id=account_id,
            status_code=UNDER_REVIEW,
            reason=policy.tags_change(add_clean, rem_clean),
            targets=targets,
        )

        deltas: list[CountDelta] = [CountDelta("decision", ids.make(owner_name, dec_num), len(changed), 0, 0)]
        updates = []
        for r, old_set, new_set in changed:
            t_owner, t_num = int(r[0]), int(r[1])
            char_len, byte_len = int(r[7]), int(r[8])
            repo.apply_tag_diff(cur, t_owner, t_num, old_set, new_set, change_id, char_len, byte_len, deltas)
            updates.append((sorted(new_set), dec_id, t_owner, t_num))

        repo.update_texts_tags(cur, updates)
        record_deltas(cur, deltas)
        return ids.make(owner_name, dec_num)


def set_scores(
    conn: psycopg.Connection,
    account_id: int,
    updates_by_text: dict[str, dict[str, float | None]],
) -> str | None:
    """Set (or remove when None) scores across one or more texts without resetting status."""
    if not updates_by_text:
        return None
    for text_id, scores in updates_by_text.items():
        for name, val in scores.items():
            if not name.strip():
                raise Refused(f"empty score name for {text_id}")
            if val is not None and (isinstance(val, bool) or not math.isfinite(float(val))):
                raise Refused(f"score {name!r} for {text_id} must be a finite number")

    about = get_about(conn)
    owner_name = about["name"]

    with conn.transaction(), conn.cursor() as cur:
        rows = repo.fetch_current_rows(cur, list(updates_by_text.keys()))
        o_names = owner_names(cur)
        by_id = {ids.make(o_names[int(r[0])], int(r[1])): r for r in rows}

        set_names: set[str] = set()
        rem_names: set[str] = set()
        for tid, scores in updates_by_text.items():
            if tid not in by_id:
                raise NotFound(f"text {tid} not found")
            for name, val in scores.items():
                if val is None:
                    rem_names.add(name.strip())
                else:
                    set_names.add(name.strip())

        change_id = record_change(cur, "scores")
        score_ids = {name: ensure_score_name(cur, name) for name in (set_names | rem_names)}
        targets: dict[int, list[int]] = defaultdict(list)
        deltas: list[CountDelta] = []

        for tid, scores in updates_by_text.items():
            r = by_id[tid]
            t_owner, t_num, content_ver = int(r[0]), int(r[1]), int(r[6])
            targets[t_owner].append(t_num)
            for raw_name, val in scores.items():
                name = raw_name.strip()
                sid = score_ids[name]
                if val is None:
                    if repo.delete_text_score(cur, sid, t_owner, t_num):
                        deltas.append(CountDelta("score", name, -1, 0, 0))
                else:
                    if repo.upsert_text_score(cur, sid, t_owner, t_num, float(val), content_ver):
                        deltas.append(CountDelta("score", name, 1, 0, 0))

        dec_id, dec_num = repo.record_decision(
            cur,
            owner_id=owner_id_by_name(cur, owner_name),
            change_id=change_id,
            account_id=account_id,
            status_code=UNDER_REVIEW,
            reason=policy.scores_change(sorted(set_names), sorted(rem_names)),
            targets=targets,
        )
        repo.append_texts_decision_id(
            cur,
            [(dec_id, int(by_id[tid][0]), int(by_id[tid][1])) for tid in updates_by_text],
        )
        deltas.append(CountDelta("decision", ids.make(owner_name, dec_num), len(updates_by_text), 0, 0))
        record_deltas(cur, deltas)
        return ids.make(owner_name, dec_num)


def about_with_change(conn: psycopg.Connection) -> dict:
    """Return depot metadata enriched with format version and latest change id."""
    info = get_about(conn)
    return {**info, "format": 2, "change": latest_change_id(conn)}
