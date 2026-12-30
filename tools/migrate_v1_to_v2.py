"""Standalone one-shot transfer script: v1 SQLite depot (format 16) -> v2 PostgreSQL + SegmentStore.

Kept strictly outside src/ and excluded from the production Docker image (.dockerignore).
Requires the optional `migrate` extra (`apsw`) on the operator machine only.
Opens the source SQLite file strictly read-only.
"""

import argparse
import json
import uuid
from collections import defaultdict
from compression import zstd
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from pyroaring import BitMap

from depot.adapters import LocalSegmentStore, S3Config, S3SegmentStore
from depot.domain import ids
from depot.domain.digest import digest_of
from depot.domain.status import status_to_int, status_to_str
from depot.ports import SegmentStore, subject_hash
from depot.repositories.changes import advance_commit_seq
from depot.repositories.database import apply_migrations
from depot.repositories.lookups import ensure_history_partition
from depot.repositories.segment_dicts import ZstdDictStore
from depot.repositories.segment_reader import ContentReader

DEFAULT_SEGMENT_TARGET = 64 << 20  # 64 MiB
DEFAULT_SEGMENT_MAX = 128 << 20  # 128 MiB


def _sanitize_jsonb(value):
    """Replace NUL (\\u0000) in JSON keys/strings with \\x1f so PostgreSQL JSONB accepts v1 summaries."""
    if isinstance(value, str):
        return value.replace("\x00", "\x1f")
    if isinstance(value, list):
        return [_sanitize_jsonb(v) for v in value]
    if isinstance(value, dict):
        return {_sanitize_jsonb(k): _sanitize_jsonb(v) for k, v in value.items()}
    return value


def _parse_ts(raw: str | None) -> datetime:
    if not raw:
        return datetime.now(UTC)
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def _open_sqlite_readonly(path: Path):
    import apsw

    if not path.is_file():
        raise FileNotFoundError(f"source SQLite depot not found: {path}")
    return apsw.Connection(str(path), flags=apsw.SQLITE_OPEN_READONLY)


def _table_exists(sq, name: str) -> bool:
    row = sq.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone()
    return row is not None


def _sync_identity_seq(cur, table: str, column: str = "id") -> None:
    cur.execute(
        f"""
        SELECT setval(
            pg_get_serial_sequence('{table}', '{column}'),
            COALESCE((SELECT MAX({column}) FROM {table}), 1),
            (SELECT EXISTS (SELECT 1 FROM {table}))
        )
        """
    )


def _ensure_owner_map(sq, cur, primary_name: str) -> dict[str, int]:
    names: set[str] = {primary_name}
    for table, col in (
        ("texts_revisions", "id"),
        ("decisions", "id"),
        ("notices", "id"),
        ("erasures_revisions", "id"),
        ("snapshots", "id"),
        ("snapshot_sets", "owner"),
        ("pulls", "depot"),
    ):
        if not _table_exists(sq, table):
            continue
        for (val,) in sq.execute(f"SELECT DISTINCT {col} FROM {table}").fetchall():
            if not val:
                continue
            names.add(val if col in ("owner", "depot") else ids.owner(val))
    ordered = sorted(names)
    owner_map: dict[str, int] = {}
    for name in ordered:
        row = cur.execute(
            "INSERT INTO owners (name) VALUES (%s) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id",
            (name,),
        ).fetchone()
        owner_map[name] = int(row[0])
    return owner_map


def transfer_v1_to_v2(
    sqlite_path: Path,
    pg_dsn: str,
    store: SegmentStore,
    identity_secret: bytes,
    *,
    segment_target_bytes: int = DEFAULT_SEGMENT_TARGET,
    segment_max_bytes: int = DEFAULT_SEGMENT_MAX,
    verify: bool = True,
) -> dict:
    """Transfer a v1 SQLite depot (read-only) into a fresh v2 PostgreSQL + SegmentStore."""
    if not identity_secret:
        raise ValueError("identity_secret must be non-empty")

    sq = _open_sqlite_readonly(Path(sqlite_path))
    try:
        about_row = sq.execute(
            "SELECT name, maintainer, takedown_contact, upstream, format FROM about_revisions ORDER BY revision DESC LIMIT 1"
        ).fetchone()
        if about_row is None:
            raise ValueError("source SQLite depot has no about_revisions row")
        primary_name, maintainer, takedown_contact, upstream_url, src_format = about_row
        if int(src_format) != 16:
            raise ValueError(f"expected v1 SQLite format 16, got {src_format}")

        with psycopg.connect(pg_dsn, autocommit=True) as conn:
            apply_migrations(conn)

            with conn.transaction(), conn.cursor() as cur:
                # 1. About & owners.
                cur.execute(
                    """
                    INSERT INTO depot_about (id, name, maintainer, takedown_contact, upstream_url)
                    VALUES (1, %s, %s, %s, %s)
                    ON CONFLICT (id) DO NOTHING
                    """,
                    (primary_name, maintainer, takedown_contact, upstream_url),
                )
                owner_map = _ensure_owner_map(sq, cur, primary_name)

                # 2. Reference tables: kinds ('plain' MUST get id = 1), licenses, id_counters, changes.
                kind_rows = list(sq.execute("SELECT id, meaning, schema FROM kinds").fetchall())
                kind_rows.sort(key=lambda r: (0 if r[0] == "plain" else 1, r[0]))
                kind_id_map: dict[str, int] = {}
                for k_name, k_meaning, k_schema in kind_rows:
                    row = cur.execute(
                        """
                        INSERT INTO kinds (name, meaning, schema)
                        VALUES (%s, %s, %s::JSONB)
                        ON CONFLICT (name) DO UPDATE SET meaning = EXCLUDED.meaning, schema = EXCLUDED.schema
                        RETURNING id
                        """,
                        (k_name, k_meaning, k_schema),
                    ).fetchone()
                    kind_id_map[k_name] = int(row[0])

                lic_id_map: dict[str, int] = {}
                for l_code, l_name, l_text in sq.execute("SELECT id, name, text FROM licenses ORDER BY id").fetchall():
                    row = cur.execute(
                        """
                        INSERT INTO licenses (code, name, text)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name, text = EXCLUDED.text
                        RETURNING id
                        """,
                        (l_code, l_name, l_text),
                    ).fetchone()
                    lic_id_map[l_code] = int(row[0])

                for c_name, c_last in sq.execute("SELECT name, last FROM numbers").fetchall():
                    cur.execute(
                        """
                        INSERT INTO id_counters (name, last_value)
                        VALUES (%s, %s)
                        ON CONFLICT (name) DO UPDATE SET last_value = GREATEST(id_counters.last_value, EXCLUDED.last_value)
                        """,
                        (c_name, int(c_last)),
                    )

                for chg_id, chg_kind, made_at in sq.execute("SELECT id, kind, made_at FROM changes ORDER BY id").fetchall():
                    cur.execute(
                        """
                        INSERT INTO changes (id, kind, made_at)
                        OVERRIDING SYSTEM VALUE
                        VALUES (%s, %s, %s)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        (int(chg_id), chg_kind, _parse_ts(made_at)),
                    )
                _sync_identity_seq(cur, "changes")

                # Collect tags & score names.
                tag_names: set[str] = set()
                if _table_exists(sq, "taggings"):
                    for (tname,) in sq.execute("SELECT DISTINCT tag FROM taggings").fetchall():
                        tag_names.add(tname)
                for (raw_tags,) in sq.execute("SELECT current_tags FROM texts_revisions WHERE latest = 1 AND current_tags IS NOT NULL").fetchall():
                    for tn in json.loads(raw_tags):
                        tag_names.add(tn)
                tag_id_map: dict[str, int] = {}
                for tn in sorted(tag_names):
                    row = cur.execute(
                        "INSERT INTO tags (name) VALUES (%s) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id",
                        (tn,),
                    ).fetchone()
                    tag_id_map[tn] = int(row[0])

                score_id_map: dict[str, int] = {}
                if _table_exists(sq, "text_scores"):
                    for (sname,) in sq.execute("SELECT DISTINCT name FROM text_scores ORDER BY name").fetchall():
                        row = cur.execute(
                            "INSERT INTO score_names (name) VALUES (%s) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id",
                            (sname,),
                        ).fetchone()
                        score_id_map[sname] = int(row[0])

                # 3. Notices.
                notice_id_map: dict[str, int] = {}
                for n_str, n_chg, n_text in sq.execute("SELECT id, change, text FROM notices ORDER BY change, id").fetchall():
                    oid = owner_map[ids.owner(n_str)]
                    n_num = ids.number(n_str) or 0
                    row = cur.execute(
                        """
                        INSERT INTO notices (owner_id, notice_num, change_id, text)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (owner_id, notice_num) DO UPDATE SET text = EXCLUDED.text
                        RETURNING id
                        """,
                        (oid, n_num, int(n_chg), n_text),
                    ).fetchone()
                    notice_id_map[n_str] = int(row[0])

                # 4. Convert unique (name, email) declarants into opaque accounts + private account_links.
                account_by_email: dict[str, int] = {}
                legacy_emails: list[str] = []
                dec_id_map: dict[str, int] = {}
                dec_rows = list(
                    sq.execute(
                        "SELECT id, change, status, name, email, made_at, reason FROM decisions ORDER BY change, id"
                    ).fetchall()
                )
                for d_str, d_chg, d_status, d_name, d_email, d_made, d_reason in dec_rows:
                    norm_email = (d_email or "").strip().lower()
                    clean_name = (d_name or "").strip()
                    if norm_email not in account_by_email:
                        acct_row = cur.execute("INSERT INTO accounts DEFAULT VALUES RETURNING id").fetchone()
                        acct_id = int(acct_row[0])
                        sub_h = subject_hash(identity_secret, "legacy_import", norm_email)
                        contact = f"{clean_name} <{norm_email}>" if clean_name else norm_email
                        cur.execute(
                            """
                            INSERT INTO account_links (account_id, provider, subject_hash, contact, verified_at)
                            VALUES (%s, 'legacy_import', %s, %s, %s)
                            ON CONFLICT (provider, subject_hash) DO NOTHING
                            """,
                            (acct_id, sub_h, contact, _parse_ts(d_made)),
                        )
                        account_by_email[norm_email] = acct_id
                        legacy_emails.append(norm_email)

                    d_oid = owner_map[ids.owner(d_str)]
                    d_num = ids.number(d_str) or 0
                    row = cur.execute(
                        """
                        INSERT INTO decisions (owner_id, decision_num, change_id, account_id, status, made_at, reason)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (owner_id, decision_num) DO UPDATE SET status = EXCLUDED.status
                        RETURNING id
                        """,
                        (
                            d_oid,
                            d_num,
                            int(d_chg),
                            account_by_email[norm_email],
                            status_to_int(d_status),
                            _parse_ts(d_made),
                            d_reason,
                        ),
                    ).fetchone()
                    dec_id_map[d_str] = int(row[0])

                # Pack text_decisions into roaring decision_targets bitmaps.
                targets_by_dec: dict[tuple[int, int], list[int]] = defaultdict(list)
                dec_ids_by_text: dict[str, list[int]] = defaultdict(list)
                for t_str, d_str, _chg in sq.execute("SELECT text, decision, change FROM text_decisions ORDER BY change, decision").fetchall():
                    if d_str not in dec_id_map:
                        continue
                    dpk = dec_id_map[d_str]
                    t_oid = owner_map[ids.owner(t_str)]
                    t_num = ids.number(t_str)
                    if t_num is not None:
                        targets_by_dec[(dpk, t_oid)].append(t_num)
                        dec_ids_by_text[t_str].append(dpk)
                for (dpk, t_oid), nums in targets_by_dec.items():
                    bm = BitMap(nums)
                    bm.run_optimize()
                    cur.execute(
                        """
                        INSERT INTO decision_targets (decision_id, owner_id, bitmap, text_count)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (dpk, t_oid, bm.serialize(), len(bm)),
                    )

                # 5. Content versions.
                part_meta_by_key: dict[tuple[int, int, bytes], int] = {}
                for t_str, ver, chg, k_name, parts_json, c_len, c_bytes in sq.execute(
                    "SELECT id, version, change, kind, parts, length, bytes FROM content_lists ORDER BY id, version"
                ).fetchall():
                    t_oid = owner_map[ids.owner(t_str)]
                    t_num = ids.number(t_str)
                    cur.execute(
                        """
                        INSERT INTO content_versions (
                            owner_id, text_num, version, change_id, kind_id, parts, char_length, byte_length
                        )
                        VALUES (%s, %s, %s, %s, %s, %s::JSONB, %s, %s)
                        ON CONFLICT (owner_id, text_num, version) DO NOTHING
                        """,
                        (t_oid, t_num, int(ver), int(chg), kind_id_map[k_name], parts_json, int(c_len), int(c_bytes)),
                    )
                    ek = ids.export_key(t_str)
                    for p in json.loads(parts_json):
                        part_meta_by_key[(t_oid, t_num, bytes.fromhex(p["hash"]))] = ek

                # 6. Texts current & partitioned history.
                seen_buckets: set[int] = set()
                for row in sq.execute(
                    """
                    SELECT id, revision, change, latest, licenses, notice, title, authors, address,
                           content_version, scores, status, content_kind, content_length, content_bytes, current_tags
                    FROM texts_revisions
                    ORDER BY id, revision
                    """
                ).fetchall():
                    (
                        t_str, rev, chg, latest, lics_json, n_str, title, authors_json, address,
                        c_ver, scores_json, status_str, c_kind, c_len, c_bytes, cur_tags_json,
                    ) = row
                    t_oid = owner_map[ids.owner(t_str)]
                    t_num = ids.number(t_str)
                    lic_ids = sorted({lic_id_map[c] for c in json.loads(lics_json) if c in lic_id_map})
                    notice_pk = None if n_str is None else notice_id_map.get(n_str)
                    k_id = kind_id_map[c_kind or "plain"]

                    if int(latest) == 1:
                        tag_ids = sorted({tag_id_map[tn] for tn in json.loads(cur_tags_json or "[]") if tn in tag_id_map})
                        st_code = status_to_int(status_str or "under review")
                        cur.execute(
                            """
                            INSERT INTO texts_current (
                                owner_id, text_num, revision, change_id, status, kind_id,
                                content_version, content_length, content_bytes,
                                tags, licenses, decision_ids, notice_id, title, authors, address
                            )
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s)
                            """,
                            (
                                t_oid, t_num, int(rev), int(chg), st_code, k_id,
                                int(c_ver), int(c_len or 0), int(c_bytes or 0),
                                tag_ids, lic_ids, dec_ids_by_text.get(t_str, []),
                                notice_pk, title, authors_json, address,
                            ),
                        )
                        if title is not None:
                            cur.execute(
                                "INSERT INTO text_titles (owner_id, text_num, title) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                                (t_oid, t_num, title),
                            )
                    else:
                        bucket = int(chg) // 10_000_000
                        if bucket not in seen_buckets:
                            ensure_history_partition(cur, int(chg))
                            seen_buckets.add(bucket)
                        st_code = status_to_int(status_str) if status_str else 0
                        cur.execute(
                            """
                            INSERT INTO texts_history (
                                owner_id, text_num, revision, change_id, status, kind_id,
                                content_version, content_length, content_bytes,
                                licenses, notice_id, title, authors, address, scores
                            )
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s, %s::JSONB)
                            ON CONFLICT DO NOTHING
                            """,
                            (
                                t_oid, t_num, int(rev), int(chg), st_code, k_id,
                                int(c_ver), int(c_len or 0), int(c_bytes or 0),
                                lic_ids, notice_pk, title, authors_json, address, scores_json,
                            ),
                        )

                # 7. Scores, taggings, quotes.
                if _table_exists(sq, "text_scores"):
                    for sname, t_str, val, c_ver in sq.execute("SELECT name, text, value, content_version FROM text_scores").fetchall():
                        cur.execute(
                            """
                            INSERT INTO text_scores (score_id, owner_id, text_num, value, content_version)
                            VALUES (%s, %s, %s, %s, %s)
                            ON CONFLICT DO NOTHING
                            """,
                            (score_id_map[sname], owner_map[ids.owner(t_str)], ids.number(t_str), float(val), int(c_ver)),
                        )

                if _table_exists(sq, "taggings"):
                    for t_str, tname, j_chg, l_chg, w_chg in sq.execute(
                        "SELECT text, tag, joined_change, left_change, change FROM taggings"
                    ).fetchall():
                        t_oid = owner_map[ids.owner(t_str)]
                        t_num = ids.number(t_str)
                        tid = tag_id_map[tname]
                        if l_chg is None:
                            cur.execute(
                                """
                                INSERT INTO taggings_open (owner_id, text_num, tag_id, joined_change)
                                VALUES (%s, %s, %s, %s)
                                ON CONFLICT DO NOTHING
                                """,
                                (t_oid, t_num, tid, int(j_chg)),
                            )
                        else:
                            ensure_history_partition(cur, int(w_chg))
                            cur.execute(
                                """
                                INSERT INTO taggings_history (owner_id, text_num, tag_id, joined_change, left_change, change_id)
                                VALUES (%s, %s, %s, %s, %s, %s)
                                ON CONFLICT DO NOTHING
                                """,
                                (t_oid, t_num, tid, int(j_chg), int(l_chg), int(w_chg)),
                            )

                if _table_exists(sq, "quotes"):
                    for c_str, ver, target_str in sq.execute("SELECT conversation, version, text FROM quotes").fetchall():
                        if ids.owner(c_str) not in owner_map or ids.owner(target_str) not in owner_map:
                            continue
                        cur.execute(
                            """
                            INSERT INTO quotes (conv_owner_id, conv_num, version, target_owner_id, target_num)
                            VALUES (%s, %s, %s, %s, %s)
                            ON CONFLICT DO NOTHING
                            """,
                            (
                                owner_map[ids.owner(c_str)],
                                ids.number(c_str),
                                int(ver),
                                owner_map[ids.owner(target_str)],
                                ids.number(target_str),
                            ),
                        )

                # 8. Erasures (metadata only, zero raw text).
                if _table_exists(sq, "erasures_revisions"):
                    for e_str, chg, reason, decs_json, needles_json, erased_json in sq.execute(
                        "SELECT id, change, reason, decisions, needles, erased FROM erasures_revisions WHERE latest = 1"
                    ).fetchall():
                        e_oid = owner_map[ids.owner(e_str)]
                        e_num = ids.number(e_str) or 0
                        d_pks = [dec_id_map[d] for d in json.loads(decs_json or "[]") if d in dec_id_map]
                        is_carried = erased_json is not None
                        needles_list = json.loads(needles_json or "[]")
                        removed_list = sorted(
                            {n["text"] for n in needles_list if n.get("start") is None and n.get("field") is None}
                        ) if is_carried else []
                        cur.execute(
                            """
                            INSERT INTO erasures (
                                owner_id, erasure_num, change_id, status, physical_state,
                                admitted_seq, reason, needles, erased, removed_texts, decision_ids, decided_at
                            )
                            VALUES (
                                %s, %s, %s, %s, %s,
                                CASE WHEN %s THEN nextval('erasures_admitted_seq') ELSE NULL END,
                                %s, %s::JSONB, %s::JSONB, %s::JSONB, %s, %s
                            )
                            ON CONFLICT (owner_id, erasure_num) DO NOTHING
                            """,
                            (
                                e_oid, e_num, int(chg), 1 if is_carried else 0,
                                "completed" if is_carried else "none",
                                is_carried,
                                reason, json.dumps(needles_list), erased_json, json.dumps(removed_list),
                                d_pks, datetime.now(UTC) if is_carried else None,
                            ),
                        )

                # 9. Snapshots & snapshot_sets (preserving canonical digests).
                snap_id_map: dict[str, int] = {}
                if _table_exists(sq, "snapshots"):
                    for s_str, chg, s_name, at_chg, made_at, origin, note, s_texts, s_chars, s_bytes, digest, summary_json in sq.execute(
                        """
                        SELECT id, change, name, at_change, made_at, origin, note,
                               texts, characters, bytes, digest, summary
                        FROM snapshots
                        ORDER BY change, id
                        """
                    ).fetchall():
                        s_oid = owner_map[ids.owner(s_str)]
                        s_num = ids.number(s_str) or 0
                        clean_summary = json.dumps(_sanitize_jsonb(json.loads(summary_json)))
                        row = cur.execute(
                            """
                            INSERT INTO snapshots (
                                owner_id, snapshot_num, name, change_id, at_change_id, made_at,
                                origin, note, texts, characters, bytes, digest, summary
                            )
                            VALUES (%s, %s, %s, %s, %s, %s, %s::JSONB, %s, %s, %s, %s, %s, %s::JSONB)
                            RETURNING id
                            """,
                            (
                                s_oid, s_num, s_name, int(chg), int(at_chg), _parse_ts(made_at),
                                origin or '{"kind":"made"}', note,
                                int(s_texts), int(s_chars), int(s_bytes), digest, clean_summary,
                            ),
                        ).fetchone()
                        snap_id_map[s_str] = int(row[0])

                    for s_str, part_no, o_name, bound, bitmap_blob, t_count in sq.execute(
                        "SELECT snapshot, part, owner, bound, bitmap, texts FROM snapshot_sets"
                    ).fetchall():
                        if s_str not in snap_id_map:
                            continue
                        cur.execute(
                            """
                            INSERT INTO snapshot_sets (snapshot_id, part, owner_id, bound_change_id, bitmap, text_count)
                            VALUES (%s, %s, %s, %s, %s, %s)
                            """,
                            (snap_id_map[s_str], int(part_no), owner_map[o_name], int(bound), bytes(bitmap_blob), int(t_count)),
                        )

                # 10. Pulls.
                if _table_exists(sq, "pulls"):
                    for d_name, p_chg, up_name, up_chg in sq.execute(
                        "SELECT depot, change, upstream, upstream_change FROM pulls ORDER BY change"
                    ).fetchall():
                        cur.execute(
                            """
                            INSERT INTO pulls (depot_owner_id, change_id, upstream_name, upstream_commit_seq)
                            VALUES (%s, %s, %s, %s)
                            """,
                            (owner_map[d_name], int(p_chg), up_name, int(up_chg)),
                        )

            # 11. Stream v1 parts into export_key-sorted immutable L0 segments (bounded RAM; put BEFORE COMMIT!).
            part_meta = []
            for t_str, sha_blob, comp_len in sq.execute("SELECT id, hash, length(value) FROM parts"):
                t_oid = owner_map[ids.owner(t_str)]
                t_num = ids.number(t_str)
                sha_b = bytes(sha_blob)
                ek = part_meta_by_key.get((t_oid, t_num, sha_b), ids.export_key(t_str))
                part_meta.append((ek, t_oid, t_num, sha_b, t_str, int(comp_len)))

            part_meta.sort(key=lambda r: (r[0], r[1], r[2], r[3]))

            batches = []
            current = []
            cur_size = 0
            for item in part_meta:
                plen = item[5]
                if current and (cur_size + plen > segment_max_bytes or cur_size >= segment_target_bytes):
                    batches.append(current)
                    current = []
                    cur_size = 0
                current.append(item)
                cur_size += plen
            if current:
                batches.append(current)

            segments_written = 0
            for batch in batches:
                buf = bytearray()
                entries = []
                for ek, t_oid, t_num, sha_b, t_str, _comp_len in batch:
                    row = sq.execute(
                        "SELECT value FROM parts WHERE id = ? AND hash = ?",
                        (t_str, sha_b),
                    ).fetchone()
                    if row is None:
                        raise RuntimeError(f"missing SQLite part blob for {t_str}:{sha_b.hex()}")
                    payload = bytes(row[0])
                    raw_len = len(zstd.decompress(payload))
                    off = len(buf)
                    buf.extend(payload)
                    entries.append((t_oid, t_num, sha_b, ek, off, len(payload), raw_len))
                min_ek = batch[0][0]
                max_ek = batch[-1][0]
                seg_key = f"segments/l0/{uuid.uuid4().hex}.pack"
                # Fixed write order: upload segment before committing pointers in PostgreSQL.
                stored = store.put(seg_key, buf)
                del buf
                with conn.transaction(), conn.cursor() as cur:
                    seg_row = cur.execute(
                        """
                        INSERT INTO segments (
                            object_key, level, min_export_key, max_export_key,
                            byte_size, part_count, sha256, dedicated, state
                        )
                        VALUES (%s, 0, %s, %s, %s, %s, %s, FALSE, 'active')
                        RETURNING id
                        """,
                        (stored.key, min_ek, max_ek, stored.byte_size, len(entries), stored.sha256),
                    ).fetchone()
                    seg_id = int(seg_row[0])
                    cur.executemany(
                        """
                        INSERT INTO content_locations (
                            owner_id, text_num, sha256, export_key, storage, staging_id,
                            segment_id, byte_offset, byte_length, raw_bytes, codec, dict_id
                        )
                        VALUES (%s, %s, %s, %s, 'segment', NULL, %s, %s, %s, %s, 'zstd', NULL)
                        ON CONFLICT (owner_id, text_num, sha256) DO NOTHING
                        """,
                        [(oid, num, sha, ek, seg_id, off, ln, rlen) for oid, num, sha, ek, off, ln, rlen in entries],
                    )
                segments_written += 1

            # 12. Seal commit_seq and rebuild exact counts from migrated texts_current.
            advance_commit_seq(conn)
            _rebuild_counts(conn)

            report = {
                "source_format": int(src_format),
                "accounts_created": len(account_by_email),
                "decisions_migrated": len(dec_rows),
                "parts_migrated": len(part_meta),
                "segments_written": segments_written,
                "snapshots_migrated": len(snap_id_map),
            }
            if verify:
                report["verification"] = verify_transfer(conn, store, sq, legacy_emails)
            return report
    finally:
        sq.close()


def _rebuild_counts(conn: psycopg.Connection) -> None:
    """Recompute exact counts from migrated texts_current and decision_targets."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("DELETE FROM count_deltas")
        cur.execute("DELETE FROM counts")
        k_names = {int(i): n for i, n in cur.execute("SELECT id, name FROM kinds").fetchall()}
        t_names = {int(i): n for i, n in cur.execute("SELECT id, name FROM tags").fetchall()}
        l_codes = {int(i): c for i, c in cur.execute("SELECT id, code FROM licenses").fetchall()}
        s_names = {int(i): n for i, n in cur.execute("SELECT id, name FROM score_names").fetchall()}
        o_names = {int(i): n for i, n in cur.execute("SELECT id, name FROM owners").fetchall()}

        totals: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0, 0, 0])
        for status_code, k_id, c_len, c_bytes, tag_ids, lic_ids in cur.execute(
            "SELECT status, kind_id, content_length, content_bytes, tags, licenses FROM texts_current"
        ).fetchall():
            cl, cb = int(c_len), int(c_bytes)
            for key in (
                ("texts", ""),
                ("status", status_to_str(int(status_code))),
                ("kind", k_names[int(k_id)]),
                *[("tag", t_names[int(tid)]) for tid in tag_ids],
                *[("license", l_codes[int(lid)]) for lid in lic_ids],
            ):
                totals[key][0] += 1
                totals[key][1] += cl
                totals[key][2] += cb
        for sid, cnt in cur.execute("SELECT score_id, count(*) FROM text_scores GROUP BY score_id").fetchall():
            totals[("score", s_names[int(sid)])][0] += int(cnt)
        for o_id, d_num, cnt in cur.execute(
            """
            SELECT d.owner_id, d.decision_num, COALESCE(SUM(dt.text_count), 0)
            FROM decisions d
            LEFT JOIN decision_targets dt ON dt.decision_id = d.id
            GROUP BY d.owner_id, d.decision_num
            """
        ).fetchall():
            if int(cnt) > 0:
                totals[("decision", ids.make(o_names[int(o_id)], int(d_num)))][0] = int(cnt)

        cur.executemany(
            "INSERT INTO counts (facet, name, texts, characters, bytes) VALUES (%s, %s, %s, %s, %s)",
            [(f, n, v[0], v[1], v[2]) for (f, n), v in sorted(totals.items()) if v[0] > 0],
        )


def verify_transfer(
    conn: psycopg.Connection,
    store: SegmentStore,
    sq,
    legacy_emails: list[str],
) -> dict:
    """Verify snapshot digests, content readability, row counts, and zero email leakage in public tables."""
    # 1. Row counts match.
    v1_cur = int(sq.execute("SELECT count(*) FROM texts_revisions WHERE latest = 1").fetchone()[0])
    v2_cur = int(conn.execute("SELECT count(*) FROM texts_current").fetchone()[0])
    if v1_cur != v2_cur:
        raise AssertionError(f"texts_current count mismatch: v1={v1_cur} vs v2={v2_cur}")

    # 2. Every snapshot digest verifies identically.
    o_names = {int(i): n for i, n in conn.execute("SELECT id, name FROM owners").fetchall()}
    snaps = conn.execute("SELECT id, at_change_id, digest FROM snapshots").fetchall()
    for spk, at_chg, expected_digest in snaps:
        sets = [
            (int(p), o_names[int(oid)], int(b), BitMap.deserialize(bytes(blob)))
            for p, oid, b, blob in conn.execute(
                "SELECT part, owner_id, bound_change_id, bitmap FROM snapshot_sets WHERE snapshot_id = %s",
                (spk,),
            ).fetchall()
        ]
        actual = digest_of(sets, int(at_chg))
        if actual != expected_digest:
            raise AssertionError(f"snapshot digest mismatch for snapshot pk={spk}: {actual} != {expected_digest}")

    # 3. Verify every migrated content part reads identically via ContentReader.
    reader = ContentReader(store, ZstdDictStore(store))
    o_id_by_name = {v: k for k, v in o_names.items()}
    checked_parts = 0
    for t_str, sha_blob, payload_blob in sq.execute("SELECT id, hash, value FROM parts"):
        expected = zstd.decompress(bytes(payload_blob))
        got = reader.read_part(conn, o_id_by_name[ids.owner(t_str)], ids.number(t_str), bytes(sha_blob))
        if got != expected:
            raise AssertionError(f"content mismatch for {t_str}:{bytes(sha_blob).hex()}")
        checked_parts += 1

    # 4. Zero legacy emails leaked into public tables.
    public_blobs = [
        json.dumps([r[0] for r in conn.execute("SELECT reason FROM decisions WHERE reason IS NOT NULL").fetchall()]),
        json.dumps([r[0] for r in conn.execute("SELECT title FROM texts_current WHERE title IS NOT NULL").fetchall()]),
        json.dumps([r[0] for r in conn.execute("SELECT text FROM notices").fetchall()]),
    ]
    joined = "\n".join(public_blobs).lower()
    for email in legacy_emails:
        if email and email in joined:
            raise AssertionError(f"private legacy email leaked into public tables: {email}")

    return {
        "texts_verified": v2_cur,
        "snapshots_verified": len(snaps),
        "parts_verified": checked_parts,
        "privacy_checked_emails": len(legacy_emails),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="One-shot read-only transfer from v1 SQLite depot to v2 PostgreSQL + SegmentStore")
    parser.add_argument("sqlite_path", type=Path)
    parser.add_argument("--pg-dsn", required=True)
    parser.add_argument("--identity-secret", required=True)
    parser.add_argument("--backend", choices=["local", "s3"], default="local")
    parser.add_argument("--segments-dir", type=Path)
    parser.add_argument("--s3-endpoint")
    parser.add_argument("--s3-bucket")
    parser.add_argument("--s3-access-key")
    parser.add_argument("--s3-secret-key")
    parser.add_argument("--s3-region", default="us-east-1")
    parser.add_argument("--s3-prefix", default="")
    parser.add_argument("--no-verify", action="store_true")
    args = parser.parse_args(argv)

    if args.backend == "local":
        if args.segments_dir is None:
            parser.error("--segments-dir is required for --backend local")
        store: SegmentStore = LocalSegmentStore(args.segments_dir)
    else:
        if not (args.s3_endpoint and args.s3_bucket and args.s3_access_key and args.s3_secret_key):
            parser.error("--s3-endpoint, --s3-bucket, --s3-access-key, and --s3-secret-key are required for --backend s3")
        s3_store = S3SegmentStore(
            S3Config(
                endpoint_url=args.s3_endpoint,
                bucket=args.s3_bucket,
                access_key=args.s3_access_key,
                secret_key=args.s3_secret_key,
                region=args.s3_region,
                prefix=args.s3_prefix,
            )
        )
        s3_store.assert_versioning_disabled()
        store = s3_store

    report = transfer_v1_to_v2(
        args.sqlite_path,
        args.pg_dsn,
        store,
        args.identity_secret.encode("utf-8"),
        verify=not args.no_verify,
    )
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
