"""Structured search service over texts_current, scores, titles, and decision targets (zero SQL)."""

import math
import re
from collections.abc import Sequence
from dataclasses import dataclass

import psycopg
from pyroaring import FrozenBitMap

from ..domain import ids, kinds
from ..domain.errors import Refused
from ..domain.status import status_to_int, status_to_str
from ..repositories import search as repo
from ..repositories.counts import read_counts
from ..repositories.lookups import owner_names, parse_entity_id
from ..repositories.segment_reader import ContentReader

IN_TEXT_MAX_CANDIDATES = 10_000
ORDERS = ("id", "status", "length")
_WORD_RE = re.compile(r"[^\W_]+", re.UNICODE)


@dataclass(frozen=True)
class ScoreFilter:
    name: str
    low: float | None = None
    high: float | None = None


@dataclass(frozen=True)
class SearchFilter:
    ids: tuple[str, ...] | None = None
    statuses: tuple[str, ...] = ()
    kinds: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    licenses: tuple[str, ...] = ()
    decision_id: str | None = None
    scores: tuple[ScoreFilter, ...] = ()
    search: str | None = None
    in_text: bool = False
    whole_words: bool = False
    unticked: tuple[str, ...] = ()


def _build_prefix_tsquery(search: str | None) -> tuple[str | None, list[str]]:
    if not search or not search.strip():
        return None, []
    words = [w for w in search.split() if w]
    tokens = []
    for word in words:
        pieces = _WORD_RE.findall(word.lower())
        tokens.extend(f"{p}:*" for p in pieces if p)
    if not tokens:
        return None, words
    return " & ".join(dict.fromkeys(tokens)), words


def _has_narrowing_filter(flt: SearchFilter, counts_map: dict[str, dict[str, tuple[int, int, int]]]) -> bool:
    if flt.ids is not None:
        return len(flt.ids) <= IN_TEXT_MAX_CANDIDATES
    if flt.decision_id is not None:
        return counts_map.get("decision", {}).get(flt.decision_id, (0, 0, 0))[0] <= IN_TEXT_MAX_CANDIDATES
    for tag in flt.tags:
        if counts_map.get("tag", {}).get(tag, (0, 0, 0))[0] <= IN_TEXT_MAX_CANDIDATES:
            return True
    for s in flt.scores:
        if counts_map.get("score", {}).get(s.name.strip(), (0, 0, 0))[0] <= IN_TEXT_MAX_CANDIDATES:
            return True
    if flt.search and flt.search.strip():
        return False
    if flt.licenses:
        if sum(counts_map.get("license", {}).get(l, (0, 0, 0))[0] for l in flt.licenses) <= IN_TEXT_MAX_CANDIDATES:
            return True
    if flt.kinds and kinds.PLAIN not in flt.kinds:
        if sum(counts_map.get("kind", {}).get(k, (0, 0, 0))[0] for k in flt.kinds) <= IN_TEXT_MAX_CANDIDATES:
            return True
    return False


def _order_exprs(order: str, descending: bool) -> tuple[str, list[str]]:
    if order not in ORDERS:
        raise Refused(f"unsupported order {order!r}; expected one of {', '.join(ORDERS)}")
    direction = "DESC" if descending else "ASC"
    if order == "id":
        return f"t.owner_id {direction}, t.text_num {direction}", ["owner_id", "text_num"]
    if order == "status":
        return f"t.status {direction}, t.owner_id {direction}, t.text_num {direction}", ["status", "owner_id", "text_num"]
    return f"t.content_length {direction}, t.owner_id {direction}, t.text_num {direction}", [
        "content_length", "owner_id", "text_num"
    ]


def _word_matches(text: str, word: str, whole_words: bool) -> bool:
    if not whole_words:
        return word.lower() in text.lower()
    pattern = rf"(?<!\w){re.escape(word)}(?!\w)"
    return re.search(pattern, text, re.IGNORECASE) is not None


def _build_where(conn: psycopg.Connection, flt: SearchFilter) -> tuple[list[str], list, bool]:
    clauses: list[str] = []
    params: list = []

    if flt.ids is not None:
        if not flt.ids:
            return ["FALSE"], [], True
        owners, nums = [], []
        for tid in dict.fromkeys(flt.ids):
            try:
                o_id, t_num = parse_entity_id(conn, tid)
            except Exception:
                continue
            owners.append(o_id)
            nums.append(t_num)
        if not owners:
            return ["FALSE"], [], True
        clauses.append("(t.owner_id, t.text_num) IN (SELECT * FROM unnest(%s::SMALLINT[], %s::BIGINT[]))")
        params.extend([owners, nums])

    if flt.unticked:
        owners, nums = [], []
        for tid in dict.fromkeys(flt.unticked):
            try:
                o_id, t_num = parse_entity_id(conn, tid)
            except Exception:
                continue
            owners.append(o_id)
            nums.append(t_num)
        if owners:
            clauses.append(
                "NOT EXISTS (SELECT 1 FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS u(o, n) "
                "WHERE t.owner_id = u.o AND t.text_num = u.n)"
            )
            params.extend([owners, nums])

    if flt.statuses:
        clauses.append("t.status = ANY(%s::SMALLINT[])")
        params.append([status_to_int(s) for s in dict.fromkeys(flt.statuses)])

    if flt.kinds:
        k_ids = repo.fetch_kind_ids_by_names(conn, list(dict.fromkeys(flt.kinds)))
        if not k_ids:
            return ["FALSE"], [], True
        clauses.append("t.kind_id = ANY(%s::SMALLINT[])")
        params.append(k_ids)

    if flt.tags:
        unique_tags = list(dict.fromkeys(flt.tags))
        found = repo.fetch_tag_id_map_by_names(conn, unique_tags)
        if len(found) != len(unique_tags):
            return ["FALSE"], [], True
        clauses.append("t.tags @> %s::SMALLINT[]")
        params.append(sorted(found.values()))

    if flt.licenses:
        l_ids = repo.fetch_license_ids_by_codes(conn, list(dict.fromkeys(flt.licenses)))
        if not l_ids:
            return ["FALSE"], [], True
        clauses.append("t.licenses && %s::SMALLINT[]")
        params.append(sorted(l_ids))

    if flt.decision_id is not None:
        try:
            d_owner, d_num = parse_entity_id(conn, flt.decision_id)
        except Exception:
            return ["FALSE"], [], True
        dec_id = repo.fetch_decision_id(conn, d_owner, d_num)
        if dec_id is None:
            return ["FALSE"], [], True
        target_rows = repo.fetch_decision_targets(conn, dec_id)
        if not target_rows:
            return ["FALSE"], [], True
        sub_clauses = []
        for t_owner, bm_bytes in target_rows:
            nums = [int(x) for x in FrozenBitMap.deserialize(bm_bytes)]
            if nums:
                sub_clauses.append("(t.owner_id = %s AND t.text_num = ANY(%s::BIGINT[]))")
                params.extend([t_owner, nums])
        if not sub_clauses:
            return ["FALSE"], [], True
        clauses.append(f"({' OR '.join(sub_clauses)})")

    for sf in flt.scores:
        name = sf.name.strip()
        if not name:
            raise Refused("score filter name must be non-empty")
        for bound in (sf.low, sf.high):
            if bound is not None and (isinstance(bound, bool) or not math.isfinite(float(bound))):
                raise Refused(f"score bound must be a finite number, got {bound!r}")
        score_id = repo.fetch_score_id_by_name(conn, name)
        if score_id is None:
            return ["FALSE"], [], True
        conds = ["ts.score_id = %s", "ts.owner_id = t.owner_id", "ts.text_num = t.text_num"]
        params.append(score_id)
        if sf.low is not None:
            conds.append("ts.value >= %s")
            params.append(float(sf.low))
        if sf.high is not None:
            conds.append("ts.value <= %s")
            params.append(float(sf.high))
        clauses.append(f"EXISTS (SELECT 1 FROM text_scores ts WHERE {' AND '.join(conds)})")

    if flt.search and not flt.in_text:
        tsq, words = _build_prefix_tsquery(flt.search)
        if tsq is not None:
            clauses.append(
                "EXISTS (SELECT 1 FROM text_titles tt "
                "WHERE tt.owner_id = t.owner_id AND tt.text_num = t.text_num "
                "AND tt.title_tsv @@ to_tsquery('simple', %s))"
            )
            params.append(tsq)
        elif words:
            return ["FALSE"], [], True

    return clauses, params, False


def search_texts(
    conn: psycopg.Connection,
    reader: ContentReader | None,
    flt: SearchFilter,
    *,
    after: Sequence | None = None,
    before: Sequence | None = None,
    limit: int = 50,
    order: str = "id",
    descending: bool = False,
    window: int = 50_000,
) -> dict:
    """Search texts_current with structured filters, keyset pagination, and bounded windowing."""
    if after is not None and before is not None:
        raise Refused("provide only one of after or before")
    if limit < 1:
        raise Refused("limit must be >= 1")
    if window < 1:
        raise Refused("window must be >= 1")

    counts_map = read_counts(conn, include_pending=True)
    if flt.in_text:
        if reader is None:
            raise Refused("ContentReader is required when in_text=True")
        if not _has_narrowing_filter(flt, counts_map):
            raise Refused(
                "in_text search requires other structured filters that narrow candidates "
                f"to at most {IN_TEXT_MAX_CANDIDATES} items"
            )

    order_sql, cursor_fields = _order_exprs(order, descending != (before is not None))
    clauses, params, impossible = _build_where(conn, flt)
    if impossible:
        return {"rows": [], "next": None, "previous": None, "partial": False}

    place = before if before is not None else after
    if place is not None:
        if len(place) != len(cursor_fields):
            raise Refused(f"cursor for order {order!r} must have {len(cursor_fields)} values")
        cmp_op = "<" if (descending != (before is not None)) else ">"
        col_sql = ", ".join(f"t.{f}" for f in cursor_fields)
        ph_sql = ", ".join(["%s"] * len(cursor_fields))
        clauses.append(f"({col_sql}) {cmp_op} ({ph_sql})")
        params.extend(place)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    fetch_limit = min(limit + 1, window + 1) if not flt.in_text else (IN_TEXT_MAX_CANDIDATES + 1)
    raw_rows = repo.query_texts_page(
        conn, where_sql=where_sql, order_sql=order_sql, params=params, fetch_limit=fetch_limit
    )

    partial = False
    matched_rows = raw_rows
    if flt.in_text:
        if len(raw_rows) > IN_TEXT_MAX_CANDIDATES:
            raise Refused(
                f"in_text search matched more than {IN_TEXT_MAX_CANDIDATES} candidates; narrow your filters"
            )
        words = [w for w in (flt.search or "").split() if w]
        if words:
            filtered = []
            for r in raw_rows:
                o_id, t_num, title, parts_json = int(r[0]), int(r[1]), r[10] or "", r[12]
                part_keys = [(o_id, t_num, bytes.fromhex(p["hash"])) for p in parts_json]
                raw_map = reader.read_batch(conn, part_keys) if part_keys else {}
                body = b"".join(raw_map[k] for k in part_keys).decode("utf-8")
                if all(
                    _word_matches(title, w, flt.whole_words) or _word_matches(body, w, flt.whole_words)
                    for w in words
                ):
                    filtered.append(r)
                    if len(filtered) >= limit + 1:
                        break
            matched_rows = filtered
    elif len(raw_rows) > window and limit >= window:
        partial = True
        matched_rows = raw_rows[:window]

    has_more = len(matched_rows) > limit
    page = matched_rows[:limit]
    if before is not None:
        page.reverse()

    owners = owner_names(conn)
    all_tag_ids = sorted({int(tid) for r in page for tid in r[8]})
    all_lic_ids = sorted({int(lid) for r in page for lid in r[9]})
    tag_name_by_id = repo.fetch_tag_name_map_by_ids(conn, all_tag_ids)
    lic_code_by_id = repo.fetch_license_code_map_by_ids(conn, all_lic_ids)

    def cursor_of(r) -> list:
        o_id, t_num, status_code, char_len = int(r[0]), int(r[1]), int(r[3]), int(r[6])
        if order == "id":
            return [o_id, t_num]
        if order == "status":
            return [status_code, o_id, t_num]
        return [char_len, o_id, t_num]

    items_out = [
        {
            "id": ids.make(owners[int(r[0])], int(r[1])),
            "revision": int(r[2]),
            "status": status_to_str(r[3]),
            "kind": r[4],
            "content_version": int(r[5]),
            "length": int(r[6]),
            "bytes": int(r[7]),
            "tags": sorted(tag_name_by_id[int(tid)] for tid in r[8]),
            "licenses": sorted(lic_code_by_id[int(lid)] for lid in r[9]),
            "title": r[10],
            "authors": r[11],
        }
        for r in page
    ]

    if before is not None:
        next_cursor = list(before)
        prev_cursor = cursor_of(page[0]) if (page and has_more) else None
    else:
        next_cursor = cursor_of(page[-1]) if (page and has_more) else None
        prev_cursor = cursor_of(page[0]) if (page and after is not None) else None

    return {"rows": items_out, "next": next_cursor, "previous": prev_cursor, "partial": partial}
