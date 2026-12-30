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
IN_TEXT_BATCH_SIZE = 64
ORDERS = ("id", "status", "length")
_CURSOR_LENS = {"id": 2, "status": 3, "length": 3}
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


def _word_matches(text: str, word: str, whole_words: bool) -> bool:
    if not whole_words:
        return word.lower() in text.lower()
    pattern = rf"(?<!\w){re.escape(word)}(?!\w)"
    return re.search(pattern, text, re.IGNORECASE) is not None


def _resolve_filter_spec(
    conn: psycopg.Connection,
    flt: SearchFilter,
    *,
    order: str,
    descending: bool,
    cursor: tuple | None,
    fetch_limit: int,
) -> repo.SearchQuerySpec | None:
    include_pairs: tuple[tuple[int, int], ...] | None = None
    if flt.ids is not None:
        if not flt.ids:
            return None
        resolved_ids: list[tuple[int, int]] = []
        for tid in dict.fromkeys(flt.ids):
            try:
                resolved_ids.append(parse_entity_id(conn, tid))
            except Exception:
                continue
        if not resolved_ids:
            return None
        include_pairs = tuple(resolved_ids)

    exclude_list: list[tuple[int, int]] = []
    for tid in dict.fromkeys(flt.unticked):
        try:
            exclude_list.append(parse_entity_id(conn, tid))
        except Exception:
            continue

    status_codes = tuple(status_to_int(s) for s in dict.fromkeys(flt.statuses))

    kind_ids: tuple[int, ...] = ()
    if flt.kinds:
        found_k = repo.fetch_kind_ids_by_names(conn, list(dict.fromkeys(flt.kinds)))
        if not found_k:
            return None
        kind_ids = tuple(found_k)

    tag_ids: tuple[int, ...] = ()
    if flt.tags:
        unique_tags = list(dict.fromkeys(flt.tags))
        found_t = repo.fetch_tag_id_map_by_names(conn, unique_tags)
        if len(found_t) != len(unique_tags):
            return None
        tag_ids = tuple(sorted(found_t.values()))

    license_ids: tuple[int, ...] = ()
    if flt.licenses:
        found_l = repo.fetch_license_ids_by_codes(conn, list(dict.fromkeys(flt.licenses)))
        if not found_l:
            return None
        license_ids = tuple(sorted(found_l))

    decision_targets: list[tuple[int, tuple[int, ...]]] = []
    if flt.decision_id is not None:
        try:
            d_owner, d_num = parse_entity_id(conn, flt.decision_id)
        except Exception:
            return None
        dec_id = repo.fetch_decision_id(conn, d_owner, d_num)
        if dec_id is None:
            return None
        target_rows = repo.fetch_decision_targets(conn, dec_id)
        if not target_rows:
            return None
        for t_owner, bm_bytes in target_rows:
            nums = tuple(int(x) for x in FrozenBitMap.deserialize(bm_bytes))
            if nums:
                decision_targets.append((t_owner, nums))
        if not decision_targets:
            return None

    score_filters: list[repo.ScoreQueryFilter] = []
    for sf in flt.scores:
        name = sf.name.strip()
        if not name:
            raise Refused("score filter name must be non-empty")
        for bound in (sf.low, sf.high):
            if bound is not None and (isinstance(bound, bool) or not math.isfinite(float(bound))):
                raise Refused(f"score bound must be a finite number, got {bound!r}")
        score_id = repo.fetch_score_id_by_name(conn, name)
        if score_id is None:
            return None
        score_filters.append(repo.ScoreQueryFilter(score_id=score_id, low=sf.low, high=sf.high))

    title_tsquery: str | None = None
    if flt.search and not flt.in_text:
        tsq, words = _build_prefix_tsquery(flt.search)
        if tsq is not None:
            title_tsquery = tsq
        elif words:
            return None

    return repo.SearchQuerySpec(
        include_pairs=include_pairs,
        exclude_pairs=tuple(exclude_list),
        status_codes=status_codes,
        kind_ids=kind_ids,
        tag_ids=tag_ids,
        license_ids=license_ids,
        decision_targets=tuple(decision_targets),
        score_filters=tuple(score_filters),
        title_tsquery=title_tsquery,
        order=order,
        descending=descending,
        cursor=cursor,
        fetch_limit=fetch_limit,
    )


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
    if order not in ORDERS:
        raise Refused(f"unsupported order {order!r}; expected one of {', '.join(ORDERS)}")

    counts_map = read_counts(conn, include_pending=True)
    if flt.in_text:
        if reader is None:
            raise Refused("ContentReader is required when in_text=True")
        if not _has_narrowing_filter(flt, counts_map):
            raise Refused(
                "in_text search requires other structured filters that narrow candidates "
                f"to at most {IN_TEXT_MAX_CANDIDATES} items"
            )

    place = before if before is not None else after
    cursor: tuple | None = None
    if place is not None:
        expected_len = _CURSOR_LENS[order]
        if len(place) != expected_len:
            raise Refused(f"cursor for order {order!r} must have {expected_len} values")
        cursor = tuple(place)

    effective_desc = descending != (before is not None)
    fetch_limit = min(limit + 1, window + 1) if not flt.in_text else (IN_TEXT_MAX_CANDIDATES + 1)
    spec = _resolve_filter_spec(
        conn,
        flt,
        order=order,
        descending=effective_desc,
        cursor=cursor,
        fetch_limit=fetch_limit,
    )
    if spec is None:
        return {"rows": [], "next": None, "previous": None, "partial": False}

    raw_rows = repo.query_texts_page(conn, spec)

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
            for offset in range(0, len(raw_rows), IN_TEXT_BATCH_SIZE):
                chunk = raw_rows[offset : offset + IN_TEXT_BATCH_SIZE]
                batch_keys = []
                row_keys: list[list[tuple[int, int, bytes]]] = []
                for r in chunk:
                    o_id, t_num, parts_json = int(r[0]), int(r[1]), r[12]
                    keys = [(o_id, t_num, bytes.fromhex(p["hash"])) for p in parts_json]
                    row_keys.append(keys)
                    batch_keys.extend(keys)
                raw_map = reader.read_batch(conn, batch_keys) if batch_keys else {}
                for r, keys in zip(chunk, row_keys):
                    title = r[10] or ""
                    body = b"".join(raw_map[k] for k in keys).decode("utf-8")
                    if all(
                        _word_matches(title, w, flt.whole_words) or _word_matches(body, w, flt.whole_words)
                        for w in words
                    ):
                        filtered.append(r)
                        if len(filtered) >= limit + 1:
                            break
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
