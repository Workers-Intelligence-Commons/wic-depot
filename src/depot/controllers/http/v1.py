"""Thin FastAPI controller for read-only /v1/ routes implementing openapi.yaml and /v1/follow/*."""

import json

from typing import Annotated

from fastapi import APIRouter, Path as FastPath, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, ConfigDict, Field

from depot.services import follow_feed as follow_svc
from depot.services import public_read as pub
from depot.services.snapshots import RESERVED_PART

from ...runtime import DepotRuntime
from .problems import SERVICE_VERSION, maybe_zstd_response, problem_response


class _TextIdsBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ids: list[str] = Field(max_length=65536)


class _ListingBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    after: list | None = None
    limit: int = Field(default=4096, ge=1, le=65536)


class _ContentItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    revision: int = Field(ge=1)
    piece: int | None = Field(default=None, ge=0)


class _ContentsBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    asked: list[_ContentItem] = Field(min_length=1, max_length=4096)


class _Selector(BaseModel):
    exact: str
    prefix: str = ""
    suffix: str = ""


class _MatchItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    revision: int = Field(ge=1)
    selectors: list[_Selector] = Field(max_length=65536)
    pieced: bool = False


class _MatchesBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    asked: list[_MatchItem] = Field(min_length=1, max_length=4096)


class _RevItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    revision: int = Field(ge=1)


class _RevisionsBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    asked: list[_RevItem] = Field(max_length=65536)


class _FollowChangesBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    since_seq: int = Field(default=0, ge=0)
    limit: int = Field(default=200, ge=1, le=1000)


class _FollowPartsBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    keys: list[Annotated[list[str], Field(min_length=2, max_length=2)]] = Field(max_length=4096)


def build_v1_router(runtime: DepotRuntime) -> APIRouter:
    router = APIRouter(prefix="/v1")

    @router.get("/health")
    def health():
        with runtime.pool.connection() as conn:
            pub.health_check(conn)
        return Response(status_code=204, headers={"Service-Version": SERVICE_VERSION})

    @router.get("/about")
    def about(request: Request):
        with runtime.pool.connection() as conn:
            body = pub.get_public_about(conn, runtime.keys.public_key)
        return maybe_zstd_response(request, json.dumps(body).encode("utf-8"), "application/json")

    @router.get("/snapshots")
    def list_snaps(
        request: Request,
        owner: str | None = None,
        name: str | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
    ):
        with runtime.pool.connection() as conn:
            full = pub.list_public_snapshots(conn, owner=owner, name=name, limit=limit)
        return maybe_zstd_response(request, json.dumps(full).encode("utf-8"), "application/json")

    @router.get("/snapshots/{snapshot}")
    def get_snap(request: Request, snapshot: str):
        with runtime.pool.connection() as conn:
            data = pub.get_public_snapshot(conn, snapshot)
        return maybe_zstd_response(request, json.dumps(data).encode("utf-8"), "application/json")

    @router.post("/snapshots/{snapshot}/listing")
    def snap_listing(request: Request, snapshot: str, body: _ListingBody):
        try:
            with runtime.pool.connection() as conn:
                page = pub.get_snapshot_listing_page(
                    conn, runtime.store, snapshot, after=body.after, limit=body.limit
                )
        except (TypeError, ValueError) as err:
            return problem_response("invalid", str(err))
        return maybe_zstd_response(request, json.dumps(page).encode("utf-8"), "application/json")

    @router.post("/snapshots/{snapshot}/reserved-listing")
    def snap_reserved_listing(request: Request, snapshot: str, body: _ListingBody):
        try:
            with runtime.pool.connection() as conn:
                page = pub.get_snapshot_listing_page(
                    conn, runtime.store, snapshot, after=body.after, limit=body.limit, part=RESERVED_PART
                )
        except (TypeError, ValueError) as err:
            return problem_response("invalid", str(err))
        return maybe_zstd_response(request, json.dumps(page).encode("utf-8"), "application/json")

    @router.get("/snapshots/{snapshot}/listing-size")
    def snap_listing_size(request: Request, snapshot: str):
        with runtime.pool.connection() as conn:
            body = pub.get_snapshot_listing_size(conn, runtime.store, snapshot)
        return maybe_zstd_response(request, json.dumps(body).encode("utf-8"), "application/json")

    @router.get("/snapshots/{snapshot}/sample")
    def snap_sample(request: Request, snapshot: str, points: int = Query(ge=1, le=65536)):
        with runtime.pool.connection() as conn:
            chosen = pub.get_snapshot_sample(conn, runtime.store, snapshot, points)
        return maybe_zstd_response(request, json.dumps(chosen).encode("utf-8"), "application/json")

    @router.post("/snapshots/{snapshot}/texts")
    def snap_texts(request: Request, snapshot: str, body: _TextIdsBody):
        with runtime.pool.connection() as conn:
            out = pub.get_snapshot_texts(conn, snapshot, body.ids, store=runtime.store)
        return maybe_zstd_response(request, json.dumps(out).encode("utf-8"), "application/json")

    @router.post("/snapshots/{snapshot}/held")
    def snap_held(request: Request, snapshot: str, body: _TextIdsBody):
        with runtime.pool.connection() as conn:
            held = pub.get_snapshot_held(conn, snapshot, body.ids)
        return maybe_zstd_response(request, json.dumps(held).encode("utf-8"), "application/json")

    @router.get("/texts/{text}/revisions/{revision}/content")
    def get_content(
        request: Request,
        text: str,
        revision: int = FastPath(ge=1),
        piece: int | None = Query(default=None, ge=0),
        start: int | None = Query(default=None, ge=0),
        end: int | None = Query(default=None, ge=0),
    ):
        if piece is not None and (start is not None or end is not None):
            return problem_response("invalid", "piece cannot be combined with start or end")
        if (start is None) != (end is None):
            return problem_response("invalid", "start and end must be given together")
        if start is not None and end is not None and start > end:
            return problem_response("invalid", "start must be <= end")
        try:
            with runtime.pool.connection() as conn:
                payload = pub.read_text_content(
                    conn, runtime.reader, text, revision, piece=piece, start=start, end=end
                )
        except LookupError as err:
            return problem_response("not_found", str(err))
        return maybe_zstd_response(request, payload, "application/octet-stream")

    @router.post("/contents")
    def read_contents(request: Request, body: _ContentsBody):
        asked = [(item.id, item.revision, item.piece) for item in body.asked]
        try:
            with runtime.pool.connection() as conn:
                payload = pub.read_contents_batch(conn, runtime.reader, asked)
        except LookupError as err:
            return problem_response("not_found", str(err))
        return maybe_zstd_response(request, payload, "application/octet-stream")

    @router.post("/matches")
    def find_matches(request: Request, body: _MatchesBody):
        total_selectors = sum(len(item.selectors) for item in body.asked)
        if total_selectors > 65536:
            return problem_response("too_large", "too many selectors in one request (max 65536)")
        asked = [
            (
                item.id,
                item.revision,
                [{"exact": s.exact, "prefix": s.prefix, "suffix": s.suffix} for s in item.selectors],
                item.pieced,
            )
            for item in body.asked
        ]
        with runtime.pool.connection() as conn:
            results = pub.find_matches(conn, runtime.reader, asked)
        return maybe_zstd_response(request, json.dumps(results).encode("utf-8"), "application/json")

    @router.post("/quotes")
    def find_quotes(request: Request, body: _RevisionsBody):
        asked = [(item.id, item.revision) for item in body.asked]
        with runtime.pool.connection() as conn:
            out = pub.find_quotes(conn, runtime.reader, asked)
        return maybe_zstd_response(request, json.dumps(out).encode("utf-8"), "application/json")

    @router.post("/credits")
    def find_credits(request: Request, body: _RevisionsBody):
        asked = [(item.id, item.revision) for item in body.asked]
        with runtime.pool.connection() as conn:
            out = pub.find_credits(conn, asked, store=runtime.store)
        return maybe_zstd_response(request, json.dumps(out).encode("utf-8"), "application/json")

    @router.post("/licenses")
    def find_licenses(request: Request, body: _TextIdsBody):
        with runtime.pool.connection() as conn:
            out = pub.find_licenses(conn, body.ids)
        return maybe_zstd_response(request, json.dumps(out).encode("utf-8"), "application/json")

    @router.post("/notices")
    def find_notices(request: Request, body: _TextIdsBody):
        with runtime.pool.connection() as conn:
            out = pub.find_notices(conn, body.ids)
        return maybe_zstd_response(request, json.dumps(out).encode("utf-8"), "application/json")

    @router.get("/erasures")
    def list_erasures_v1(request: Request, since: int = Query(default=0, ge=0)):
        with runtime.pool.connection() as conn:
            data = pub.list_public_erasures(conn, since=since)
        return maybe_zstd_response(request, json.dumps(data).encode("utf-8"), "application/json")

    # Abstract read-only commit-ordered follow endpoints (seal=False default).
    @router.get("/follow/head")
    def follow_head_route(request: Request):
        with runtime.pool.connection() as conn:
            data = follow_svc.feed_head(conn)
        return maybe_zstd_response(request, json.dumps(data).encode("utf-8"), "application/json")

    @router.post("/follow/changes")
    def follow_changes_route(request: Request, body: _FollowChangesBody):
        with runtime.pool.connection() as conn:
            data = follow_svc.feed_changes(conn, since_seq=body.since_seq, limit=body.limit)
        return maybe_zstd_response(request, json.dumps(data).encode("utf-8"), "application/json")

    @router.post("/follow/parts")
    def follow_parts_route(request: Request, body: _FollowPartsBody):
        keys = [(pair[0], pair[1]) for pair in body.keys]
        with runtime.pool.connection() as conn:
            data = {"parts": follow_svc.feed_parts(conn, runtime.reader, keys)}
        return maybe_zstd_response(request, json.dumps(data).encode("utf-8"), "application/json")

    return router
