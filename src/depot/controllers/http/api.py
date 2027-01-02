"""Thin FastAPI controller for web app /api/ routes (auth, catalog, jobs, snapshots, erasures)."""

import secrets

from fastapi import APIRouter, Query, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse
from pydantic import BaseModel, ConfigDict, Field

from depot.domain import erasure
from depot.ports import AuthError, LinkConflict, Unauthenticated
from depot.services.accounts import linked_providers, public_account
from depot.services.admin import create_license, get_counts, get_licenses
from depot.services.catalog import (
    CreditsPatch,
    NewTextInput,
    about_with_change,
    add_texts,
    change_content,
    edit_credits,
    show_text,
)
from depot.services.erasures import ask_erasure, decide_erasure, get_erasure, list_erasures
from depot.services.jobs import (
    JobBusy,
    enqueue_mass_update,
    enqueue_snapshot_freeze,
    enqueue_snapshot_sizes,
    get_job,
    list_jobs,
)
from depot.services.search import ScoreFilter, SearchFilter, search_texts
from depot.services.snapshot_freeze import find_affected_frozen_snapshots
from depot.services.snapshot_sizes import read_sizes_page
from depot.services.snapshots import create_snapshot, get_snapshot, list_snapshots

from ...runtime import DepotRuntime
from ...telemetry import sign_in
from .problems import problem_response

SESSION_COOKIE = "wic_depot_session"
OIDC_STATE_COOKIE = "wic_depot_oidc_state"


class _OtpStartBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    email: str


class _OtpVerifyBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    email: str
    code: str
    link: bool = False


class _OidcStartBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    link: bool = False


class _ScoreFilterModel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    low: float | None = None
    high: float | None = None


class _SearchBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ids: list[str] | None = Field(default=None, max_length=10_000)
    statuses: list[str] = Field(default_factory=list, max_length=100)
    kinds: list[str] = Field(default_factory=list, max_length=100)
    tags: list[str] = Field(default_factory=list, max_length=100)
    licenses: list[str] = Field(default_factory=list, max_length=100)
    decision_id: str | None = None
    search: str | None = None
    in_text: bool = False
    whole_words: bool = False
    scores: list[_ScoreFilterModel] = Field(default_factory=list, max_length=100)
    order: str = "id"
    descending: bool = False
    after: list[int] | None = Field(default=None, max_length=4)
    before: list[int] | None = Field(default=None, max_length=4)
    limit: int = Field(default=50, ge=1, le=500)


class _AddTextBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: str
    licenses: list[str] = Field(min_length=1, max_length=100)
    kind: str = "plain"
    title: str | None = None
    authors: list[str] | None = Field(default=None, max_length=100)
    tags: list[str] = Field(default_factory=list, max_length=100)
    address: str | None = None
    notice: str | None = None


class _ChangeContentBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: str


class _CreditsBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str | None = None
    clear_title: bool = False
    authors: list[str] | None = Field(default=None, max_length=100)
    clear_authors: bool = False
    tags: list[str] | None = Field(default=None, max_length=100)
    clear_tags: bool = False
    address: str | None = None
    clear_address: bool = False
    notice: str | None = None
    clear_notice: bool = False


class _LicenseBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    code: str
    name: str
    text: str


class _MassUpdateBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: str
    params: dict
    text_ids: list[str] = Field(min_length=1, max_length=100_000)
    dedup_key: str | None = None


class _SnapshotCreateBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    note: str | None = None
    name: str | None = None
    build_sizes: bool = False


class _NeedleBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: str
    start: int | None = None
    end: int | None = None
    field: str | None = None
    version: int = 1


class _AskErasureBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str | None = None
    needles: list[_NeedleBody] = Field(min_length=1, max_length=100)


class _DecideErasureBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    status: str
    reason: str | None = None


def _session_account(conn, runtime: DepotRuntime, request: Request) -> int | None:
    raw = request.cookies.get(SESSION_COOKIE)
    if not raw:
        return None
    try:
        return runtime.accounts.verify_session(conn, raw)
    except Unauthenticated:
        return None


def _require_account(conn, runtime: DepotRuntime, request: Request) -> int:
    acct_id = _session_account(conn, runtime, request)
    if acct_id is None:
        raise Unauthenticated("sign in required")
    return acct_id


def _set_session_cookie(response: Response, runtime: DepotRuntime, raw_token: str) -> None:
    response.set_cookie(
        key=SESSION_COOKIE,
        value=raw_token,
        httponly=True,
        secure=runtime.config.cookie_secure,
        samesite="lax",
        path="/",
        max_age=int(runtime.accounts.session_ttl.total_seconds()),
    )


def _serialize_job(job) -> dict:
    return {
        "id": job.id,
        "kind": job.kind,
        "state": job.state,
        "priority": job.priority,
        "spec": job.spec,
        "account_id": job.account_id,
        "decision_id": job.decision_id,
        "processed_count": job.processed_count,
        "total_count": job.total_count,
        "cancel_requested": job.cancel_requested,
        "restarts": job.restarts,
        "error": job.error,
        "created_at": job.created_at.isoformat(),
        "updated_at": job.updated_at.isoformat(),
        "finished_at": None if job.finished_at is None else job.finished_at.isoformat(),
    }


def build_api_router(runtime: DepotRuntime) -> APIRouter:
    router = APIRouter(prefix="/api")

    # ---- Auth routes (zero exposure of account_links or contacts) ----

    @router.get("/auth/providers")
    def auth_providers():
        return {"oidc": runtime.oidc is not None, "email_otp": runtime.otp is not None}

    @router.get("/auth/me")
    def auth_me(request: Request):
        with runtime.pool.connection() as conn:
            acct_id = _session_account(conn, runtime, request)
            if acct_id is None:
                return {"authenticated": False, "account_id": None, "linked_providers": []}
            providers = linked_providers(conn, acct_id)
            info = public_account(conn, acct_id)
        return {
            "authenticated": True,
            "account_id": info["id"],
            "created_at": info["created_at"],
            "linked_providers": providers,
        }

    @router.post("/auth/oidc/start")
    def oidc_start(request: Request, body: _OidcStartBody):
        if runtime.oidc is None:
            return problem_response("unavailable", "OIDC login is not configured on this depot")
        state = secrets.token_urlsafe(24)
        nonce = secrets.token_urlsafe(24)
        link_flag = "1" if body.link else "0"
        url, verifier = runtime.oidc.start_authorization(state=state, nonce=nonce)
        resp = JSONResponse({"authorization_url": url})
        resp.set_cookie(
            key=OIDC_STATE_COOKIE,
            value=f"{state}:{nonce}:{verifier}:{link_flag}",
            httponly=True,
            secure=runtime.config.cookie_secure,
            samesite="lax",
            path="/api/auth/oidc",
            max_age=600,
        )
        return resp

    @router.get("/auth/oidc/callback")
    def oidc_callback(request: Request, code: str, state: str):
        if runtime.oidc is None:
            return problem_response("unavailable", "OIDC login is not configured on this depot")
        cookie = request.cookies.get(OIDC_STATE_COOKIE) or ""
        parts = cookie.split(":")
        if len(parts) != 4 or not secrets.compare_digest(parts[0], state):
            return problem_response("invalid", "invalid or expired OIDC state", status=400)
        _saved_state, nonce, verifier, link_flag = parts
        try:
            identity = runtime.oidc.exchange_and_verify(
                code=code, code_verifier=verifier, expected_nonce=nonce
            )
            with runtime.pool.connection() as conn:
                link_to = _require_account(conn, runtime, request) if link_flag == "1" else None
                acct_id = runtime.accounts.resolve_or_create_account(conn, identity, link_to_account_id=link_to)
                token = runtime.accounts.create_session(conn, acct_id)
        except LinkConflict as err:
            sign_in("oidc", "conflict")
            return problem_response("refused", str(err), status=409)
        except (AuthError, Unauthenticated) as err:
            sign_in("oidc", "failed")
            return problem_response("invalid", str(err), status=401)
        sign_in("oidc", "done")

        accept = (request.headers.get("accept") or "").lower()
        resp: Response
        if "application/json" in accept and "text/html" not in accept:
            resp = JSONResponse({"account_id": acct_id})
        else:
            resp = RedirectResponse(url="/", status_code=303)
        _set_session_cookie(resp, runtime, token)
        resp.delete_cookie(OIDC_STATE_COOKIE, path="/api/auth/oidc")
        return resp

    @router.post("/auth/otp/start")
    def otp_start(body: _OtpStartBody):
        if runtime.otp is None:
            return problem_response("unavailable", "email OTP login is not configured on this depot")
        try:
            with runtime.pool.connection() as conn:
                runtime.otp.send_code(conn, body.email)
        except AuthError as err:
            return problem_response("invalid", str(err), status=400)
        return {"sent": True}

    @router.post("/auth/otp/verify")
    def otp_verify(request: Request, body: _OtpVerifyBody):
        if runtime.otp is None:
            return problem_response("unavailable", "email OTP login is not configured on this depot")
        try:
            with runtime.pool.connection() as conn:
                link_to = _require_account(conn, runtime, request) if body.link else None
                identity = runtime.otp.verify_code(conn, body.email, body.code)
                acct_id = runtime.accounts.resolve_or_create_account(conn, identity, link_to_account_id=link_to)
                token = runtime.accounts.create_session(conn, acct_id)
        except LinkConflict as err:
            sign_in("email", "conflict")
            return problem_response("refused", str(err), status=409)
        except (AuthError, Unauthenticated) as err:
            sign_in("email", "failed")
            return problem_response("invalid", str(err), status=401)
        sign_in("email", "done")

        resp = JSONResponse({"account_id": acct_id})
        _set_session_cookie(resp, runtime, token)
        return resp

    @router.post("/auth/logout")
    def auth_logout(request: Request):
        raw = request.cookies.get(SESSION_COOKIE)
        if raw:
            with runtime.pool.connection() as conn:
                runtime.accounts.revoke_session(conn, raw)
        resp = JSONResponse({"logged_out": True})
        resp.delete_cookie(SESSION_COOKIE, path="/")
        return resp

    # ---- Public catalog reads ----

    @router.get("/about")
    def api_about():
        with runtime.pool.connection() as conn:
            return {"about": about_with_change(conn)}

    @router.get("/counts")
    def api_counts():
        with runtime.pool.connection() as conn:
            return {"counts": get_counts(conn, include_pending=True)}

    @router.get("/licenses")
    def api_list_licenses():
        with runtime.pool.connection() as conn:
            return {"licenses": get_licenses(conn)}

    @router.post("/licenses")
    def api_add_license(request: Request, body: _LicenseBody):
        with runtime.pool.connection() as conn:
            acct_id = _require_account(conn, runtime, request)
            lid = create_license(conn, acct_id, body.code, body.name, body.text, allow_update=False)
        return {"id": lid, "code": body.code}

    @router.post("/search")
    def api_search(body: _SearchBody):
        flt = SearchFilter(
            ids=tuple(body.ids) if body.ids is not None else None,
            statuses=tuple(body.statuses),
            kinds=tuple(body.kinds),
            tags=tuple(body.tags),
            licenses=tuple(body.licenses),
            decision_id=body.decision_id,
            scores=tuple(ScoreFilter(name=sf.name, low=sf.low, high=sf.high) for sf in body.scores),
            search=body.search,
            in_text=body.in_text,
            whole_words=body.whole_words,
        )
        with runtime.pool.connection() as conn:
            return search_texts(
                conn,
                runtime.reader,
                flt,
                after=body.after,
                before=body.before,
                limit=body.limit,
                order=body.order,
                descending=body.descending,
            )

    @router.get("/texts/{text_id}")
    def api_show_text(text_id: str, characters: int | None = Query(default=None, ge=1, le=1_000_000)):
        with runtime.pool.connection() as conn:
            return show_text(conn, runtime.reader, text_id, characters=characters)

    # ---- Authenticated content writes ----

    @router.post("/texts", status_code=201)
    def api_add_text(request: Request, body: _AddTextBody):
        with runtime.pool.connection() as conn:
            acct_id = _require_account(conn, runtime, request)
            created = add_texts(
                conn,
                runtime.store,
                runtime.dict_store,
                acct_id,
                [
                    NewTextInput(
                        text=body.text,
                        licenses=tuple(body.licenses),
                        kind=body.kind,
                        title=body.title,
                        authors=tuple(body.authors) if body.authors is not None else None,
                        tags=tuple(body.tags),
                        address=body.address,
                        notice=body.notice,
                    )
                ],
            )
        return {"id": created[0]}

    @router.post("/texts/{text_id}/content")
    def api_change_content(request: Request, text_id: str, body: _ChangeContentBody):
        with runtime.pool.connection() as conn:
            acct_id = _require_account(conn, runtime, request)
            dec_id = change_content(conn, runtime.store, runtime.dict_store, acct_id, text_id, body.text)
        return {"decision_id": dec_id}

    @router.post("/texts/{text_id}/credits")
    def api_edit_credits(request: Request, text_id: str, body: _CreditsBody):
        patch = CreditsPatch(
            title=body.title,
            clear_title=body.clear_title,
            authors=tuple(body.authors) if body.authors is not None else None,
            clear_authors=body.clear_authors,
            tags=tuple(body.tags) if body.tags is not None else None,
            clear_tags=body.clear_tags,
            address=body.address,
            clear_address=body.clear_address,
            notice=body.notice,
            clear_notice=body.clear_notice,
        )
        with runtime.pool.connection() as conn:
            acct_id = _require_account(conn, runtime, request)
            dec_id = edit_credits(conn, acct_id, text_id, patch)
        return {"decision_id": dec_id}

    # ---- Jobs ----

    @router.get("/jobs")
    def api_list_jobs(state: str | None = None, limit: int = Query(default=50, ge=1, le=200)):
        with runtime.pool.connection() as conn:
            return {"jobs": [_serialize_job(j) for j in list_jobs(conn, state=state, limit=limit)]}

    @router.get("/jobs/{job_id}")
    def api_get_job(job_id: int):
        with runtime.pool.connection() as conn:
            return _serialize_job(get_job(conn, job_id))

    @router.post("/jobs/mass-update", status_code=202)
    def api_mass_update(request: Request, body: _MassUpdateBody):
        with runtime.pool.connection() as conn:
            acct_id = _require_account(conn, runtime, request)
            try:
                job = enqueue_mass_update(
                    conn,
                    account_id=acct_id,
                    action=body.action,
                    params=body.params,
                    text_ids=body.text_ids,
                    dedup_key=body.dedup_key,
                )
            except JobBusy as err:
                return problem_response("refused", str(err), status=409)
            return _serialize_job(job)

    # ---- Snapshots & sizes ----

    @router.get("/snapshots")
    def api_list_snapshots():
        with runtime.pool.connection() as conn:
            return {"snapshots": list_snapshots(conn)}

    @router.get("/snapshots/{snapshot_id}")
    def api_get_snapshot(snapshot_id: str):
        with runtime.pool.connection() as conn:
            return get_snapshot(conn, snapshot_id)

    @router.post("/snapshots", status_code=201)
    def api_create_snapshot(request: Request, body: _SnapshotCreateBody):
        with runtime.pool.connection() as conn:
            acct_id = _require_account(conn, runtime, request)
            snap = create_snapshot(conn, acct_id, note=body.note, name=body.name)
            if body.build_sizes:
                sizes_job = enqueue_snapshot_sizes(conn, snapshot_id=snap["id"], account_id=acct_id)
                return {**snap, "sizes_job": _serialize_job(sizes_job)}
            return snap

    @router.post("/snapshots/{snapshot_id}/freeze", status_code=202)
    def api_freeze_snapshot(request: Request, snapshot_id: str):
        with runtime.pool.connection() as conn:
            acct_id = _require_account(conn, runtime, request)
            try:
                job = enqueue_snapshot_freeze(conn, snapshot_id=snapshot_id, account_id=acct_id)
            except JobBusy as err:
                return problem_response("refused", str(err), status=409)
            return _serialize_job(job)

    @router.get("/snapshots/{snapshot_id}/sizes")
    def api_sizes_page(
        snapshot_id: str,
        after: int | None = Query(default=None, ge=0),
        limit: int = Query(default=50, ge=1, le=200),
        characters: int | None = Query(default=200_000, ge=1, le=1_000_000),
        descending: bool = True,
    ):
        with runtime.pool.connection() as conn:
            return read_sizes_page(
                conn,
                runtime.store,
                runtime.reader,
                snapshot_id,
                after=after,
                limit=limit,
                characters=characters,
                descending=descending,
            )

    # ---- Erasures ----

    @router.get("/erasures")
    def api_list_erasures(limit: int = Query(default=50, ge=1, le=200)):
        with runtime.pool.connection() as conn:
            return {"erasures": list_erasures(conn, limit=limit)}

    @router.get("/erasures/{erasure_id}")
    def api_get_erasure(erasure_id: str):
        with runtime.pool.connection() as conn:
            return get_erasure(conn, erasure_id)

    @router.post("/erasures", status_code=201)
    def api_ask_erasure(body: _AskErasureBody):
        needles = [
            erasure.Needle(text=n.text, start=n.start, end=n.end, field=n.field, version=n.version)
            for n in body.needles
        ]
        with runtime.pool.connection() as conn:
            eid = ask_erasure(conn, runtime.reader, needles, reason=body.reason)
            return get_erasure(conn, eid)

    @router.post("/erasures/{erasure_id}/decide")
    def api_decide_erasure(request: Request, erasure_id: str, body: _DecideErasureBody):
        with runtime.pool.connection() as conn:
            acct_id = _require_account(conn, runtime, request)
            return decide_erasure(
                conn,
                runtime.store,
                runtime.dict_store,
                runtime.reader,
                acct_id,
                erasure_id,
                body.status,
                reason=body.reason,
                snapshot_finder=find_affected_frozen_snapshots,
            )

    return router
