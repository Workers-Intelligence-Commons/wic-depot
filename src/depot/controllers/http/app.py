"""FastAPI application factory with lifespan hooks, DoS guards, /v1/, /api/, and SPA static UI."""

import asyncio
import json
import threading
from collections.abc import Callable
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse

from depot.domain.errors import DepotError, NotFound, Refused
from depot.ports import AuthError, LinkConflict, PartNotFound, SegmentNotFound, Unauthenticated

from ...config import ServiceConfig
from ...runtime import DepotRuntime
from .api import build_api_router
from .problems import SERVICE_VERSION, count_json_values, host_allowed, problem_response
from .tracing import TraceRequests
from .v1 import build_v1_router

DEFAULT_UI_DIR = Path(__file__).resolve().parents[2] / "interface"


def create_app(
    runtime_or_config: DepotRuntime | ServiceConfig,
    *,
    ui_dir: Path | None = None,
    on_stop: Callable[[], None] | None = None,
) -> FastAPI:
    """Create the stateless FastAPI ASGI app suitable for Granian."""
    runtime = (
        runtime_or_config
        if isinstance(runtime_or_config, DepotRuntime)
        else DepotRuntime(runtime_or_config)
    )
    resolved_ui = DEFAULT_UI_DIR if ui_dir is None else ui_dir

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        runtime.start()
        try:
            yield
        finally:
            runtime.close()
            if on_stop is not None:
                on_stop()

    app = FastAPI(
        title="wic-depot",
        version=SERVICE_VERSION,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        # FastAPI's own spans and logs carry raw URLs and exception messages: TraceRequests replaces them.
        telemetry={"tracing": False, "logs": False, "metrics": True, "auto_configure": False},
    )
    app.state.runtime = runtime
    inflight_lock = threading.Lock()
    inflight_count = 0

    @app.middleware("http")
    async def security_and_dos_limits(request: Request, call_next):
        nonlocal inflight_count
        if not host_allowed(request, runtime.config.allowed_hosts):
            return problem_response("misdirected", f"unexpected Host header {request.headers.get('host')!r}")

        with inflight_lock:
            if inflight_count >= runtime.config.max_concurrent_requests:
                return problem_response("unavailable", "too many concurrent requests")
            inflight_count += 1

        try:
            content_length = request.headers.get("content-length")
            if content_length is not None:
                try:
                    if int(content_length) > runtime.config.request_bytes:
                        return problem_response("too_large", "request body exceeds maximum allowed size")
                except ValueError:
                    return problem_response("invalid", "invalid Content-Length header")

            if request.method in ("POST", "PUT", "PATCH"):
                buf = bytearray()
                async for chunk in request.stream():
                    buf.extend(chunk)
                    if len(buf) > runtime.config.request_bytes:
                        return problem_response("too_large", "request body exceeds maximum allowed size")
                raw = bytes(buf)
                request._body = raw
                ctype = (request.headers.get("content-type") or "").lower()
                if raw and "application/json" not in ctype:
                    return problem_response("unsupported_media_type", "request body must be application/json")
                if raw:
                    try:
                        parsed = json.loads(raw)
                    except RecursionError:
                        return problem_response("too_large", "JSON body nesting exceeds allowed depth")
                    except ValueError:
                        return problem_response("invalid", "request body is not valid JSON")
                    if count_json_values(parsed, runtime.config.max_json_values) > runtime.config.max_json_values:
                        return problem_response("too_large", "JSON body contains too many values")

            try:
                response = await asyncio.wait_for(call_next(request), timeout=runtime.config.request_seconds)
            except TimeoutError:
                return problem_response("timeout", "request exceeded deadline")
            response.headers.setdefault("X-Content-Type-Options", "nosniff")
            response.headers.setdefault("Referrer-Policy", "same-origin")
            return response
        finally:
            with inflight_lock:
                inflight_count -= 1

    @app.exception_handler(psycopg.errors.QueryCanceled)
    async def _query_canceled(_request: Request, _exc: psycopg.errors.QueryCanceled):
        return problem_response("timeout", "database query exceeded deadline")

    @app.exception_handler(NotFound)
    async def _not_found(_request: Request, exc: NotFound):
        return problem_response("not_found", str(exc))

    @app.exception_handler(PartNotFound)
    async def _part_not_found(_request: Request, exc: PartNotFound):
        return problem_response("not_found", str(exc))

    @app.exception_handler(SegmentNotFound)
    async def _segment_not_found(_request: Request, exc: SegmentNotFound):
        return problem_response("not_found", str(exc))

    @app.exception_handler(Unauthenticated)
    async def _unauthenticated(_request: Request, exc: Unauthenticated):
        return problem_response("invalid", str(exc), status=401)

    @app.exception_handler(LinkConflict)
    async def _link_conflict(_request: Request, exc: LinkConflict):
        return problem_response("refused", str(exc), status=409)

    @app.exception_handler(AuthError)
    async def _auth_error(_request: Request, exc: AuthError):
        return problem_response("invalid", str(exc), status=401)

    @app.exception_handler(Refused)
    async def _refused(_request: Request, exc: Refused):
        return problem_response("refused", str(exc))

    @app.exception_handler(DepotError)
    async def _depot_error(_request: Request, exc: DepotError):
        return problem_response("refused", str(exc))

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_request: Request, exc: RequestValidationError):
        return problem_response("invalid", str(exc.errors()))

    app.add_middleware(TraceRequests)
    app.include_router(build_v1_router(runtime))
    app.include_router(build_api_router(runtime))

    @app.get("/{full_path:path}")
    def serve_ui(full_path: str):
        if full_path.startswith(("v1/", "api/")) or full_path in ("v1", "api"):
            return problem_response("not_found", f"unknown route /{full_path}")
        if resolved_ui.is_dir():
            candidate = (resolved_ui / full_path).resolve()
            if full_path and candidate.is_relative_to(resolved_ui.resolve()) and candidate.is_file():
                return FileResponse(candidate)
            index = resolved_ui / "index.html"
            if index.is_file():
                return FileResponse(index)
        return problem_response("not_found", "web UI bundle is not built")

    return app
