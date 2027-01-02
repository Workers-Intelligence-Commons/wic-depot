"""ASGI factory entrypoint for Granian: `--factory depot.controllers.http.asgi:create_asgi_app`."""

from fastapi import FastAPI

from ... import telemetry
from ...config import ServiceConfig
from ...runtime import DepotRuntime
from .app import create_app


def create_asgi_app() -> FastAPI:
    """Build the FastAPI application from environment variables without import-time side effects."""
    started = telemetry.start("web")
    cfg = ServiceConfig.from_env()
    rt = DepotRuntime(cfg, statement_timeout_ms=int(cfg.request_seconds * 1000))
    return create_app(rt, on_stop=started.close)
