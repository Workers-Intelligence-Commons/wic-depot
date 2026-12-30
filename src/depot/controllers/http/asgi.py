"""ASGI factory entrypoint for Granian: `--factory depot.controllers.http.asgi:create_asgi_app`."""

from fastapi import FastAPI

from ...config import ServiceConfig
from .app import create_app


def create_asgi_app() -> FastAPI:
    """Build the FastAPI application from environment variables without import-time side effects."""
    return create_app(ServiceConfig.from_env())
