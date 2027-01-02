"""ASGI middleware that traces each HTTP request under its route template, never its URL."""

from opentelemetry.trace import SpanKind

from ... import telemetry
from ...domain.lines import ERROR

METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})
UNTRACED_PATHS = frozenset({"/v1/health"})


def _traceparent(scope) -> str | None:
    given = [value for name, value in scope["headers"] if name == b"traceparent"]
    return given[0].decode("latin-1") if len(given) == 1 else None


class TraceRequests:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http" or scope["path"] in UNTRACED_PATHS:
            await self.app(scope, receive, send)
            return
        method = scope["method"] if scope["method"] in METHODS else "_OTHER"
        status = None

        async def send_and_note(message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        with telemetry.span(
            method,
            {"http.request.method": method},
            kind=SpanKind.SERVER,
            parent=telemetry.called_from(_traceparent(scope)),
        ) as span:
            try:
                await self.app(scope, receive, send_and_note)
            except Exception as error:
                telemetry.log("request failed", self._describe(scope, method, span), level=ERROR, error=error)
                raise
            self._describe(scope, method, span)
            if status is not None:
                span.set_attribute("http.response.status_code", status)
                if status >= 500:
                    telemetry.fail_span(span, str(status))

    @staticmethod
    def _describe(scope, method: str, span) -> dict[str, str]:
        route = getattr(scope.get("route"), "path", None)
        if route is None:
            return {"http.request.method": method}
        span.update_name(f"{method} {route}")
        span.set_attribute("http.route", route)
        return {"http.request.method": method, "http.route": route}
