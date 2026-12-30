"""RFC 9457 application/problem+json responses, Host checks, DoS caps, and zstd compression."""

from compression import zstd
from importlib.metadata import version

from fastapi import Request
from fastapi.responses import JSONResponse, Response

SERVICE_VERSION = version("wic-depot")

STATUS_CODES = {
    "invalid": 400,
    "not_found": 404,
    "refused": 422,
    "internal": 500,
    "unavailable": 503,
    "too_large": 413,
    "unsupported_media_type": 415,
    "misdirected": 421,
    "timeout": 504,
}


def problem_response(code: str, detail: str, *, status: int | None = None) -> JSONResponse:
    """Return an application/problem+json payload matching openapi.yaml."""
    http_status = STATUS_CODES.get(code, 500) if status is None else status
    return JSONResponse(
        status_code=http_status,
        media_type="application/problem+json",
        content={"status": http_status, "code": code, "detail": detail},
    )


def host_allowed(request: Request, allowed_hosts: frozenset[str]) -> bool:
    """Validate Host header strictly, rejecting userinfo, whitespace, slashes, and bad ports."""
    raw_host = (request.headers.get("host") or "").strip()
    if not raw_host:
        return False
    if any(ch in raw_host for ch in ("@", "/", "\\", "?", "#", " ", "\t", "\r", "\n")):
        return False
    if raw_host.startswith("["):
        end = raw_host.find("]")
        if end == -1:
            return False
        hostname = raw_host[: end + 1].lower()
        rest = raw_host[end + 1 :]
        if rest and (not rest.startswith(":") or not rest[1:].isdigit()):
            return False
    elif ":" in raw_host:
        host_part, port_part = raw_host.rsplit(":", 1)
        if not port_part.isdigit() or ":" in host_part:
            return False
        hostname = host_part.lower()
    else:
        hostname = raw_host.lower()
    return bool(hostname) and hostname in allowed_hosts


def count_json_values(value, limit: int) -> int:
    """Count JSON values iteratively so deeply nested payloads cannot crash recursion."""
    count = 0
    stack = [value]
    while stack:
        current = stack.pop()
        count += 1
        if count > limit:
            return count
        if isinstance(current, dict):
            stack.extend(current.values())
        elif isinstance(current, list):
            stack.extend(current)
    return count


def maybe_zstd_response(request: Request, payload: bytes, media_type: str, *, status_code: int = 200) -> Response:
    """Compress response body with zstd when the caller advertises Accept-Encoding: zstd."""
    accept = (request.headers.get("accept-encoding") or "").lower()
    if "zstd" in accept and len(payload) >= 256:
        compressed = zstd.compress(payload, level=3)
        return Response(
            content=compressed,
            status_code=status_code,
            media_type=media_type,
            headers={"Content-Encoding": "zstd", "Vary": "Accept-Encoding"},
        )
    return Response(content=payload, status_code=status_code, media_type=media_type)
