"""HTTP adapter implementing FollowTransport against an upstream depot's /v1/follow/* routes."""

import json
import urllib.error
import urllib.request
from collections.abc import Sequence

from ..domain.errors import UpstreamUnreachable


class HttpFollowTransport:
    """Stdlib HTTP client targeting an upstream depot's /v1/follow/* routes."""

    def __init__(self, base_url: str, *, timeout: float = 60.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(self, path: str, payload: dict | None = None) -> dict:
        url = f"{self.base_url}{path}"
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method="GET" if data is None else "POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, OSError, json.JSONDecodeError) as err:
            raise UpstreamUnreachable(f"follow request to {url} failed: {err}") from err

    def head(self) -> dict:
        return self._request("/v1/follow/head")

    def changes(self, *, since_seq: int, limit: int) -> dict:
        return self._request("/v1/follow/changes", {"since_seq": int(since_seq), "limit": int(limit)})

    def parts(self, keys: Sequence[tuple[str, str]]) -> list[dict]:
        return self._request("/v1/follow/parts", {"keys": [[tid, h] for tid, h in keys]})["parts"]
