"""FollowTransport port contract for pulling sealed changes from an upstream depot."""

from collections.abc import Sequence
from typing import Protocol, runtime_checkable


@runtime_checkable
class FollowTransport(Protocol):
    """Abstract read-only client contract matching /v1/follow/* endpoints."""

    def head(self) -> dict: ...
    def changes(self, *, since_seq: int, limit: int) -> dict: ...
    def parts(self, keys: Sequence[tuple[str, str]]) -> list[dict]: ...
