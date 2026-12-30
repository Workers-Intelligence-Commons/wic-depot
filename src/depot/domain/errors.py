"""Typed domain failures raised by depot operations."""


class DepotError(Exception):
    """Base failure for depot domain and service operations."""


class NotFound(DepotError):
    """No text, item, decision, erasure, snapshot, license, or kind matched."""


class Refused(DepotError):
    """A rule forbade the requested operation."""


class BadContent(Refused):
    """An item's content is not valid JSON or violates its kind's schema."""


class UpstreamUnreachable(DepotError):
    """The upstream depot did not answer a follow request or returned an error."""
