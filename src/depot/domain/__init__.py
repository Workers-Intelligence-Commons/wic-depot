"""Pure domain rules, constants, schemas, identifiers, digests, and typed errors."""

from . import checking, erasure, ids, kinds, licenses, lines, parts, pieces, policy, quotes, status, stopping
from .digest import LARGEST, MAGIC, digest_of
from .errors import BadContent, DepotError, NotFound, Refused, UpstreamUnreachable

__all__ = [
    "BadContent",
    "DepotError",
    "LARGEST",
    "MAGIC",
    "NotFound",
    "Refused",
    "UpstreamUnreachable",
    "checking",
    "digest_of",
    "erasure",
    "ids",
    "kinds",
    "licenses",
    "lines",
    "parts",
    "pieces",
    "policy",
    "quotes",
    "status",
    "stopping",
]
