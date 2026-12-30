"""wic-depot core library organized into domain, ports, adapters, repositories, and services."""

from . import adapters, domain, ports, repositories, services
from .domain.errors import BadContent, DepotError, NotFound, Refused, UpstreamUnreachable

__all__ = [
    "BadContent",
    "DepotError",
    "NotFound",
    "Refused",
    "UpstreamUnreachable",
    "adapters",
    "domain",
    "ports",
    "repositories",
    "services",
]
