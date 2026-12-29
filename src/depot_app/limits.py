"""The limits a deployment may set, each from the environment, else from
the .env file of the working folder, else its default here. A value that is
no whole number of 1 or more is refused when the service starts
(BadLimit).

    DEPOT_REQUEST_SECONDS   how long a request of /v1/ may take to begin its answer
    DEPOT_REQUEST_BYTES     how many bytes the body of a request of /v1/ holds
    DEPOT_WORKER_BYTES      how much memory a process that answers /v1/ takes for its requests
    DEPOT_LISTING_BYTES     the same for the one that makes and keeps the snapshots' listings
    DEPOT_BODY_BYTES        how many bytes the body of a request of the pages holds
    DEPOT_CHOICE_SECONDS    how long the condition of a write over many texts may take to choose them
    DEPOT_WRITE_SECONDS     how long a request of the pages may write once it began to
    DEPOT_CONNECTIONS       how many connections are open at once
"""

import os
from typing import NamedTuple

from depot.database import machine_memory
from depot.errors import DepotError
from depot.settings import read_env_file


class BadLimit(DepotError):
    """A limit is set to something else than a whole number of 1 or more."""


class Limits(NamedTuple):
    request_seconds: int = 90  # under the 100 seconds a proxy in front waits
    request_bytes: int = 16 << 20  # 65,536 texts named with their revisions take about 5 MiB
    # sixteen answers at once, each holding a part of its text or two, of 64 MB at the most
    worker_bytes: int = max(2 << 30, (machine_memory() or 0) // 8)
    # a listing takes about 10 bytes a text and three times that while it is made
    listing_bytes: int = max(4 << 30, (machine_memory() or 0) // 2)
    body_bytes: int = 256 << 20
    choice_seconds: int = 600
    write_seconds: int = 900
    connections: int = 512


def read(env_file=None, environ=None) -> Limits:
    """The limits the settings give."""
    environ = os.environ if environ is None else environ
    kept = read_env_file(env_file) if env_file is not None else {}
    found = {}
    for name in Limits._fields:
        setting = f"DEPOT_{name.upper()}"
        value = environ.get(setting) or kept.get(setting)
        if not value:
            continue
        if not (value.isascii() and value.isdigit() and int(value) >= 1):
            raise BadLimit(f"{setting}={value!r}: give a whole number of 1 or more")
        found[name] = int(value)
    return Limits(**found)
