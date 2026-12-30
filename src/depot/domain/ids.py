"""Identifiers and deterministic export keys for depot entities.

Every entity id is `<owner>-<number>` (for example `gutenberg-12`), so ids
never collide across depots. A text's export key is the first 8 bytes of the
SHA-256 of `EXPORT_SEED` and its id, read as a signed 64-bit integer.
"""

import hashlib
import re
from collections.abc import Iterable
from operator import methodcaller

import numpy as np

from .errors import Refused

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
EXPORT_SEED = "wpt-export-1"  # fixed: another seed moves every text to another part of every export
_digest = methodcaller("digest")


def export_key(text: str) -> int:
    """Return the signed int64 export key of text id."""
    return int.from_bytes(hashlib.sha256(f"{EXPORT_SEED}\0{text}".encode()).digest()[:8], "big", signed=True)


def export_keys(prefix: str, numbers: Iterable[int]) -> np.ndarray:
    """Return int64 export keys for each id formed by prefix and numbers."""
    head = f"{EXPORT_SEED}\0{prefix}".encode()
    digests = b"".join(map(_digest, map(hashlib.sha256, map(head.__add__, map(b"%d".__mod__, numbers)))))
    return np.frombuffer(digests, ">i8")[::4].astype(np.int64)


def check_name(name: str) -> None:
    """Raise Refused unless name is a valid depot owner prefix."""
    if not isinstance(name, str) or not NAME.fullmatch(name):
        raise Refused(
            f"a depot's name is made of letters, digits, '.', '_' and '-', beginning with a letter or "
            f"a digit: {name!r}"
        )


def prefix(name: str) -> str:
    """Return the prefix every id owned by name starts with."""
    return f"{name}-"


def make(name: str, number: int) -> str:
    """Format `<name>-<number>`."""
    return f"{prefix(name)}{number}"


def carries(name: str, one: str) -> bool:
    """Return whether id one belongs to depot name."""
    return re.fullmatch(re.escape(name) + "-[0-9]+", one) is not None


def owner(one: str) -> str:
    """Return the owner name before the last hyphen and digits."""
    return re.sub(r"-[0-9]+\Z", "", one)


def number(one: str) -> int | None:
    """Return the numeric suffix after the last hyphen, or None."""
    found = re.search(r"-([0-9]+)\Z", one)
    return None if found is None else int(found[1])
