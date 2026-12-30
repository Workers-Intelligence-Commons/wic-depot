"""Canonical wpt-snapshot-1 SHA-256 digest over portable roaring bitmap sets."""

import hashlib
from collections.abc import Iterable

import numpy as np
from pyroaring import BitMap, FrozenBitMap

from .errors import Refused

MAGIC = b"wpt-snapshot-1\n"
LARGEST = (1 << 32) - 1


def digest_of(sets: Iterable[tuple[int, str, int, Iterable[int]]], at_change: int) -> str:
    """Compute the SHA-256 hex digest of (part, owner, bound_change_id, numbers)."""
    hasher = hashlib.sha256(MAGIC)
    hasher.update(f"{at_change}\n".encode())
    for part, owner, bound, numbers in sorted(sets, key=lambda item: (item[0], item[1].encode())):
        if isinstance(numbers, (BitMap, FrozenBitMap)):
            values = np.frombuffer(numbers.to_array(), dtype=np.uint32)
        else:
            values = np.unique(np.fromiter(numbers, dtype=np.uint64))
            if values.size and values[-1] > LARGEST:
                raise Refused(f"text number {int(values[-1])} exceeds {LARGEST}, which snapshots cannot hold")
            values = values.astype(np.uint32)
        hasher.update(f"{part}\n{owner}\n{bound}\n{values.size}\n".encode())
        hasher.update(values.astype("<u4", copy=False).tobytes())
    return hasher.hexdigest()
