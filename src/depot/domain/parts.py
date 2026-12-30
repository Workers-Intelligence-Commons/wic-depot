"""Content-defined chunking of texts into ordered immutable parts.

Every content version of a text (plain text or JSON item content) is cut
into UTF-8 parts by the same deterministic rolling rule so small edits only
change the parts around the edit:

- A text up to Sizes.minimum bytes is one part; an empty text has none.
- A cut falls only right after a newline byte (`\\n`), never before
  Sizes.minimum bytes into a part, using a hash of the 16 bytes ending at
  the newline so parts average Sizes.target bytes.
- A part never exceeds Sizes.maximum bytes.
"""

import hashlib
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

import numpy as np


class Sizes(NamedTuple):
    minimum: int  # bytes: no cut before this many bytes of a part
    target: int  # bytes: average part size
    maximum: int  # bytes: maximum part size


SIZES = Sizes(minimum=1 << 20, target=4 << 20, maximum=64 << 20)
BLOCK = 16 << 20  # characters read from a file at a time
WINDOW = 16  # bytes ending at a newline read by the cut hash
_MIX = (np.uint64(0x9E3779B97F4A7C15), np.uint64(0xC2B2AE3D27D4EB4F), np.uint64(0x94D049BB133111EB))


class Part(NamedTuple):
    hash: bytes  # SHA-256 of its UTF-8 bytes
    value: str
    length: int  # characters
    bytes: int


@dataclass(frozen=True)
class FileText:
    """Plain text streamed from a UTF-8 file without loading it whole into memory."""

    path: Path

    def blocks(self) -> Iterator[str]:
        with open(self.path, encoding="utf-8", newline=None) as file:
            while block := file.read(BLOCK):
                yield block


Source = str | FileText


def encoded(source: Source) -> Iterator[bytes]:
    """Yield UTF-8 bytes of source in blocks."""
    if isinstance(source, str):
        yield source.encode("utf-8")
        return
    for block in source.blocks():
        yield block.encode("utf-8")


def split(
    blocks: Iterable[bytes],
    sizes: Sizes | None = None,
    before: bytes = b"",
    line: int = -1,
) -> Iterator[bytes]:
    """Yield byte parts cut deterministically by the rolling newline rule."""
    sizes = sizes or SIZES
    scale = (1 << 32) // max(1, sizes.target - sizes.minimum)
    pending = b""
    before = (bytes(WINDOW - 1) + before)[-(WINDOW - 1) :]
    scanned = 0
    blocks = iter(blocks)
    ended = False
    while True:
        cut = _cut(pending, scanned, line, before, sizes, scale)
        if cut is None:
            scanned = len(pending)
            if len(pending) > sizes.maximum:
                cut = _forced(pending, sizes.maximum)
            elif not ended:
                block = next(blocks, None)
                if block is None:
                    ended = True
                else:
                    pending += block
                continue
            elif pending:
                cut = len(pending)
            else:
                return
        part = pending[:cut]
        yield part
        before = (before + part)[-(WINDOW - 1) :]
        newline = part.rfind(b"\n")
        line = (newline if newline >= 0 else line) - cut
        pending, scanned = pending[cut:], 0


def _cut(pending: bytes, scanned: int, line: int, before: bytes, sizes: Sizes, scale: int) -> int | None:
    view = np.frombuffer(pending, np.uint8)
    ends = np.flatnonzero(view[scanned:] == 10) + scanned
    if not len(ends):
        return None
    previous = pending.rfind(b"\n", 0, scanned)
    starts = np.concatenate([[previous if previous >= 0 else line], ends[:-1]])
    lines = (ends - starts).astype(np.uint64)
    size = ends + 1
    chosen = (size >= sizes.minimum) & (size <= sizes.maximum)
    if not chosen.any():
        return None
    ends, lines = ends[chosen], lines[chosen]
    padded = before + pending
    words = np.ndarray(shape=(len(padded) - 7,), dtype="<u8", buffer=padded, strides=(1,))
    hashes = _mixed(words[ends], words[ends + 8])
    hit = np.flatnonzero((hashes >> np.uint64(32)) < lines * np.uint64(scale))
    return int(ends[hit[0]]) + 1 if len(hit) else None


def _mixed(first: np.ndarray, second: np.ndarray) -> np.ndarray:
    value = (first * _MIX[0]) ^ (second * _MIX[1])
    value ^= value >> np.uint64(31)
    value *= _MIX[2]
    return value ^ (value >> np.uint64(29))


def _forced(pending: bytes, maximum: int) -> int:
    found = pending.rfind(b"\n", 0, maximum)
    if found >= 0:
        return found + 1
    end = maximum
    while end > 0 and pending[end] & 0xC0 == 0x80:
        end -= 1
    return end


def made(data: bytes) -> Part:
    """Wrap UTF-8 bytes into a Part with SHA-256 hash, char length, and byte size."""
    value = data.decode("utf-8")
    return Part(hashlib.sha256(data).digest(), value, len(value), len(data))


def parted(source: Source, sizes: Sizes | None = None) -> Iterator[Part]:
    """Yield ordered Part entries for source."""
    sizes = sizes or SIZES
    if isinstance(source, str):
        data = source.encode("utf-8")
        if len(data) <= sizes.minimum:
            if data:
                yield Part(hashlib.sha256(data).digest(), source, len(source), len(data))
            return
        source = None
    for data in split([data] if source is None else encoded(source), sizes):
        yield made(data)
