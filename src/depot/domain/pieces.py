"""Where a snapshot's listing cuts a long plain text into pieces, and piece slicing.

A plain text longer than LENGTH characters (domain.status.LONG) is cut into
count(length) pieces numbered from 0, each around LENGTH characters long.
The cut of n >= 1 is the first line start from n * LENGTH on, before
(n + 1) * LENGTH and the text's end, whose line starts with MARK; without
one, the first line start there; without one, n * LENGTH itself.
"""

from .status import LONG

LENGTH = LONG
MARK = "=== "


def count(length: int) -> int:
    """Return how many pieces a plain text of length characters splits into."""
    return -(-length // LENGTH) if length > LENGTH else 1


def name(text: str, n: int) -> str:
    """Return the piece name `<text>#<n>`."""
    return f"{text}#{n}"


def read(content: str, n: int) -> str:
    """Return piece n of content."""
    length = len(content)
    low, high = max(n * LENGTH - 1, 0), min((n + 2) * LENGTH, length)
    held = content[low:high]
    start = _cut(held, low, n, length)
    end = length if n + 1 == count(length) else _cut(held, low, n + 1, length)
    return held[start - low : end - low]


def holding(content: str, start: int, end: int) -> list[int]:
    """Return the piece indices overlapping character span [start, end)."""
    length = len(content)
    last = count(length) - 1

    def cut(n: int) -> int:
        if n == 0:
            return 0
        if n > last:
            return length
        low = n * LENGTH - 1
        return _cut(content[low : min((n + 1) * LENGTH, length)], low, n, length)

    first = max(0, start // LENGTH - 1)
    return [n for n in range(first, min(last, max(start, end - 1) // LENGTH) + 1) if cut(n) < end and cut(n + 1) > start]


def _cut(held: str, low: int, n: int, length: int) -> int:
    if n == 0:
        return 0
    start = n * LENGTH
    window = held[start - 1 - low : min(start + LENGTH, length) - low]
    found = window.find("\n" + MARK)
    if found < 0:
        found = window.find("\n", 0, len(window) - 1)
    return start if found < 0 else start + found
