"""Canonical status codes, string constants, and size threshold."""

from .errors import Refused

STR_UNDER_REVIEW = "under review"
STR_ADMITTED = "admitted"
STR_REFUSED = "refused"
STR_RESERVED = "reserved for testing"
LONG = 1 << 20  # characters: plain texts longer than this split into pieces in /v1/ listings

UNDER_REVIEW = 0
ADMITTED = 1
REFUSED = 2
RESERVED = 3  # never trained on: a snapshot holds it apart, to measure models with

_STR_TO_INT = {
    STR_UNDER_REVIEW: UNDER_REVIEW,
    STR_ADMITTED: ADMITTED,
    STR_REFUSED: REFUSED,
    STR_RESERVED: RESERVED,
}
_INT_TO_STR = {v: k for k, v in _STR_TO_INT.items()}


def status_to_int(value: str) -> int:
    """Convert status string ('under review', 'admitted', 'refused', 'reserved for testing') to SMALLINT."""
    if value not in _STR_TO_INT:
        raise Refused(f"invalid status {value!r}; expected one of {', '.join(_STR_TO_INT)}")
    return _STR_TO_INT[value]


def status_to_str(value: int) -> str:
    """Convert SMALLINT status code back to its canonical string."""
    return _INT_TO_STR[int(value)]
