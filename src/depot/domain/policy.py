"""The app's policy: how decisions on a text or an erasure combine into its status.

Only the decisions from the latest start over on count. A text starts over
when its licenses change, when its content changes, and when a person puts
it back under review: each is recorded as a decision 'under review' whose
reason has one fixed form (license_change, content_change, review_again).
Of the decisions that count, a text or an erasure is refused when one
refuses it. Otherwise a text is reserved for testing when one reserves it,
even when another admits it: only putting it back under review sends it to
training. Otherwise it is admitted when one admits it, and under review while
none decides it. An erasure is never reserved.
"""

from .status import (
    ADMITTED as INT_ADMITTED,
    REFUSED as INT_REFUSED,
    RESERVED as INT_RESERVED,
    STR_ADMITTED as ADMITTED,
    STR_REFUSED as REFUSED,
    STR_RESERVED as RESERVED,
    STR_UNDER_REVIEW as UNDER_REVIEW,
    UNDER_REVIEW as INT_UNDER_REVIEW,
)

LICENSE_CHANGE = "licenses changed from "
CONTENT_CHANGE = "content changed from version "
REVIEW_AGAIN = "put back under review"
STARTS_OVER = (LICENSE_CHANGE, CONTENT_CHANGE, REVIEW_AGAIN)


def license_change(old, new) -> str:
    """Reason recorded on a decision that changes licenses from old to new."""
    return f"{LICENSE_CHANGE}{', '.join(old)} to {', '.join(new)}"


def content_change(old: int, new: int) -> str:
    """Reason recorded on a decision that changes content version from old to new."""
    return f"{CONTENT_CHANGE}{old} to version {new}"


def review_again(reason: str | None) -> str:
    """Reason recorded when a person puts a text back under review."""
    return REVIEW_AGAIN if reason is None else f"{REVIEW_AGAIN}: {reason.strip()}"


def scores_change(set_names: list[str], removed: list[str]) -> str:
    """Reason recorded when scores change; never starts decisions over."""
    parts = ([f"set {', '.join(set_names)}"] if set_names else []) + (
        [f"removed {', '.join(removed)}"] if removed else []
    )
    return f"scores changed: {'; '.join(parts)}"


def tags_change(added: list[str], removed: list[str]) -> str:
    """Reason recorded when tags change; never starts decisions over."""
    parts = ([f"added {', '.join(added)}"] if added else []) + (
        [f"removed {', '.join(removed)}"] if removed else []
    )
    return f"tags changed: {'; '.join(parts)}"


def credits_change(names: list[str]) -> str:
    """Reason recorded when credits change; never starts decisions over."""
    return f"credits changed: {', '.join(names)}"


def starts_over(reason: str | None) -> bool:
    """Whether reason marks a start-over decision when status is under review."""
    return reason is not None and reason.startswith(STARTS_OVER)


def counted(decisions: list[dict]) -> list[dict]:
    """Decisions from the latest start over onward, or all of them if none."""
    start = max(
        (at for at, one in enumerate(decisions) if one["status"] == UNDER_REVIEW and starts_over(one["reason"])),
        default=0,
    )
    return decisions[start:]


def admitted(decisions: list[dict]) -> bool:
    """Whether ordered decisions admit what they decide."""
    statuses = [one["status"] for one in counted(decisions)]
    return ADMITTED in statuses and REFUSED not in statuses and RESERVED not in statuses


def status(decisions: list[dict]) -> str:
    """Combined status string for ordered decisions."""
    statuses = [one["status"] for one in counted(decisions)]
    for first in (REFUSED, RESERVED, ADMITTED):
        if first in statuses:
            return first
    return UNDER_REVIEW


def combine_status(old_status: int, new_status: int, reason: str | None) -> int:
    """Compute the resulting SMALLINT status after one more decision."""
    if new_status == INT_UNDER_REVIEW and starts_over(reason):
        return INT_UNDER_REVIEW
    if new_status == INT_REFUSED:
        return INT_REFUSED
    if new_status == INT_RESERVED:
        return INT_REFUSED if old_status == INT_REFUSED else INT_RESERVED
    if new_status == INT_ADMITTED:
        return old_status if old_status in (INT_REFUSED, INT_RESERVED) else INT_ADMITTED
    return old_status
