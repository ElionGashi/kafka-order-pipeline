"""Retry policy: what happens to a message whose processing failed."""

from __future__ import annotations

from enum import Enum


class TransientError(Exception):
    """Might succeed later (timeout, 503 from a provider). Retry with backoff."""


class PermanentError(Exception):
    """Will never succeed (bad payload). Retrying only wastes time: dead-letter it."""


class Route(str, Enum):
    RETRY = "retry"
    DLQ = "dlq"


def route_failure(error: Exception, attempt: int, max_attempts: int, first_attempt: int = 1) -> Route:
    """`attempt` is the 1-based number of the attempt that just failed.

    `first_attempt` is where the current retry budget started. It is 1 for a
    new message; a replay from the DLQ continues the attempt count but starts
    a fresh budget, so `attempt - first_attempt + 1` is the attempt within it.

    Unknown exceptions are treated as transient: a bug that slips through is
    retried a few times and then parked in the DLQ, never silently dropped.
    """
    if isinstance(error, PermanentError):
        return Route.DLQ
    if attempt - first_attempt + 1 >= max_attempts:
        return Route.DLQ
    return Route.RETRY


def backoff_ms(attempt: int, base_ms: int, cap_ms: int) -> int:
    """Exponential backoff after failed attempt N: base, 2*base, 4*base ... capped."""
    if attempt < 1:
        raise ValueError("attempt is 1-based")
    return min(cap_ms, base_ms * 2 ** (attempt - 1))
