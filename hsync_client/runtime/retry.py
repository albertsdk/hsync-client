# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Retry utilities using tenacity for HSYNC Client.

This module provides retry decorators with exponential backoff for
handling transient network failures gracefully.
"""

import logging
import math
from collections.abc import Callable, Mapping
from typing import Any
from weakref import WeakKeyDictionary

from requests import RequestException
from tenacity import (
    RetryCallState,
    before_sleep_log,
    retry,
    retry_base,
    retry_if_exception_type,
    retry_if_not_exception_type,
    stop_after_attempt,
    wait_exponential,
)
from tenacity.stop import stop_base
from tenacity.wait import wait_base

from hsync_client.config.constants import (
    TRANSFER_BUSY_BUDGET_S,
    TRANSFER_RETRY_ATTEMPTS_DEFAULT,
    TRANSFER_RETRY_MAX_WAIT_DEFAULT,
    TRANSFER_RETRY_MIN_WAIT_DEFAULT,
)
from hsync_client.runtime.errors import (
    AuthenticationError,
    BucketMissingError,
    NetworkError,
    ServerError,
)

# =============================================================================
# Retry Configuration
# =============================================================================

# Default retry settings (single source: hsync_client.config.constants).
DEFAULT_MAX_ATTEMPTS = TRANSFER_RETRY_ATTEMPTS_DEFAULT
DEFAULT_MIN_WAIT = TRANSFER_RETRY_MIN_WAIT_DEFAULT
DEFAULT_MAX_WAIT = TRANSFER_RETRY_MAX_WAIT_DEFAULT


def transfer_retry_params(config: Mapping[str, Any]) -> tuple[int, float, float]:
    """Return ``(max_attempts, min_wait, max_wait)`` for per-file retries."""
    return (
        config.get("TRANSFER_RETRY_ATTEMPTS", TRANSFER_RETRY_ATTEMPTS_DEFAULT),
        config.get("TRANSFER_RETRY_MIN_WAIT", TRANSFER_RETRY_MIN_WAIT_DEFAULT),
        config.get("TRANSFER_RETRY_MAX_WAIT", TRANSFER_RETRY_MAX_WAIT_DEFAULT),
    )


# Route tenacity's before-sleep logs through the stdlib logger so they pass
# the InterceptHandler, which neutralizes loguru markup (tenacity messages
# embed qualified names containing ``<locals>`` that would otherwise be parsed
# as a color tag and raise ``ValueError``).
_retry_log = logging.getLogger("hsync_client.runtime.retry")


def _deferral_s(retry_state: RetryCallState) -> float | None:
    """The finite ``Retry-After`` the last failure carried, or None."""
    outcome = retry_state.outcome
    exc = outcome.exception() if outcome is not None else None
    retry_after = getattr(exc, "retry_after_s", None)
    if retry_after is None or not math.isfinite(retry_after):
        return None
    return float(retry_after)


class _RetryAfterWait(wait_base):
    """Exponential backoff that honours a server ``Retry-After`` when offered.

    A ``ServerBusyError`` (a 429, or a 5xx the server shed) carries
    ``retry_after_s``: the window the server wants respected. The blind
    exponential would retry inside that window and be refused again, so the
    server value wins, capped at *max_wait* so one huge ``Retry-After`` cannot
    stall a worker (the total deferral is bounded by ``_StopAfterFailures``).
    """

    def __init__(self, *, min_wait: float, max_wait: float) -> None:
        self._min_wait = min_wait
        self._max_wait = max_wait
        self._exponential = wait_exponential(multiplier=1, min=min_wait, max=max_wait)

    def __call__(self, retry_state: RetryCallState) -> float:
        retry_after = _deferral_s(retry_state)
        if retry_after is not None:
            # Floored at min_wait: deferrals spend no attempt, so a server
            # answering ``Retry-After: 0`` must not become a hot loop.
            return min(max(retry_after, self._min_wait), self._max_wait)
        return self._exponential(retry_state)


class _StopAfterFailures(stop_base):
    """Stop after *max_attempts* failures; a ``Retry-After`` deferral is not one.

    A refusal naming when to come back is the server shedding load: counting it
    would let a burst exhaust a file's budget in seconds and leave the file to the
    next cycle (minutes later), although the server only asked for a short wait.
    Deferrals are instead bounded in time: one that would end past *busy_budget_s*
    from the first attempt stops the retry. ``max_attempts <= 1`` disables
    retrying altogether, deferrals included. Relies on tenacity computing the
    wait (``upcoming_sleep``) before the stop.
    """

    def __init__(self, max_attempts: int, busy_budget_s: float) -> None:
        self._max_attempts = max_attempts
        self._busy_budget_s = busy_budget_s
        self._failures: WeakKeyDictionary[RetryCallState, int] = WeakKeyDictionary()

    def __call__(self, retry_state: RetryCallState) -> bool:
        if self._max_attempts <= 1:
            return True
        if _deferral_s(retry_state) is not None:
            ends_at = (retry_state.seconds_since_start or 0.0) + retry_state.upcoming_sleep
            return ends_at > self._busy_budget_s
        failures = self._failures.get(retry_state, 0) + 1
        self._failures[retry_state] = failures
        return failures >= self._max_attempts


def _retry_on(
    exc_types: tuple[type[BaseException], ...] | type[BaseException],
    max_attempts: int,
    min_wait: float,
    max_wait: float,
    *,
    exclude: type[BaseException] | tuple[type[BaseException], ...] | None = None,
    stop: stop_base | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Build a tenacity retry decorator for *exc_types* with exponential backoff.

    ``exclude`` narrows the retry set: exceptions of that type (or a subclass)
    are never retried even when they also match ``exc_types``. This keeps
    permanent failures out of the retry loop while the broader type still
    covers the transient ones.
    """
    if stop is None:
        stop = stop_after_attempt(max_attempts)
    predicate: retry_base = retry_if_exception_type(exc_types)
    if exclude is not None:
        predicate = predicate & retry_if_not_exception_type(exclude)
    return retry(
        retry=predicate,
        stop=stop,
        wait=_RetryAfterWait(min_wait=min_wait, max_wait=max_wait),
        before_sleep=before_sleep_log(_retry_log, logging.WARNING),
        reraise=True,
    )


def retry_on_network_error(
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    min_wait: float = DEFAULT_MIN_WAIT,
    max_wait: float = DEFAULT_MAX_WAIT,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """
    Create a retry decorator for network operations.

    Retries on ``RequestException`` and ``NetworkError`` with exponential
    backoff, but never on ``AuthenticationError``: an auth failure (401/403)
    is permanent and would not be resolved by retrying. ``BucketMissingError``
    (404) is excluded for the same reason: retrying cannot create the bucket.

    Args:
        max_attempts: Maximum number of retry attempts.
        min_wait: Minimum wait time between retries in seconds.
        max_wait: Maximum wait time between retries in seconds.

    Returns:
        A retry decorator configured with the specified parameters.

    Example:
        @retry_on_network_error(max_attempts=3)
        def fetch_data():
            response = requests.get(url)
            return response.json()
    """
    return _retry_on(
        (RequestException, NetworkError),
        max_attempts,
        min_wait,
        max_wait,
        exclude=(AuthenticationError, BucketMissingError),
    )


def retry_on_transient_transfer_error(
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    min_wait: float = DEFAULT_MIN_WAIT,
    max_wait: float = DEFAULT_MAX_WAIT,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """
    Create a retry decorator for per-file transfers.

    Retries only on transient failures: connection-level errors
    (``RequestException``) and server-side 5xx responses (raised as
    ``ServerError``). Permanent errors (4xx) are signalled differently by the
    caller and are therefore never retried. A failure carrying a ``Retry-After``
    (``ServerBusyError``) is a deferral that does not spend an attempt
    (``_StopAfterFailures``). The last exception is re-raised after the final
    attempt so the caller can surface ``transfer_failed``.

    Args:
        max_attempts: Maximum number of attempts (1 disables retrying).
        min_wait: Minimum wait time between retries in seconds.
        max_wait: Maximum wait time between retries in seconds.

    Returns:
        A retry decorator configured with the specified parameters.
    """
    return _retry_on(
        (RequestException, ServerError),
        max_attempts,
        min_wait,
        max_wait,
        stop=_StopAfterFailures(max_attempts, TRANSFER_BUSY_BUDGET_S),
    )
