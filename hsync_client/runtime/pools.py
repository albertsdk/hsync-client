# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Error reporting for operations run on the client's background pools."""

from __future__ import annotations

from concurrent.futures import Future

from hsync_common.text import escape_loguru_markup
from loguru import logger as log


def log_future_error(future: Future, *, label: str) -> None:
    """Surface an unexpected exception from a pooled background operation.

    Transfer helpers handle their own transport errors (log + ``transfer_failed``
    event); this done-callback (attach via ``functools.partial``) only catches
    programming bugs that would otherwise vanish silently inside the Future. A
    cancelled Future reports nothing: cancellation is a request, not a failure
    (``Future.exception()`` raises instead of returning in that state).
    """
    if future.cancelled():
        return
    exc = future.exception()
    if exc is not None:
        log.error(f"{label}: {escape_loguru_markup(str(exc))}")
