# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Sync-cycle liveness and bookkeeping state."""

import threading
from time import monotonic

from loguru import logger as log

from hsync_client.config.constants import (
    ActionLabel,
)

_sync_cycle_active = threading.Event()
_cycle_bookkeeping_lock = threading.Lock()
_sync_cycle_started_at: float | None = None
_SAFETY_NET_STALL_FACTOR = 2


def is_sync_cycle_active() -> bool:
    """Return True while a full sync() cycle is in progress.

    The periodic resync task consults this to avoid scheduling a
    second concurrent sync() cycle. The flag is advisory (non-blocking):
    callers never wait on it.
    """
    return _sync_cycle_active.is_set()


def sync_cycle_age() -> float | None:
    """Seconds the current sync cycle has been running, or None when idle.

    Used by the periodic resync to tell "busy" apart from "stuck": a cycle
    that outlives the resync interval means the safety net is no longer
    firing (it is skipped every period), which is a silent loss of the only
    recovery mechanism for events missed by the watcher.
    """
    with _cycle_bookkeeping_lock:
        if _sync_cycle_started_at is None:
            return None
        return monotonic() - _sync_cycle_started_at


def log_initial_sync_start() -> None:
    """Emit the colored ``[INITIAL SYNC]`` phase marker for a run's first sync.

    Called by the initial-sync entry points (P2P slave handler, remote reconnect
    loop, preview-confirm transition, one-shot CLI run) immediately before the
    first ``sync()``, so the log marks the "initial reconciliation" phase
    explicitly ahead of the per-file ``[DOWNLOAD]``/``[UPLOAD]`` lines and before
    the trailing "Initial sync complete" message. The structured channel carries
    the phase itself (``activity``, published by ``sync()``).
    """
    log.info(f"{ActionLabel.INITIAL_SYNC} Initial sync started")
