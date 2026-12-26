# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Shared runtime state and helpers for the P2P WebSocket stack."""

from __future__ import annotations

import sys
import threading
from concurrent.futures import ThreadPoolExecutor

from hsync_client.config.constants import (
    WS_MOBILE_OPEN_TIMEOUT_S,
    WS_MOBILE_PING_INTERVAL_S,
    WS_MOBILE_PING_TIMEOUT_S,
    WS_OPEN_TIMEOUT_S,
    WS_PING_INTERVAL_S,
    WS_PING_TIMEOUT_S,
)
from hsync_client.config.model import CONFIG
from hsync_client.net.autotune import NetClass

# Slave WSS liveness/timeout per network class (``P2P_NET_CLASS``, set by the
# autotune RTT probe to the master). An unmeasured or LAN/broadband path keeps
# the library-suitable defaults.
_WS_TIMEOUTS_BY_CLASS: dict[str, tuple[float, float, float]] = {
    NetClass.MOBILE.value: (
        WS_MOBILE_OPEN_TIMEOUT_S,
        WS_MOBILE_PING_INTERVAL_S,
        WS_MOBILE_PING_TIMEOUT_S,
    ),
}


def _ws_liveness_timeouts() -> tuple[float, float, float]:
    """(open_timeout, ping_interval, ping_timeout) for the current network class."""
    return _WS_TIMEOUTS_BY_CLASS.get(
        str(CONFIG.get("P2P_NET_CLASS") or ""),
        (WS_OPEN_TIMEOUT_S, WS_PING_INTERVAL_S, WS_PING_TIMEOUT_S),
    )


# Maximum concurrent realtime operations (uploads to the master, inbound
# event downloads, deletes, renames) executed on behalf of the watcher.
# A bounded pool keeps worker threads (and their per-thread keep-alive HTTP
# sessions) alive, so a burst of events reuses one TCP+TLS connection per
# worker instead of opening one per file, and the parallelism against the
# master stays predictable.
REALTIME_MAX_WORKERS = 8

_realtime_executor: ThreadPoolExecutor | None = None


def _get_realtime_executor() -> ThreadPoolExecutor:
    """Return the process-wide realtime-operation pool (lazy singleton).

    One pool is shared by every ``P2PSlaveFileEventHandler`` instance: only
    one slave handler is active at a time, and keeping the pool process-wide
    means the workers — and their warm keep-alive sessions to the master —
    survive handler recreation (e.g. after a master change). The
    lazy-singleton machinery is shared by every hsync pool:
    ``hsync_client.runtime.pools`` (the reference stays a module attribute so the
    test-suite isolation fixture can reset it).
    """
    from hsync_client.runtime.pools import get_singleton_executor

    return get_singleton_executor(
        sys.modules[__name__],
        "_realtime_executor",
        max_workers=REALTIME_MAX_WORKERS,
        thread_name_prefix="hsync-lan-op",
    )


# =============================================================================
# Inbound File Origin Tracking (echo suppression for P2P master)
# =============================================================================

# Map of absolute filepath, or ``deletion_mark``/``rename_mark`` key ->
# (originator_cid, expiration_timestamp, authenticated).
# The master populates this map every time it writes / deletes / renames a
# path on behalf of a peer (via HTTP POST/DELETE/PATCH).  When the watchdog
# fires the resulting filesystem event:
# - ``peek_inbound_origin`` returns the CID regardless of *authenticated*
#   (enables accurate ``REMOTE`` logging even without ``P2P_KEY``).
# - ``consume_inbound_origin`` returns the CID **only** if *authenticated*
#   is True, so a CID that arrived without the shared secret cannot be
#   substituted into the WebSocket broadcast (echo suppression security).
_inbound_origin: dict[str, tuple[str, float, bool]] = {}
_inbound_origin_lock = threading.Lock()
INBOUND_ORIGIN_TTL = 10.0
