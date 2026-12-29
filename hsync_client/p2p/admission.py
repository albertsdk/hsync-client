# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Bounds on what an unauthenticated caller may do on the P2P listener.

Consumers: the request dispatcher, the authentication endpoints and the
WebSocket control plane.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Callable
from time import monotonic

from aiohttp import web
from hsync_common.constants import HEADER_CLIENT_ID

from hsync_client.p2p.peer_session import authority
from hsync_client.p2p.transport.tunnel import tunnel_origin

# Consecutive failures a caller may make before it has to wait.
FREE_FAILURES = 5
MAX_BACKOFF_S = 300.0
_MAX_TRACKED = 1024

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1"})


def admission_key(remote: str, request: web.Request) -> str:
    """Key the rate, in-flight and backoff buckets of one caller.

    Relayed and direct-tunnel peers all reach the listener from loopback, so
    they are told apart by their authenticated CID and, before authentication,
    by the tunnel session that carries them: nothing a caller merely claims
    selects a bucket.
    """
    if remote not in LOOPBACK_HOSTS:
        return remote
    cid = request.headers.get(HEADER_CLIENT_ID)
    if cid and authority.authorize(request.headers.get("Authorization", ""), cid):
        return f"peer:{cid}"
    peername = request.transport.get_extra_info("peername") if request.transport else None
    origin = tunnel_origin(peername[1]) if peername else None
    return remote if origin is None else f"tunnel:{origin}"


class FailureBackoff:
    """Exponential delay per caller after repeated authentication failures."""

    def __init__(self, clock: Callable[[], float] = monotonic) -> None:
        self._clock = clock
        # key -> (consecutive failures, refuse until)
        self._failures: OrderedDict[str, tuple[int, float]] = OrderedDict()
        self._lock = threading.Lock()

    def retry_after(self, key: str) -> float:
        """Seconds *key* still has to wait; ``0.0`` when it may try."""
        with self._lock:
            entry = self._failures.get(key)
        return max(0.0, entry[1] - self._clock()) if entry else 0.0

    def fail(self, key: str) -> None:
        with self._lock:
            count = self._failures.pop(key, (0, 0.0))[0] + 1
            delay = 0.0
            if count >= FREE_FAILURES:
                delay = min(MAX_BACKOFF_S, 2.0 ** min(count - FREE_FAILURES, 16))
            self._failures[key] = (count, self._clock() + delay)
            while len(self._failures) > _MAX_TRACKED:
                self._failures.popitem(last=False)

    def succeed(self, key: str) -> None:
        with self._lock:
            self._failures.pop(key, None)

    def clear(self) -> None:
        with self._lock:
            self._failures.clear()


# Shared by every authentication path of the listener.
auth_backoff = FailureBackoff()
