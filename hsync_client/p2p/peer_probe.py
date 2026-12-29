# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Active proof of election candidates.

With a group key, mDNS and rendezvous records are only hints: a remote peer
counts in the election once this node has connected to it and it has proved
the key over its certificate. :class:`PeerProver` schedules those probes, off
the discovery threads, and feeds the outcome to the
:class:`~hsync_client.p2p.peers.PeerManager`.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from time import monotonic
from typing import TYPE_CHECKING

from hsync_common.protocol.peer_auth import ElectionState
from loguru import logger as log

from hsync_client.config.constants import ActionLabel
from hsync_client.p2p.peer_session import UNPROVEN_DEVICE_MESSAGE, PeerAuthError
from hsync_client.telemetry.events import UiEventName, emit_event

if TYPE_CHECKING:
    from hsync_client.p2p.peer_models import Peer
    from hsync_client.p2p.peers import PeerManager

# A verified peer whose advertisement is unchanged is verified again this often.
REFRESH_S = 30.0
# Probes of one peer are at least this far apart, whatever it advertises.
MIN_INTERVAL_S = 2.0
MAX_RETRY_S = 60.0
_MAX_IN_FLIGHT = 16
_MAX_TRACKED = 256
_WORKERS = 4


@dataclass(slots=True)
class _Probe:
    advertised: tuple[object, ...]
    at: float
    failures: int = 0
    # The user has been told this peer does not hold the key.
    reported: bool = False


def _report_unproven(cid: str, error: PeerAuthError) -> None:
    """Tell the user that a device in sight does not hold the group key."""
    log.warning(
        f"{ActionLabel.SECURITY} Peer {cid} failed authentication: {error}. It is ignored; "
        "check that every device uses the same group password."
    )
    emit_event(
        UiEventName.security_rejected, op="connect", path=cid, message=UNPROVEN_DEVICE_MESSAGE
    )


class PeerProver:
    """Probe advertised peers and report their proofs to a peer manager."""

    def __init__(
        self,
        peer_manager: PeerManager,
        probe: Callable[[Peer], ElectionState],
        *,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._peer_manager = peer_manager
        self._probe = probe
        self._clock = clock
        self._lock = threading.Lock()
        self._in_flight: set[tuple[str, str]] = set()
        self._done: OrderedDict[tuple[str, str], _Probe] = OrderedDict()
        self._executor = ThreadPoolExecutor(max_workers=_WORKERS, thread_name_prefix="p2p-probe")
        self._closed = False

    def request(self, peer: Peer) -> None:
        """Probe *peer* unless its current proof or back-off still stands."""
        fingerprint = peer.cert_fingerprint
        if fingerprint is None or not peer.use_https:
            return
        key = (peer.cid, fingerprint)
        advertised = (
            peer.address,
            peer.port,
            peer.server_ready,
            peer.epoch,
            peer.prefer_master,
            peer.never_master,
            peer.inbound,
            peer.sync_direction,
        )
        with self._lock:
            if self._closed or key in self._in_flight or len(self._in_flight) >= _MAX_IN_FLIGHT:
                return
            last = self._done.get(key)
            now = self._clock()
            if last is not None:
                wait = min(MAX_RETRY_S, 2.0**last.failures) if last.failures else REFRESH_S
                if last.advertised != advertised:
                    wait = MIN_INTERVAL_S
                if now - last.at < wait:
                    return
            self._in_flight.add(key)
            failures = last.failures if last is not None else 0
            reported = last is not None and last.reported
        self._peer_manager.probe_started(peer.cid)
        record = _Probe(advertised, now, failures, reported)
        self._executor.submit(self._run, peer, key, record)

    def _run(self, peer: Peer, key: tuple[str, str], record: _Probe) -> None:
        state: ElectionState | None = None
        rejected = False
        try:
            state = self._probe(peer)
        except PeerAuthError as exc:
            rejected = not exc.unreachable
            log.debug(f"Peer {peer.cid} is not verified: {exc}")
            if rejected and not record.reported:
                record.reported = True
                _report_unproven(peer.cid, exc)
        except Exception as exc:
            log.debug(f"Probing peer {peer.cid} failed: {exc}")
        record.failures = 0 if state is not None else record.failures + 1
        record.at = self._clock()
        with self._lock:
            self._in_flight.discard(key)
            self._done.pop(key, None)
            self._done[key] = record
            while len(self._done) > _MAX_TRACKED:
                self._done.popitem(last=False)
            if self._closed:
                return
        if state is not None:
            self._peer_manager.record_proof(peer, state)
        else:
            self._peer_manager.probe_failed(peer.cid, key[1], rejected=rejected)

    def close(self) -> None:
        """Stop scheduling; probes already running are not waited for."""
        with self._lock:
            self._closed = True
        self._executor.shutdown(wait=False, cancel_futures=True)
