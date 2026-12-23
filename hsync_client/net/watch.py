# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Network-change detection shared by the long-lived sync roles.

A daemon that loses and regains connectivity must recover **without a process
restart**. Two things break silently otherwise, and both leave the peer in the
desktop's "waiting" state until the process is restarted:

* an announced record keeps carrying the pre-outage address (a DHCP
  reassignment replaces it), so peers dial a dead endpoint;
* the sockets the rendezvous stack opened before the outage can be bound to an
  address that no longer exists, and nothing reconciles them.

The OS exposes no portable "network changed" callback, so one daemon thread
samples the local source IP and publishes the change. The sample is a UDP
``connect`` (``net_utils.get_local_ip``): the kernel picks the outgoing
interface without sending a packet.

Two cadences share the thread: a cheap default-route probe every
``NETWORK_PROBE_INTERVAL_S`` and a full interface walk every
``NETWORK_POLL_INTERVAL_S``. The cheap one bounds the detection of an outage, a
replaced link or a recovered interface; the full one catches a posture change
the default route does not show (a VPN or a second NIC appearing), which changes
the address set peers must be told to dial.

``get_network_monitor`` owns the single process-wide instance; the consumers
subscribe instead of each running its own timer:

* ``p2p_rendezvous_mdns`` — rebuilds the Zeroconf stack and re-registers the
  record on the fresh address;
* ``p2p_rendezvous_rdv`` — wakes the lease loop so a changed address is
  republished immediately;
* ``remote_websocket`` — ends the reconnect backoff as soon as the link is back.

The monitor also publishes the host-connectivity state on the structured channel
(``network``/``offline``, retracted on recovery): a front-end can then say "this
device has no network" instead of "no primary device found", which is a
different problem with a different remedy.

Callbacks run on the monitor thread: they must be short and must not wait for
another thread that itself waits for the monitor.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from dataclasses import dataclass

from loguru import logger as log

from hsync_client.net.utils import get_local_addresses, get_local_ip
from hsync_client.telemetry.events import (
    WarningReason,
    WarningSource,
    emit_warning,
    emit_warning_cleared,
)

# Full-sample cadence: enumerating every interface is the expensive half (one
# socket per family, plus the adapter walk), so it only runs often enough to
# catch a posture change the cheap probe cannot see (a VPN or a second NIC
# appearing while the default route stays the same).
NETWORK_POLL_INTERVAL_S = 5.0

# Cheap-probe cadence: one UDP ``connect``. An outage or a replaced link moves
# the default-route address, so this is what bounds recovery detection.
NETWORK_PROBE_INTERVAL_S = 1.0

# ``get_local_ip`` returns the loopback fallback when the host has no route.
OFFLINE_SOURCE_IP = "127.0.0.1"

# Warning source for "this host has no network at all". It is a distinct state
# from a lost group link, so a front-end renders it as its own problem.
NETWORK_WARNING_SOURCE = WarningSource.network

_OFFLINE_MESSAGE = (
    "No network connection: this device has no route to any network, so device "
    "discovery and sync are paused until one returns."
)

__all__ = [
    "NETWORK_POLL_INTERVAL_S",
    "NETWORK_PROBE_INTERVAL_S",
    "NETWORK_WARNING_SOURCE",
    "OFFLINE_SOURCE_IP",
    "NetworkChangeMonitor",
    "NetworkSignature",
    "get_network_monitor",
    "network_probe",
    "network_signature",
]


@dataclass(frozen=True, slots=True)
class NetworkSignature:
    """The host's network posture: what the monitor compares across polls."""

    source_ip: str
    online: bool
    # Every address the host currently holds (IPv4 first, then IPv6). A second
    # interface or a VPN changes the set even when the default route does not,
    # and peers must be told to dial the new one.
    addresses: tuple[str, ...] = ()


def network_probe() -> str:
    """Sample the default-route address (a UDP ``connect``, no packet sent)."""
    return get_local_ip()


def network_signature() -> NetworkSignature:
    """Sample the local addresses and derive the connectivity posture."""
    addresses = get_local_addresses()
    source_ip = addresses.ipv4[0] if addresses.ipv4 else OFFLINE_SOURCE_IP
    return NetworkSignature(
        source_ip=source_ip,
        online=source_ip != OFFLINE_SOURCE_IP,
        addresses=addresses.all,
    )


def _report_connectivity(signature: NetworkSignature) -> None:
    """Publish the host-connectivity state on the structured channel.

    "No network" is a standing condition, so it is retracted on recovery: a
    front-end otherwise keeps telling the user to look for a network that is
    already back. Re-reporting while it holds is idempotent (the emitter
    deduplicates per ``(source, message)``), which is what makes the call at
    start-up safe.
    """
    if signature.online:
        emit_warning_cleared(NETWORK_WARNING_SOURCE)
        return
    emit_warning(
        _OFFLINE_MESSAGE,
        source=NETWORK_WARNING_SOURCE,
        reason=WarningReason.network_offline,
    )


class NetworkChangeMonitor:
    """Poll the local address and notify subscribers whenever it changes.

    Only *transitions* are published: a poll whose signature equals the last
    one notifies nobody, so a subscriber never sees the same state twice. The
    current state is read through :attr:`signature`; it is not replayed to a
    late subscriber.
    """

    def __init__(
        self,
        interval: float = NETWORK_POLL_INTERVAL_S,
        probe: Callable[[], NetworkSignature] = network_signature,
        *,
        quick_probe: Callable[[], str] | None = None,
        quick_interval: float = NETWORK_PROBE_INTERVAL_S,
    ) -> None:
        """
        Initialize the monitor without starting its thread.

        Args:
            interval: Seconds between full samples (clamped to a sane minimum).
            probe: Signature source; override in tests to drive transitions
                deterministically.
            quick_probe: Cheap default-route sample used between full samples.
                ``None`` makes every tick a full sample (the deterministic test
                drive); the process-wide monitor enables it.
            quick_interval: Seconds between ticks (clamped to a sane minimum).
        """
        self._interval = max(0.1, float(interval))
        self._probe = probe
        self._quick_probe = quick_probe
        self._quick_interval = (
            max(0.1, float(quick_interval)) if quick_probe is not None else self._interval
        )
        # One full sample every N ticks; N=1 when only the full probe exists.
        self._full_every = max(1, round(self._interval / self._quick_interval))
        self._lock = threading.Lock()
        self._subscribers: list[Callable[[NetworkSignature], None]] = []
        self._signature = probe()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def signature(self) -> NetworkSignature:
        """The last sampled posture."""
        return self._signature

    def start(self) -> None:
        """Start the polling thread (idempotent) and report a standing outage.

        Reporting the sampled posture here is what makes a daemon started while
        the host is offline say so: no transition follows, so ``poll_once``
        alone would stay silent until the network came back.
        """
        _report_connectivity(self._signature)
        with self._lock:
            if self._thread is not None:
                return
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._poll_forever, name="hsync-net-watch", daemon=True
            )
            thread = self._thread
        thread.start()

    def stop(self) -> None:
        """Stop the polling thread (idempotent)."""
        with self._lock:
            thread = self._thread
            self._thread = None
            self._stop.set()
        if thread is not None:
            thread.join(timeout=2.0)

    def subscribe(self, callback: Callable[[NetworkSignature], None]) -> None:
        """Register *callback* for future changes (duplicate adds are ignored)."""
        with self._lock:
            if callback not in self._subscribers:
                self._subscribers.append(callback)

    def unsubscribe(self, callback: Callable[[NetworkSignature], None]) -> None:
        """Drop a previously registered callback (idempotent)."""
        with self._lock:
            if callback in self._subscribers:
                self._subscribers.remove(callback)

    def poll_once(self) -> bool:
        """Sample once and notify subscribers; return whether the state changed."""
        signature = self._probe()
        with self._lock:
            previous = self._signature
            if signature == previous:
                return False
            self._signature = signature
            subscribers = list(self._subscribers)
        if signature.online:
            came_from = "offline" if not previous.online else previous.source_ip
            log.info(
                f"Network link restored: local address {signature.source_ip} (was {came_from})"
            )
        else:
            log.warning(f"Network connection lost: no local address (was {previous.source_ip})")
        _report_connectivity(signature)
        for callback in subscribers:
            try:
                callback(signature)
            except Exception:
                # One broken consumer must never stop the others or the thread.
                log.exception("Network-change subscriber failed")
        return True

    def probe_once(self) -> bool:
        """Cheap tick: take a full sample only when the default route moved.

        The full sample walks every interface, the cheap one is a single UDP
        ``connect``. Comparing the default-route address first means an outage,
        a replaced link and a recovered interface are seen within
        ``quick_interval``, while a posture change that keeps the default route
        (a VPN or a second NIC appearing) is caught by the periodic full sample.
        """
        if self._quick_probe is None:
            return self.poll_once()
        if self._quick_probe() == self._signature.source_ip:
            return False
        return self.poll_once()

    def _poll_forever(self) -> None:
        """Tick until :meth:`stop` is called, mixing cheap and full samples."""
        ticks = 0
        while not self._stop.wait(self._quick_interval):
            ticks += 1
            if ticks % self._full_every == 0:
                self.poll_once()
            else:
                self.probe_once()


_monitor: NetworkChangeMonitor | None = None
_monitor_lock = threading.Lock()


def get_network_monitor() -> NetworkChangeMonitor:
    """Return the process-wide monitor, starting its polling thread on first use."""
    global _monitor
    with _monitor_lock:
        if _monitor is None:
            _monitor = NetworkChangeMonitor(quick_probe=network_probe)
            _monitor.start()
        return _monitor


class NetworkWaker:
    """Turn the monitor's thread-side notification into an awaitable event.

    Subscribing in the constructor and unsubscribing in :meth:`close` keeps the
    callback from outliving the event loop that owns the event. With
    ``online_only`` a change that leaves the host offline is ignored, so only a
    link that is back wakes the waiter.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop, *, online_only: bool = False) -> None:
        self._loop = loop
        self._online_only = online_only
        self._event = asyncio.Event()
        self._monitor = get_network_monitor()
        self._monitor.subscribe(self._on_change)

    def _on_change(self, signature: NetworkSignature) -> None:
        """Wake the loop (runs on the monitor thread)."""
        if self._online_only and not signature.online:
            return
        try:
            self._loop.call_soon_threadsafe(self._event.set)
        except RuntimeError:
            # The loop is already shutting down: nothing left to wake.
            return

    async def wait(self, timeout: float | None = None, *, fresh: bool = False) -> bool:
        """Wait up to *timeout* seconds; ``True`` when a network change woke it.

        ``fresh`` first drops a notification that arrived earlier, so only a
        change observed during this wait counts.
        """
        if fresh:
            self._event.clear()
        try:
            await asyncio.wait_for(self._event.wait(), timeout=timeout)
        except TimeoutError:
            return False
        return True

    def close(self) -> None:
        """Unsubscribe from the monitor (idempotent)."""
        self._monitor.unsubscribe(self._on_change)
