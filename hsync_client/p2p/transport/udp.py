# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The direct data plane's own UDP socket (port ``P_udp``) and its STUN view.

One socket per process carries the whole ``udp`` tier: the punch probes and the
QUIC datagrams of the direct data plane leave and arrive on it, so the port a
peer learns through STUN is exactly the port it punches to. It is opened lazily
and shared by every rendezvous source of the process, like the UPnP mapping, and
a network change forgets the observation (the mapping belonged to the previous
router).

The probe is a blocking send/receive pair bounded by ``STUN_TIMEOUT_S *
STUN_RETRIES``: publication waits at most that long for a firewall that silently
drops the request, and then publishes the LAN candidates only.

Consumers: ``hsync-client`` (p2p_rendezvous_rdv), tests.
"""

from __future__ import annotations

import socket
import threading
import time

from loguru import logger as log

from hsync_client.config.constants import STUN_RETRIES, STUN_TIMEOUT_S
from hsync_client.net.stun import (
    BindingRequest,
    ObservedAddress,
    binding_request,
    parse_xor_mapped_address,
)

__all__ = ["P2pUdpSocket"]

# One STUN answer is 32 bytes (IPv4) or 44 (IPv6); a stray punch can be larger,
# but nothing on this socket is worth more than one datagram of headroom.
_RECV_BYTES = 2048


class P2pUdpSocket:
    """The process-wide UDP socket of the direct data plane (RAM only)."""

    def __init__(self, *, timeout_s: float = STUN_TIMEOUT_S, retries: int = STUN_RETRIES) -> None:
        self._lock = threading.Lock()
        self._sock: socket.socket | None = None
        self._family: int | None = None
        self._port: int | None = None
        self._external: ObservedAddress | None = None
        # Set while a consumer (the direct QUIC endpoint) owns the socket: the
        # published port stays valid — the owner serves it — so the manager must
        # not bind another socket underneath it.
        self._taken = False
        self._timeout_s = timeout_s
        self._retries = max(1, retries)

    @property
    def port(self) -> int | None:
        """The bound local port, or ``None`` before the first open."""
        return self._port

    @property
    def external(self) -> ObservedAddress | None:
        """The last public endpoint the node reported, if any."""
        return self._external

    def ensure_open(self) -> bool:
        """Bind a free UDP port once; ``False`` when no socket could be bound."""
        with self._lock:
            return self._open_locked()

    def observe(self, host: str, port: int) -> ObservedAddress | None:
        """Learn (once) the public endpoint of this socket from *host*:*port*.

        The state lock is held across the blocking probe on purpose: the probe
        reads replies from the very socket a consumer would adopt, so letting
        ``take_socket`` run mid-probe would hand the QUIC endpoint a socket whose
        datagrams are being consumed here. The cost is that a concurrent
        ``ensure_open``/``take_socket`` waits for at most one probe budget
        (``timeout_s * retries``) — a publication-time delay, never a deadlock.
        """
        with self._lock:
            if self._external is not None:
                return self._external
            if not self._open_locked() or self._sock is None:
                return None
            self._external = self._stun(self._sock, host, port)
            if self._external is not None:
                log.debug(
                    f"Direct data plane public endpoint {self._external.host}:{self._external.port}"
                )
            return self._external

    def reset_observation(self) -> None:
        """Forget the public endpoint: the next publication probes again."""
        with self._lock:
            self._external = None

    def take_socket(self) -> socket.socket | None:
        """Hand the bound socket to its one consumer (the direct QUIC endpoint).

        The direct data plane must serve and dial from the very socket whose
        mapping it published, so the endpoint adopts this object instead of
        opening its own. ``port``/``external`` stay as they are: the owner serves
        that port, so it is still the endpoint to publish. The owner reports back
        with :meth:`released` when it closes the socket, and only then may the
        manager bind a new one (a new port, hence a new publication).
        """
        with self._lock:
            sock = self._sock
            self._sock = None
            self._family = None
            self._taken = sock is not None
        return sock

    def released(self, port: int) -> None:
        """Report that the consumer adopted at *port* has closed its socket.

        The published mapping is gone with the socket, so the port and the
        observation are dropped: the next ``observe``/``ensure_open`` binds a new
        socket and the lease loop publishes its new candidate.
        """
        with self._lock:
            if self._port == port:
                self._port = None
                self._external = None
            self._taken = False

    def close(self) -> None:
        """Close the socket (the next ``ensure_open`` binds a fresh one).

        While a consumer owns the socket there is nothing to close here: the
        owner closes it and reports ``released``, which is what frees the port.
        """
        with self._lock:
            sock, self._sock, self._port, self._family = self._sock, None, None, None
            self._external = None
        if sock is not None:
            try:
                sock.close()
            except OSError as exc:  # best-effort teardown
                log.debug(f"Direct data plane socket close failed: {exc}")

    def _open_locked(self) -> bool:
        if self._sock is not None:
            return True
        if self._taken:
            # The consumer owns (and serves) the published socket: binding here
            # would advertise a port nobody serves.
            return False
        # Dual-stack first: one socket serves both families, so the same port is
        # advertised as the udp candidate for IPv4 and IPv6 interfaces alike.
        for family, address in ((socket.AF_INET6, "::"), (socket.AF_INET, "0.0.0.0")):
            sock = self._new_socket(family, address)
            if sock is None:
                continue
            self._sock, self._family = sock, family
            self._port = int(sock.getsockname()[1])
            log.debug(f"Direct data plane UDP socket on port {self._port}")
            return True
        log.debug("Direct data plane: no UDP socket could be bound")
        return False

    @staticmethod
    def _new_socket(family: int, address: str) -> socket.socket | None:
        try:
            sock = socket.socket(family, socket.SOCK_DGRAM)
        except OSError:
            return None
        try:
            if family == socket.AF_INET6:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            sock.bind((address, 0))
        except OSError:
            sock.close()
            return None
        return sock

    def _stun(self, sock: socket.socket, host: str, port: int) -> ObservedAddress | None:
        target = self._target(host, port)
        if target is None:
            return None
        for _attempt in range(self._retries):
            request = binding_request()
            try:
                sock.sendto(request.payload, target)
            except OSError as exc:
                log.debug(f"STUN probe to {target[0]}:{target[1]} failed: {exc}")
                return None
            answer = self._await_answer(sock, request)
            if answer is not None:
                return answer
            log.debug(f"STUN probe to {target[0]}:{target[1]} timed out")
        return None

    def _target(self, host: str, port: int) -> tuple[str, int] | None:
        """The node's datagram address, as this socket can address it."""
        try:
            infos = socket.getaddrinfo(host, port, type=socket.SOCK_DGRAM)
        except OSError as exc:
            log.debug(f"STUN target resolution failed for {host}: {exc}")
            return None
        if not infos:
            return None
        family, _type, _proto, _canon, sockaddr = infos[0]
        address, target_port = str(sockaddr[0]), int(sockaddr[1])
        if self._family == socket.AF_INET6 and family == socket.AF_INET:
            return f"::ffff:{address}", target_port
        if self._family == socket.AF_INET and family == socket.AF_INET6:
            return None  # a v4-only socket cannot reach a v6 node
        return address, target_port

    def _await_answer(self, sock: socket.socket, request: BindingRequest) -> ObservedAddress | None:
        """Read until the transaction's answer arrives or the deadline passes."""
        deadline = time.monotonic() + self._timeout_s
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            sock.settimeout(remaining)
            try:
                data, _addr = sock.recvfrom(_RECV_BYTES)
            except TimeoutError:
                return None
            except OSError as exc:
                log.debug(f"STUN answer read failed: {exc}")
                return None
            finally:
                sock.settimeout(None)
            answer = parse_xor_mapped_address(data, request.transaction_id)
            if answer is not None:
                return answer
