# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Direct QUIC data plane over the peers' own punched UDP socket.

The data plane has two direct tiers and one last resort: TCP (the HTTPS/WSS
listener, LAN or NAT-forwarded), this one (QUIC on the socket both peers punch
from), and the rendezvous relay. This module is the middle tier's transport:

* :class:`DirectServer` — the master side, one QUIC listener on the data socket.
  It answers STUN on that socket (a peer must learn its own mapping before it can
  punch), can burst punch probes at a peer to open its NAT, and hands every QUIC
  datagram to aioquic.
* :class:`DirectDialer` — the slave side: one handshake attempt over the punched
  path, bounded by ``P2P_QUIC_PUNCH_WINDOW_S``; the client retransmits its
  Initials on its own loss-recovery ladder, so a mapping that opens during the
  window still completes.
* :class:`DirectAcceptor` — the serving-role lifecycle (thread, loop, socket
  handover) that bridges every accepted stream to the local HTTPS/WSS port with
  the shared tunnel core (``hsync_client.p2p_tunnel``).

Authentication is the device certificate presented by the master and the pin the
slave already holds: the fingerprint is checked **after the handshake and before
any application byte**, so a wrong peer costs nothing but a failed handshake. The
HTTPS/WSS layer inside the tunnel remains the data plane's security boundary.

Consumers: ``hsync-client`` (master/slave selection in a later step), tests.
"""

from __future__ import annotations

import asyncio
import socket
import ssl
import threading
from collections.abc import Sequence
from ipaddress import ip_address
from typing import Any

from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.asyncio.server import QuicServer
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import QuicConnection
from cryptography.hazmat.primitives import serialization
from hsync_common.protocol.pairing import normalize_fingerprint
from hsync_common.ssl_utils import fingerprint_from_der
from hsync_common.stun import binding_response
from loguru import logger as log

from hsync_client.constants import (
    DIRECT_ALPN,
    P2P_QUIC_HANDSHAKE_TIMEOUT_S,
    P2P_QUIC_PUNCH_WINDOW_S,
    STUN_MAX_REQUEST_BYTES,
)
from hsync_client.nat_traversal import UDP_PROTO, CandidateEndpoint
from hsync_client.p2p_tunnel import TunnelSession, bridge_stream_to_local
from hsync_client.p2p_udp import P2pUdpSocket
from hsync_client.rdv_client import _peer_certificate
from hsync_client.ssl_utils import load_or_create_master_cert

__all__ = [
    "DirectAcceptor",
    "DirectDialer",
    "DirectPinMismatch",
    "DirectServer",
]

# A punch probe carries no state on either side: a datagram with a zero first
# byte is not a valid QUIC packet, so `QuicServer` drops it while the NAT has
# already opened the path for the real handshake.
_PUNCH_PAYLOAD = b"\x00" * 8
# Probes per burst: enough to survive a small loss without a retry timer.
_PUNCH_BURST = 4


class DirectPinMismatch(Exception):
    """The direct peer presented a certificate that does not match the pin."""


def _datagram_target(transport: Any, host: str, port: int) -> Any:
    """Address *host*:*port* the way *transport*'s socket family requires.

    The data socket is bound dual-stack, so an IPv4 peer must be addressed through
    its mapped form (``::ffff:a.b.c.d``) and any IPv6 target needs the flow/scope
    fields of a v6 sockaddr.
    """
    sock = transport.get_extra_info("socket") if transport is not None else None
    if sock is None or getattr(sock, "family", None) != socket.AF_INET6:
        return (host, port)
    try:
        version = ip_address(host.split("%", 1)[0]).version
    except ValueError:
        return (host, port)
    if version == 4:
        return (f"::ffff:{host}", port, 0, 0)
    return (host, port, 0, 0)


class DirectServer(QuicServer):
    """The master's QUIC listener on the direct data socket.

    Two additions over aioquic's server, both at this layer because both need the
    datagram before the connection-id demultiplexing: STUN answers (a binding
    request has no connection id) and the punch burst.
    """

    def __init__(
        self,
        *,
        configuration: QuicConfiguration,
        create_protocol: Any,
        stun_max_request_bytes: int = STUN_MAX_REQUEST_BYTES,
    ) -> None:
        super().__init__(configuration=configuration, create_protocol=create_protocol)
        self._stun_max_request_bytes = stun_max_request_bytes

    def datagram_received(self, data: bytes | str, addr: Any) -> None:
        transport = self._transport
        if isinstance(data, bytes) and transport is not None:
            answer = binding_response(
                data,
                str(addr[0]),
                int(addr[1]),
                max_request_bytes=self._stun_max_request_bytes,
            )
            if answer is not None:
                transport.sendto(answer, addr)
                return
        super().datagram_received(data, addr)

    def punch(self, host: str, port: int, *, attempts: int = _PUNCH_BURST) -> int:
        """Burst punch probes at *host*:*port* so our NAT opens that path.

        The slave's Initials arrive on the mapping this creates; if it expires the
        next peer event regenerates it. A peer candidate is an address literal, so
        an IPv4 target is mapped into the dual-stack socket's family here.
        """
        transport = self._transport
        if transport is None:
            return 0
        target = _datagram_target(transport, host, port)
        sent = 0
        for _ in range(attempts):
            try:
                transport.sendto(_PUNCH_PAYLOAD, target)
            except OSError as exc:
                log.debug(f"Direct punch probe to {host}:{port} failed: {exc}")
                break
            sent += 1
        return sent


class _DirectServerProtocol(QuicConnectionProtocol):
    """One direct QUIC connection to a peer; every stream is one tunnel stream."""

    def __init__(self, quic: Any, stream_handler: Any = None, *, local_port: int) -> None:
        super().__init__(quic, stream_handler)
        self._local_port = local_port
        self._tasks: set[asyncio.Task[None]] = set()
        self._stream_handler = self._spawn_bridge

    def _spawn_bridge(self, reader: Any, writer: Any) -> None:
        task = asyncio.create_task(
            bridge_stream_to_local(reader, writer, local_port=self._local_port)
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)


def _client_configuration(server_name: str) -> QuicConfiguration:
    """Client-side QUIC/TLS config for the direct tier.

    The certificate is checked afterwards against the pin (the tunnel is not a
    PKI trust decision), so the TLS layer itself does not chain-verify.
    """
    return QuicConfiguration(
        is_client=True,
        alpn_protocols=[DIRECT_ALPN],
        server_name=server_name,
        verify_mode=ssl.CERT_NONE,
    )


def _server_configuration() -> QuicConfiguration:
    """Server-side QUIC/TLS config presenting the device certificate."""
    certificate = load_or_create_master_cert()
    if certificate.cert_file is None or certificate.key_file is None:
        raise RuntimeError("the device certificate has no file-backed keypair")
    config = QuicConfiguration(is_client=False, alpn_protocols=[DIRECT_ALPN])
    config.load_cert_chain(certificate.cert_file, certificate.key_file)
    return config


class _DirectQuicSession(TunnelSession):
    """One connected direct QUIC session: streams are tunnel stream pairs."""

    transport = "quic"

    def __init__(self, protocol: QuicConnectionProtocol, transport: Any) -> None:
        self._protocol = protocol
        self._transport = transport

    async def open_stream(self) -> tuple[Any, Any]:
        return await self._protocol.create_stream()

    async def close(self) -> None:
        protocol, transport = self._protocol, self._transport
        try:
            protocol.close()
            await protocol.wait_closed()
        except Exception as exc:  # teardown must never raise
            log.debug(f"Direct session close failed: {exc}")
        finally:
            transport.close()


async def _open_on_socket(
    sock: socket.socket,
    host: str,
    port: int,
    *,
    cert_fingerprint: str | None,
) -> _DirectQuicSession:
    """Handshake over an already-bound socket; verify the pin before returning.

    Mirrors ``aioquic.asyncio.connect`` but adopts the caller's socket, which is
    the whole point of this tier: the path was punched on that exact local port,
    and the remote mapping only exists for it.
    """
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_DGRAM)
    if not infos:
        raise OSError(f"no datagram address for {host}:{port}")
    family, _type, _proto, _canon, sockaddr = infos[0]
    address: Any = (sockaddr[0], sockaddr[1])
    if sock.family == socket.AF_INET6:
        # The data socket is dual-stack, so an IPv4 peer is addressed through its
        # mapped form; anything else needs the scope fields of a v6 sockaddr.
        mapped = f"::ffff:{address[0]}" if family == socket.AF_INET else address[0]
        address = (mapped, address[1], 0, 0)
    elif family == socket.AF_INET6:
        raise OSError(f"{host} has no IPv4 address for the v4-only data socket")
    configuration = _client_configuration(host)
    connection = QuicConnection(configuration=configuration)
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: QuicConnectionProtocol(connection), sock=sock
    )
    try:
        protocol.connect(address)
        await protocol.wait_connected()
        _verify_pin(protocol, cert_fingerprint)
    except BaseException:
        transport.close()
        raise
    return _DirectQuicSession(protocol, transport)


def _verify_pin(protocol: QuicConnectionProtocol, expected: str | None) -> None:
    """Refuse a peer whose certificate does not match the pin, before any byte."""
    certificate = _peer_certificate(protocol)
    if certificate is None:
        raise DirectPinMismatch("the direct peer presented no certificate")
    presented = fingerprint_from_der(certificate.public_bytes(serialization.Encoding.DER))
    wanted = normalize_fingerprint(expected)
    if wanted is None:
        raise DirectPinMismatch("the peer has no pinned certificate fingerprint")
    if normalize_fingerprint(presented) != wanted:
        raise DirectPinMismatch("the direct peer's certificate does not match the pin")


class DirectDialer:
    """Punch the master's udp candidate and open one direct QUIC session.

    State machine: ``idle`` → ``probing`` → ``connected`` | ``failed``. The whole
    attempt is bounded by ``P2P_QUIC_PUNCH_WINDOW_S`` and one handshake by
    ``P2P_QUIC_HANDSHAKE_TIMEOUT_S``: aioquic retransmits its Initials on its own
    loss-recovery ladder, which is the spray a punched path needs — the mapping
    the master's probe created is used from the first attempt, and a path that
    opens late still completes inside the window.

    One attempt per published local port: the udp candidate the peer holds names
    *that* port, so a retry from a freshly bound socket would advertise a path
    nobody punches.
    """

    def __init__(
        self,
        udp: P2pUdpSocket,
        *,
        cert_fingerprint: str | None,
        window_s: float = P2P_QUIC_PUNCH_WINDOW_S,
        handshake_timeout_s: float = P2P_QUIC_HANDSHAKE_TIMEOUT_S,
    ) -> None:
        self._udp = udp
        self._cert_fingerprint = cert_fingerprint
        self._window_s = window_s
        self._handshake_timeout_s = handshake_timeout_s
        self._state = "idle"

    @property
    def state(self) -> str:
        """``idle``, ``probing``, ``connected`` or ``failed``."""
        return self._state

    async def connect(self, candidates: Sequence[CandidateEndpoint]) -> _DirectQuicSession | None:
        """Punch toward the master's udp candidate; ``None`` when no path opens."""
        udp_candidates = [candidate for candidate in candidates if candidate.proto == UDP_PROTO]
        if not udp_candidates:
            return None
        if not self._udp.ensure_open():
            log.debug("Direct data plane: no udp socket to punch from")
            return None
        sock = self._udp.take_socket()
        if sock is None:
            return None
        target = udp_candidates[0]
        self._state = "probing"
        budget = min(self._window_s, self._handshake_timeout_s)
        log.debug(f"Direct data plane: punching {target.host}:{target.port}")
        try:
            session = await asyncio.wait_for(
                _open_on_socket(
                    sock,
                    target.host,
                    target.port,
                    cert_fingerprint=self._cert_fingerprint,
                ),
                timeout=budget,
            )
        except (TimeoutError, OSError, DirectPinMismatch) as exc:
            # The transport owns (and closed) the socket once it was handed over;
            # a failure before that leaves it to us.
            log.debug(f"Direct data plane: {target.host}:{target.port} did not connect ({exc})")
            self._state = "failed"
            return None
        self._state = "connected"
        log.info(f"Direct data plane connected to {target.host}:{target.port}")
        return session


class DirectAcceptor:
    """Serve the direct tier on the process data socket (master role).

    The socket is the one whose public endpoint the node published, so peers
    punch exactly it; adopting it is why this class takes the socket over instead
    of opening its own (``P2pUdpSocket.take_socket``). A role change stops this
    endpoint, which closes the socket: the next role binds and STUNs a fresh one
    and republishes, exactly as the design requires.
    """

    def __init__(self, udp: P2pUdpSocket, *, local_port: int) -> None:
        self._udp = udp
        self._local_port = local_port
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop: asyncio.Event | None = None
        self._server: DirectServer | None = None
        self._ready = threading.Event()

    @property
    def active(self) -> bool:
        """True while the direct listener is bound and serving."""
        thread = self._thread
        return self._server is not None and thread is not None and thread.is_alive()

    def start(self, timeout: float = 10.0) -> bool:
        """Bind the direct listener on the data socket (idempotent)."""
        if self.active:
            return True
        self._ready.clear()
        self._thread = threading.Thread(
            target=self._thread_main, name="hsync-direct-acceptor", daemon=True
        )
        self._thread.start()
        if not self._ready.wait(timeout):
            log.debug("Direct data plane listener start timed out")
            self.stop()
            return False
        return self._server is not None

    def punch(self, endpoint: CandidateEndpoint) -> None:
        """Burst punch probes at a peer's udp candidate (safe from any thread)."""
        loop, server = self._loop, self._server
        if loop is None or server is None or loop.is_closed():
            return
        try:
            loop.call_soon_threadsafe(server.punch, endpoint.host, endpoint.port)
        except RuntimeError:  # the loop stopped between the check and the call
            pass

    def stop(self) -> None:
        """Close the direct listener and its socket (idempotent)."""
        loop, stop = self._loop, self._stop
        if loop is not None and stop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(stop.set)
            except RuntimeError:
                pass
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)
        self._thread = None
        self._server = None

    def _thread_main(self) -> None:
        loop = asyncio.new_event_loop()
        self._loop = loop
        self._stop = asyncio.Event()
        try:
            loop.run_until_complete(self._run())
        except BaseException as exc:  # reported through the log
            log.debug(f"Direct data plane listener stopped: {exc}")
        finally:
            self._ready.set()
            loop.close()

    async def _run(self) -> None:
        sock = self._udp.take_socket()
        if sock is None:
            if not self._udp.ensure_open():
                log.debug("Direct data plane: no udp socket could be bound")
                self._ready.set()
                return
            sock = self._udp.take_socket()
        if sock is None:
            self._ready.set()
            return
        factory = lambda quic, stream_handler=None: _DirectServerProtocol(  # noqa: E731
            quic, stream_handler, local_port=self._local_port
        )
        loop = asyncio.get_running_loop()
        transport: Any = None
        try:
            transport, server = await loop.create_datagram_endpoint(
                lambda: DirectServer(
                    configuration=_server_configuration(), create_protocol=factory
                ),
                sock=sock,
            )
        except OSError as exc:
            log.debug(f"Direct data plane listener failed: {exc}")
            sock.close()
            self._ready.set()
            return
        self._server = server  # type: ignore[assignment]
        self._ready.set()
        assert self._stop is not None
        try:
            await self._stop.wait()
        finally:
            server.close()
            transport.close()
            self._server = None
