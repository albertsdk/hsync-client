# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The direct QUIC data plane on a real loopback socket pair.

Two peers, two data sockets, no NAT: the punch is replaced by plain loopback
reachability, so everything else is pinned here — the QUIC handshake on the
*published* local port, the ALPN, the certificate pin checked before any byte, the
STUN answer on the same socket, the punch burst, and a real request/response
bridged to the local listener through the tunnel.
"""

from __future__ import annotations

import asyncio
import socket
from types import SimpleNamespace
from typing import Any

import pytest
from hsync_common.stun import is_binding_request, parse_binding_response
from loguru import logger as log

from hsync_client.net.nat import TCP_PROTO, UDP_PROTO, CandidateEndpoint
from hsync_client.net.stun import binding_request
from hsync_client.net.tls import load_or_create_master_cert
from hsync_client.p2p.transport import direct
from hsync_client.p2p.transport import master_connect as p2p_master_connect
from hsync_client.p2p.transport.direct import (
    MAX_STREAMS_PER_CONNECTION,
    DirectAcceptor,
    DirectDialer,
    DirectTunnel,
)
from hsync_client.p2p.transport.tunnel import (
    SUBSTREAM_DATA,
    LoopbackTunnel,
    encode_substream,
    tunnel_origin,
)
from hsync_client.p2p.transport.udp import P2pUdpSocket


def _udp_candidate(port: int) -> CandidateEndpoint:
    return CandidateEndpoint(UDP_PROTO, "127.0.0.1", port)


async def _start_local_http(script: bytes) -> tuple[asyncio.AbstractServer, list[bytes]]:
    """A local listener standing in for the master's HTTPS/WSS server."""
    seen: list[bytes] = []

    async def _handle(reader, writer) -> None:
        try:
            request = await reader.readline()
            seen.append(request)
            writer.write(script)
            await writer.drain()
            await reader.read(-1)  # hold the connection until the tunnel closes
        finally:
            writer.close()

    server = await asyncio.start_server(_handle, "127.0.0.1", 0)
    return server, seen


@pytest.mark.asyncio
async def test_a_direct_session_carries_a_local_data_plane(tmp_path, monkeypatch):
    """Handshake, pin, tunnel framing and a real request/response over the tunnel."""
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    fingerprint = load_or_create_master_cert().fingerprint
    local, seen = await _start_local_http(b"HTTP/1.1 200 OK\r\n\r\n")
    local_port = local.sockets[0].getsockname()[1]
    udp_master = P2pUdpSocket()
    assert udp_master.ensure_open()
    published = udp_master.port
    acceptor = DirectAcceptor(udp_master, local_port=local_port)
    udp_slave = P2pUdpSocket()
    session = None
    try:
        assert await asyncio.to_thread(acceptor.start) is True
        dialer = DirectDialer(
            udp_slave, cert_fingerprint=fingerprint, window_s=10.0, handshake_timeout_s=10.0
        )

        session = await dialer.connect([_udp_candidate(published)])

        assert session is not None, "the loopback path must complete the handshake"
        assert dialer.state == "connected"
        # The tunnel contract, end to end: a TCP client dials the loopback
        # endpoint, the tunnel frames each connection onto the single QUIC
        # stream, and the acceptor bridges every stream to the local listener.
        tunnel = LoopbackTunnel()
        endpoint = await tunnel.bind()
        stop = asyncio.Event()
        stream_reader, stream_writer = await session.open_stream()
        attach = asyncio.create_task(
            tunnel.attach(stream_reader, stream_writer, stop=stop, bind_first=False)
        )
        try:
            reader, writer = await asyncio.open_connection(*endpoint)
            writer.write(b"GET / HTTP/1.1\r\n\r\n")
            await writer.drain()
            assert await asyncio.wait_for(reader.readexactly(19), timeout=10.0) == (
                b"HTTP/1.1 200 OK\r\n\r\n"
            )
            assert seen and seen[0] == b"GET / HTTP/1.1\r\n"
            writer.close()
            await writer.wait_closed()
        finally:
            stop.set()
            await asyncio.wait_for(attach, timeout=10.0)
            await tunnel.close()
    finally:
        if session is not None:
            await session.close()
        acceptor.stop()
        udp_master.close()
        udp_slave.close()
        local.close()
        await local.wait_closed()


@pytest.mark.asyncio
async def test_a_peer_with_another_certificate_is_refused(tmp_path, monkeypatch):
    """The pin is checked after the handshake: a wrong peer never gets a tunnel."""
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    load_or_create_master_cert()
    local, _seen = await _start_local_http(b"HTTP/1.1 200 OK\r\n\r\n")
    local_port = local.sockets[0].getsockname()[1]
    udp_master = P2pUdpSocket()
    assert udp_master.ensure_open()
    published = udp_master.port
    acceptor = DirectAcceptor(udp_master, local_port=local_port)
    udp_slave = P2pUdpSocket()
    try:
        assert await asyncio.to_thread(acceptor.start) is True
        dialer = DirectDialer(
            udp_slave, cert_fingerprint="00" * 32, window_s=10.0, handshake_timeout_s=10.0
        )

        assert await dialer.connect([_udp_candidate(published)]) is None
        assert dialer.state == "failed"
    finally:
        acceptor.stop()
        udp_master.close()
        udp_slave.close()
        local.close()
        await local.wait_closed()


def _bound_udp() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    sock.bind(("127.0.0.1", 0))
    return sock


@pytest.mark.asyncio
async def test_the_data_socket_answers_stun_for_a_would_be_puncher(tmp_path, monkeypatch):
    """A peer learns its own udp endpoint from the master's data socket."""
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    local, _seen = await _start_local_http(b"HTTP/1.1 200 OK\r\n\r\n")
    local_port = local.sockets[0].getsockname()[1]
    udp_master = P2pUdpSocket()
    assert udp_master.ensure_open()
    published = udp_master.port
    acceptor = DirectAcceptor(udp_master, local_port=local_port)
    loop = asyncio.get_running_loop()
    received: asyncio.Queue[bytes] = asyncio.Queue()

    class _Prober(asyncio.DatagramProtocol):
        def datagram_received(self, data: bytes, addr: object) -> None:
            received.put_nowait(data)

    sock = _bound_udp()
    probe_port = sock.getsockname()[1]
    transport = (await loop.create_datagram_endpoint(lambda: _Prober(), sock=sock))[0]
    try:
        assert await asyncio.to_thread(acceptor.start) is True
        request = binding_request()
        transport.sendto(request.payload, ("127.0.0.1", published))
        answer = await asyncio.wait_for(received.get(), timeout=10.0)

        mapped = parse_binding_response(answer, request.transaction_id)
        assert mapped is not None
        assert (mapped.host, mapped.port) == ("127.0.0.1", probe_port)
    finally:
        transport.close()
        acceptor.stop()
        udp_master.close()
        local.close()
        await local.wait_closed()


@pytest.mark.asyncio
async def test_the_acceptor_bursts_punch_probes_at_a_peer(tmp_path, monkeypatch):
    """The master opens its own NAT mapping toward a peer's udp candidate."""
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    local, _seen = await _start_local_http(b"HTTP/1.1 200 OK\r\n\r\n")
    local_port = local.sockets[0].getsockname()[1]
    udp_master = P2pUdpSocket()
    assert udp_master.ensure_open()
    acceptor = DirectAcceptor(udp_master, local_port=local_port)
    loop = asyncio.get_running_loop()
    got: asyncio.Queue[bytes] = asyncio.Queue()

    class _Sink(asyncio.DatagramProtocol):
        def datagram_received(self, data: bytes, addr: object) -> None:
            got.put_nowait(data)

    sock = _bound_udp()
    peer_port = sock.getsockname()[1]
    transport = (await loop.create_datagram_endpoint(lambda: _Sink(), sock=sock))[0]
    try:
        assert await asyncio.to_thread(acceptor.start) is True
        acceptor.punch(_udp_candidate(peer_port))

        probe = await asyncio.wait_for(got.get(), timeout=10.0)
        assert probe == b"\x00" * 8, "a probe is a state-free UDP datagram"
        assert not is_binding_request(probe, max_request_bytes=64)
    finally:
        transport.close()
        acceptor.stop()
        udp_master.close()
        local.close()
        await local.wait_closed()


def test_a_dialer_with_no_udp_candidate_stays_idle():
    """Only a udp candidate is a punch target; a tcp-only peer is not this tier."""
    udp = P2pUdpSocket()
    dialer = DirectDialer(udp, cert_fingerprint="00" * 32)
    try:
        assert (
            asyncio.run(dialer.connect([CandidateEndpoint(TCP_PROTO, "198.51.100.7", 8443)]))
            is None
        )
        assert dialer.state == "idle"
        assert udp.port is None, "no candidate means no socket is bound"
    finally:
        udp.close()


@pytest.mark.asyncio
async def test_the_state_machine_reports_prob_active_then_failed():
    """``idle → probing → failed``: an unanswering path costs the budget once."""
    udp = P2pUdpSocket()
    dialer = DirectDialer(udp, cert_fingerprint="00" * 32, handshake_timeout_s=0.2, window_s=1.0)
    try:
        assert udp.ensure_open() is True

        session = await dialer.connect([CandidateEndpoint(UDP_PROTO, "127.0.0.1", 9)])

        assert session is None
        assert dialer.state == "failed"
        # The failed attempt closed the socket it handed over: the manager gets it
        # back so the next role can bind and republish.
        assert udp.port is None
        assert udp.ensure_open() is True
        assert udp.port is not None
    finally:
        udp.close()


@pytest.mark.asyncio
async def test_the_direct_tunnel_exposes_the_local_data_plane(tmp_path, monkeypatch):
    """The slave-side façade: punch, attach, and serve the master's data plane."""
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    fingerprint = load_or_create_master_cert().fingerprint
    local, seen = await _start_local_http(b"HTTP/1.1 200 OK\r\n\r\n")
    local_port = local.sockets[0].getsockname()[1]
    udp_master = P2pUdpSocket()
    assert udp_master.ensure_open()
    published = udp_master.port
    acceptor = DirectAcceptor(udp_master, local_port=local_port)
    udp_slave = P2pUdpSocket()
    tunnel = DirectTunnel(
        udp_slave,
        target_cid="master-cid",
        cert_fingerprint=fingerprint,
        candidates=[_udp_candidate(published)],
        retry_backoff_s=0.1,
    )
    try:
        assert await asyncio.to_thread(acceptor.start) is True

        endpoint = await asyncio.to_thread(tunnel.open, 15.0)

        assert endpoint is not None, "the loopback path must pair a session"
        assert tunnel.endpoint == endpoint
        assert tunnel.session_up is True
        reader, writer = await asyncio.open_connection(*endpoint)
        writer.write(b"GET / HTTP/1.1\r\n\r\n")
        await writer.drain()
        assert await asyncio.wait_for(reader.readexactly(19), timeout=10.0) == (
            b"HTTP/1.1 200 OK\r\n\r\n"
        )
        assert seen and seen[0] == b"GET / HTTP/1.1\r\n"
        writer.close()
        await writer.wait_closed()
    finally:
        await asyncio.to_thread(tunnel.close)
        acceptor.stop()
        udp_master.close()
        udp_slave.close()
        local.close()
        await local.wait_closed()


@pytest.mark.asyncio
async def test_a_dead_udp_candidate_costs_one_attempt_then_the_next_is_tried(tmp_path, monkeypatch):
    """A peer can publish several mappings: a dead one must not sink the tier."""
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    fingerprint = load_or_create_master_cert().fingerprint
    local, _seen = await _start_local_http(b"HTTP/1.1 200 OK\r\n\r\n")
    local_port = local.sockets[0].getsockname()[1]
    udp_master = P2pUdpSocket()
    assert udp_master.ensure_open()
    published = udp_master.port
    acceptor = DirectAcceptor(udp_master, local_port=local_port)
    udp_slave = P2pUdpSocket()
    dialer = DirectDialer(
        udp_slave, cert_fingerprint=fingerprint, window_s=1.0, handshake_timeout_s=0.25
    )
    try:
        assert await asyncio.to_thread(acceptor.start) is True

        session = await dialer.connect([_udp_candidate(9), _udp_candidate(published)])

        assert session is not None, "the second candidate must still be tried"
        assert dialer.state == "connected"
        await session.close()
    finally:
        acceptor.stop()
        udp_master.close()
        udp_slave.close()
        local.close()
        await local.wait_closed()


@pytest.mark.asyncio
async def test_a_tunnel_without_a_udp_candidate_reports_no_endpoint(tmp_path, monkeypatch):
    """No punched path: the tunnel reports failure and leaves the socket free."""
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    load_or_create_master_cert()
    udp = P2pUdpSocket()
    tunnel = DirectTunnel(
        udp,
        target_cid="master-cid",
        cert_fingerprint="00" * 32,
        candidates=[CandidateEndpoint(TCP_PROTO, "127.0.0.1", 9)],
        retry_backoff_s=0.1,
    )
    try:
        assert await asyncio.to_thread(tunnel.open, 5.0) is None
        assert tunnel.session_up is False
    finally:
        await asyncio.to_thread(tunnel.close)
        udp.close()


class _RecordingAcceptor:
    """Stands in for the master's acceptor: records the punches it is asked for."""

    active = True

    def __init__(self) -> None:
        self.punched: list[tuple[str, int]] = []

    def punch(self, endpoint: CandidateEndpoint) -> None:
        self.punched.append((endpoint.host, endpoint.port))


class _PeerManagerStub:
    def __init__(self, peers: list[Any]) -> None:
        self._peers = peers

    def get_alive_peers(self) -> list[Any]:
        return self._peers


class _PeerStub:
    def __init__(self, endpoints: tuple[CandidateEndpoint, ...]) -> None:
        self.endpoints = endpoints


def test_the_serving_role_punches_every_udp_candidate_of_known_peers(monkeypatch):
    """The master must open its own NAT filter: no peer can punch through it alone."""
    acceptor = _RecordingAcceptor()
    monkeypatch.setattr(p2p_master_connect, "_active_direct_acceptor", acceptor)
    monkeypatch.setattr(p2p_master_connect, "_last_punch_pass", 0.0)
    manager = _PeerManagerStub(
        [
            _PeerStub(
                (
                    CandidateEndpoint(UDP_PROTO, "198.51.100.7", 52000),
                    CandidateEndpoint(TCP_PROTO, "198.51.100.7", 443),
                )
            ),
            _PeerStub((CandidateEndpoint(UDP_PROTO, "198.51.100.8", 52001),)),
        ]
    )

    p2p_master_connect._punch_known_peers(manager, log)

    assert acceptor.punched == [("198.51.100.7", 52000), ("198.51.100.8", 52001)]
    # The pass is rate limited: a second call inside the window punches nothing.
    p2p_master_connect._punch_known_peers(manager, log)
    assert len(acceptor.punched) == 2


def test_a_forged_peer_list_cannot_multiply_the_punches_toward_one_target(monkeypatch):
    """Regression: every peer claiming the same udp target got its own burst."""
    acceptor = _RecordingAcceptor()
    monkeypatch.setattr(p2p_master_connect, "_active_direct_acceptor", acceptor)
    monkeypatch.setattr(p2p_master_connect, "_last_punch_pass", 0.0)
    victim = CandidateEndpoint(UDP_PROTO, "192.0.2.50", 53)
    manager = _PeerManagerStub([_PeerStub((victim,)) for _ in range(50)])

    p2p_master_connect._punch_known_peers(manager, log)

    assert acceptor.punched == [("192.0.2.50", 53)]


def test_one_punch_pass_is_bounded_in_distinct_targets(monkeypatch):
    """Regression: a pass burst at every candidate of every known peer, unbounded."""
    acceptor = _RecordingAcceptor()
    monkeypatch.setattr(p2p_master_connect, "_active_direct_acceptor", acceptor)
    monkeypatch.setattr(p2p_master_connect, "_last_punch_pass", 0.0)
    manager = _PeerManagerStub(
        [_PeerStub((CandidateEndpoint(UDP_PROTO, "192.0.2.50", 1000 + n),)) for n in range(200)]
    )

    p2p_master_connect._punch_known_peers(manager, log)

    assert len(acceptor.punched) == p2p_master_connect._PUNCH_MAX_TARGETS


def test_the_punch_pass_is_a_noop_without_an_active_listener(monkeypatch):
    """No direct listener means no filter to open: the pass must not touch the peers."""
    acceptor = _RecordingAcceptor()
    acceptor.active = False
    monkeypatch.setattr(p2p_master_connect, "_active_direct_acceptor", acceptor)
    p2p_master_connect._punch_known_peers(
        _PeerManagerStub([_PeerStub((CandidateEndpoint(UDP_PROTO, "198.51.100.7", 52000),))]),
        log,
    )
    assert acceptor.punched == []


def test_a_listener_stops_cleanly_and_restarts_on_the_next_role():
    """The master loop re-enters serving every second: stop/start must be safe."""
    udp = P2pUdpSocket()
    acceptor = DirectAcceptor(udp, local_port=9)
    try:
        assert acceptor.start(timeout=5.0) is True
        assert acceptor.active is True
        assert udp.port is not None

        acceptor.stop()
        acceptor.stop()  # idempotent

        assert acceptor.active is False
        assert udp.port is None, "the adopted socket died with the listener"

        assert acceptor.start(timeout=5.0) is True
        assert udp.port is not None, "a restart binds and adopts a fresh socket"
    finally:
        acceptor.stop()
        udp.close()


class _DirectPlanStub:
    """A plan whose direct tier either fails to open or pairs at once."""

    def __init__(self, endpoint: tuple[str, int] | None) -> None:
        self._endpoint = endpoint
        self.closed = 0

    def direct_tunnel(self, cid: str, candidates: Any, fingerprint: str | None) -> Any:
        outer = self

        class _Tunnel:
            alive = False
            target_cid = cid
            session_up = outer._endpoint is not None

            def open(self, timeout: float) -> tuple[str, int] | None:
                return outer._endpoint

            def close(self) -> None:
                outer.closed += 1

        return _Tunnel()


class _PeerManagerLivenessStub:
    def __init__(self) -> None:
        self.marked: list[tuple[str, bool]] = []

    def mark_direct_tunnel(self, cid: str, active: bool) -> None:
        self.marked.append((cid, active))


def test_a_failed_punch_warns_once_and_a_paired_session_clears_it(monkeypatch):
    """The tier is silent otherwise: the fallback must be visible, then retracted."""
    warned: list[tuple[str, str, str]] = []
    cleared: list[str] = []
    monkeypatch.setattr(
        p2p_master_connect,
        "emit_warning",
        lambda message, **kwargs: warned.append((message, kwargs["source"], kwargs["reason"])),
    )
    monkeypatch.setattr(p2p_master_connect, "emit_warning_cleared", cleared.append)
    monkeypatch.setattr(p2p_master_connect, "_active_direct_tunnel", None)
    monkeypatch.setattr(p2p_master_connect, "_direct_warning_cid", None)
    master = SimpleNamespace(
        cid="master-cid",
        endpoints=(_udp_candidate(52000),),
        cert_fingerprint="00" * 32,
    )

    assert (
        p2p_master_connect._direct_master_endpoint(
            _DirectPlanStub(None), master, log, _PeerManagerLivenessStub()
        )
        is None
    )
    assert len(warned) == 1
    message, source, reason = warned[0]
    assert source == "p2p_quic"
    assert reason == "direct_unavailable"
    assert "--no-relay" in message

    # The rendezvous loop retries underneath: no second warning for the same master.
    p2p_master_connect._direct_master_endpoint(
        _DirectPlanStub(None), master, log, _PeerManagerLivenessStub()
    )
    assert len(warned) == 1

    # A path that finally opens retracts the standing warning.
    endpoint = p2p_master_connect._direct_master_endpoint(
        _DirectPlanStub(("127.0.0.1", 41234)), master, log, _PeerManagerLivenessStub()
    )
    assert endpoint == ("127.0.0.1", 41234)
    assert cleared == ["p2p_quic"]


@pytest.mark.asyncio
async def test_a_direct_peer_keeps_one_identity_and_cannot_multiply_streams(tmp_path, monkeypatch):
    """A new stream or connection must not reset the limits of an anonymous peer."""
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    fingerprint = load_or_create_master_cert().fingerprint
    origins: list[str | None] = []

    async def _handle(reader, writer) -> None:
        await reader.read(1)
        origins.append(tunnel_origin(writer.get_extra_info("peername")[1]))
        await reader.read(-1)
        writer.close()

    local = await asyncio.start_server(_handle, "127.0.0.1", 0)
    udp_master = P2pUdpSocket()
    assert udp_master.ensure_open()
    published = udp_master.port
    acceptor = DirectAcceptor(udp_master, local_port=local.sockets[0].getsockname()[1])
    sockets, sessions, streams = [], [], []
    frame = encode_substream(SUBSTREAM_DATA, 0, b"x")

    async def _wait_origins(count: int) -> None:
        async with asyncio.timeout(10):
            while len(origins) < count:
                await asyncio.sleep(0.01)

    try:
        assert await asyncio.to_thread(acceptor.start) is True
        for _ in range(2):
            sockets.append(P2pUdpSocket())
            dialer = DirectDialer(
                sockets[-1], cert_fingerprint=fingerprint, window_s=10.0, handshake_timeout_s=10.0
            )
            session = await dialer.connect([_udp_candidate(published)])
            assert session is not None
            sessions.append(session)
            for _ in range(2):
                # A dropped stream pair closes its stream: keep them all.
                streams.append(await session.open_stream())
                streams[-1][1].write(frame)
        await _wait_origins(4)
        assert set(origins) == {"127.0.0.1"}

        # One stream too many: the master closes the whole connection.
        with pytest.raises(ConnectionError):
            async with asyncio.timeout(10):
                while True:
                    streams.append(await sessions[0].open_stream())
                    streams[-1][1].write(frame)
                    await asyncio.sleep(0.02)
        assert len(origins) <= 4 + MAX_STREAMS_PER_CONNECTION
    finally:
        for session in sessions:
            await session.close()
        acceptor.stop()
        udp_master.close()
        for udp in sockets:
            udp.close()
        local.close()
        await local.wait_closed()


@pytest.mark.asyncio
async def test_connections_past_the_limit_are_not_accepted(tmp_path, monkeypatch):
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path))
    monkeypatch.setattr(direct, "MAX_DIRECT_CONNECTIONS", 1)
    fingerprint = load_or_create_master_cert().fingerprint
    udp_master = P2pUdpSocket()
    assert udp_master.ensure_open()
    published = udp_master.port
    acceptor = DirectAcceptor(udp_master, local_port=9)
    first_udp, second_udp = P2pUdpSocket(), P2pUdpSocket()
    first = None

    def _dialer(udp: P2pUdpSocket, window_s: float) -> DirectDialer:
        return DirectDialer(
            udp, cert_fingerprint=fingerprint, window_s=window_s, handshake_timeout_s=window_s
        )

    try:
        assert await asyncio.to_thread(acceptor.start) is True
        first = await _dialer(first_udp, 10.0).connect([_udp_candidate(published)])
        assert first is not None
        assert await _dialer(second_udp, 1.0).connect([_udp_candidate(published)]) is None
    finally:
        if first is not None:
            await first.close()
        acceptor.stop()
        for udp in (udp_master, first_udp, second_udp):
            udp.close()
