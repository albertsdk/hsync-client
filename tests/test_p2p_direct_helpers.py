"""Pure helpers and state of the direct QUIC tier, without a live handshake."""

import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from hsync_client.net.nat import TCP_PROTO, UDP_PROTO, CandidateEndpoint
from hsync_client.p2p.transport.direct import (
    DirectAcceptor,
    DirectDialer,
    DirectPinMismatch,
    DirectTunnel,
    _datagram_target,
    _server_configuration,
    _verify_pin,
)

_CID = "t" * 21


class _Transport:
    def __init__(self, family):
        self._sock = SimpleNamespace(family=family)

    def get_extra_info(self, name):
        return self._sock if name == "socket" else None


def test_a_missing_transport_keeps_the_plain_tuple():
    assert _datagram_target(None, "203.0.113.7", 8443) == ("203.0.113.7", 8443)


def test_an_ipv4_socket_keeps_the_plain_tuple():
    assert _datagram_target(_Transport(socket.AF_INET), "203.0.113.7", 8443) == (
        "203.0.113.7",
        8443,
    )


def test_a_dual_stack_socket_maps_ipv4_peers():
    assert _datagram_target(_Transport(socket.AF_INET6), "203.0.113.7", 8443) == (
        "::ffff:203.0.113.7",
        8443,
        0,
        0,
    )


def test_a_dual_stack_socket_keeps_ipv6_peers_with_scope_fields():
    assert _datagram_target(_Transport(socket.AF_INET6), "2001:db8::1", 8443) == (
        "2001:db8::1",
        8443,
        0,
        0,
    )


def test_an_unparseable_host_falls_back_to_the_plain_tuple():
    assert _datagram_target(_Transport(socket.AF_INET6), "not-an-ip", 8443) == (
        "not-an-ip",
        8443,
    )


def test_a_device_without_a_file_backed_keypair_is_refused():
    with patch(
        "hsync_client.p2p.transport.direct.load_or_create_master_cert",
        return_value=SimpleNamespace(cert_file=None, key_file=None),
    ):
        with pytest.raises(RuntimeError, match="file-backed keypair"):
            _server_configuration()


def test_a_peer_without_a_certificate_is_refused():
    with patch("hsync_client.p2p.transport.direct._peer_certificate", return_value=None):
        with pytest.raises(DirectPinMismatch, match="no certificate"):
            _verify_pin(object(), "aa" * 32)


def test_a_missing_expected_pin_is_refused():
    certificate = MagicMock()
    with (
        patch("hsync_client.p2p.transport.direct._peer_certificate", return_value=certificate),
        patch("hsync_client.p2p.transport.direct.fingerprint_from_der", return_value="aa"),
        patch("hsync_client.p2p.transport.direct.normalize_fingerprint", return_value=None),
    ):
        with pytest.raises(DirectPinMismatch, match="no pinned"):
            _verify_pin(object(), "aa" * 32)


def test_a_mismatched_pin_is_refused():
    certificate = MagicMock()
    with (
        patch("hsync_client.p2p.transport.direct._peer_certificate", return_value=certificate),
        patch("hsync_client.p2p.transport.direct.fingerprint_from_der", return_value="aa"),
        patch(
            "hsync_client.p2p.transport.direct.normalize_fingerprint",
            side_effect=lambda value: value,
        ),
    ):
        with pytest.raises(DirectPinMismatch, match="does not match"):
            _verify_pin(object(), "bb")


def test_a_direct_tunnel_starts_idle_and_reports_its_target():
    tunnel = DirectTunnel(
        MagicMock(),
        target_cid=_CID,
        cert_fingerprint=None,
        candidates=(),
    )

    assert tunnel.target_cid == _CID
    assert tunnel.endpoint is None
    assert tunnel.alive is False
    assert tunnel.session_up is False


def test_wait_session_returns_none_without_a_session():
    tunnel = DirectTunnel(
        MagicMock(),
        target_cid=_CID,
        cert_fingerprint=None,
        candidates=(),
    )

    assert tunnel.wait_session(0) is None


def test_a_paired_tunnel_exposes_the_loopback_endpoint():
    tunnel = DirectTunnel(
        MagicMock(),
        target_cid=_CID,
        cert_fingerprint=None,
        candidates=(),
    )
    tunnel._tunnel = SimpleNamespace(endpoint=("127.0.0.1", 41234))
    tunnel._session_up.set()

    assert tunnel.session_up is True
    assert tunnel.wait_session(0.01) == ("127.0.0.1", 41234)


def test_close_is_idempotent_without_a_thread():
    tunnel = DirectTunnel(
        MagicMock(),
        target_cid=_CID,
        cert_fingerprint=None,
        candidates=(),
    )

    tunnel.close()
    tunnel.close()

    assert tunnel.alive is False


def _udp(ensure: bool = True):
    udp = MagicMock()
    udp.ensure_open.return_value = ensure
    udp.take_socket.return_value = object()
    udp.port = 40000
    return udp


def test_a_dialer_starts_idle():
    dialer = DirectDialer(_udp(), cert_fingerprint=None)

    assert dialer.state == "idle"


@pytest.mark.asyncio
async def test_connect_without_a_udp_candidate_is_a_noop():
    dialer = DirectDialer(_udp(), cert_fingerprint=None)

    assert await dialer.connect((CandidateEndpoint(TCP_PROTO, "127.0.0.1", 1),)) is None
    assert dialer.state == "idle"


@pytest.mark.asyncio
async def test_connect_without_a_socket_fails_before_probing():
    dialer = DirectDialer(_udp(False), cert_fingerprint=None)

    assert await dialer.connect((CandidateEndpoint(UDP_PROTO, "127.0.0.1", 1),)) is None
    assert dialer.state == "idle"


@pytest.mark.asyncio
async def test_a_failed_attempt_marks_the_dialer_failed():
    dialer = DirectDialer(_udp(), cert_fingerprint=None)

    with patch.object(dialer, "_attempt", AsyncMock(return_value=None)):
        assert await dialer.connect((CandidateEndpoint(UDP_PROTO, "127.0.0.1", 1),)) is None

    assert dialer.state == "failed"


@pytest.mark.asyncio
async def test_a_paired_attempt_marks_the_dialer_connected():
    dialer = DirectDialer(_udp(), cert_fingerprint=None)
    session = object()

    with patch.object(dialer, "_attempt", AsyncMock(return_value=session)):
        assert await dialer.connect((CandidateEndpoint(UDP_PROTO, "127.0.0.1", 1),)) is session

    assert dialer.state == "connected"


@pytest.mark.asyncio
async def test_an_attempt_without_a_takeable_socket_returns_none():
    udp = _udp()
    udp.take_socket.return_value = None
    dialer = DirectDialer(udp, cert_fingerprint=None)

    assert await dialer._attempt(CandidateEndpoint(UDP_PROTO, "127.0.0.1", 1), 1.0) is None


def test_an_inactive_acceptor_punch_is_a_noop():
    acceptor = DirectAcceptor(_udp(), local_port=9000)

    acceptor.punch(CandidateEndpoint(UDP_PROTO, "127.0.0.1", 1))

    assert acceptor.active is False
    assert acceptor._thread is None


def test_an_acceptor_stop_is_idempotent_without_a_thread():
    acceptor = DirectAcceptor(_udp(), local_port=9000)

    acceptor.stop()
    acceptor.stop()

    assert acceptor.active is False
