"""Client-side greeting/auth handshake and WSS trust pin (no live socket)."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P, Capability
from hsync_common.protocol.peer_auth import derive_peer_token

from hsync_client.p2p.ws import client as ws
from hsync_client.p2p.ws import runtime as ws_runtime
from hsync_client.p2p.ws.client import (
    _maybe_start_inventory_publisher as ws__maybe_start_inventory_publisher,
)
from hsync_client.p2p.ws.client import _pin_peer_certificate as ws__pin_peer_certificate
from hsync_client.p2p.ws.client import _ws_greeting_handshake as ws__ws_greeting_handshake
from hsync_client.p2p.ws.client import _ws_ssl_context as ws__ws_ssl_context


def _websocket(*frames: str):
    socket = MagicMock()
    socket.recv = AsyncMock(side_effect=list(frames))
    socket.send = AsyncMock()
    return socket


def _greeting(kind: str, *, version: int = PROTOCOL_VERSION_P2P, caps=None) -> str:
    return json.dumps(
        {
            "type": kind,
            "protocol_version": version,
            "capabilities": caps or [],
        }
    )


MASTER_FP = "ab" * 32


@pytest.fixture
def config(monkeypatch):
    values = {
        "CID": "c" * 21,
        "DEVICE_NAME": "slave-device",
        "P2P_KEY": "secret",
        "MASTER_CERT_FINGERPRINT": MASTER_FP,
    }
    monkeypatch.setattr(ws_runtime, "CONFIG", values)
    monkeypatch.setattr(ws, "local_capabilities", lambda: set())
    return values


@pytest.mark.asyncio
async def test_a_hello_greeting_is_admitted_and_answered(config):
    socket = _websocket(_greeting("hello"))

    admitted, caps = await ws__ws_greeting_handshake(socket, "master", 0.0, None, None)

    assert admitted is True
    assert caps == set()
    socket.send.assert_awaited_once()
    assert json.loads(socket.send.await_args.args[0])["type"] == "hello"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["auth_required", "hello"])
async def test_a_protocol_mismatch_is_refused(config, kind):
    socket = _websocket(_greeting(kind, version=999))

    admitted, _ = await ws__ws_greeting_handshake(socket, "master", 0.0, None, None)

    assert admitted is False
    socket.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_auth_required_without_a_key_is_refused(config):
    config["P2P_KEY"] = None
    socket = _websocket(_greeting("auth_required"))

    admitted, _ = await ws__ws_greeting_handshake(socket, "master", 0.0, None, None)

    assert admitted is False
    socket.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_auth_success_adopts_the_master_capabilities(config):
    caps = [Capability.peer_download.value]
    socket = _websocket(
        _greeting("auth_required"),
        json.dumps({"status": "ok", "capabilities": caps}),
    )
    resolver = MagicMock()

    with (
        patch.object(ws, "adopt_remote_capabilities") as adopt,
        patch.object(ws, "emit_event") as emit,
    ):
        admitted, master_caps = await ws__ws_greeting_handshake(socket, "master", 0.0, 3, resolver)

    assert admitted is True
    assert master_caps == {Capability.peer_download}
    adopt.assert_called_once_with({Capability.peer_download})
    resolver.set_authenticated_master_capability.assert_called_once_with(True)
    assert json.loads(socket.send.await_args.args[0])["serve_slots"] == 3
    emit.assert_not_called()


@pytest.mark.asyncio
async def test_the_auth_frame_carries_the_master_bound_token_never_the_key(config):
    socket = _websocket(_greeting("auth_required"), json.dumps({"status": "ok"}))

    with patch.object(ws, "adopt_remote_capabilities"):
        await ws__ws_greeting_handshake(socket, "master", 0.0, None, None)

    sent = socket.send.await_args.args[0]
    assert json.loads(sent)["token"] == derive_peer_token("secret", MASTER_FP)
    assert "secret" not in sent


@pytest.mark.asyncio
async def test_auth_is_refused_without_a_pinned_master_certificate(config):
    config.pop("MASTER_CERT_FINGERPRINT")
    socket = _websocket(_greeting("auth_required"))

    admitted, _ = await ws__ws_greeting_handshake(socket, "master", 0.0, None, None)

    assert admitted is False
    socket.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_cid_conflict_emits_one_duplicate_identity_event(config, monkeypatch):
    monkeypatch.setattr(ws, "_duplicate_identity_event_sent", False)
    frames = (
        _greeting("auth_required"),
        json.dumps({"status": "failed", "reason": "cid_conflict"}),
    )
    first = _websocket(*frames)
    second = _websocket(*frames)

    with patch.object(ws, "emit_event") as emit:
        admitted, _ = await ws__ws_greeting_handshake(first, "master", 0.0, None, None)
        admitted_again, _ = await ws__ws_greeting_handshake(second, "master", 0.0, None, None)

    assert admitted is False
    assert admitted_again is False
    assert emit.call_count == 1


@pytest.mark.asyncio
async def test_an_unknown_greeting_is_refused(config):
    socket = _websocket(_greeting("unknown"))

    admitted, _ = await ws__ws_greeting_handshake(socket, "master", 0.0, None, None)

    assert admitted is False
    socket.send.assert_not_awaited()


def test_a_missing_pin_accepts_the_connection():
    assert ws__pin_peer_certificate(object(), None) is True


def test_a_matching_pin_accepts_the_connection():
    with (
        patch("hsync_client.net.tls.websocket_ssl_object", return_value=object()),
        patch("hsync_client.net.tls.verify_peer_cert_fingerprint", return_value=True),
    ):
        assert ws__pin_peer_certificate(object(), "aa" * 32) is True


def test_a_mismatched_pin_refuses_the_connection():
    with (
        patch("hsync_client.net.tls.websocket_ssl_object", return_value=None),
        patch("hsync_client.net.tls.verify_peer_cert_fingerprint", return_value=False),
    ):
        assert ws__pin_peer_certificate(object(), "aa" * 32) is False


def test_plain_http_has_no_ssl_context():
    assert ws__ws_ssl_context(False, "aa") is None


def test_https_builds_a_fingerprint_context():
    sentinel = object()
    with patch(
        "hsync_client.net.tls.create_fingerprint_ssl_context", return_value=sentinel
    ) as make:
        assert ws__ws_ssl_context(True, "aa") is sentinel
    make.assert_called_once_with("aa")


def test_the_inventory_publisher_starts_only_with_both_capabilities(config):
    publisher = MagicMock()
    websocket = object()

    ws__maybe_start_inventory_publisher(publisher, set(), websocket)
    publisher.start.assert_not_called()

    with patch.object(ws, "local_capabilities", return_value={Capability.index}):
        ws__maybe_start_inventory_publisher(publisher, {Capability.index}, websocket)

    publisher.start.assert_called_once_with(websocket)
