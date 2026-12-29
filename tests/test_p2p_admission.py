# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""What a caller of the p2p listener may do before and without authenticating."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import aiohttp
import pytest
import requests
from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P
from hsync_common.protocol.peer_auth import (
    ElectionState,
    PeerAuthTranscript,
    build_challenge_request,
    build_session_request,
    client_proof,
    new_nonce,
)
from hsync_common.protocol.tls_trust import TrustPolicy

from hsync_client.p2p import peer_session
from hsync_client.p2p.admission import FREE_FAILURES, FailureBackoff
from hsync_client.p2p.endpoints.core import P2PServerMode
from hsync_client.p2p.server import P2PServer
from hsync_client.p2p.sources import P2PPeerSource, P2PSourceResolver
from hsync_client.p2p.transport.tunnel import bridge_stream_to_local, tunnel_origin
from hsync_client.p2p.ws import server as ws_server
from hsync_client.runtime.identity import load_or_create_device_identity
from hsync_client.trust.pinning import PinStore

from .peer_session import session_headers

KEY = "0123456789abcdef" * 4
MASTER = "TestMasterX1234567890"
CLIENT = "TestClientX1234567890"
STATE = ElectionState(True, 1, False, False, False, "bidirectional")


@contextmanager
def _listener(tmp_path: Path, *, key: str | None = KEY, tls: bool = False) -> Iterator[P2PServer]:
    cert = load_or_create_device_identity().cert_info
    control = ws_server.P2PWebSocketServer(port=0, master_cid=MASTER)
    server = P2PServer(
        port=0,
        use_https=tls,
        cert_file=cert.cert_file,
        key_file=cert.key_file,
        websocket_server=control,
    )
    values = {
        "CID": MASTER,
        "REMOTE_BUCKET": "shared",
        "LOCAL_BUCKET": str(tmp_path),
        "P2P_KEY": key,
        "P2P_GROUP": None,
    }
    with (
        patch("hsync_client.p2p.endpoints.core.CONFIG", values),
        patch("hsync_client.p2p.ws.runtime.CONFIG", values),
    ):
        server.start()
        server.configure_role(
            P2PServerMode.master,
            bucket="shared",
            cid_guard=None,
            source_service=None,
            inventory_store=None,
            peer_read_cap=4,
        )
        peer_session.authority.set_state_provider(lambda: STATE)
        try:
            yield server
        finally:
            server.stop()


def _auth(port: int, step: str, body: object, scheme: str = "http") -> requests.Response:
    return requests.post(
        f"{scheme}://127.0.0.1:{port}/api/v1/auth/{step}", json=body, timeout=5, verify=False
    )


def test_a_challenge_admits_one_proof_only(tmp_path):
    with _listener(tmp_path) as server:
        nonce = new_nonce()
        answer = _auth(
            server.port, "challenge", build_challenge_request(cid=CLIENT, client_nonce=nonce)
        ).json()
        transcript = PeerAuthTranscript(
            client_nonce=nonce,
            server_nonce=answer["server_nonce"],
            bucket="shared",
            group=None,
            server_cid=MASTER,
            client_cid=CLIENT,
            server_fp=load_or_create_device_identity().cert_info.fingerprint,
        )
        body = build_session_request(
            cid=CLIENT,
            client_nonce=nonce,
            server_nonce=transcript.server_nonce,
            proof=client_proof(KEY, transcript),
        )
        first = _auth(server.port, "session", body)
        replayed = _auth(server.port, "session", body)

    assert first.status_code == 200
    assert replayed.status_code == 401


def test_repeated_authentication_failures_are_delayed(tmp_path):
    body = build_session_request(
        cid=CLIENT, client_nonce="1" * 64, server_nonce="2" * 64, proof="3" * 64
    )
    with _listener(tmp_path) as server:
        statuses = [_auth(server.port, "session", body).status_code for _ in range(7)]

    assert statuses[:FREE_FAILURES] == [401] * FREE_FAILURES
    assert statuses[-1] == 429


def test_oversized_authentication_bodies_are_refused(tmp_path):
    with _listener(tmp_path) as server:
        response = _auth(server.port, "challenge", {"cid": "x" * 10_000})

    assert response.status_code == 413


def test_a_listener_without_a_key_offers_no_authentication(tmp_path):
    with _listener(tmp_path, key=None) as server:
        body = build_challenge_request(cid=CLIENT, client_nonce=new_nonce())
        assert _auth(server.port, "challenge", body).status_code == 404


def test_the_backoff_grows_and_a_success_clears_it():
    now = [0.0]
    backoff = FailureBackoff(clock=lambda: now[0])
    for _ in range(FREE_FAILURES + 2):
        backoff.fail("peer")
    assert backoff.retry_after("peer") == 4.0
    assert backoff.retry_after("other") == 0.0
    backoff.succeed("peer")
    assert backoff.retry_after("peer") == 0.0


def test_a_session_lapses_when_idle_but_not_while_held():
    now = [0.0]
    authority = peer_session.PeerSessionAuthority(clock=lambda: now[0])
    idle, held = authority.mint(CLIENT), authority.mint(CLIENT)
    authority.hold(held)
    now[0] = 1e9

    assert authority.session_cid(idle) is None
    assert authority.session_cid(held) == CLIENT


def _ws_url(server: P2PServer) -> str:
    return f"http://127.0.0.1:{server.port}/api/v1/buckets/shared/events/{CLIENT}"


@pytest.mark.parametrize(
    ("key", "limit"), [(KEY, "WS_MAX_SESSIONS_PER_CALLER"), (None, "WS_MAX_KEYLESS_SESSIONS")]
)
async def test_realtime_sessions_are_capped(tmp_path, monkeypatch, key, limit):
    monkeypatch.setattr(ws_server, limit, 1)
    with _listener(tmp_path, key=key) as server:
        headers = session_headers(CLIENT)
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(_ws_url(server), headers=headers) as first:
                await asyncio.wait_for(first.receive(), 5)
                with pytest.raises(aiohttp.WSServerHandshakeError) as refusal:
                    await session.ws_connect(_ws_url(server), headers=headers)

    assert refusal.value.status == 503


async def test_an_oversized_hello_is_refused(tmp_path):
    with _listener(tmp_path, key=None) as server:
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(_ws_url(server)) as socket:
                await asyncio.wait_for(socket.receive(), 5)
                hello = {
                    "type": "hello",
                    "protocol_version": PROTOCOL_VERSION_P2P,
                    "cid": CLIENT,
                    "label": "nas",
                    "capabilities": [],
                    "padding": "x" * ws_server.WS_HELLO_MAX_CHARS,
                }
                await socket.send_str(json.dumps(hello))
                closed = await asyncio.wait_for(socket.receive(), 5)

    assert closed.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED)


def _resolver(tmp_path: Path, **changes) -> P2PSourceResolver:
    values = {
        "master_url": "https://127.0.0.1:1",
        "master_cert_fingerprint": "f" * 64,
        "requester_cid": CLIENT,
        "bucket": "shared",
        "p2p_key": KEY,
        "local_bucket": str(tmp_path),
        "enabled": True,
        "timeout": 5.0,
        "trust_policy": TrustPolicy.accept_new,
        "pin_store": PinStore(tmp_path / "pins.json"),
        "source_pin_store": PinStore(tmp_path / "source-pins.json"),
    } | changes
    return P2PSourceResolver(**values)


def _source(port: int, fingerprint: str | None = None) -> P2PPeerSource:
    return P2PPeerSource(
        cid=MASTER,
        download_url=f"https://127.0.0.1:{port}/api/v1/buckets/shared/files/download",
        cert_fingerprint=fingerprint or load_or_create_device_identity().cert_info.fingerprint,
        compression=False,
        serve_slots=1,
    )


def test_a_proven_source_is_used_without_becoming_a_trusted_master(tmp_path):
    resolver = _resolver(tmp_path)
    with _listener(tmp_path, tls=True) as server:
        source = _source(server.port)
        assert resolver.authorize(source) is True
        headers = resolver.request_headers(source, resumed=False, compression_enabled=False)
        health = requests.get(
            f"https://127.0.0.1:{server.port}/api/v1/health",
            headers=headers,
            verify=False,
            timeout=5,
        )

    assert health.status_code == 200
    assert PinStore(tmp_path / "pins.json").get(MASTER, "shared") is None


@pytest.mark.parametrize("policy", [TrustPolicy.ask, TrustPolicy.auto])
def test_a_proven_source_needs_no_confirmation_of_its_own(tmp_path, policy):
    """The trusted master names it, so the default policy does not disable peer downloads."""
    with _listener(tmp_path, tls=True) as server:
        assert _resolver(tmp_path, trust_policy=policy).authorize(_source(server.port)) is True


def test_under_strict_only_devices_pinned_out_of_band_are_sources(tmp_path):
    policy = TrustPolicy.strict
    resolver = _resolver(tmp_path, trust_policy=policy)
    with _listener(tmp_path, tls=True) as server:
        source = _source(server.port)
        assert resolver.authorize(source) is False

        PinStore(tmp_path / "pins.json").set(MASTER, "shared", source.cert_fingerprint)
        assert _resolver(tmp_path, trust_policy=policy).authorize(source) is True


def test_a_source_that_contradicts_the_master_pin_is_refused(tmp_path):
    PinStore(tmp_path / "pins.json").set(MASTER, "shared", "a" * 64)

    assert _resolver(tmp_path).authorize(_source(1)) is False


def test_a_source_that_cannot_prove_the_key_is_not_pinned(tmp_path):
    with _listener(tmp_path, key="f" * 64, tls=True) as server:
        assert _resolver(tmp_path).authorize(_source(server.port)) is False

    assert PinStore(tmp_path / "source-pins.json").get(MASTER, "shared") is None


async def test_each_bridged_tunnel_connection_is_traced_to_its_session():
    from hsync_common.protocol.relay_tunnel import SUBSTREAM_DATA, encode_substream

    arrived: asyncio.Queue[int] = asyncio.Queue()

    async def local(reader, writer):
        await reader.read(1)
        await arrived.put(writer.get_extra_info("peername")[1])

    listener = await asyncio.start_server(local, "127.0.0.1", 0)
    session = asyncio.StreamReader()

    class _Sink:
        def write(self, data):
            pass

        async def drain(self):
            pass

        def close(self):
            pass

    bridge = asyncio.create_task(
        bridge_stream_to_local(session, _Sink(), local_port=listener.sockets[0].getsockname()[1])
    )
    session.feed_data(encode_substream(SUBSTREAM_DATA, 1, b"x"))
    source_port = await asyncio.wait_for(arrived.get(), 5)

    assert tunnel_origin(source_port) is not None

    session.feed_eof()
    await asyncio.wait_for(bridge, 5)
    assert tunnel_origin(source_port) is None
    listener.close()
