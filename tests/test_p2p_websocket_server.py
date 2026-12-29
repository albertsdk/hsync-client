"""
Tests for the P2P realtime WebSocket control plane.

The control plane is no longer a standalone ``websockets`` server on a second
port: it is a route on the unified HTTPS/WSS listener. These tests drive the
real route over an in-process :class:`P2PServer`, so they exercise the same
handshake the peers use instead of a mock socket.
"""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from aiohttp import WSMsgType
from hsync_common.protocol.handshake import (
    PROTOCOL_VERSION_P2P,
    Capability,
    build_p2p_auth,
    build_p2p_hello,
)

from hsync_client.p2p.server import P2PServer
from hsync_client.p2p.ws.server import P2PWebSocketServer, SlaveCidRegistry
from tests.peer_session import session_headers

MASTER_CID = "m" * 21
SLAVE_CID = "s" * 21


def _start(*, key: str | None = None, master_cid: str = MASTER_CID):
    registry = SlaveCidRegistry(master_cid=master_cid)
    ws = P2PWebSocketServer(port=0, master_cid=master_cid, cid_registry=registry)
    server = P2PServer(port=0, use_https=False, cid_guard=registry, websocket_server=ws)
    server.start()
    return server, ws


def _config(key: str | None) -> dict:
    return {
        "P2P_KEY": key,
        "P2P_SERVE_BLOCKS": False,
        "P2P_FETCH_FROM_PEERS": False,
        "P2P_PUBLISH_INVENTORY": False,
    }


def _url(server: P2PServer, cid: str = SLAVE_CID) -> str:
    return f"http://127.0.0.1:{server.port}/api/v1/buckets/bucket/events/{cid}"


def _session(url: str) -> dict[str, str]:
    """The session of the device the realtime URL *url* names."""
    return session_headers(url.rsplit("/", 1)[1])


async def _recv_json(ws, timeout: float = 10.0) -> dict:
    msg = await asyncio.wait_for(ws.receive(), timeout=timeout)
    assert msg.type is WSMsgType.TEXT, msg
    return json.loads(msg.data)


class TestConstruction:
    def test_server_creation(self):
        server = P2PWebSocketServer(port=9999)
        assert server.port == 9999
        assert server.running is False

    def test_server_creation_with_https(self):
        # The control plane shares the listener's TLS; it carries no TLS state.
        server = P2PWebSocketServer(port=9999)
        assert server.port == 9999

    def test_server_initial_state(self):
        server = P2PWebSocketServer(port=9999)
        assert server._clients == set()
        assert server._loop is None
        assert server._running is False
        assert server._watcher is None
        assert server._event_handler is None
        assert server.connected_clients == 0

    def test_start_requires_loop(self):
        """The control plane shares the unified listener's loop."""
        server = P2PWebSocketServer(port=9999)
        with pytest.raises(RuntimeError):
            server.start()

    @staticmethod
    def test_peer_ip():
        assert P2PWebSocketServer._peer_ip(("1.2.3.4", 5)) == "1.2.3.4"
        assert P2PWebSocketServer._peer_ip("1.2.3.4") == "1.2.3.4"

    @staticmethod
    def test_resolve_serve_slots():
        assert P2PWebSocketServer._resolve_serve_slots(None, set()) == (None, None)
        assert P2PWebSocketServer._resolve_serve_slots("x", set()) == (
            None,
            "invalid_serve_slots",
        )
        assert P2PWebSocketServer._resolve_serve_slots(3, set()) == (
            None,
            "serve_slots_without_peer_download",
        )
        assert P2PWebSocketServer._resolve_serve_slots(3, {Capability.peer_download}) == (3, None)


@pytest.mark.asyncio
class TestHandshake:
    async def test_hello_handshake_without_key(self):
        server, _ws = _start(key=None)
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config(None)),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config(None)),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        greeting = await _recv_json(ws)
                        assert greeting["type"] == "hello"
                        assert greeting["protocol_version"] == PROTOCOL_VERSION_P2P
                        await ws.send_str(
                            json.dumps(
                                build_p2p_hello(
                                    capabilities=[], cid=SLAVE_CID, label="slave-device"
                                )
                            )
                        )
                        # The hello path is admitted without a reply.
                        for _ in range(50):
                            if server.websocket_server.connected_clients == 1:
                                break
                            await asyncio.sleep(0.05)
                        assert server.websocket_server.connected_clients == 1
        finally:
            server.stop()

    async def test_auth_required_success(self):
        server, _ws = _start(key="secret")
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config("secret")),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config("secret")),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        greeting = await _recv_json(ws)
                        assert greeting["type"] == "auth_required"
                        await ws.send_str(
                            json.dumps(
                                build_p2p_auth(
                                    cid=SLAVE_CID,
                                    label="slave-device",
                                    capabilities=[],
                                )
                            )
                        )
                        reply = await _recv_json(ws)
                        assert reply["type"] == "auth"
                        assert reply["status"] == "ok"
        finally:
            server.stop()

    @pytest.mark.parametrize(
        "headers",
        [{}, {"Authorization": "Bearer " + "0" * 64, "X-Client-Id": SLAVE_CID}],
        ids=["no-credential", "unknown-credential"],
    )
    async def test_upgrade_without_a_session_is_refused(self, headers):
        server, _ws = _start(key="secret")
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config("secret")),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config("secret")),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    with pytest.raises(aiohttp.WSServerHandshakeError) as refusal:
                        await session.ws_connect(_url(server), headers=headers)
                    assert refusal.value.status == 401
        finally:
            server.stop()

    async def test_a_session_admits_only_its_own_device(self):
        server, _ws = _start(key="secret")
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config("secret")),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config("secret")),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    with pytest.raises(aiohttp.WSServerHandshakeError) as refusal:
                        await session.ws_connect(_url(server), headers=session_headers(MASTER_CID))
                    assert refusal.value.status == 401
        finally:
            server.stop()

    async def test_auth_protocol_mismatch(self):
        server, _ws = _start(key="secret")
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config("secret")),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config("secret")),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "auth_required"
                        frame = build_p2p_auth(
                            cid=SLAVE_CID,
                            label="slave-device",
                            capabilities=[],
                        )
                        frame["protocol_version"] = "lan/999"
                        await ws.send_str(json.dumps(frame))
                        reply = await _recv_json(ws)
                        assert reply["reason"] == "protocol_incompatible"
        finally:
            server.stop()

    async def test_auth_invalid_device_name(self):
        server, _ws = _start(key="secret")
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config("secret")),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config("secret")),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "auth_required"
                        frame = build_p2p_auth(
                            cid=SLAVE_CID,
                            label="slave-device",
                            capabilities=[],
                        )
                        frame["label"] = "bad\nname"
                        await ws.send_str(json.dumps(frame))
                        reply = await _recv_json(ws)
                        assert reply["reason"] == "invalid_label"
        finally:
            server.stop()

    async def test_auth_invalid_cid(self):
        server, _ws = _start(key="secret")
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config("secret")),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config("secret")),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server, cid="nope"), headers=_session(_url(server, cid="nope"))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "auth_required"
                        frame = build_p2p_auth(
                            cid="nope",
                            label="slave-device",
                            capabilities=[],
                        )
                        await ws.send_str(json.dumps(frame))
                        reply = await _recv_json(ws)
                        assert reply["reason"] == "invalid_cid"
        finally:
            server.stop()

    async def test_duplicate_master_cid_refused(self):
        server, _ws = _start(key="secret")
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config("secret")),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config("secret")),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server, cid=MASTER_CID), headers=_session(_url(server, cid=MASTER_CID))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "auth_required"
                        await ws.send_str(
                            json.dumps(
                                build_p2p_auth(
                                    cid=MASTER_CID,
                                    label="slave-device",
                                    capabilities=[],
                                )
                            )
                        )
                        reply = await _recv_json(ws)
                        assert reply["reason"] == "cid_conflict"
        finally:
            server.stop()

    async def test_disconnect_clears_client(self):
        server, _ws = _start(key=None)
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config(None)),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config(None)),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "hello"
                        await ws.send_str(
                            json.dumps(
                                build_p2p_hello(
                                    capabilities=[], cid=SLAVE_CID, label="slave-device"
                                )
                            )
                        )
                        for _ in range(50):
                            if server.websocket_server.connected_clients == 1:
                                break
                            await asyncio.sleep(0.05)
                        assert server.websocket_server.connected_clients == 1

                for _ in range(60):
                    if server.websocket_server.connected_clients == 0:
                        break
                    await asyncio.sleep(0.05)
                assert server.websocket_server.connected_clients == 0
        finally:
            server.stop()

    async def test_auth_capacity_without_peer_download_is_rejected(self):
        server, _ws = _start(key="secret")
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config("secret")),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config("secret")),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "auth_required"
                        await ws.send_str(
                            json.dumps(
                                build_p2p_auth(
                                    cid=SLAVE_CID,
                                    label="slave-device",
                                    capabilities=[],
                                    serve_slots=5,
                                )
                            )
                        )
                        reply = await _recv_json(ws)
                        assert reply["reason"] == "serve_slots_without_peer_download"
        finally:
            server.stop()

    async def test_hello_invalid_cid_is_closed(self):
        server, _ws = _start(key=None)
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config(None)),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config(None)),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "hello"
                        await ws.send_str(
                            json.dumps(
                                build_p2p_hello(capabilities=[], cid="nope", label="slave-device")
                            )
                        )
                        msg = await asyncio.wait_for(ws.receive(), timeout=5)
                        assert msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING)
        finally:
            server.stop()

    async def test_hello_protocol_mismatch_is_closed(self):
        server, _ws = _start(key=None)
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config(None)),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config(None)),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "hello"
                        frame = build_p2p_hello(
                            capabilities=[], cid=SLAVE_CID, label="slave-device"
                        )
                        frame["protocol_version"] = "lan/999"
                        await ws.send_str(json.dumps(frame))
                        msg = await asyncio.wait_for(ws.receive(), timeout=5)
                        assert msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING)
        finally:
            server.stop()

    async def test_hello_without_a_device_name_is_closed(self):
        server, _ws = _start(key=None)
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config(None)),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config(None)),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "hello"
                        frame = build_p2p_hello(
                            capabilities=[], cid=SLAVE_CID, label="slave-device"
                        )
                        del frame["label"]
                        await ws.send_str(json.dumps(frame))
                        msg = await asyncio.wait_for(ws.receive(), timeout=5)
                        assert msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING)
        finally:
            server.stop()

    async def test_hello_with_the_master_cid_is_closed(self):
        server, _ws = _start(key=None)
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", _config(None)),
                patch("hsync_client.p2p.endpoints.core.CONFIG", _config(None)),
            ):
                import aiohttp

                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        _url(server), headers=_session(_url(server))
                    ) as ws:
                        assert (await _recv_json(ws))["type"] == "hello"
                        await ws.send_str(
                            json.dumps(
                                build_p2p_hello(
                                    capabilities=[], cid=MASTER_CID, label="slave-device"
                                )
                            )
                        )
                        msg = await asyncio.wait_for(ws.receive(), timeout=5)
                        assert msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING)
        finally:
            server.stop()


@pytest.mark.asyncio
class TestHandshakeTimeouts:
    """The timeout/exception paths must close and release the reservation."""

    @staticmethod
    def _ws():
        return SimpleNamespace(
            send_str=AsyncMock(),
            close=AsyncMock(),
        )

    async def test_auth_timeout_sends_failure_and_closes(self):
        server = P2PWebSocketServer(port=0)
        ws = self._ws()
        with patch.object(server, "_recv_text", AsyncMock(side_effect=TimeoutError)):
            admitted, cid, token, rejection = await server._authenticate_websocket(
                ws, "peer", set(), "secret"
            )

        assert (admitted, cid, token, rejection) == (False, "unknown", None, None)
        assert ws.send_str.await_count == 2
        failure = json.loads(ws.send_str.await_args_list[1].args[0])
        assert failure["status"] == "failed"
        assert failure["reason"] == "timeout"
        ws.close.assert_awaited_once()

    async def test_auth_malformed_frame_closes(self):
        server = P2PWebSocketServer(port=0)
        ws = self._ws()
        with patch.object(server, "_recv_text", AsyncMock(return_value="not-json")):
            admitted, cid, token, rejection = await server._authenticate_websocket(
                ws, "peer", set(), "secret"
            )

        assert (admitted, cid, token, rejection) == (False, "unknown", None, None)
        assert ws.send_str.await_count == 1
        ws.close.assert_awaited_once()

    async def test_hello_timeout_closes(self):
        server = P2PWebSocketServer(port=0)
        ws = self._ws()
        with patch.object(server, "_recv_text", AsyncMock(side_effect=TimeoutError)):
            admitted, cid, token, rejection = await server._hello_websocket(ws, "peer", set())

        assert (admitted, cid, token, rejection) == (False, "unknown", None, None)
        assert ws.send_str.await_count == 1
        ws.close.assert_awaited_once()

    async def test_hello_malformed_frame_closes(self):
        server = P2PWebSocketServer(port=0)
        ws = self._ws()
        with patch.object(server, "_recv_text", AsyncMock(return_value="not-json")):
            admitted, cid, token, rejection = await server._hello_websocket(ws, "peer", set())

        assert (admitted, cid, token, rejection) == (False, "unknown", None, None)
        ws.close.assert_awaited_once()


@pytest.mark.asyncio
class TestBroadcast:
    async def test_broadcast_no_clients(self):
        """With publishing enabled but no clients, broadcast returns early."""
        ws = P2PWebSocketServer(port=9999)
        ws.set_publishing(True)
        with patch("hsync_client.p2p.ws.server.log") as mock_log:
            await ws.broadcast({"name": "test"})
        mock_log.debug.assert_not_called()
        assert not ws._clients

    async def test_broadcast_sync_without_loop_is_noop(self):
        """brodcast_sync without a running loop never schedules anything."""
        ws = P2PWebSocketServer(port=9999)
        ws._running = True
        ws.set_publishing(True)
        with patch("asyncio.run_coroutine_threadsafe") as schedule:
            ws.broadcast_sync({"name": "test"})
        schedule.assert_not_called()


class TestSlaveCidRegistry:
    """A same-CID reconnect is last-connection-wins, whatever the address."""

    def _registry(self) -> SlaveCidRegistry:
        return SlaveCidRegistry(master_cid=MASTER_CID)

    def test_a_reconnect_from_a_new_address_replaces_the_binding(self):
        """A network change keeps the stable device identity: admit the device."""
        registry = self._registry()
        first = object()
        allowed, stale = registry.try_reserve(SLAVE_CID, "192.168.1.10", first)
        assert allowed is True and stale is None

        second = object()
        allowed, stale = registry.try_reserve(SLAVE_CID, "10.0.0.5", second)

        assert allowed is True
        assert stale is first
        assert registry.websocket_for(SLAVE_CID) is second

    def test_a_same_address_reconnect_replaces_the_binding(self):
        registry = self._registry()
        first = object()
        registry.try_reserve(SLAVE_CID, "192.168.1.10", first)

        second = object()
        allowed, stale = registry.try_reserve(SLAVE_CID, "192.168.1.10", second)

        assert allowed is True and stale is first
        assert registry.websocket_for(SLAVE_CID) is second

    def test_the_masters_own_cid_is_still_refused(self):
        registry = self._registry()

        allowed, stale = registry.try_reserve(MASTER_CID, "192.168.1.10", object())

        assert allowed is False and stale is None

    def test_a_single_network_change_is_not_reported_as_a_clone(self):
        registry = self._registry()
        registry.try_reserve(SLAVE_CID, "192.168.1.10", object())
        registry.try_reserve(SLAVE_CID, "10.0.0.5", object())

        assert registry.consume_suspicion(SLAVE_CID) is False

    def test_repeated_address_takeovers_report_a_clone_once(self):
        registry = self._registry()
        registry.try_reserve(SLAVE_CID, "192.168.1.10", object())
        registry.try_reserve(SLAVE_CID, "10.0.0.5", object())
        registry.try_reserve(SLAVE_CID, "10.0.0.6", object())
        assert registry.consume_suspicion(SLAVE_CID) is False

        registry.try_reserve(SLAVE_CID, "10.0.0.7", object())
        assert registry.consume_suspicion(SLAVE_CID) is True
        assert registry.consume_suspicion(SLAVE_CID) is False

    def test_switching_between_relay_and_direct_is_not_a_clone(self):
        """Every relayed peer arrives from loopback, which names no host."""
        registry = self._registry()
        for address in ("192.168.1.10", "127.0.0.1") * 4:
            registry.try_reserve(SLAVE_CID, address, object())

        assert registry.consume_suspicion(SLAVE_CID) is False

    def test_releasing_the_last_binding_clears_the_thrash_state(self):
        registry = self._registry()
        registry.try_reserve(SLAVE_CID, "192.168.1.10", object())
        registry.try_reserve(SLAVE_CID, "10.0.0.5", object())
        registry.try_reserve(SLAVE_CID, "10.0.0.6", object())
        registry.try_reserve(SLAVE_CID, "10.0.0.7", object())

        current = registry.websocket_for(SLAVE_CID)
        assert registry.release(SLAVE_CID, current) is True
        assert registry.consume_suspicion(SLAVE_CID) is False


class TestCloseCodes:
    """A process shutdown tells slaves the master is leaving; a role change does not."""

    @staticmethod
    def _server_with_client(loop) -> tuple[P2PWebSocketServer, AsyncMock]:
        server = P2PWebSocketServer(port=9999)
        server._loop = loop
        server._running = True
        client = AsyncMock()
        server._clients.add(client)
        return server, client

    @pytest.mark.parametrize("code", [1000, 1001])
    @pytest.mark.asyncio
    async def test_close_clients_sends_the_requested_code(self, code):
        server, client = self._server_with_client(asyncio.get_running_loop())
        server.close_clients(code)
        for _ in range(5):
            await asyncio.sleep(0)
        client.close.assert_awaited_once_with(code=code)

    def test_only_the_shutdown_path_announces_the_departure(self):
        from unittest.mock import MagicMock

        from hsync_common.protocol.p2p import P2P_WS_CLOSE_GOING_AWAY

        from hsync_client.p2p.serving import _stop_p2p_serving

        http = MagicMock()
        http.stop_serving.return_value = None
        _stop_p2p_serving(None, http)
        http.stop_serving.assert_called_once_with(1000)

        http.reset_mock()
        _stop_p2p_serving(None, http, close_code=P2P_WS_CLOSE_GOING_AWAY)
        http.stop_serving.assert_called_once_with(P2P_WS_CLOSE_GOING_AWAY)


@pytest.mark.asyncio
class TestSessionFrames:
    """Who learns about a transfer session that is still open (ADR-0071)."""

    @staticmethod
    async def _join(session, server, cid: str, capabilities: list[Capability]):
        ws = await session.ws_connect(_url(server, cid), headers=_session(_url(server, cid)))
        assert (await _recv_json(ws))["type"] == "auth_required"
        auth = build_p2p_auth(cid=cid, label=cid[:3], capabilities=capabilities)
        await ws.send_str(json.dumps(auth))
        assert (await _recv_json(ws))["status"] == "ok"
        return ws

    async def test_only_early_readers_other_than_the_sender(self):
        import aiohttp

        from hsync_client.p2p.endpoints.streams import (
            reset_stream_sessions,
            set_frame_sink,
            stream_reads,
        )

        early = [Capability.early_download]
        server, hub = _start(key="secret")
        config = _config("secret") | {"LOCAL_BUCKET": "/bucket"}
        hub._running = True
        hub.set_publishing(True)
        set_frame_sink(hub.publish_session_frame)
        try:
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", config),
                patch("hsync_client.p2p.endpoints.core.CONFIG", config),
            ):
                async with aiohttp.ClientSession() as session:
                    sender = await self._join(session, server, "a" * 21, early)
                    plain = await self._join(session, server, "b" * 21, [])
                    assert not hub.has_early_reader("a" * 21)
                    reader = await self._join(session, server, "c" * 21, early)
                    read_id = stream_reads().open(
                        bucket="/bucket", path="film.mkv", origin="a" * 21, source="/x"
                    )
                    frame = await _recv_json(reader)
                    assert (frame["type"], frame["read_id"]) == ("stream_open", read_id)
                    # Sharing an upload needs somebody besides its sender.
                    assert hub.has_early_reader("a" * 21)
                    late = await self._join(session, server, "d" * 21, early)
                    assert (await _recv_json(late))["read_id"] == read_id
                    hub.broadcast_sync({"name": "marker"})
                    for ws in (sender, plain):
                        assert (await _recv_json(ws)) == {"name": "marker"}
                    for ws in (reader, late):
                        # A session opened during the admission may be announced twice.
                        while (event := await _recv_json(ws)) != {"name": "marker"}:
                            assert (event["type"], event["read_id"]) == ("stream_open", read_id)
        finally:
            set_frame_sink(None)
            reset_stream_sessions()
            hub._running = False
            server.stop()
