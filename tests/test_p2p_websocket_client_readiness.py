# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Tests for the P2P slave readiness threshold (``[READY]`` log line).

The slave emits ``[READY]`` only when BOTH conditions hold:

* the local filesystem watcher is running, and
* the master handshake completed (``hello`` returned, or auth accepted).

A handshake that fails right after the watcher start (e.g. the master
requires a P2P key and none is configured) must never reach the threshold:
readiness is observable and must not be logged prematurely.
"""

import asyncio
import contextlib
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P

_HELLO_GREETING = json.dumps({"type": "hello", "protocol_version": PROTOCOL_VERSION_P2P})


class TestP2PWebsocketClientReadiness:
    """The [READY] line marks "watcher active + event channel established"."""

    def _make_socket(
        self, greeting: str, *, yield_rounds: int = 0, messages=(), close_code: int | None = None
    ):
        """Build a minimal WebSocket double serving the greeting plus messages.

        After the handshake, the queued messages are served one per iteration
        and then the async iteration ends cleanly, so the teardown path runs
        normally. ``yield_rounds`` hands control back to the loop that many
        times before ending, so a task started after the handshake gets to run.
        """

        class _Socket:
            def __init__(self):
                self.sent: list[str] = []
                self._frames = [greeting, *messages]
                self.close_code = close_code

            async def recv(self) -> str:
                return greeting

            async def send(self, message: str) -> None:
                self.sent.append(message)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc_info):
                return False

            def __aiter__(self):
                return self

            async def __anext__(self):
                for _ in range(yield_rounds):
                    await asyncio.sleep(0)
                if self._frames:
                    return self._frames.pop(0)
                raise StopAsyncIteration

        return _Socket()

    @contextlib.contextmanager
    def _client_patches(self, tmp_path, mock_log, socket, *, cycle=None):
        """Context manager applying the patch stack shared by the scenarios.

        ``cycle`` replaces the reconcile cycle the client runs after the
        handshake: the real one would scan the bucket and reach for the master.
        """
        from hsync_client.p2p.ws import client as ws
        from hsync_client.p2p.ws import runtime as ws_runtime
        from tests.sync_owner import patch_sync

        with (
            patch.dict(
                ws_runtime.CONFIG,
                {
                    "LOCAL_BUCKET": str(tmp_path),
                    "REMOTE_BUCKET": "test-bucket",
                    "RESYNC": 0,
                    "CID": "ValidSlaveCid1234567",
                    "DEVICE_NAME": "slave-device",
                    "P2P_KEY": None,
                },
                clear=False,
            ),
            patch.object(ws, "WatcherManager", MagicMock()),
            patch.object(ws, "P2PSlaveFileEventHandler", MagicMock()),
            patch.object(ws, "log", mock_log),
            patch_sync("sync", cycle or AsyncMock()),
            patch("websockets.connect", return_value=socket),
        ):
            yield

    @pytest.mark.asyncio
    async def test_ready_logged_after_hello_handshake(self, tmp_path):
        """[READY] appears after watcher start + completed hello handshake."""
        from hsync_client.p2p.ws import client as ws

        socket = self._make_socket(_HELLO_GREETING)
        mock_log = MagicMock()

        with self._client_patches(tmp_path, mock_log, socket):
            await ws.p2p_websocket_client("master.local", 9000)

        ready_msgs = [
            str(c.args[0])
            for c in mock_log.info.call_args_list
            if c.args and "[READY]" in str(c.args[0])
        ]
        assert len(ready_msgs) == 1, f"expected one [READY] line, got {ready_msgs!r}"
        assert f"watching '{tmp_path}'" in ready_msgs[0]

    @pytest.mark.parametrize(("close_code", "left"), [(1001, True), (1000, False)])
    @pytest.mark.asyncio
    async def test_reports_a_master_going_away(self, tmp_path, close_code, left):
        """Only the Going Away close tells the caller the master shut down."""
        from hsync_client.p2p.ws import client as ws

        socket = self._make_socket(_HELLO_GREETING, close_code=close_code)
        with self._client_patches(tmp_path, MagicMock(), socket):
            assert await ws.p2p_websocket_client("master.local", 9000) is left

    @pytest.mark.asyncio
    async def test_a_lost_link_is_a_warning_not_an_error(self, tmp_path):
        """A master that dies sends no close frame: the drop is expected, not an
        error, and the failover path takes over."""
        from websockets.exceptions import ConnectionClosedError

        from hsync_client.p2p.ws import client as ws

        socket = self._make_socket(_HELLO_GREETING)

        async def _lost(_self):
            raise ConnectionClosedError(None, None)

        type(socket).__anext__ = _lost
        mock_log = MagicMock()
        with self._client_patches(tmp_path, mock_log, socket):
            assert await ws.p2p_websocket_client("master.local", 9000) is False

        assert any(
            "Connection to the master lost" in str(c) for c in mock_log.warning.call_args_list
        )
        assert not any(
            "WebSocket connection error" in str(c) for c in mock_log.error.call_args_list
        )

    @pytest.mark.asyncio
    async def test_no_ready_when_auth_required_but_no_key(self, tmp_path):
        """A refused auth handshake must never emit [READY]."""
        from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P

        from hsync_client.p2p.ws import client as ws

        greeting = json.dumps(
            {
                "type": "auth_required",
                "protocol_version": PROTOCOL_VERSION_P2P,
                "capabilities": [],
            }
        )
        socket = self._make_socket(greeting)
        mock_log = MagicMock()

        with self._client_patches(tmp_path, mock_log, socket):
            await ws.p2p_websocket_client("master.local", 9000)

        ready_msgs = [
            str(c.args[0])
            for c in mock_log.info.call_args_list
            if c.args and "[READY]" in str(c.args[0])
        ]
        assert ready_msgs == [], f"no [READY] expected on failed auth, got {ready_msgs!r}"

    @pytest.mark.asyncio
    async def test_status_connected_then_waiting(self, tmp_path):
        """The slave reports the link up (connected) and the drop (waiting)."""
        from hsync_client.p2p.ws import client as ws

        socket = self._make_socket(_HELLO_GREETING)
        mock_log = MagicMock()
        statuses: list[str] = []

        with (
            self._client_patches(tmp_path, mock_log, socket),
            patch.object(ws, "set_link_status", statuses.append),
        ):
            await ws.p2p_websocket_client("master.local", 9000)

        assert statuses == ["connected", "waiting"]

    @pytest.mark.asyncio
    async def test_a_catch_up_cycle_runs_once_after_the_handshake(self, tmp_path):
        """The window the event stream cannot cover is reconciled per link.

        The initial sync lists the master before the socket is admitted, so a
        change made in between is in neither the listing nor the event stream;
        one reconcile cycle after ``[READY]`` closes that window.
        """
        from hsync_client.p2p.ws import client as ws

        socket = self._make_socket(_HELLO_GREETING, yield_rounds=3)
        cycles: list[dict] = []

        async def _cycle(**kwargs):
            cycles.append(kwargs)

        with self._client_patches(tmp_path, MagicMock(), socket, cycle=_cycle):
            await ws.p2p_websocket_client("master.local", 9000)

        assert len(cycles) == 1
        assert cycles[0]["p2p_mode"] is True

    @pytest.mark.asyncio
    async def test_no_catch_up_when_the_handshake_is_refused(self, tmp_path):
        """A link that never became an event stream has no window to close."""
        from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P

        from hsync_client.p2p.ws import client as ws

        greeting = json.dumps(
            {
                "type": "auth_required",
                "protocol_version": PROTOCOL_VERSION_P2P,
                "capabilities": [],
            }
        )
        socket = self._make_socket(greeting, yield_rounds=3)
        cycles: list[dict] = []

        async def _cycle(**kwargs):
            cycles.append(kwargs)

        with self._client_patches(tmp_path, MagicMock(), socket, cycle=_cycle):
            await ws.p2p_websocket_client("master.local", 9000)

        assert cycles == []

    @pytest.mark.asyncio
    async def test_invalid_json_from_the_master_is_logged(self, tmp_path):
        """A malformed control frame must not kill the event reader."""
        from hsync_client.p2p.ws import client as ws

        socket = self._make_socket(_HELLO_GREETING, messages=("not-json",))
        mock_log = MagicMock()

        with self._client_patches(tmp_path, mock_log, socket):
            await ws.p2p_websocket_client("master.local", 9000)

        assert any(
            "Invalid JSON from master" in str(c.args[0]) for c in mock_log.warning.call_args_list
        )

    @pytest.mark.asyncio
    async def test_a_non_object_event_is_logged(self, tmp_path):
        from hsync_client.p2p.ws import client as ws

        socket = self._make_socket(_HELLO_GREETING, messages=("[]",))
        mock_log = MagicMock()

        with self._client_patches(tmp_path, mock_log, socket):
            await ws.p2p_websocket_client("master.local", 9000)

        assert any(
            "Invalid non-object event" in str(c.args[0]) for c in mock_log.warning.call_args_list
        )

    @pytest.mark.asyncio
    async def test_a_pin_mismatch_never_reports_the_link_connected(self, tmp_path):
        from hsync_client.p2p.ws import client as ws

        socket = self._make_socket(_HELLO_GREETING)
        statuses: list[str] = []

        with (
            self._client_patches(tmp_path, MagicMock(), socket),
            patch.object(ws, "_ws_ssl_context", return_value=object()),
            patch.object(ws, "_pin_peer_certificate", return_value=False),
            patch.object(ws, "set_link_status", statuses.append),
        ):
            await ws.p2p_websocket_client("master.local", 9000, use_https=True)

        assert statuses == []

    @pytest.mark.asyncio
    async def test_a_missing_watch_path_is_created(self, tmp_path):
        from hsync_client.p2p.ws import client as ws
        from hsync_client.p2p.ws import runtime as ws_runtime

        socket = self._make_socket(_HELLO_GREETING)
        missing = tmp_path / "missing" / "bucket"

        with (
            self._client_patches(tmp_path, MagicMock(), socket),
            patch.dict(ws_runtime.CONFIG, {"LOCAL_BUCKET": str(missing)}, clear=False),
        ):
            await ws.p2p_websocket_client("master.local", 9000)

        assert missing.is_dir()
