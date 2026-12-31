# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The remote loop backs off when the event channel keeps failing.

The REST sync succeeds in every iteration here: only the event channel is
unhealthy, so nothing but its own counter can slow the loop down.
"""

import asyncio
import contextlib
from json import dumps
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from hsync_common.protocol.handshake import PROTOCOL_VERSION_WS
from websockets import ConnectionClosed, serve

from hsync_client.remote import websocket as ws
from hsync_client.runtime.errors import WatcherStartError, WebSocketHandshakeError
from hsync_client.telemetry import events

HEALTHY = ws.CHANNEL_HEALTHY_MIN_SESSION_S


class _StopLoop(BaseException):
    """Ends ``remote_connect``, whose handlers absorb every ``Exception``."""


class _Monitor:
    def subscribe(self, callback):
        pass

    def unsubscribe(self, callback):
        pass


async def _attempts_seen(outcomes, *, sync=None) -> list[int]:
    """Run the loop over *outcomes*; return the attempts of each backoff.

    An outcome is the length of a session, or the exception that prevented it.
    """
    pending = list(outcomes)
    seen: list[int] = []

    async def fake_remote_events():
        outcome = pending.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    async def fake_backoff(attempts, *, log_msg, waker=None):
        seen.append(attempts)
        if not pending:
            raise _StopLoop
        return attempts + 1

    with (
        patch.object(ws, "CONFIG", {"RESYNC": None, "RECONNECT_DELAY": 1}),
        patch.object(ws, "sync", sync or AsyncMock()),
        patch.object(ws, "remote_events", fake_remote_events),
        patch.object(ws, "_reconnect_backoff", fake_backoff),
        patch("hsync_client.net.watch.get_network_monitor", _Monitor),
        contextlib.suppress(_StopLoop),
    ):
        await asyncio.wait_for(ws.remote_connect(), timeout=5)
    return seen


@pytest.mark.asyncio
async def test_short_sessions_grow_the_backoff():
    assert await _attempts_seen([0.0, 0.1, 0.0, 0.2]) == [0, 1, 2, 3]


@pytest.mark.asyncio
async def test_a_healthy_session_restarts_the_backoff():
    assert await _attempts_seen([0.0, 0.0, HEALTHY, 0.0]) == [0, 1, 0, 1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        OSError("connection refused"),
        ConnectionClosed(None, None),
        WebSocketHandshakeError("refused"),
        WatcherStartError("inotify"),
    ],
    ids=lambda e: type(e).__name__,
)
async def test_a_channel_that_cannot_start_grows_the_backoff(failure):
    """A successful REST sync does not vouch for the event channel."""
    assert await _attempts_seen([failure, failure, failure]) == [0, 1, 2]


@pytest.mark.asyncio
async def test_different_channel_failures_share_one_backoff():
    outcomes = [OSError("refused"), 0.0, WebSocketHandshakeError("refused"), 0.0]
    assert await _attempts_seen(outcomes) == [0, 1, 2, 3]


@pytest.mark.asyncio
async def test_an_outage_of_the_server_does_not_slow_the_channel():
    sync = AsyncMock(side_effect=[OSError("down"), OSError("down"), None, None])
    assert await _attempts_seen([0.0, 0.0], sync=sync) == [0, 1, 0, 1]


@pytest.mark.asyncio
async def test_a_dropped_channel_is_not_reported_as_connected(monkeypatch):
    """While the loop waits, a periodic REST round must not claim a live link."""
    events.set_event_channel_ready(True)
    events.set_link_status("connected")
    published = []
    monkeypatch.setattr(events, "emit_event", lambda name, **data: published.append((name, data)))
    await _attempts_seen([HEALTHY])
    assert events.event_channel_ready() is False
    statuses = [data["status"] for name, data in published if name == events.UiEventName.status]
    assert statuses[-1] == "waiting"


@pytest.mark.asyncio
@pytest.mark.parametrize(("session", "ready"), [(HEALTHY, True), (0.0, False)])
async def test_the_reconnect_sync_trusts_only_a_channel_that_worked(session, ready):
    """A long sync after a plain drop shows a live link; a flapping channel does not."""
    during_sync: list[bool] = []

    async def sync():
        during_sync.append(events.event_channel_ready())

    events.set_event_channel_ready(True)
    await _attempts_seen([session, 0.0], sync=sync)
    assert during_sync == [True, ready]


@pytest.mark.asyncio
async def test_a_server_closing_after_authentication_is_not_hammered(tmp_path):
    """End to end over a real socket: each close is followed by a growing wait."""
    connections = 0

    async def close_after_auth(connection):
        nonlocal connections
        connections += 1
        await connection.recv()
        await connection.send(
            dumps(
                {
                    "type": "auth",
                    "status": "ok",
                    "protocol_version": PROTOCOL_VERSION_WS,
                    "app_version": "1.0.0",
                    "capabilities": [],
                }
            )
        )
        await connection.close(reason="going away")

    waits: list[float] = []

    async def record_wait(_waker, timeout=None, *, fresh=False):
        waits.append(timeout)
        if len(waits) == 4:
            raise _StopLoop
        return False

    sync = AsyncMock(side_effect=[None] * 10 + [_StopLoop()])
    async with serve(close_after_auth, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        config = {
            "CID": "cid",
            "LOCAL_BUCKET": str(tmp_path),
            "REMOTE_BUCKET": "bucket",
            "NO_VERIFY_SSL": False,
            "CA_CERT": None,
            "RECONNECT_DELAY": 1,
            "RESYNC": None,
            "SERVER_COMPRESSION_ENABLED": False,
            "API": {"events": f"ws://127.0.0.1:{port}"},
            "API_KEY": "token",
        }
        with (
            patch.object(ws, "CONFIG", config),
            patch.object(ws, "sync", sync),
            patch.object(ws, "adopt_remote_capabilities"),
            patch.object(ws, "WatcherManager", MagicMock()),
            patch.object(ws, "RemoteFileEventHandler", MagicMock()),
            patch.object(ws, "uniform", lambda _low, high: high),
            patch.object(ws.NetworkWaker, "wait", record_wait),
            patch("hsync_client.net.watch.get_network_monitor", _Monitor),
            contextlib.suppress(_StopLoop),
        ):
            await asyncio.wait_for(ws.remote_connect(), timeout=20)

    assert waits == [1, 2, 4, 8]
    assert connections == 4
