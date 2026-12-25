# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso


"""Server mode reconciles the changes made while the event channel comes up."""

import asyncio
from json import dumps
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import hsync_client.sync.cycle as cycle
from hsync_client.remote.websocket import remote_events

_CONFIG = {
    "CID": "my_client",
    "DEVICE_NAME": "test-device",
    "LOCAL_BUCKET": "/tmp/bucket",
    "REMOTE_BUCKET": "testbucket",
    "NO_VERIFY_SSL": False,
    "CA_CERT": None,
    "RECONNECT_DELAY": 0.01,
    "RESYNC": None,
    "SERVER_COMPRESSION_ENABLED": False,
    "API": {"events": "wss://api.example.com/events"},
}


async def _run_channel(watcher, catchup, serve):
    """Run one admitted event channel whose inbound loop is *serve*."""
    websocket = AsyncMock()
    websocket.__aenter__.return_value = websocket
    websocket.__aexit__.return_value = None
    websocket.recv.return_value = dumps(
        {"type": "auth", "status": "ok", "protocol_version": "ws/1", "capabilities": []}
    )
    module = "hsync_client.remote.websocket"
    with (
        patch(f"{module}.connect", return_value=websocket),
        patch(f"{module}.CONFIG", dict(_CONFIG)),
        patch(f"{module}.EventQueue", return_value=MagicMock(process=AsyncMock())),
        patch(f"{module}.RemoteFileEventHandler"),
        patch(f"{module}.WatcherManager", return_value=watcher),
        patch(f"{module}._process_remote_events", side_effect=serve),
        patch(f"{module}.catchup_sync", catchup),
    ):
        await asyncio.wait_for(remote_events(), timeout=5)


async def test_catchup_runs_once_the_watcher_is_live():
    # Given a channel that stays up until the catch-up has run
    steps: list[str] = []
    done = asyncio.Event()

    async def catchup():
        steps.append("catch-up")
        done.set()

    async def serve(*_args):
        await done.wait()

    watcher = MagicMock()
    watcher.start.side_effect = lambda _handler: steps.append("watcher")

    # When the channel is served
    await _run_channel(watcher, catchup, serve)

    # Then one cycle ran, after the watcher could report later changes
    assert steps == ["watcher", "catch-up"]


async def test_catchup_ends_with_its_channel():
    # Given a catch-up still comparing when the channel closes
    started = asyncio.Event()
    cancelled = False

    async def catchup():
        nonlocal cancelled
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled = True
            raise

    async def serve(*_args):
        await started.wait()

    # When the channel ends / Then the catch-up does not outlive it
    await _run_channel(MagicMock(), catchup, serve)
    assert cancelled


@pytest.mark.parametrize("active", [False, True])
async def test_catchup_yields_to_a_running_cycle(active):
    with (
        patch.object(cycle, "is_sync_cycle_active", return_value=active),
        patch.object(cycle, "sync", new=AsyncMock()) as sync,
    ):
        await cycle.catchup_sync()
    assert sync.await_count == (0 if active else 1)
