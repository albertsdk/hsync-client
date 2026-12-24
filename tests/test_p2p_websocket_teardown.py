# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The end of a slave session releases everything the session started."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from hsync_client.p2p.ws import client

_TASKS = ("network_task", "endpoint_task", "resync_task", "catchup_task")


async def _fail():
    raise RuntimeError("listing failed")


@pytest.mark.parametrize("failed", _TASKS)
async def test_a_failed_task_does_not_abort_the_teardown(failed):
    """Regression: awaiting a failed catch-up raised, leaving the watcher running."""
    tasks = {name: asyncio.create_task(asyncio.sleep(60)) for name in _TASKS if name != failed}
    tasks[failed] = asyncio.create_task(_fail())
    await asyncio.wait([tasks[failed]])
    publisher, inbound, watcher = AsyncMock(), AsyncMock(), MagicMock()
    handler = MagicMock()

    with (
        patch.object(client, "_slave_event_handler", handler),
        patch.object(client, "set_link_status") as status,
    ):
        await client._teardown_ws_client(
            network_waker=None,
            **tasks,
            inventory_publisher=publisher,
            inbound=inbound,
            watcher=watcher,
            connected=True,
        )
        assert client._slave_event_handler is None

    assert all(task.done() for task in tasks.values())
    publisher.stop.assert_awaited_once()
    inbound.drain.assert_awaited_once()
    handler.wait_pending.assert_called_once()
    watcher.stop.assert_called_once()
    status.assert_called_once_with("waiting")
