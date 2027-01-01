# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The private event loop of a background transport ends without leftovers."""

from __future__ import annotations

import asyncio
import threading

from hsync_client.runtime.asyncio_utils import run_loop_thread


class _Owner:
    def __init__(self) -> None:
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop: asyncio.Event | None = None
        self._ready = threading.Event()
        self.released = False

    async def _hold(self) -> None:
        try:
            await asyncio.sleep(3600)
        finally:
            await asyncio.sleep(0)
            self.released = True

    async def _run(self) -> None:
        self.task = asyncio.create_task(self._hold())
        await asyncio.sleep(0)


def test_a_task_left_by_the_owner_releases_what_it_holds():
    owner = _Owner()

    run_loop_thread(owner, log_label="test")

    assert owner.released
    assert owner.task.cancelled()
    assert owner._loop is not None and owner._loop.is_closed()
