# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A directory moved out of the folder lists its files though none reports itself."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from watchdog.events import DirDeletedEvent, DirMovedEvent

from hsync_client.p2p.ws.handlers import P2PSlaveFileEventHandler
from hsync_client.sync.watcher import WatcherManager


# The emitter reports a path that left the watched tree either way.
@pytest.mark.parametrize("event_type", [DirDeletedEvent, DirMovedEvent])
def test_a_moved_out_tree_is_listed_by_the_slave(tmp_path, event_type):
    bucket = tmp_path / "bucket"
    (bucket / "album" / "disc").mkdir(parents=True)
    (bucket / "album" / "disc" / "a.txt").write_text("a")
    config = {"LOCAL_BUCKET": str(bucket), "MASS_DELETE_GUARD": True}
    handler = P2PSlaveFileEventHandler.__new__(P2PSlaveFileEventHandler)
    handler._deletes = MagicMock()
    with (
        patch.object(WatcherManager, "_build_and_start"),
        patch.object(WatcherManager, "_schedule_supervisor"),
    ):
        WatcherManager(str(bucket)).start(handler)

    (bucket / "album").rename(tmp_path / "trash")
    handler._deletes.drain.return_value = [(str(bucket / "album"), True)]
    with (
        patch("hsync_client.p2p.ws.handlers.runtime.CONFIG", config),
        patch("hsync_client.p2p.ws.handlers.record_deletions"),
        patch("hsync_client.p2p.ws.handlers.live_batch_held_for", return_value=False),
        patch.object(handler, "_start_operation") as start,
        patch.object(handler, "on_deleted"),
        patch.object(handler, "on_moved"),
    ):
        gone = str(bucket / "album")
        handler.dispatch(
            DirMovedEvent(gone, "") if event_type is DirMovedEvent else DirDeletedEvent(gone)
        )
        handler._flush_pending_deletes()

    (call,) = start.call_args_list
    _directory, entries = call.kwargs["args"]
    assert [entry.filepath for entry in entries] == ["album/disc/a.txt"]
