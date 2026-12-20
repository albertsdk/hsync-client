# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""An inbound-created directory settles without its own watcher event.

Regression for the folder that never left "To sync": applying an ``added``
directory marks the path with ``mark_receiving`` while the mkdir runs, so the
slave's own inotify ``created`` event for that mkdir is dropped as an echo
whenever it lands inside the window. Sentinel creation and the folder verdict
used to hang off that event, so the empty-directory marker was never created,
the peers' verdict — which matches the marker identity — stayed ``to_upload``
on every device, and only the resync interval (minutes) repaired the gap.

The contract: materialising a directory runs the transport's local
housekeeping (sentinel, inventory announcement, verdict) on the apply path, and
a directory that already existed is not settled again.
"""

from hsync_client.config.constants import HSYNCKEEP_FILENAME
from hsync_client.p2p.ws.client import _build_p2p_dispatch_ctx
from hsync_client.p2p.ws.handlers import P2PSlaveFileEventHandler
from hsync_client.sync.event_dispatch import EventDispatchContext, apply_inbound_event
from hsync_client.telemetry.events import UiEventName
from tests.sync_owner import patch_sync


def _config(bucket):
    return {"LOCAL_BUCKET": str(bucket), "SYNC_DIRECTION": "bidirectional"}


def _added_dir(rel_path: str) -> dict:
    return {"name": "added", "src": {"path": rel_path, "permissions": "755"}}


class TestCreatedDirectorySettlement:
    async def test_an_added_directory_runs_the_transport_housekeeping(self, tmp_path):
        """The apply path settles the directory it created, not the watcher."""
        settled: list[str] = []
        ctx = EventDispatchContext(settle_inbound_dir=settled.append)

        with patch_sync("CONFIG", _config(tmp_path)):
            await apply_inbound_event(_added_dir("Album/Sub/EmptyLeaf"), ctx)

        assert settled == [str(tmp_path / "Album" / "Sub" / "EmptyLeaf")]

    async def test_a_directory_that_already_existed_is_not_settled(self, tmp_path):
        """Only a mkdir this apply performed owns the housekeeping."""
        (tmp_path / "Album").mkdir()
        settled: list[str] = []
        ctx = EventDispatchContext(settle_inbound_dir=settled.append)

        with patch_sync("CONFIG", _config(tmp_path)):
            await apply_inbound_event(_added_dir("Album"), ctx)

        assert settled == []

    async def test_the_slave_materialises_the_marker_without_a_watcher_event(
        self, tmp_path, monkeypatch
    ):
        """Regression: the dropped echo must not cost the folder its sentinel."""
        from unittest.mock import MagicMock

        import hsync_client.p2p.ws.handlers as ws_handlers

        observer = MagicMock()
        handler = P2PSlaveFileEventHandler(
            "192.168.1.100", 9753, use_https=False, inventory_observer=observer
        )
        emitted: list[tuple[object, dict]] = []
        monkeypatch.setattr(
            ws_handlers, "emit_event", lambda name, **payload: emitted.append((name, payload))
        )
        ctx = _build_p2p_dispatch_ctx(handler)

        with patch_sync("CONFIG", _config(tmp_path)):
            await apply_inbound_event(_added_dir("Album/Sub/EmptyLeaf"), ctx)

        leaf = tmp_path / "Album" / "Sub" / "EmptyLeaf"
        assert (leaf / HSYNCKEEP_FILENAME).exists()
        observer.upsert.assert_called_once()
        assert emitted == [(UiEventName.dir_status, {"path": str(leaf), "state": "synced"})]

    async def test_a_file_landing_in_the_directory_drops_the_marker(self, tmp_path):
        """The marker of a momentary emptiness never lingers once content lands."""
        album = tmp_path / "Album"
        album.mkdir()
        (album / HSYNCKEEP_FILENAME).touch()
        written = album / "file.txt"
        file_event = {
            "name": "added",
            "src": {
                "filepath": "Album/file.txt",
                "sha256sum": "0" * 64,
                "mtime": 1000,
                "ctime": 1000,
                "size": 2,
                "permissions": "644",
            },
        }
        # The echo-suppressed transport (the P2P slave) resolves the target; the
        # prune runs where the watcher's own prune would have been dropped.
        ctx = EventDispatchContext(
            mark_receiving=lambda _path: None, unmark_receiving=lambda _p: None
        )

        with (
            patch_sync("CONFIG", _config(tmp_path)),
            patch_sync("update_file", side_effect=lambda *_a, **_kw: written.write_bytes(b"x\n")),
        ):
            await apply_inbound_event(file_event, ctx)

        assert written.exists()
        assert not (album / HSYNCKEEP_FILENAME).exists()

    async def test_a_subdirectory_landing_in_the_directory_drops_the_marker(
        self, tmp_path, monkeypatch
    ):
        """A subdirectory is content for its parent, exactly as a file is."""
        import hsync_client.p2p.ws.handlers as ws_handlers

        monkeypatch.setattr(ws_handlers, "emit_event", lambda *_a, **_kw: None)
        handler = P2PSlaveFileEventHandler("192.168.1.100", 9753, use_https=False)
        ctx = _build_p2p_dispatch_ctx(handler)
        album = tmp_path / "Album"

        with patch_sync("CONFIG", _config(tmp_path)):
            await apply_inbound_event(_added_dir("Album"), ctx)
            assert (album / HSYNCKEEP_FILENAME).exists()
            await apply_inbound_event(_added_dir("Album/Sub"), ctx)

        assert (album / "Sub").is_dir()
        assert not (album / HSYNCKEEP_FILENAME).exists()

    def test_settling_an_absent_directory_reports_nothing(self, tmp_path, monkeypatch):
        """A path the apply skipped (platform length limit) is not a verdict."""
        import hsync_client.p2p.ws.handlers as ws_handlers

        emitted: list[tuple[object, dict]] = []
        monkeypatch.setattr(
            ws_handlers, "emit_event", lambda name, **payload: emitted.append((name, payload))
        )
        handler = P2PSlaveFileEventHandler("192.168.1.100", 9753, use_https=False)
        missing = tmp_path / "never-created"

        handler.settle_inbound_dir(str(missing))

        assert not missing.exists()
        assert emitted == []
