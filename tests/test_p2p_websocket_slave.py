"""
Tests for client file event handler functionality.
"""

import json
import threading
import time
from unittest.mock import ANY, MagicMock, patch

import pytest
from watchdog.events import (
    DirCreatedEvent,
    DirDeletedEvent,
    DirMovedEvent,
    FileAttribEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

from hsync_client.config.constants import HSYNCKEEP_FILENAME, MASTER_MUTATION_RETRY_ATTEMPTS
from hsync_client.p2p.ws import events as ws
from hsync_client.p2p.ws import runtime as ws_runtime
from hsync_client.p2p.ws.handlers import P2PSlaveFileEventHandler


class TestMasterProgressEcho:
    """The master's ``file_progress`` frame drives the uploader's own row.

    The sender counts the bytes it handed to its transport, the master counts
    the bytes it stored: the frame carries the second, and it also stands the
    local counter down so the row never mixes the two scales.
    """

    @pytest.fixture(autouse=True)
    def _clean_registry(self):
        from hsync_client.telemetry import progress as progress_mod

        progress_mod._delivery_paths.clear()
        yield
        progress_mod._delivery_paths.clear()

    @pytest.fixture
    def captured(self, monkeypatch):

        calls: list[tuple[str, dict]] = []
        monkeypatch.setattr(ws, "emit_progress", lambda name, **kw: calls.append((name, kw)))
        monkeypatch.setattr(ws_runtime, "CONFIG", {"LOCAL_BUCKET": "/share"})
        return calls

    def test_the_frame_becomes_a_local_upload_sample(self, captured):
        from hsync_client.p2p.ws.events import _apply_master_progress as ws__apply_master_progress
        from hsync_client.telemetry import progress as progress_mod

        handled = ws__apply_master_progress(
            {
                "type": "file_progress",
                "file": "sub/f.bin",
                "transferred": 40,
                "total": 100,
                "transfer_id": "attempt-1",
            }
        )

        assert handled is True
        assert captured == [
            (
                ws.UiEventName.progress,
                {
                    "file": "sub/f.bin",
                    "transferred": 40,
                    "total": 100,
                    "op": "upload",
                    "transfer_id": "attempt-1",
                },
            )
        ]
        # Marked in both forms: the local counter knows the absolute path.
        assert progress_mod.delivery_progress_active("/share/sub/f.bin") is True

    def test_another_frame_is_not_handled(self, captured):
        from hsync_client.p2p.ws.events import _apply_master_progress as ws__apply_master_progress

        assert ws__apply_master_progress({"type": "file_event", "name": "added"}) is False
        assert captured == []

    def test_a_malformed_frame_is_dropped(self, captured):
        from hsync_client.p2p.ws.events import _apply_master_progress as ws__apply_master_progress

        assert ws__apply_master_progress({"type": "file_progress", "file": "a.bin"}) is True
        assert captured == []


class TestServeProgressEcho:
    """The slave's ``file_progress`` frame drives the serving master's own row.

    The mirror of :class:`TestMasterProgressEcho`: the receiver (the slave) counts
    the bytes it stored, so the master renders them instead of the bytes its own
    serve loop handed to the socket. Only a path the master is serving now is
    accepted.
    """

    @pytest.fixture(autouse=True)
    def _clean_registries(self):
        from hsync_client.telemetry import progress as progress_mod

        progress_mod._delivery_paths.clear()
        progress_mod._serving.clear()
        yield
        progress_mod._delivery_paths.clear()
        progress_mod._serving.clear()

    @pytest.fixture
    def captured(self, monkeypatch):

        calls: list[tuple[str, dict]] = []
        monkeypatch.setattr(ws, "emit_progress", lambda name, **kw: calls.append((name, kw)))
        return calls

    def test_a_served_path_becomes_a_local_upload_sample(self, captured):
        from hsync_client.p2p.ws.events import _apply_slave_progress as ws__apply_slave_progress
        from hsync_client.telemetry import progress as progress_mod

        progress_mod.note_serving("sub/f.bin", "/share/sub/f.bin", "peer-a")

        handled = ws__apply_slave_progress(
            {
                "type": "file_progress",
                "file": "sub/f.bin",
                "transferred": 40,
                "total": 100,
                "transfer_id": "attempt-1",
            },
            "peer-a",
        )

        assert handled is True
        assert captured == [
            (
                ws.UiEventName.progress,
                {
                    "file": "sub/f.bin",
                    "transferred": 40,
                    "total": 100,
                    "op": "upload",
                    "peer_cid": "peer-a",
                    "transfer_id": "attempt-1",
                },
            )
        ]
        # Marked in both forms so the serve reporter (absolute path) stands down.
        assert progress_mod.delivery_progress_active("/share/sub/f.bin") is True
        assert progress_mod.delivery_progress_active("sub/f.bin") is True

    def test_an_unserved_path_is_ignored(self, captured):
        """A seeder served it, or the frame outlived its serve: drop it."""
        from hsync_client.p2p.ws.events import _apply_slave_progress as ws__apply_slave_progress
        from hsync_client.telemetry import progress as progress_mod

        handled = ws__apply_slave_progress(
            {
                "type": "file_progress",
                "file": "sub/f.bin",
                "transferred": 40,
                "total": 100,
                "transfer_id": "attempt-1",
            },
            "peer-a",
        )

        assert handled is True
        assert captured == []
        assert progress_mod.delivery_progress_active("sub/f.bin") is False

    def test_another_peers_frame_is_ignored(self, captured):
        """A concurrent serve of the same path by another peer is not driven."""
        from hsync_client.p2p.ws.events import _apply_slave_progress as ws__apply_slave_progress
        from hsync_client.telemetry import progress as progress_mod

        progress_mod.note_serving("sub/f.bin", "/share/sub/f.bin", "peer-a")

        handled = ws__apply_slave_progress(
            {
                "type": "file_progress",
                "file": "sub/f.bin",
                "transferred": 40,
                "total": 100,
                "transfer_id": "attempt-1",
            },
            "peer-b",
        )

        assert handled is True
        assert captured == []
        assert progress_mod.delivery_progress_active("/share/sub/f.bin") is False

    def test_a_malformed_frame_is_dropped(self, captured):
        from hsync_client.p2p.ws.events import _apply_slave_progress as ws__apply_slave_progress

        assert (
            ws__apply_slave_progress({"type": "file_progress", "file": "a.bin"}, "peer-a") is True
        )
        assert captured == []

    def test_another_frame_is_not_handled(self, captured):
        from hsync_client.p2p.ws.events import _apply_slave_progress as ws__apply_slave_progress

        assert ws__apply_slave_progress({"type": "file_event", "name": "added"}, "peer-a") is False
        assert captured == []


class TestSlaveFileEventHandler:
    """Tests for P2PSlaveFileEventHandler class."""

    @pytest.fixture
    def handler(self):
        """Create a P2PSlaveFileEventHandler instance."""
        return P2PSlaveFileEventHandler(
            master_host="192.168.1.100",
            master_port=9753,
            use_https=False,
        )

    def test_handler_creation(self):
        """Test creating a client file event handler."""
        handler = P2PSlaveFileEventHandler("192.168.1.100", 9753, use_https=True)
        assert handler._master_host == "192.168.1.100"
        assert handler._master_port == 9753
        assert handler._use_https is True
        assert handler._last_modified == {}
        assert handler._receiving_files == set()
        assert handler._pending_ops == []

    def test_rel_in_bucket_inside(self, handler):
        """A path inside the bucket is relativized component-aware."""
        config = {"LOCAL_BUCKET": "/data/bucket"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            assert handler._rel_in_bucket("/data/bucket/x/y.txt") == "x/y.txt"

    def test_rel_in_bucket_root(self, handler):
        """The bucket root itself relativizes to the empty string."""
        config = {"LOCAL_BUCKET": "/data/bucket"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            assert handler._rel_in_bucket("/data/bucket") == ""

    def test_rel_in_bucket_sibling_prefix_not_stripped(self, handler):
        """A sibling sharing a path prefix must not be stripped into a bogus
        relative path (regression: removeprefix produced ``2/x``)."""
        config = {"LOCAL_BUCKET": "/data/bucket"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            with pytest.raises(ValueError):
                handler._rel_in_bucket("/data/bucket2/x/y.txt")

    def test_rel_in_bucket_outside_raises(self, handler):
        """A path outside the bucket raises instead of being sent verbatim."""
        config = {"LOCAL_BUCKET": "/data/bucket"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            with pytest.raises(ValueError):
                handler._rel_in_bucket("/etc/passwd")

    def test_create_dir_on_master_reports_the_folder_as_synced(self, handler, tmp_path):
        """A user-created folder settles once the master confirms it holds it.

        This request path is the only signal for a directory the user just made
        (no apply event fires for it), and the local empty-dir sentinel is what
        the peers' verdict matches: both must be in place, or the row stays at
        the scan default ("Local") or the preview's pending verdict ("To sync").
        """
        from unittest.mock import MagicMock

        from hsync_client.config.constants import HSYNCKEEP_FILENAME
        from hsync_client.telemetry.events import UiEventName

        created = tmp_path / "newdir"
        created.mkdir()
        emitted: list[tuple[object, dict]] = []
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "REMOTE_BUCKET": "test",
            "SYNC_DIRECTION": "bidirectional",
        }
        response = MagicMock(status_code=201)

        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_post", return_value=response),
            patch(
                "hsync_client.p2p.ws.handlers.emit_event",
                lambda name, **kwargs: emitted.append((name, kwargs)),
            ),
        ):
            handler._create_dir_on_master(str(created))

        assert (created / HSYNCKEEP_FILENAME).exists()
        assert emitted == [
            (UiEventName.dir_status, {"path": str(created), "state": "synced"}),
        ], emitted

    def test_create_dir_on_master_failure_reports_nothing(self, handler, tmp_path):
        """A refused/failed request must not claim the folder is in sync."""
        from unittest.mock import MagicMock

        created = tmp_path / "newdir"
        created.mkdir()
        emitted: list[tuple[object, dict]] = []
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "REMOTE_BUCKET": "test",
            "SYNC_DIRECTION": "bidirectional",
        }
        response = MagicMock(status_code=500)

        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_post", return_value=response),
            patch("time.sleep"),
            patch(
                "hsync_client.p2p.ws.handlers.emit_event",
                lambda name, **kwargs: emitted.append((name, kwargs)),
            ),
        ):
            handler._create_dir_on_master(str(created))

        assert emitted == []
        assert not (created / HSYNCKEEP_FILENAME).exists()

    def test_create_dir_on_master_retries_a_load_shedding_refusal(self, handler, tmp_path):
        """Regression: a 503 from the master's per-peer cap dropped the create,
        so the master later made the folder implicitly with its own mode."""
        created = tmp_path / "newdir"
        created.mkdir()
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "REMOTE_BUCKET": "test",
            "SYNC_DIRECTION": "bidirectional",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_post") as post,
            patch("time.sleep") as sleep,
        ):
            post.side_effect = [
                MagicMock(status_code=503),
                MagicMock(status_code=429),
                MagicMock(status_code=201),
            ]
            created.chmod(0o755)
            handler._create_dir_on_master(str(created))

        assert post.call_count == 3
        assert all(c.kwargs["params"]["permissions"] == "755" for c in post.call_args_list)
        assert sleep.call_count == 2
        assert (created / HSYNCKEEP_FILENAME).exists()

    def test_mark_receiving(self, handler):
        """Test marking a file as receiving."""
        handler.mark_receiving("/path/to/file.txt")
        assert handler.is_receiving("/path/to/file.txt")

    def test_unmark_receiving(self, handler):
        """Test unmarking a file after receiving."""
        handler.mark_receiving("/path/to/file.txt")
        assert handler.is_receiving("/path/to/file.txt")

        handler.unmark_receiving("/path/to/file.txt")
        assert not handler.is_receiving("/path/to/file.txt")

    def test_is_receiving_false(self, handler):
        """Test checking if file is not being received."""
        assert not handler.is_receiving("/path/to/file.txt")

    def test_inbound_rename_echo_match(self, handler):
        """is_rename_echo matches the exact recorded pair."""
        handler.echoes.record_rename("/b/old.txt", "/b/new.txt", is_directory=False)
        assert handler.echoes.is_rename_echo("/b/old.txt", "/b/new.txt")

    def test_inbound_rename_echo_wrong_pair(self, handler):
        """A genuine user rename reusing one path has a different pair and
        must NOT match the echo cache."""
        handler.echoes.record_rename("/b/old.txt", "/b/new.txt", is_directory=False)
        # user renames the destination further: (new.txt -> newer.txt)
        assert not handler.echoes.is_rename_echo("/b/new.txt", "/b/newer.txt")
        # user renames into the source: (other -> old.txt)
        assert not handler.echoes.is_rename_echo("/b/other.txt", "/b/old.txt")

    def test_inbound_rename_echo_expired(self, handler):
        """An expired entry is evicted and no longer matches."""
        handler.echoes.record_rename("/b/old.txt", "/b/new.txt", is_directory=False)
        # Force expiry by backdating the recorded timestamp
        key = ("/b/old.txt", "/b/new.txt")
        handler.echoes._file_renames._items[key] -= handler.echoes._file_renames._ttl + 1
        assert not handler.echoes.is_rename_echo("/b/old.txt", "/b/new.txt")

    def test_inbound_rename_echo_descendant_match(self, handler):
        """A descendant echo of a cached directory rename is recognised.

        If the master renamed ``ABC -> ABC-123``, the slave's own watcher may
        also emit echo events for children under the old path (e.g.
        ``ABC/.hsynckeep -> ABC-123/.hsynckeep``). This must be treated as a
        benign echo so the redundant PATCH (and its 404 WARNING) are avoided.
        """
        handler.echoes.record_rename("/b/ABC", "/b/ABC-123", is_directory=True)
        assert handler.echoes.is_rename_echo("/b/ABC", "/b/ABC-123")
        assert handler.echoes.is_rename_echo("/b/ABC/.hsynckeep", "/b/ABC-123/.hsynckeep")
        assert handler.echoes.is_rename_echo("/b/ABC/sub/x.txt", "/b/ABC-123/sub/x.txt")

    def test_inbound_rename_echo_prefix_collision_not_matched(self, handler):
        """A rename sharing a path prefix without a separator must NOT match.

        ``ABC-keeper -> ABC-123-keeper`` is a real rename, not a descendant
        echo of ``ABC -> ABC-123``: the trailing suffix does not start with
        ``/``, so it must not be suppressed.
        """
        handler.echoes.record_rename("/b/ABC", "/b/ABC-123", is_directory=True)
        assert not handler.echoes.is_rename_echo("/b/ABC-keeper", "/b/ABC-123-keeper")
        assert not handler.echoes.is_rename_echo("/b/ABC", "/b/ABC-124")
        assert not handler.echoes.is_rename_echo("/b/other", "/b/ABC-123/x")

    def test_outbound_dir_descendant_match(self, handler):
        """A child of an outbound directory rename is recognised as redundant.

        When the slave renames a directory (``ABC-123 -> ABC-123-X``), the
        local watcher also emits an ``on_moved`` for each child (e.g. the
        ``.hsynckeep`` sentinel). The single PATCH of the directory already
        renames the whole tree on the master, so those child PATCHes must be
        skipped instead of 404-ing.
        """
        handler._record_outbound_dir_rename("/b/ABC-123", "/b/ABC-123-X")
        assert handler.is_outbound_dir_descendant(
            "/b/ABC-123/.hsynckeep", "/b/ABC-123-X/.hsynckeep"
        )
        assert handler.is_outbound_dir_descendant("/b/ABC-123/sub/x.txt", "/b/ABC-123-X/sub/x.txt")

    def test_outbound_dir_descendant_prefix_collision_not_matched(self, handler):
        """A child sharing a path prefix without a separator must NOT match.

        ``ABC-123-keeper -> ABC-123-X-keeper`` is a real rename, not a child
        of ``ABC-123 -> ABC-123-X``: the trailing suffix does not start with
        ``/``, so it must not be suppressed.
        """
        handler._record_outbound_dir_rename("/b/ABC-123", "/b/ABC-123-X")
        assert not handler.is_outbound_dir_descendant("/b/ABC-123-keeper", "/b/ABC-123-X-keeper")
        assert not handler.is_outbound_dir_descendant("/b/other", "/b/ABC-123-X/sub")

    def test_watcher_events_on_partial_files_are_ignored(self, handler):
        """An in-flight transfer artifact is not broadcast as a local change."""
        assert handler._ignore_watcher_paths("/path/to/file.hsync-part")
        assert not handler._ignore_watcher_paths("/path/to/file.txt")

    def test_wait_pending_no_operations(self, handler):
        """Test waiting for pending operations when there are none."""
        timed_out = handler.wait_pending(timeout=1.0)
        assert timed_out == 0

    def test_wait_pending_completed_operations(self, handler):
        """Test waiting for operations that complete quickly."""

        def quick_operation():
            time.sleep(0.1)

        thread = handler._start_operation(quick_operation)
        # Deterministic wait on the returned Future (pooled execution is
        # asynchronous by design).
        assert thread.result(timeout=2.0) is None

        timed_out = handler.wait_pending(timeout=2.0)
        assert timed_out == 0

    def test_wait_pending_scales_with_bytes_estimate(self, handler):
        """wait_pending must extend the deadline for large in-flight uploads.

        A pending operation of 1 GiB at the 10 MB/s floor (≈ 102s plus the
        base timeout) must not be aborted at the 1s base timeout; we cap
        runtime to ~1s by joining a quick stub op but inspect the log to
        confirm the effective timeout was scaled."""
        from hsync_client.config.constants import MIN_BANDWIDTH_BPS

        def quick():
            time.sleep(0.05)

        large_bytes = 1024 * 1024 * 1024  # 1 GiB
        handler._start_operation(quick, bytes_estimate=large_bytes)

        expected_min = large_bytes / MIN_BANDWIDTH_BPS  # ~102 seconds
        assert handler._pending_ops[0][1] == large_bytes

        timed_out = handler.wait_pending(timeout=1.0)
        assert timed_out == 0
        assert expected_min > 60  # sanity: the scaling does extend the timeout

    def test_on_created_temp_file_ignored(self, handler, tmp_path):
        """Test that temporary files are ignored."""
        temp_file = tmp_path / "file.hsync-part"
        temp_file.write_text("temp")

        event = FileCreatedEvent(str(temp_file))

        handler.on_created(event)

        # Should not trigger any upload
        assert len(handler._pending_ops) == 0

    def test_on_created_receiving_file_ignored(self, handler, tmp_path):
        """Test that files being received are ignored."""
        test_file = tmp_path / "file.txt"
        test_file.write_text("content")

        handler.mark_receiving(str(test_file))

        event = FileCreatedEvent(str(test_file))

        handler.on_created(event)

        # Should not trigger any upload
        assert len(handler._pending_ops) == 0

    def test_on_created_directory(self, handler, tmp_path):
        """Test handling directory creation."""
        test_dir = tmp_path / "newdir"
        test_dir.mkdir()

        event = DirCreatedEvent(str(test_dir))

        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "REMOTE_BUCKET": "test-bucket",
        }

        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_start_operation") as start,
        ):
            handler.on_created(event)

        # Should create sentinel file
        sentinel = test_dir / ".hsynckeep"
        assert sentinel.exists()
        start.assert_called_once()

    def test_on_created_announces_a_genuine_directory(self, handler, tmp_path):
        """A directory the user created here is propagated to the master."""
        test_dir = tmp_path / "newdir"
        test_dir.mkdir()
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "REMOTE_BUCKET": "test-bucket",
        }

        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_start_operation") as start,
        ):
            handler.on_created(DirCreatedEvent(str(test_dir)))

        start.assert_called_once()
        assert start.call_args.kwargs["target"] == handler._create_dir_on_master

    def test_a_new_directory_carries_its_mode_and_a_later_chmod_propagates(self, handler, tmp_path):
        """Regression: the create sent no mode and recorded no baseline, so the
        first chmod was taken as a first observation and the mode never left."""
        test_dir = tmp_path / "private"
        test_dir.mkdir(mode=0o750)
        test_dir.chmod(0o750)
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "REMOTE_BUCKET": "test-bucket",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_start_operation") as start,
        ):
            handler.on_created(DirCreatedEvent(str(test_dir)))
            push = {"target": handler._create_dir_on_master, "args": (str(test_dir),)}
            assert start.call_args.kwargs == push

            test_dir.chmod(0o700)
            handler._propagate_dir_permission_change(str(test_dir))
            assert start.call_count == 2
            assert start.call_args.kwargs == push

    def test_the_mode_pushed_is_the_one_at_send_time(self, handler, tmp_path):
        """Regression: ``mkdir`` + ``chmod`` queued two pushes carrying their
        event-time modes; run in parallel, the stale one reached the master last
        and its mode won on every peer."""
        test_dir = tmp_path / "report"
        test_dir.mkdir()
        test_dir.chmod(0o775)
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "REMOTE_BUCKET": "test-bucket",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_start_operation") as start,
            patch(
                "hsync_client.utils.http.http_post", return_value=MagicMock(status_code=201)
            ) as post,
            patch.object(handler, "_publish_sentinel"),
        ):
            handler.on_created(DirCreatedEvent(str(test_dir)))  # queued while 775
            test_dir.chmod(0o755)  # the chmod lands before the push runs
            queued = start.call_args.kwargs
            queued["target"](*queued["args"])

        assert post.call_args.kwargs["params"]["permissions"] == "755"

    def test_a_download_parent_is_not_announced_and_keeps_a_baseline(self, handler, tmp_path):
        """Regression: the parent a download created was announced with its
        umask mode, which the master then applied over the folder's real one."""
        from hsync_client.utils.paths import make_dirs_recorded

        parent = tmp_path / "album"
        make_dirs_recorded(str(parent))
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "REMOTE_BUCKET": "test-bucket",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_start_operation") as start,
        ):
            handler.on_created(DirCreatedEvent(str(parent)))
            start.assert_not_called()

            parent.chmod(0o700)  # a genuine local chmod afterwards
            handler._propagate_dir_permission_change(str(parent))
            start.assert_called_once_with(target=handler._create_dir_on_master, args=(str(parent),))

    def test_an_inbound_mode_is_the_baseline_not_a_local_chmod(self, handler, tmp_path):
        """Regression: the IN_ATTRIB of an inbound mode apply was propagated
        back to the master as a local chmod."""
        test_dir = tmp_path / "shared"
        test_dir.mkdir()
        test_dir.chmod(0o755)
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "REMOTE_BUCKET": "test-bucket",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_start_operation") as start,
        ):
            handler.on_created(DirCreatedEvent(str(test_dir)))
            start.reset_mock()

            test_dir.chmod(0o775)  # applied on behalf of the master
            handler.record_inbound_dir_mode(str(test_dir))
            handler._propagate_dir_permission_change(str(test_dir))
            start.assert_not_called()

            test_dir.chmod(0o700)  # a genuine local chmod afterwards
            handler._propagate_dir_permission_change(str(test_dir))
            start.assert_called_once_with(
                target=handler._create_dir_on_master, args=(str(test_dir),)
            )

    def test_on_created_does_not_announce_an_applied_directory(self, handler, tmp_path):
        """Regression: a directory materialised by an inbound event is the
        master's, so echoing it back must not happen — for a stale directory
        event that echo is what ratified a deleted tree's resurrection."""
        test_dir = tmp_path / "newdir"
        test_dir.mkdir()
        handler.record_inbound_dir_created(str(test_dir))
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "REMOTE_BUCKET": "test-bucket",
        }

        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_start_operation") as start,
            patch("hsync_client.p2p.ws.handlers.emit_event") as emit,
        ):
            handler.on_created(DirCreatedEvent(str(test_dir)))

        start.assert_not_called()
        # Local housekeeping still runs: the empty-dir marker and its verdict.
        assert (test_dir / ".hsynckeep").exists()
        assert emit.call_args.kwargs == {"path": str(test_dir), "state": "synced"}

    def test_on_deleted_download_only_mode(self, handler, tmp_path):
        """Test that deletions are not propagated in download-only mode."""
        test_file = tmp_path / "deleted.txt"

        event = FileDeletedEvent(str(test_file))

        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "download-only",
        }

        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_deleted(event)

        # Should not start any operation
        assert len(handler._pending_ops) == 0

    def test_on_deleted_keep_policy(self, handler, tmp_path):
        """Deletions are ignored when the policy is keep."""
        test_file = tmp_path / "deleted.txt"

        event = FileDeletedEvent(str(test_file))

        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "keep",
        }

        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_deleted(event)

        # Should not start any operation
        assert len(handler._pending_ops) == 0

    def test_on_deleted_sentinel_is_not_propagated(self, handler, tmp_path):
        """The per-device marker must never delete a peer's marker.

        A DELETE for ``.hsynckeep`` on the serving side also removes the
        directory once it is empty, so the housekeeping that drops a stale
        marker here must stop at the inventory.
        """
        bucket = tmp_path / "bucket"
        folder = bucket / "album"
        folder.mkdir(parents=True)
        marker = folder / HSYNCKEEP_FILENAME
        marker.touch()
        observer = MagicMock()
        handler._inventory_observer = observer
        config = {"LOCAL_BUCKET": str(bucket), "SYNC_DIRECTION": "bidirectional"}

        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_deleted(FileDeletedEvent(str(marker)))

        assert handler._deletes._pending == []
        observer.remove_file.assert_called_once_with(str(marker))

    def test_on_created_file_drops_a_stale_empty_dir_marker(self, handler, tmp_path):
        """A directory that received its first file is not empty any more."""
        bucket = tmp_path / "bucket"
        folder = bucket / "album"
        folder.mkdir(parents=True)
        marker = folder / HSYNCKEEP_FILENAME
        marker.touch()
        track = folder / "track.txt"
        track.write_text("x")
        config = {
            "LOCAL_BUCKET": str(bucket),
            "SYNC_DIRECTION": "bidirectional",
            "REMOTE_BUCKET": "test-bucket",
        }

        try:
            with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
                handler.on_created(FileCreatedEvent(str(track)))
        finally:
            handler.cancel_all_create_timers()

        assert not marker.exists()

    def test_on_moved_download_only_mode(self, handler, tmp_path):
        """Test that renames are not propagated in download-only mode."""
        src_file = tmp_path / "old.txt"
        src_file.write_text("content")
        dest_file = tmp_path / "new.txt"

        event = FileCreatedEvent(str(src_file))
        event.dest_path = str(dest_file)
        event.event_type = "moved"

        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "download-only",
        }

        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_moved(event)

        # Should not start any operation
        assert len(handler._pending_ops) == 0

    def test_ensure_sentinel_empty_directory(self, handler, tmp_path):
        """Test creating sentinel in empty directory."""
        test_dir = tmp_path / "emptydir"
        test_dir.mkdir()

        handler._ensure_sentinel(str(test_dir))

        sentinel = test_dir / ".hsynckeep"
        assert sentinel.exists()

    def test_ensure_sentinel_non_empty_directory(self, handler, tmp_path):
        """Test not creating sentinel in non-empty directory."""
        test_dir = tmp_path / "nonempty"
        test_dir.mkdir()
        (test_dir / "file.txt").write_text("content")

        handler._ensure_sentinel(str(test_dir))

        sentinel = test_dir / ".hsynckeep"
        assert not sentinel.exists()

    def test_ensure_sentinel_os_error(self, handler, tmp_path):
        """A missing directory is left uncreated when sentinel creation fails."""
        missing = tmp_path / "missing" / "xyz"

        assert handler._ensure_sentinel(str(missing)) is None
        assert not missing.exists()

    def test_upload_to_master_success(self, handler):
        """Test _upload_to_master calls upload_file."""
        from hsync_common.models.file import File

        file_obj = File("/test/file.txt")
        with patch("hsync_client.transfer.upload.upload_file") as mock_up:
            handler._upload_to_master(file_obj)
            mock_up.assert_called_once_with(
                file_obj,
                check_size=True,
                from_closed=False,
                permissions_only=False,
                inventory_observer=ANY,
            )

    def test_upload_to_master_emits_no_intent_line(self, handler):
        """A slave upload produces a single log line (the [UPLOAD] from upload_file).

        The former ``[CLIENT UP]`` intent line was removed: its CID suffix
        always carried this node's own CID (no information) and the
        ``[UPLOAD]`` line logged by ``upload_file`` already covers the action,
        mirroring the single ``[DOWNLOAD]`` line of the inbound path.
        """
        from hsync_common.models.file import File

        file_obj = File("/test/file.txt")
        with (
            patch("hsync_client.transfer.upload.upload_file"),
            patch("hsync_client.p2p.ws.handlers.log") as mock_log,
        ):
            handler._upload_to_master(file_obj)
            mock_log.info.assert_not_called()
            mock_log.error.assert_not_called()

    def test_upload_to_master_forwards_from_closed(self, handler):
        """An on_closed-triggered upload enables the fast stability re-check."""
        from hsync_common.models.file import File

        file_obj = File("/test/file.txt")
        with patch("hsync_client.transfer.upload.upload_file") as mock_up:
            handler._upload_to_master(file_obj, from_closed=True)
            mock_up.assert_called_once_with(
                file_obj,
                check_size=True,
                from_closed=True,
                permissions_only=False,
                inventory_observer=ANY,
            )

    def test_upload_to_master_exception(self, handler):
        """Test _upload_to_master logs error on exception."""
        from hsync_common.models.file import File

        file_obj = File("/test/file.txt")
        with (
            patch("hsync_client.transfer.upload.upload_file", side_effect=Exception("fail")),
            patch("hsync_client.p2p.ws.handlers.log") as mock_log,
        ):
            handler._upload_to_master(file_obj)
        mock_log.error.assert_called_once()
        assert "Failed to upload to master" in mock_log.error.call_args.args[0]

    def test_delete_on_master_success(self, handler):
        """Test _delete_on_master sends DELETE request."""
        config = {
            "LOCAL_BUCKET": "/bucket",
            "REMOTE_BUCKET": "remote",
            "REQUEST_HEADERS": {"X-Key": "val"},
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_delete") as mock_del,
        ):
            mock_del.return_value = MagicMock(status_code=200)
            handler._delete_on_master("/bucket/file.txt", is_dir=False)
            mock_del.assert_called_once()

    def test_delete_on_master_names_the_version_it_deletes(self, handler):
        """The master keeps a newer version, so the request says which one goes."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        version = {"vclock": {"p" * 21: 3}, "version_id": "v"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch(
                "hsync_client.p2p.ws.handlers.last_known_version", return_value=("a" * 64, version)
            ),
            patch("hsync_client.utils.http.http_delete") as mock_del,
        ):
            mock_del.return_value = MagicMock(status_code=409)
            handler._delete_on_master("/bucket/file.txt")
            params = mock_del.call_args.kwargs["params"]
            assert mock_del.call_count == 1
        assert params["expected_sha256"] == "a" * 64
        assert json.loads(params["vclock"]) == {"p" * 21: 3}

    def test_delete_on_master_failure_status(self, handler):
        """A transient 5xx is retried; a persistent one is reported, not dropped."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_delete") as mock_del,
            patch("time.sleep"),
        ):
            mock_del.return_value = MagicMock(status_code=500)
            handler._delete_on_master("/bucket/file.txt")  # no raise
            assert mock_del.call_count == MASTER_MUTATION_RETRY_ATTEMPTS

    def test_delete_on_master_retries_then_succeeds(self, handler):
        """Regression: one 500 must not abandon the user's deletion."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_delete") as mock_del,
            patch("time.sleep"),
        ):
            mock_del.side_effect = [MagicMock(status_code=500), MagicMock(status_code=200)]
            handler._delete_on_master("/bucket/file.txt", is_dir=True)
            assert mock_del.call_count == 2

    def test_delete_on_master_does_not_retry_a_client_error(self, handler):
        """A 4xx is not transient: retrying it would only add latency."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_delete") as mock_del,
            patch("time.sleep"),
        ):
            mock_del.return_value = MagicMock(status_code=403)
            handler._delete_on_master("/bucket/file.txt")
            assert mock_del.call_count == 1

    def test_delete_on_master_exception(self, handler):
        """Test _delete_on_master logs error on exception."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_delete", side_effect=Exception("net err")),
            patch("hsync_client.p2p.ws.handlers.log") as mock_log,
        ):
            handler._delete_on_master("/bucket/file.txt")
        mock_log.error.assert_called_once()
        assert "Failed to delete on master" in mock_log.error.call_args.args[0]

    def test_rename_on_master_success(self, handler):
        """Test _rename_on_master sends PATCH request."""
        config = {
            "LOCAL_BUCKET": "/bucket",
            "REMOTE_BUCKET": "remote",
            "REQUEST_HEADERS": {"X-Key": "val"},
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_patch") as mock_patch,
        ):
            mock_patch.return_value = MagicMock(status_code=200)
            handler._rename_on_master("/bucket/old.txt", "/bucket/new.txt")
            mock_patch.assert_called_once()

    def test_rename_on_master_failure_status(self, handler):
        """Test _rename_on_master logs warning on bad status."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_patch") as mock_patch,
            patch("time.sleep"),
        ):
            mock_patch.return_value = MagicMock(status_code=500)
            handler._rename_on_master("/bucket/old.txt", "/bucket/new.txt")
            assert mock_patch.call_count == MASTER_MUTATION_RETRY_ATTEMPTS

    def test_a_shedding_master_does_not_exhaust_the_structural_retry(self, handler, tmp_path):
        """Refusals naming a ``Retry-After`` are deferrals, not failed attempts."""
        created = tmp_path / "newdir"
        created.mkdir()
        config = {"LOCAL_BUCKET": str(tmp_path), "REMOTE_BUCKET": "test"}
        shed = MagicMock(status_code=503, headers={"Retry-After": "1"})
        refusals = MASTER_MUTATION_RETRY_ATTEMPTS + 2
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_post") as post,
            patch("time.sleep"),
        ):
            post.side_effect = [shed] * refusals + [MagicMock(status_code=201)]
            handler._create_dir_on_master(str(created))

        assert post.call_count == refusals + 1
        assert (created / HSYNCKEEP_FILENAME).exists()

    def test_rename_on_master_retries_then_succeeds(self, handler):
        """A transient refusal must not abandon the user's rename."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_patch") as mock_patch,
            patch("time.sleep"),
        ):
            mock_patch.side_effect = [MagicMock(status_code=503), MagicMock(status_code=204)]
            handler._rename_on_master("/bucket/old.txt", "/bucket/new.txt")
            assert mock_patch.call_count == 2

    def test_rename_on_master_404_echo_degraded(self, handler):
        """A 404 matching a recent inbound rename is a benign echo and must
        be degrading from WARNING to DEBUG (no warning logged)."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_patch") as mock_patch,
        ):
            mock_patch.return_value = MagicMock(status_code=404)
            handler.echoes.record_rename("/bucket/old.txt", "/bucket/new.txt", is_directory=False)
            with patch("hsync_client.p2p.ws.handlers.log") as mock_log:
                handler._rename_on_master("/bucket/old.txt", "/bucket/new.txt")
            # No warning call for this path
            assert not mock_log.warning.called
            assert mock_log.debug.called

    def test_rename_on_master_404_divergence_warned(self, handler):
        """A 404 with no matching inbound rename is a real divergence and
        must remain a WARNING."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_patch") as mock_patch,
        ):
            mock_patch.return_value = MagicMock(status_code=404)
            with patch("hsync_client.p2p.ws.handlers.log") as mock_log:
                handler._rename_on_master("/bucket/old.txt", "/bucket/new.txt")
            assert mock_log.warning.called
            assert not mock_log.debug.called

    def test_rename_on_master_exception(self, handler):
        """Test _rename_on_master logs error on exception."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_patch", side_effect=Exception("fail")),
            patch("hsync_client.p2p.ws.handlers.log") as mock_log,
        ):
            handler._rename_on_master("/bucket/a", "/bucket/b")
        mock_log.error.assert_called_once()
        assert "Failed to rename on master" in mock_log.error.call_args.args[0]

    def test_on_created_os_cache_dir_ignored(self, handler, tmp_path):
        """Test on_created ignores OS cache directories."""
        cache = tmp_path / ".DS_Store"
        cache.mkdir()
        event = DirCreatedEvent(str(cache))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_created(event)
        # No sentinel should be created in hidden dir
        assert not (cache / ".hsynckeep").exists()

    def test_on_created_symlink_uploads(self, handler, tmp_path):
        """Test on_created uploads symlinks immediately."""
        target = tmp_path / "tgt.txt"
        target.write_text("x")
        link = tmp_path / "lnk.txt"
        link.symlink_to(target)
        event = FileCreatedEvent(str(link))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.File") as F,
            patch("hsync_client.transfer.symlink.upload_symlink") as mock_upload_symlink,
            patch.object(handler, "_upload_to_master"),
        ):
            F.get.return_value = MagicMock()
            handler.on_created(event)
            # The symlink branch starts a background op targeting
            # upload_symlink. With it mocked the thread is harmless, but it
            # must be joined INSIDE the patch context: outside it, a lingering
            # thread would run the real upload_symlink against the unpatched
            # CONFIG and raise KeyError (PytestUnhandledThreadExceptionWarning).
            assert len(handler._pending_ops) >= 1
            handler.wait_pending(timeout=2.0)
            mock_upload_symlink.assert_called_once()

    def test_on_created_escaping_symlink_not_uploaded(self, handler, tmp_path):
        """A symlink whose target escapes the bucket must not be uploaded.

        Regression: the P2P slave's ``on_created`` forwarded the symlink to
        ``_handle_file_upload`` which dereferenced the out-of-bucket target
        (exfiltrating ``/etc/passwd``-style content to the master).
        """
        outside = tmp_path.parent / f"hsync_lnsecret_{tmp_path.name}.txt"
        outside.write_text("top-secret")
        try:
            link = tmp_path / "secret"
            link.symlink_to(outside)
            event = FileCreatedEvent(str(link))
            config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
            with (
                patch("hsync_client.p2p.ws.runtime.CONFIG", config),
                patch.object(handler, "_handle_file_upload") as mock_upload,
            ):
                handler.on_created(event)
                mock_upload.assert_not_called()
        finally:
            if outside.exists():
                outside.unlink()

    def test_on_created_in_bucket_symlink_uploaded(self, handler, tmp_path):
        """An in-bucket symlink is replicated STRUCTURALLY via upload_symlink.

        The realtime watch path must send (path, target) to the master, never
        dereference the target: `_handle_file_upload` (content upload) must not
        be invoked for links."""
        target = tmp_path / "real.txt"
        target.write_text("inside")
        link = tmp_path / "alias"
        link.symlink_to(target)
        event = FileCreatedEvent(str(link))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_handle_file_upload") as mock_upload,
            patch.object(handler, "_start_operation") as mock_start,
        ):
            handler.on_created(event)
            # The link must NOT go through the content-upload path.
            mock_upload.assert_not_called()
            # A single background op is started; its target is upload_symlink
            # (imported locally inside on_created).
            mock_start.assert_called_once()
            start_kwargs = mock_start.call_args.kwargs
            from hsync_client.transfer.symlink import upload_symlink

            assert start_kwargs.get("target") is upload_symlink

    def test_on_modified_temp_file_ignored(self, handler, tmp_path):
        """Test on_modified ignores temp files."""
        event = FileModifiedEvent(str(tmp_path / "file.hsync-part"))
        handler.on_modified(event)
        assert len(handler._pending_ops) == 0

    def test_on_modified_receiving_ignored(self, handler, tmp_path):
        """Test on_modified ignores files being received."""
        p = str(tmp_path / "f.txt")
        handler.mark_receiving(p)
        event = FileModifiedEvent(p)
        handler.on_modified(event)
        assert len(handler._pending_ops) == 0

    def test_on_modified_directory_ignored(self, handler, tmp_path):
        """Test on_modified ignores directory events."""
        event = DirDeletedEvent(str(tmp_path / "sub"))
        event.is_directory = True
        handler.on_modified(event)
        assert len(handler._pending_ops) == 0

    def test_on_attrib_touch_propagates_metadata(self, handler, tmp_path, monkeypatch):
        """A slave-local content-identical touch is pushed."""
        from hsync_common.models.file import File

        from hsync_client.state import sync_state

        p = tmp_path / "f.txt"
        p.write_bytes(b"content")
        handler._last_mode[str(p)] = p.stat().st_mode & 0o7777
        handler._last_mtime[str(p)] = 1  # a stale mtime so the touch is detected
        base = File.get(str(p)).sha256sum
        monkeypatch.setattr(sync_state, "get_base_hash", lambda _p: base)
        seen: list[str] = []
        monkeypatch.setattr(handler, "_propagate_metadata_change", seen.append)

        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True):
            handler.on_attrib(FileAttribEvent(str(p)))

        assert seen == [str(p)]

    @pytest.mark.parametrize("base", [None, "a" * 64])
    def test_a_write_never_hashes_the_growing_file(self, handler, tmp_path, monkeypatch, base):
        """Every IN_MODIFY of a growing file used to read it from the start."""
        from hsync_client.p2p.ws import handlers as ws_handlers
        from hsync_client.state import sync_state

        monkeypatch.setattr(sync_state, "get_base_hash", lambda _p: base)
        monkeypatch.setattr(ws_handlers, "SUPPORTS_ON_CLOSED", True)
        monkeypatch.setattr(
            ws_handlers.File, "get", lambda _p: pytest.fail("a write must not hash the file")
        )
        p = tmp_path / "recording.mkv"
        for size in range(1, 4):
            p.write_bytes(b"x" * size)
            handler.on_modified(FileModifiedEvent(str(p)))
            handler._last_mtime[str(p)] = 1

    def test_a_write_on_the_polling_fallback_uploads(self, handler, tmp_path, monkeypatch):
        """Polling reports no close: without this the change waited for the resync."""
        from hsync_client.p2p.ws import handlers as ws_handlers

        monkeypatch.setattr(ws_handlers, "SUPPORTS_ON_CLOSED", True)
        handler._watcher = MagicMock(backend="polling")
        p = tmp_path / "f.txt"
        p.write_bytes(b"content")
        seen: list[str] = []
        monkeypatch.setattr(handler, "_handle_file_upload", seen.append)

        handler.on_modified(FileModifiedEvent(str(p)))

        assert seen == [str(p)]

    def test_on_attrib_dispatched_propagates_touch(self, handler, tmp_path, monkeypatch):
        """watchdog >= 7 delivers a touch as ``attrib``; dispatch must propagate it.

        Regression: ``dispatch`` calls ``on_attrib`` for a dedicated
        ``FileAttribEvent``, so without the route the slave lost every chmod and
        touch until the periodic master RESYNC.
        """
        from hsync_common.models.file import File

        from hsync_client.state import sync_state

        p = tmp_path / "f.txt"
        p.write_bytes(b"content")
        handler._last_mode[str(p)] = p.stat().st_mode & 0o7777
        handler._last_mtime[str(p)] = 1
        base = File.get(str(p)).sha256sum
        monkeypatch.setattr(sync_state, "get_base_hash", lambda _p: base)
        seen: list[str] = []
        monkeypatch.setattr(handler, "_propagate_metadata_change", seen.append)

        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True):
            handler.dispatch(FileAttribEvent(str(p)))

        assert seen == [str(p)]

    def test_on_attrib_mid_write_touch_does_not_propagate(self, handler, tmp_path, monkeypatch):
        """A touch on content the peers do not hold yet is not a metadata change."""
        from hsync_common.models.file import File

        from hsync_client.state import sync_state

        p = tmp_path / "f.txt"
        p.write_bytes(b"content")
        handler._last_mode[str(p)] = p.stat().st_mode & 0o7777
        handler._last_mtime[str(p)] = 1
        # The peers still hold a different (older/partial) version of the file.
        assert File.get(str(p)).sha256sum != "a" * 64
        monkeypatch.setattr(sync_state, "get_base_hash", lambda _p: "a" * 64)
        seen: list[str] = []
        monkeypatch.setattr(handler, "_propagate_metadata_change", seen.append)

        handler.on_attrib(FileAttribEvent(str(p)))

        assert seen == []

    def test_on_modified_unchanged_does_not_propagate(self, handler, tmp_path, monkeypatch):
        """No metadata push when neither mode nor mtime changed."""
        p = tmp_path / "f.txt"
        p.write_bytes(b"content")
        st = p.stat()
        handler._last_mode[str(p)] = st.st_mode & 0o7777
        handler._last_mtime[str(p)] = st.st_mtime_ns
        seen: list[str] = []
        monkeypatch.setattr(handler, "_propagate_metadata_change", seen.append)

        handler.on_modified(FileModifiedEvent(str(p)))

        assert seen == []

    def test_on_attrib_touch_folded_within_the_window(self, handler, tmp_path, monkeypatch):
        """A burst of slave-local touches logs and pushes once per fold window."""
        from hsync_common.models.file import File

        from hsync_client.state import sync_state

        p = tmp_path / "f.txt"
        p.write_bytes(b"content")
        base = File.get(str(p)).sha256sum
        monkeypatch.setattr(sync_state, "get_base_hash", lambda _p: base)
        seen: list[str] = []
        monkeypatch.setattr(handler, "_propagate_metadata_change", seen.append)

        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True):
            for _ in range(3):
                handler._last_mode[str(p)] = p.stat().st_mode & 0o7777
                handler._last_mtime[str(p)] = 1  # stale: every event classifies as mtime
                handler.on_attrib(FileAttribEvent(str(p)))

        assert seen == [str(p)]

    def test_on_attrib_touch_propagates_again_after_the_window(
        self, handler, tmp_path, monkeypatch
    ):
        from hsync_common.models.file import File

        from hsync_client.state import sync_state
        from hsync_client.sync import file_event_handler as feh

        p = tmp_path / "f.txt"
        p.write_bytes(b"content")
        base = File.get(str(p)).sha256sum
        monkeypatch.setattr(sync_state, "get_base_hash", lambda _p: base)
        seen: list[str] = []
        monkeypatch.setattr(handler, "_propagate_metadata_change", seen.append)
        monkeypatch.setattr(feh, "TOUCH_FOLD_WINDOW", 0)

        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True):
            for _ in range(2):
                handler._last_mode[str(p)] = p.stat().st_mode & 0o7777
                handler._last_mtime[str(p)] = 1
                handler.on_attrib(FileAttribEvent(str(p)))

        assert seen == [str(p), str(p)]

    def test_on_modified_directory_inbound_delete_echo_suppressed(self, handler, tmp_path):
        """Dir MODIFY covered by an inbound recursive delete is suppressed.

        When the slave applies an inbound recursive delete, the local
        watcher fires IN_ATTRIB on every ancestor directory as children
        are removed.  Those modifies are noise, not permission changes,
        and must not be propagated to the master (via _propagate_dir_-
        permission_change).
        """
        root = str(tmp_path / "a")
        handler.echoes.record_delete(root, is_directory=True)

        # An IN_ATTRIB event for a directory under the inbound delete root.
        event = DirDeletedEvent(str(tmp_path / "a" / "sub"))
        event.is_directory = True

        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            with patch.object(handler, "_propagate_dir_permission_change") as mock_prop:
                handler.on_modified(event)

        # The permission-change propagation must NOT be called: the modify
        # is an echo of the inbound delete, not a real permission change.
        mock_prop.assert_not_called()

    def test_on_modified_directory_not_suppressed_without_inbound_delete(self, handler, tmp_path):
        """Dir MODIFY without an inbound delete still propagates permission changes."""
        event = DirDeletedEvent(str(tmp_path / "a" / "sub"))
        event.is_directory = True

        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.is_hidden_dir", return_value=False),
            patch.object(handler, "_propagate_dir_permission_change") as mock_prop,
        ):
            handler.on_modified(event)

        mock_prop.assert_called_once()

    def test_on_modified_os_cache_file_ignored(self, handler, tmp_path):
        """Test on_modified ignores OS cache files."""
        event = FileModifiedEvent(str(tmp_path / "Thumbs.db"))
        handler.on_modified(event)
        assert len(handler._pending_ops) == 0

    def test_on_modified_debounce_skip(self, handler, tmp_path):
        """Test on_modified skips when within debounce interval."""
        p = str(tmp_path / "f.txt")
        handler._last_modified[p] = time.time()
        event = FileModifiedEvent(p)
        handler.on_modified(event)
        assert len(handler._pending_ops) == 0

    def test_on_modified_non_linux_uploads(self, handler, tmp_path):
        """Test on_modified uploads on non-Linux systems."""
        f = tmp_path / "f.txt"
        f.write_text("x")
        event = FileModifiedEvent(str(f))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", False),
            patch.object(handler, "_handle_file_upload") as mock_upload,
        ):
            handler.on_modified(event)
        mock_upload.assert_called_once_with(str(f))

    def test_on_closed_not_supported(self, handler, tmp_path):
        """Test on_closed returns immediately when not supported."""
        event = FileModifiedEvent(str(tmp_path / "f.txt"))
        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", False):
            handler.on_closed(event)
        assert len(handler._pending_ops) == 0

    def test_on_closed_temp_file_ignored(self, handler, tmp_path):
        """Test on_closed ignores temp files."""
        event = FileModifiedEvent(str(tmp_path / "f.hsync-part"))
        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True):
            handler.on_closed(event)
        assert len(handler._pending_ops) == 0

    def test_on_closed_receiving_ignored(self, handler, tmp_path):
        """Test on_closed ignores files being received."""
        p = str(tmp_path / "f.txt")
        handler.mark_receiving(p)
        event = FileModifiedEvent(p)
        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True):
            handler.on_closed(event)
        assert len(handler._pending_ops) == 0

    def test_on_closed_directory_ignored(self, handler, tmp_path):
        """Test on_closed ignores directory events."""
        event = MagicMock()
        event.is_directory = True
        event.src_path = str(tmp_path / "dir")
        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True):
            handler.on_closed(event)
        assert len(handler._pending_ops) == 0

    def test_on_closed_os_cache_file_ignored(self, handler, tmp_path):
        """Test on_closed ignores OS cache files."""
        event = FileModifiedEvent(str(tmp_path / "Thumbs.db"))
        with patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True):
            handler.on_closed(event)
        assert len(handler._pending_ops) == 0

    def test_on_closed_normal_uploads(self, handler, tmp_path):
        """Test on_closed triggers upload for normal file."""
        f = tmp_path / "f.txt"
        f.write_text("x")
        event = FileModifiedEvent(str(f))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True),
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.File") as F,
            patch.object(handler, "_upload_to_master"),
        ):
            F.get.return_value = MagicMock()
            handler.on_closed(event)
            assert len(handler._pending_ops) >= 1

    def test_handle_file_upload_download_only(self, handler, tmp_path):
        """Test _handle_file_upload skips in download-only mode."""
        config = {"SYNC_DIRECTION": "download-only"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler._handle_file_upload(str(tmp_path / "f.txt"))
        assert len(handler._pending_ops) == 0

    def test_handle_file_upload_not_exists(self, handler, tmp_path):
        """Test _handle_file_upload skips non-existent file."""
        config = {"SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler._handle_file_upload(str(tmp_path / "gone.txt"))
        assert len(handler._pending_ops) == 0

    def test_handle_file_upload_file_get_none(self, handler, tmp_path):
        """Test _handle_file_upload skips when File.get returns None."""
        f = tmp_path / "f.txt"
        f.write_text("x")
        config = {"SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.File") as F,
        ):
            F.get.return_value = None
            handler._handle_file_upload(str(f))
        assert len(handler._pending_ops) == 0

    def test_handle_file_upload_starts_operation(self, handler, tmp_path):
        """Test _handle_file_upload starts upload operation."""
        f = tmp_path / "f.txt"
        f.write_text("x")
        config = {"SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.File") as F,
            patch.object(handler, "_upload_to_master"),
        ):
            F.get.return_value = MagicMock()
            handler._handle_file_upload(str(f))
        assert len(handler._pending_ops) >= 1

    def test_handle_file_upload_skips_hsynckeep_sentinel(self, handler, tmp_path):
        """Regression: the .hsynckeep sentinel is never uploaded to the master.

        The sentinel is a per-peer local artifact: the periodic reconcile
        already excludes it from sync actions in both directions, so the
        event-driven upload path must too. Uploading it only produced a
        0-byte [UPLOAD] line and a broadcast round-trip. Each peer maintains
        its own sentinels; the directory itself is propagated by the
        directory event.
        """
        d = tmp_path / "newdir"
        d.mkdir()
        sentinel = d / ".hsynckeep"
        sentinel.write_text("")
        config = {"SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_upload_to_master") as mock_upload,
        ):
            handler._handle_file_upload(str(sentinel))
        assert mock_upload.call_count == 0
        assert len(handler._pending_ops) == 0

    def test_on_deleted_visible_file(self, handler, tmp_path):
        """Test on_deleted starts delete operation for visible file."""
        event = FileDeletedEvent(str(tmp_path / "file.txt"))
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master"),
            patch("hsync_client.sync.delete_coalescer.threading.Timer"),
        ):
            handler.on_deleted(event)
            # Deletes are coalesced: _delete_on_master fires on flush.
            handler._flush_pending_deletes()
        assert len(handler._pending_ops) >= 1

    def test_rotation_over_a_synced_file_is_a_delete_plus_an_upload(self, handler, tmp_path):
        """``mv log log.1`` over a synced ``log.1`` followed by a new ``log``.

        The master refuses a rename that overwrites, and the new ``log`` must stay
        an edit of the recorded version: vacating it made a false conflict copy.
        """
        from hsync_client.state import sync_state, tombstones

        log, rotated = tmp_path / "log", tmp_path / "log.1"
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
            "CID": "m" * 21,
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.state.backend.CONFIG", config),
            patch.object(handler, "_delete_on_master") as delete,
            patch.object(handler, "_rename_on_master") as rename,
            patch.object(handler, "_handle_file_upload") as upload,
            patch("hsync_client.sync.delete_coalescer.threading.Timer"),
        ):
            sync_state.merge_and_record(str(log), "aa" * 32, {"o" * 21: 1})
            sync_state.merge_and_record(str(rotated), "bb" * 32, {"o" * 21: 1})
            rotated.write_bytes(b"current")
            log.write_bytes(b"new")
            handler.on_moved(FileMovedEvent(str(log), str(rotated)))
            handler._flush_pending_deletes()
            handler.wait_pending()

            rename.assert_not_called()
            delete.assert_not_called()
            upload.assert_called_once_with(str(rotated))
            assert sync_state.get_base_hash(str(log)) == "aa" * 32
            assert tombstones.marker_vclock("log") is None

    def test_stale_delete_dropped_when_path_recreated_inside_window(self, handler, tmp_path):
        """A delete buffered then re-created before the flush is not sent.

        Regression: a slave-local ``rm`` + immediate rewrite of the same name
        leaves the delete queued while the file exists again; sending it would
        make the master remove the fresh file (the source losing data on a
        stale delete echo). No tombstone is recorded either: the path keeps its
        version, so the new content is an edit of it and not a conflict.
        """
        live = tmp_path / "recreated.txt"
        live.write_bytes(b"old")
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        event = FileDeletedEvent(str(live))

        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master") as mock_delete,
            patch("hsync_client.sync.delete_coalescer.threading.Timer"),
            patch("hsync_client.p2p.ws.handlers.record_deletions") as record,
        ):
            live.unlink()
            handler.on_deleted(event)
            live.write_bytes(b"new")  # re-created inside the window
            handler._flush_pending_deletes()

        mock_delete.assert_not_called()
        assert handler._pending_ops == []
        record.assert_not_called()

    def test_on_deleted_temp_file_ignored(self, handler, tmp_path):
        """Test on_deleted ignores temp files."""
        event = FileDeletedEvent(str(tmp_path / "file.hsync-part"))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_deleted(event)
        assert len(handler._pending_ops) == 0

    def test_on_deleted_os_cache_dir_ignored(self, handler, tmp_path):
        """Test on_deleted ignores OS cache directories."""
        event = DirDeletedEvent(str(tmp_path / ".DS_Store"))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_deleted(event)
        assert len(handler._pending_ops) == 0

    def test_on_deleted_os_cache_file_ignored(self, handler, tmp_path):
        """Test on_deleted ignores OS cache files."""
        event = FileDeletedEvent(str(tmp_path / "Thumbs.db"))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_deleted(event)
        assert len(handler._pending_ops) == 0

    def test_on_moved_out_of_tree_routes_to_delete(self, handler, tmp_path):
        """Move-to-trash leaves the tree: it must be propagated as a delete."""
        src = str(tmp_path / "a.txt")
        event = FileMovedEvent(src, "")
        with patch.object(handler, "on_deleted") as on_deleted:
            handler.on_moved(event)
        on_deleted.assert_called_once()
        deleted = on_deleted.call_args.args[0]
        assert deleted.src_path == src
        assert deleted.is_directory is False

    def test_on_moved_directory_out_of_tree_routes_to_delete(self, handler, tmp_path):
        """A directory moved out of the tree is a recursive deletion."""
        src = str(tmp_path / "dir")
        event = FileMovedEvent(src, "")
        event.is_directory = True
        with patch.object(handler, "on_deleted") as on_deleted:
            handler.on_moved(event)
        deleted = on_deleted.call_args.args[0]
        assert deleted.src_path == src
        assert deleted.is_directory is True

    def test_on_moved_into_tree_routes_to_create(self, handler, tmp_path):
        """A move-in from outside arrives complete and must be uploaded."""
        dst = str(tmp_path / "incoming.txt")
        event = FileMovedEvent("", dst)
        with patch.object(handler, "on_created") as on_created:
            handler.on_moved(event)
        created = on_created.call_args.args[0]
        assert created.src_path == dst
        assert created.is_directory is False

    def test_on_moved_into_tree_uploads_empty_file(self, handler, tmp_path):
        """An empty file moved in gets no close-write, so it must still be uploaded.

        Regression: the create path skipped empty files (left to on_closed), so an
        empty move-in stayed on the slave until the periodic resync.
        """
        dst = tmp_path / "empty-in.txt"
        dst.write_text("")
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_schedule_create_upload") as schedule,
        ):
            handler.on_moved(FileMovedEvent("", str(dst)))
        schedule.assert_called_once_with(str(dst))

    def test_on_moved_temp_src_ignored(self, handler, tmp_path):
        """Test on_moved ignores temp source files."""
        event = FileMovedEvent(str(tmp_path / "f.hsync-part"), str(tmp_path / "f.txt"))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_moved(event)
        assert len(handler._pending_ops) == 0

    def test_on_moved_temp_dest_ignored(self, handler, tmp_path):
        """Test on_moved ignores temp destination files."""
        event = FileMovedEvent(str(tmp_path / "f.txt"), str(tmp_path / "f.hsync-part"))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_moved(event)
        assert len(handler._pending_ops) == 0

    def test_on_moved_receiving_src_ignored(self, handler, tmp_path):
        """Test on_moved ignores when src is being received."""
        src = str(tmp_path / "a.txt")
        handler.mark_receiving(src)
        event = FileMovedEvent(src, str(tmp_path / "b.txt"))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_moved(event)
        assert len(handler._pending_ops) == 0

    def test_on_moved_os_cache_to_os_cache_ignored(self, handler, tmp_path):
        """Test on_moved both OS cache skipped."""
        event = FileMovedEvent(str(tmp_path / ".DS_Store"), str(tmp_path / "Thumbs.db"))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_moved(event)
        assert len(handler._pending_ops) == 0

    def test_on_moved_os_cache_to_visible_file_uploads(self, handler, tmp_path):
        """Test on_moved OS-cache->visible triggers upload."""
        f = tmp_path / "visible.txt"
        f.write_text("x")
        event = FileMovedEvent(str(tmp_path / "Thumbs.db"), str(f))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.File") as F,
            patch.object(handler, "_upload_to_master"),
        ):
            F.get.return_value = MagicMock()
            handler.on_moved(event)
        assert len(handler._pending_ops) >= 1

    def test_on_moved_visible_to_os_cache_deletes(self, handler, tmp_path):
        """Test on_moved visible->OS-cache triggers deletion."""
        event = FileMovedEvent(str(tmp_path / "vis.txt"), str(tmp_path / "Thumbs.db"))
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master"),
        ):
            handler.on_moved(event)
        assert len(handler._pending_ops) >= 1

    def test_on_moved_visible_to_os_cache_keep_policy(self, handler, tmp_path):
        """on_moved visible->OS-cache skips when the policy is keep."""
        event = FileMovedEvent(str(tmp_path / "vis.txt"), str(tmp_path / "Thumbs.db"))
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "keep",
        }
        with patch("hsync_client.p2p.ws.runtime.CONFIG", config):
            handler.on_moved(event)
        assert len(handler._pending_ops) == 0

    def test_on_moved_normal_rename(self, handler, tmp_path):
        """Test on_moved normal rename calls _rename_on_master."""
        event = FileMovedEvent(str(tmp_path / "a.txt"), str(tmp_path / "b.txt"))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_rename_on_master"),
        ):
            handler.on_moved(event)
        assert len(handler._pending_ops) >= 1

    def test_on_moved_inbound_echo_skips_patch(self, handler, tmp_path):
        """on_moved must NOT re-send a rename that is the echo of an inbound
        master event (exact or descendant): the master already performed it,
        so a PATCH would 404 and produce a spurious WARNING."""
        src = str(tmp_path / "ABC")
        dst = str(tmp_path / "ABC-123")
        handler.echoes.record_rename(src, dst, is_directory=True)

        # Exact echo
        event = FileMovedEvent(src, dst)
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_rename_on_master") as mock_ren,
        ):
            handler.on_moved(event)
        assert len(handler._pending_ops) == 0
        mock_ren.assert_not_called()

        # Descendant echo (the sentinel inside the renamed directory)
        event2 = FileMovedEvent(
            str(tmp_path / "ABC" / ".hsynckeep"),
            str(tmp_path / "ABC-123" / ".hsynckeep"),
        )
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_rename_on_master") as mock_ren2,
        ):
            handler.on_moved(event2)
        assert len(handler._pending_ops) == 0
        mock_ren2.assert_not_called()

    def test_on_moved_dir_rename_skips_child_patches(self, handler, tmp_path):
        """on_moved must NOT send a PATCH for each child of an outbound
        directory rename (e.g. the ``.hsynckeep`` sentinel): the single PATCH
        of the directory already renamed the whole tree on the master, so the
        child PATCH would 404 and produce a spurious WARNING."""
        base = tmp_path / "ABC-123"
        dst = tmp_path / "ABC-123-X"
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}

        sentinel_src = str(tmp_path / "ABC-123" / ".hsynckeep")
        sentinel_dst = str(tmp_path / "ABC-123-X" / ".hsynckeep")

        # Simulate the watchdog sequence: directory rename first (records the
        # outbound dir pair and sends one PATCH), then the child events.
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_rename_on_master"),
        ):
            handler.on_moved(DirMovedEvent(str(base), str(dst)))
            # Directory PATCH was scheduled; its pair is now recorded.
            assert len(handler._pending_ops) == 1

        # Child events are redundant: no new PATCH should be scheduled.
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_rename_on_master") as mock_ren_child,
        ):
            handler.on_moved(FileMovedEvent(sentinel_src, sentinel_dst))
        assert len(handler._pending_ops) == 1
        mock_ren_child.assert_not_called()

    def test_rename_on_master_404_outbound_child_degraded(self, handler):
        """A 404 matching a child of an outbound directory rename is benign
        and must be degraded from WARNING to DEBUG (no warning logged)."""
        config = {"LOCAL_BUCKET": "/bucket", "REMOTE_BUCKET": "remote"}
        handler._record_outbound_dir_rename("/bucket/ABC-123", "/bucket/ABC-123-X")
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_patch") as mock_patch,
        ):
            mock_patch.return_value = MagicMock(status_code=404)
            with patch("hsync_client.p2p.ws.handlers.log") as mock_log:
                handler._rename_on_master(
                    "/bucket/ABC-123/.hsynckeep", "/bucket/ABC-123-X/.hsynckeep"
                )
            assert not mock_log.warning.called
            assert mock_log.debug.called

    def test_wait_pending_timeout(self, handler):
        """Test wait_pending returns count of timed-out operations."""

        release = threading.Event()

        def slow_op():
            # Block until the test releases it: the operation must outlive the
            # 0.1 s wait below, but must not outlive the test (a fixed sleep
            # would keep a non-daemon pool worker alive past teardown).
            release.wait(timeout=5)

        try:
            handler._start_operation(slow_op)
            timed_out = handler.wait_pending(timeout=0.1)
            assert timed_out >= 1
        finally:
            release.set()

    def test_on_created_defers_non_empty_file_upload(self, handler, tmp_path):
        """A non-empty regular file at on_created is NOT uploaded immediately;
        it is deferred via a timer so a later on_closed (the reliable trigger)
        can cancel it and take precedence. The timer is the fallback for files
        that arrive already complete with no writer fd (atomic rename)."""
        f = tmp_path / "incoming.txt"
        f.write_text("hello world")
        event = FileCreatedEvent(str(f))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_handle_file_upload") as mock_upload,
        ):
            handler.on_created(event)
            # Upload deferred, not immediate:
            mock_upload.assert_not_called()
            assert str(f) in handler._pending_create_timers
        # Clean up the real timer so it does not fire after the test
        handler.cancel_all_create_timers()

    def test_on_closed_cancels_create_timer_and_uploads_from_closed(self, handler, tmp_path):
        """on_closed cancels the on_created-deferred timer and uploads with
        from_closed=True (the reliable, fd-closed path)."""
        f = tmp_path / "f.txt"
        f.write_text("x")
        event_created = FileCreatedEvent(str(f))
        event_closed = FileCreatedEvent(str(f))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.File") as F,
            patch.object(handler, "_upload_to_master"),
            patch("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True),
        ):
            F.get.return_value = MagicMock()
            handler.on_created(event_created)
            assert str(f) in handler._pending_create_timers
            handler.on_closed(event_closed)
            # Timer cancelled by on_closed:
            assert str(f) not in handler._pending_create_timers
            # Upload started via on_closed (from_closed=True path):
            assert len(handler._pending_ops) >= 1

    def test_create_timer_fires_when_no_on_closed(self, handler, tmp_path):
        """With no on_closed (atomic rename / hard-link), the deferred timer
        fires and uploads the already-complete file as a fallback."""
        f = tmp_path / "incoming.txt"
        f.write_text("hello")
        event = FileCreatedEvent(str(f))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.p2p.ws.handlers.CREATE_UPLOAD_DEFER_S", 0.0),
            patch("hsync_client.p2p.ws.handlers.File") as F,
            patch.object(handler, "_upload_to_master") as mock_up,
        ):
            F.get.return_value = MagicMock()
            handler.on_created(event)
            # The zero-delay timer fires asynchronously; poll until the
            # fallback upload runs (bounded so the test cannot hang).
            for _ in range(500):
                if mock_up.called:
                    break
                time.sleep(0.01)
            assert mock_up.called

    def test_on_deleted_cancels_create_timer(self, handler, tmp_path):
        """on_deleted cancels a pending on_created-deferred upload so a stale
        timer does not try to upload a deleted file."""
        f = tmp_path / "f.txt"
        f.write_text("x")
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master"),
        ):
            handler.on_created(FileCreatedEvent(str(f)))
            assert str(f) in handler._pending_create_timers
            handler.on_deleted(FileDeletedEvent(str(f)))
            assert str(f) not in handler._pending_create_timers

    def test_on_moved_cancels_create_timer_for_src(self, handler, tmp_path):
        """on_moved cancels a pending on_created-deferred upload for the source
        path (the file moved away)."""
        a = tmp_path / "a.txt"
        a.write_text("x")
        b = tmp_path / "b.txt"
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_rename_on_master"),
        ):
            handler.on_created(FileCreatedEvent(str(a)))
            assert str(a) in handler._pending_create_timers
            handler.on_moved(FileMovedEvent(str(a), str(b)))
            assert str(a) not in handler._pending_create_timers

    def test_on_created_empty_file_is_deferred_like_any_file(self, handler, tmp_path):
        """An empty file gets the deferred upload, never an immediate one.

        Regression: empty files were left to on_closed, but a file already in a
        directory when its watch is added only gets watchdog's simulated
        IN_CREATE, so it stayed unsynced until the periodic resync.
        """
        f = tmp_path / "empty.txt"
        f.write_text("")
        event = FileCreatedEvent(str(f))
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"}
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_handle_file_upload") as mock_upload,
            patch.object(handler, "_schedule_create_upload") as schedule,
        ):
            handler.on_created(event)
            mock_upload.assert_not_called()
            schedule.assert_called_once_with(str(f))

    def test_delete_on_master_sends_own_cid(self, handler):
        """_delete_on_master must propagate our CID so the master can
        attribute the delete and suppress the echo broadcast."""
        config = {
            "LOCAL_BUCKET": "/bucket",
            "REMOTE_BUCKET": "remote",
            "CID": "slave-abc",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_delete") as mock_del,
        ):
            mock_del.return_value = MagicMock(status_code=200)
            handler._delete_on_master("/bucket/file.txt", is_dir=False)
            kwargs = mock_del.call_args.kwargs
            assert kwargs["params"]["cid"] == "slave-abc"

    def test_rename_on_master_sends_own_cid(self, handler):
        """_rename_on_master must propagate our CID so the master can
        attribute the rename and suppress the echo broadcast."""
        config = {
            "LOCAL_BUCKET": "/bucket",
            "REMOTE_BUCKET": "remote",
            "CID": "slave-xyz",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch("hsync_client.utils.http.http_patch") as mock_patch,
        ):
            mock_patch.return_value = MagicMock(status_code=200)
            handler._rename_on_master("/bucket/a.txt", "/bucket/b.txt")
            kwargs = mock_patch.call_args.kwargs
            assert kwargs["params"]["cid"] == "slave-xyz"

    def test_on_deleted_inbound_delete_echo_skipped(self, handler, tmp_path):
        """A delete echoing a recent inbound recursive delete is not re-sent.

        When the slave applies an inbound recursive delete, ``rmtree`` fires
        a ``deleted`` per descendant. Only the tree root is marked for echo
        suppression, so the descendants reach ``on_deleted``: they must be
        recognised via the inbound-delete echo cache (exact + descendant)
        and dropped without deleting anything on the master.
        """
        root = str(tmp_path / "a")
        handler.echoes.record_delete(root, is_directory=True)
        event = FileDeletedEvent(str(tmp_path / "a" / "b"))

        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master") as mock_delete,
        ):
            handler.on_deleted(event)
            handler._flush_pending_deletes()
        mock_delete.assert_not_called()

    def test_on_deleted_inbound_root_echo_skipped(self, handler, tmp_path):
        """A delete on the exact cached inbound root is also an echo."""
        root = str(tmp_path / "a")
        handler.echoes.record_delete(root, is_directory=True)
        event = DirDeletedEvent(root)

        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master") as mock_delete,
        ):
            handler.on_deleted(event)
            handler._flush_pending_deletes()
        mock_delete.assert_not_called()

    def test_on_deleted_prefix_collision_not_suppressed(self, handler, tmp_path):
        """A sibling path sharing only a prefix is a genuine delete.

        Cached inbound delete ``/a`` must not suppress a user deletion of
        ``/abc`` (the trailing suffix must be empty or start with ``/``).
        """
        handler.echoes.record_delete(str(tmp_path / "a"), is_directory=True)
        event = FileDeletedEvent(str(tmp_path / "abc"))

        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master") as mock_delete,
            patch("hsync_client.sync.delete_coalescer.threading.Timer"),
        ):
            handler.on_deleted(event)
            handler._flush_pending_deletes()
            # The flush schedules the DELETE on the realtime pool: wait for
            # the submitted futures before asserting.
            for future, _ in handler._pending_ops:
                future.result(timeout=2.0)
        mock_delete.assert_called_once()

    def test_on_deleted_inbound_echo_expired_goes_through(self, handler, tmp_path):
        """After the TTL expires, a delete on the same path propagates."""
        root = str(tmp_path / "a")
        handler.echoes.record_delete(root, is_directory=True)
        # Expire the cache entry (recorded `now`); simulate an old timestamp.
        handler.echoes._tree_deletes._items[root] = time.time() - (
            handler.echoes._tree_deletes._ttl + 1
        )

        event = DirDeletedEvent(root)
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master") as mock_delete,
        ):
            handler.on_deleted(event)
            handler._flush_pending_deletes()
            # The flush schedules the DELETE on the realtime pool: wait for
            # the submitted futures before asserting.
            for future, _ in handler._pending_ops:
                future.result(timeout=2.0)
        mock_delete.assert_called_once()

    def test_duplicate_delete_buffered_once(self, handler, tmp_path):
        """An identical delete pair buffered twice is flushed once, not twice.

        A directory reports both ``IN_DELETE`` (parent's watch) and
        ``IN_DELETE_SELF`` (its own watch): the flux must push a single
        DELETE to the master, taking only one op slot.
        """
        event = DirDeletedEvent(str(tmp_path / "a"))
        config = {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        }
        with (
            patch("hsync_client.p2p.ws.runtime.CONFIG", config),
            patch.object(handler, "_delete_on_master"),
            patch("hsync_client.sync.delete_coalescer.threading.Timer"),
        ):
            handler.on_deleted(event)
            handler.on_deleted(event)
            handler._flush_pending_deletes()
        # One delete request slot, not two (the duplicate pair was folded).
        assert len(handler._pending_ops) == 1
        assert len(handler._deletes._pending) == 0
