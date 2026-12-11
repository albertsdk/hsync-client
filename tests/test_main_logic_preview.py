"""
Tests for hsync_client.main_logic module - Preview functionality.

Contains TestRunPreview class.
"""

from unittest.mock import MagicMock, patch

import pytest

from hsync_client.main_logic import _run_preview


@pytest.fixture(autouse=True)
def _static_folder():
    """Keep the preview off the real state store unless a test targets it.

    The preview now reads the folder's availability and plans the markers the run
    would mint; the cases below model a healthy, already-tracked folder with
    nothing offline-deleted, so only the parts each test patches vary.
    """
    from hsync_client.state_backend import FolderAvailability

    with (
        patch(
            "hsync_client.preview.bucket_availability",
            return_value=FolderAvailability.available,
        ),
        patch("hsync_client.preview.plan_offline_deletions") as plan,
        patch("hsync_client.preview.simulate_cycle_tombstones", return_value={}),
    ):
        plan.return_value.entries = []
        plan.return_value.tracked = 0
        plan.return_value.present = 0
        yield


class TestRunPreview:
    """Tests for _run_preview function."""

    def test_a_failure_after_the_probe_reports_a_failed_outcome(self):
        events: list[tuple[str, dict]] = []

        def capture(name, **payload):
            events.append((name, payload))

        with (
            patch("hsync_client.preview.get_files_local", side_effect=RuntimeError("boom")),
            patch("hsync_client.preview.clear_sha256_cache"),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.emit_event", side_effect=capture),
        ):
            assert _run_preview(MagicMock()) is True

        end = next(payload for name, payload in events if name == "comparison_end")
        assert end["outcome"] == "failed"
        assert any(name == "error" for name, _payload in events)

    def test_preview_with_no_files(self):
        """Test preview with no files to sync."""
        mock_logger = MagicMock()

        config = {
            "P2P_MODE": False,
        }

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[]),
        ):
            _run_preview(mock_logger)

            # Should log preview start and end
            assert any("Preview" in str(call) for call in mock_logger.info.call_args_list)

    def test_preview_with_downloads(self, tmp_path):
        """Test preview showing files to download."""
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()

        config = {
            "P2P_MODE": False,
        }

        # Create a download action
        file_obj = File(str(tmp_path / "test.txt"))
        file_obj.size = 1024
        download_action = SyncAction(file_obj, SyncActionName.download)

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[download_action]),
        ):
            _run_preview(mock_logger)

            # Should log download action
            assert any("TO DOWNLOAD" in str(call) for call in mock_logger.info.call_args_list)

    def test_preview_hides_deletions_under_the_keep_policy(self, tmp_path):
        """`keep` never applies a deletion: the preview must not promise one."""
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()
        config = {"P2P_MODE": False, "DELETION_POLICY": "keep"}
        file_obj = File(str(tmp_path / "gone.txt"))
        file_obj.size = 12
        delete_action = SyncAction(file_obj, SyncActionName.delete)

        events: list[tuple[str, dict]] = []

        def _emit(event, **payload) -> None:
            events.append((str(getattr(event, "value", event)), payload))

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[delete_action]),
            patch("hsync_client.preview.emit_event", _emit),
            patch("hsync_client.plan_events.emit_event", _emit),
        ):
            _run_preview(mock_logger)

        assert not any("TO DELETE" in str(call) for call in mock_logger.info.call_args_list)
        assert any("0 deletes" in str(call) for call in mock_logger.info.call_args_list), (
            "the summary must count the skipped deletions as zero"
        )
        # The plan dropped them: the front-end is told how many, and why.
        skipped = [
            {key: value for key, value in payload.items() if key != "comparison_id"}
            for name, payload in events
            if name == "preview_skipped"
        ]
        assert skipped == [
            {"reason": "deletion_policy", "count": 1, "size": 12},
        ]
        assert not any(name == "file_status" for name, _payload in events)

    def test_preview_warns_when_the_mass_deletion_guard_would_pause(self, tmp_path):
        """A plan the guard would block is reported, not promised as a wipe."""
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()
        config = {
            "P2P_MODE": False,
            "DELETION_POLICY": "propagate",
            "MASS_DELETE_GUARD": True,
            "MASS_DELETE_THRESHOLD": 1,
        }
        local = [File(str(tmp_path / "kept.txt")), File(str(tmp_path / "gone.txt"))]
        remote = [File(str(tmp_path / "kept.txt"))]
        delete_action = SyncAction(local[1], SyncActionName.delete)
        events: list[tuple[str, dict]] = []

        def _emit(event, **payload) -> None:
            events.append((str(getattr(event, "value", event)), payload))

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.sync.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=local),
            patch("hsync_client.preview.get_files_remote", return_value=remote),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[delete_action]),
            patch("hsync_client.preview.emit_event", _emit),
            patch("hsync_client.plan_events.emit_event", _emit),
        ):
            _run_preview(mock_logger)

        warnings = [
            {key: value for key, value in payload.items() if key != "comparison_id"}
            for name, payload in events
            if name == "preview_warning"
        ]
        assert warnings == [
            {"reason": "mass_delete_guard", "deletes": 1, "local": 2, "side": "local"}
        ]

    def test_preview_stays_quiet_when_the_guard_does_not_trip(self, tmp_path):
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()
        config = {
            "P2P_MODE": False,
            "DELETION_POLICY": "propagate",
            "LOCAL_BUCKET": str(tmp_path),
        }
        local = [File(str(tmp_path / "kept.txt")), File(str(tmp_path / "gone.txt"))]
        remote = [File(str(tmp_path / "kept.txt"))]
        delete_action = SyncAction(local[1], SyncActionName.delete)
        events: list[tuple[str, dict]] = []

        def _emit(event, **payload) -> None:
            events.append((str(getattr(event, "value", event)), payload))

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.sync.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=local),
            patch("hsync_client.preview.get_files_remote", return_value=remote),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[delete_action]),
            patch("hsync_client.preview.emit_event", _emit),
            patch("hsync_client.plan_events.emit_event", _emit),
        ):
            _run_preview(mock_logger)

        assert not any(name == "preview_warning" for name, _payload in events)
        assert any(name == "file_status" for name, _payload in events)

    def test_preview_still_shows_deletions_when_propagating(self, tmp_path):
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()
        config = {
            "P2P_MODE": False,
            "DELETION_POLICY": "propagate",
            "LOCAL_BUCKET": str(tmp_path),
        }
        file_obj = File(str(tmp_path / "gone.txt"))
        file_obj.size = 12
        delete_action = SyncAction(file_obj, SyncActionName.delete)

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[delete_action]),
        ):
            _run_preview(mock_logger)

        assert any("TO DELETE" in str(call) for call in mock_logger.info.call_args_list)

    def test_preview_with_uploads(self, tmp_path):
        """Test preview showing files to upload."""
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()

        config = {
            "P2P_MODE": False,
        }

        # Create an upload action
        file_obj = File(str(tmp_path / "upload.txt"))
        file_obj.size = 2048
        upload_action = SyncAction(file_obj, SyncActionName.upload)

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[upload_action]),
        ):
            _run_preview(mock_logger)

            # Should log upload action
            assert any("TO UPLOAD" in str(call) for call in mock_logger.info.call_args_list)

    def test_preview_with_deletes(self, tmp_path):
        """Test preview showing files to delete."""
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()

        config = {
            "P2P_MODE": False,
        }

        # Create a delete action
        file_obj = File(str(tmp_path / "delete.txt"))
        file_obj.size = 512
        delete_action = SyncAction(file_obj, SyncActionName.delete)

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[delete_action]),
        ):
            _run_preview(mock_logger)

            # Should log delete action
            assert any("TO DELETE" in str(call) for call in mock_logger.info.call_args_list)

    def test_preview_with_synced_files(self, tmp_path):
        """An in-sync file is DEBUG detail, but its row still reaches the GUI."""
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()
        events: list[tuple[str, dict]] = []

        config = {
            "P2P_MODE": False,
        }

        # Create a nothing action (already synced)
        file_obj = File(str(tmp_path / "synced.txt"))
        file_obj.size = 256
        synced_action = SyncAction(file_obj, SyncActionName.nothing)

        def _emit(event, **payload) -> None:
            events.append((str(getattr(event, "value", event)), payload))

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[synced_action]),
            patch("hsync_client.preview.emit_event", _emit),
            patch("hsync_client.plan_events.emit_event", _emit),
        ):
            _run_preview(mock_logger)

        # The in-sync bulk is DEBUG detail (`-v`) and built lazily, so the line is
        # produced only when the level is enabled and the default preview stays
        # concise: never an INFO row for a file with nothing to do.
        debug_calls = mock_logger.opt.return_value.debug.call_args_list
        assert len(debug_calls) == 1
        template, build_line = debug_calls[0].args
        assert template == "{}"
        assert "SYNCED" in build_line()
        assert not any("SYNCED" in str(call) for call in mock_logger.info.call_args_list)

        # The event is level-independent: it is what renders the row per file.
        # ``synced_at`` is 0 here: this path never reached a recorded base, so the
        # engine reports "no agreement yet" rather than inventing a time.
        rows = [payload for name, payload in events if name == "file_status"]
        assert len(rows) == 1
        assert isinstance(rows[0].pop("comparison_id"), str)
        assert rows == [
            {
                "state": "synced",
                "file": str(tmp_path / "synced.txt"),
                "size": 256,
                "synced_at": 0,
            }
        ]

    def test_preview_detects_renames(self, tmp_path):
        """Test preview detecting rename operations."""
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()

        config = {
            "P2P_MODE": False,
        }

        # Create delete and download actions with same sha256sum (rename)
        old_file = File(str(tmp_path / "old.txt"))
        old_file.size = 1024
        old_file.sha256sum = "abc123"
        delete_action = SyncAction(old_file, SyncActionName.delete)

        new_file = File(str(tmp_path / "new.txt"))
        new_file.size = 1024
        new_file.sha256sum = "abc123"
        download_action = SyncAction(new_file, SyncActionName.download)

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch(
                "hsync_client.preview.get_sync_actions",
                return_value=[delete_action, download_action],
            ),
        ):
            _run_preview(mock_logger)

            # Should log rename action
            assert any("TO RENAME" in str(call) for call in mock_logger.info.call_args_list)

    def test_preview_handles_exception(self):
        """Test preview handling exceptions gracefully."""
        mock_logger = MagicMock()

        config = {
            "P2P_MODE": False,
        }

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch(
                "hsync_client.preview.ensure_hsynckeep_files",
                side_effect=Exception("Test error"),
            ),
        ):
            _run_preview(mock_logger)

            # Should log error
            mock_logger.error.assert_called()

    def test_preview_summary(self, tmp_path):
        """Test preview showing summary statistics."""
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        mock_logger = MagicMock()

        config = {
            "P2P_MODE": False,
        }

        # Create various actions
        actions = [
            SyncAction(File(str(tmp_path / "dl.txt")), SyncActionName.download),
            SyncAction(File(str(tmp_path / "ul.txt")), SyncActionName.upload),
            SyncAction(File(str(tmp_path / "sync.txt")), SyncActionName.nothing),
        ]

        for action in actions:
            action.file.size = 100

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=actions),
        ):
            _run_preview(mock_logger)

            # Should log the summary with the exact action counts.
            summary_calls = [
                str(call) for call in mock_logger.info.call_args_list if "Preview:" in str(call)
            ]
            assert len(summary_calls) == 1
            assert "1 synced, 1 downloads, 1 uploads, 0 deletes, 0 renames" in summary_calls[0]


class TestRunPreviewAuthErrors:
    """Authentication failures surface as ``auth_error`` (not a generic error)
    so the GUI can prompt for the shared password; other failures stay generic."""

    @staticmethod
    def _emitted(exc: Exception) -> list[tuple]:
        mock_logger = MagicMock()
        emitted: list[tuple] = []
        with (
            patch("hsync_client.preview.CONFIG", {"P2P_MODE": True}),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", side_effect=exc),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[]),
            patch(
                "hsync_client.preview.emit_event",
                side_effect=lambda name, **kw: emitted.append((name, kw)),
            ),
        ):
            _run_preview(mock_logger)
        return emitted

    @staticmethod
    def _names(emitted: list[tuple]) -> list:
        return [name for name, _kw in emitted]

    def test_authentication_error_emits_auth_error(self):
        from hsync_client.events import UiEventName
        from hsync_client.exceptions import AuthenticationError

        names = self._names(self._emitted(AuthenticationError(message="Invalid API key")))

        assert UiEventName.auth_error in names
        assert UiEventName.error not in names

    def test_generic_error_stays_generic(self):
        from hsync_client.events import UiEventName

        names = self._names(self._emitted(RuntimeError("boom")))

        assert UiEventName.error in names
        assert UiEventName.auth_error not in names

    def test_connection_failure_is_tagged(self):
        """A connection-level failure is tagged so the GUI can name the cause."""
        from hsync_client.events import UiEventName
        from hsync_client.exceptions import NetworkError

        emitted = self._emitted(NetworkError("connection refused"))
        error_kw = next(kw for name, kw in emitted if name == UiEventName.error)

        assert error_kw["reason"] == "connection"

    def test_server_error_is_not_tagged_as_a_connection_failure(self):
        from hsync_client.events import UiEventName
        from hsync_client.exceptions import ServerError

        emitted = self._emitted(ServerError("500"))
        error_kw = next(kw for name, kw in emitted if name == UiEventName.error)

        assert error_kw["reason"] == ""

    def test_a_missing_bucket_keeps_its_own_reason(self):
        """The preview fails first on a missing share: the GUI must localize it."""
        from hsync_client.events import UiEventName
        from hsync_client.exceptions import BucketMissingError

        emitted = self._emitted(BucketMissingError("Bucket 'barbara' does not exist"))
        error_kw = next(kw for name, kw in emitted if name == UiEventName.error)

        assert error_kw["reason"] == "share_missing"


class TestPreviewFailureLogging:
    """The comparison is retried: one failure must not repeat at ERROR level.

    The client re-runs a comparison whose link dropped, so without this the log
    filled with identical ERROR lines and buried the first cause.
    """

    class _Log:
        def __init__(self) -> None:
            self.calls: list[tuple[str, str]] = []

        def error(self, message: str) -> None:
            self.calls.append(("error", message))

        def debug(self, message: str) -> None:
            self.calls.append(("debug", message))

    def test_the_same_failure_is_reported_once(self):
        from hsync_client.preview import _log_preview_failure, _note_preview_success

        log = self._Log()
        _note_preview_success()
        try:
            _log_preview_failure(log, ConnectionError("the peer is unreachable"))
            _log_preview_failure(log, ConnectionError("the peer is unreachable"))

            assert [kind for kind, _ in log.calls] == ["error", "debug"]

            # A different failure is news again...
            _log_preview_failure(log, ValueError("boom"))
            assert [kind for kind, _ in log.calls] == ["error", "debug", "error"]

            # ...and so is the same one after a comparison that answered.
            _note_preview_success()
            _log_preview_failure(log, ConnectionError("the peer is unreachable"))
            assert [kind for kind, _ in log.calls] == ["error", "debug", "error", "error"]
        finally:
            _note_preview_success()


class TestEmptyDirectoryStatus:
    """An empty directory is reported under its own path, never as its sentinel.

    The sentinel is internal (never user content), so the plan never names it;
    the directory it preserves is user content, so its verdict comes from the
    sentinel identity the peer's listing holds, for the folder row a front-end
    renders.
    """

    @staticmethod
    def _run(events, *, local, remote):
        mock_logger = MagicMock()
        config = {"P2P_MODE": False, "DELETION_POLICY": "propagate", "LOCAL_BUCKET": "/share"}

        def _emit(event, **payload) -> None:
            events.append((str(getattr(event, "value", event)), payload))

        with (
            patch("hsync_client.preview.CONFIG", config),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=local),
            patch("hsync_client.preview.get_files_remote", return_value=remote),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=[]),
            patch("hsync_client.preview.emit_event", _emit),
            patch("hsync_client.plan_events.emit_event", _emit),
        ):
            _run_preview(mock_logger)

    @staticmethod
    def _sentinel(path: str) -> dict:
        return {"filepath": path, "sha256sum": "a" * 64, "size": 0}

    def test_a_synced_empty_directory_is_reported_synced(self):
        events: list[tuple[str, dict]] = []
        self._run(
            events,
            local=[self._sentinel("/share/empty/.hsynckeep")],
            remote=[self._sentinel("empty/.hsynckeep")],
        )

        dirs = [payload for name, payload in events if name == "dir_status"]
        assert [{k: v for k, v in payload.items() if k != "comparison_id"} for payload in dirs] == [
            {"path": "empty", "state": "synced"}
        ]
        assert all(payload.get("comparison_id") for payload in dirs)
        # The sentinel never becomes a file row, so it never enters the counts.
        assert not any(name == "file_status" for name, _payload in events)

    def test_a_local_only_empty_directory_is_reported_to_upload(self):
        events: list[tuple[str, dict]] = []
        self._run(events, local=[self._sentinel("/share/empty/.hsynckeep")], remote=[])

        dirs = [payload for name, payload in events if name == "dir_status"]
        assert [{k: v for k, v in payload.items() if k != "comparison_id"} for payload in dirs] == [
            {"path": "empty", "state": "to_upload"}
        ]
        assert all(payload.get("comparison_id") for payload in dirs)

    def test_a_peer_only_empty_directory_is_reported_to_download(self):
        events: list[tuple[str, dict]] = []
        self._run(events, local=[], remote=[self._sentinel("empty/.hsynckeep")])

        dirs = [payload for name, payload in events if name == "dir_status"]
        assert [{k: v for k, v in payload.items() if k != "comparison_id"} for payload in dirs] == [
            {"path": "empty", "state": "to_download"}
        ]
        assert all(payload.get("comparison_id") for payload in dirs)

    def test_a_plain_file_emits_no_directory_status(self):
        events: list[tuple[str, dict]] = []
        self._run(
            events,
            local=[{"filepath": "/share/plain.txt", "sha256sum": "a" * 64, "size": 3}],
            remote=[{"filepath": "plain.txt", "sha256sum": "a" * 64, "size": 3}],
        )

        assert not any(name == "dir_status" for name, _payload in events)


class TestDeletionVerdicts:
    """A local removal and a remote one are different outcomes for the user."""

    def test_a_remote_removal_is_reported_separately(self, tmp_path):
        from hsync_common.models.file import File
        from hsync_common.models.sync_action import SyncAction, SyncActionName

        events: list[tuple[str, dict]] = []
        local = File(str(tmp_path / "here.txt"))
        local.size = 1
        remote = File(str(tmp_path / "there.txt"))
        remote.size = 2
        actions = [
            SyncAction(local, SyncActionName.delete),
            SyncAction(remote, SyncActionName.delete_remote),
        ]

        with (
            patch(
                "hsync_client.preview.CONFIG",
                {
                    "P2P_MODE": False,
                    "DELETION_POLICY": "propagate",
                    "LOCAL_BUCKET": str(tmp_path),
                },
            ),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.get_sync_actions", return_value=actions),
            patch(
                "hsync_client.preview.emit_event",
                side_effect=lambda name, **kw: events.append((name, kw)),
            ),
            patch(
                "hsync_client.plan_events.emit_event",
                side_effect=lambda name, **kw: events.append((name, kw)),
            ),
        ):
            _run_preview(MagicMock())

        states = {
            payload["file"]: payload["state"] for name, payload in events if name == "file_status"
        }
        assert states[str(tmp_path / "here.txt")] == "to_delete"
        assert states[str(tmp_path / "there.txt")] == "to_delete_remote"


class TestPreviewPlansTheRunTombstones:
    """The preview must plan with the markers the run would converge to."""

    def test_the_simulated_markers_reach_the_planner(self):
        from hsync_client.sync import OfflineDeletionPlan, simulate_cycle_tombstones

        plan = OfflineDeletionPlan(
            existing_paths=[],
            tracked=2,
            present=1,
            entries=[("deadbeef", "abc", {"cid-a": 1})],
        )
        captured: dict = {}

        def _plan_actions(remote_files, local_files, **kw):
            captured.update(kw)
            return []

        with (
            patch("hsync_client.preview.CONFIG", {"P2P_MODE": False}),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.plan_offline_deletions", return_value=plan),
            patch("hsync_client.tombstones.get_payload", return_value={}),
            # The autouse fixture replaces the simulator; this case needs the real
            # one to prove the run's markers reach the planner.
            patch(
                "hsync_client.preview.simulate_cycle_tombstones",
                simulate_cycle_tombstones,
            ),
            patch("hsync_client.preview.get_sync_actions", side_effect=_plan_actions),
        ):
            _run_preview(MagicMock())

        assert "deadbeef" in captured["tombstones"]

    def test_the_remote_guard_is_reported_before_the_rows(self):
        from hsync_client.sync import OfflineDeletionPlan

        plan = OfflineDeletionPlan(
            existing_paths=[],
            tracked=2,
            present=0,
            entries=[("a", "x", {}), ("b", "y", {})],
        )
        events: list[tuple[str, dict]] = []
        captured: dict = {}

        def _plan_actions(remote_files, local_files, **kw):
            captured.update(kw)
            return []

        with (
            patch("hsync_client.preview.CONFIG", {"P2P_MODE": False}),
            patch("hsync_client.preview.ensure_hsynckeep_files"),
            patch("hsync_client.preview.get_files_local", return_value=[]),
            patch("hsync_client.preview.get_files_remote", return_value=[]),
            patch("hsync_client.preview.get_tombstones_remote", return_value={}),
            patch("hsync_client.preview.plan_offline_deletions", return_value=plan),
            patch("hsync_client.preview.get_sync_actions", side_effect=_plan_actions),
            patch(
                "hsync_client.preview.emit_event",
                side_effect=lambda name, **kw: events.append((name, kw)),
            ),
        ):
            _run_preview(MagicMock())

        warnings = [
            {key: value for key, value in payload.items() if key != "comparison_id"}
            for name, payload in events
            if name == "preview_warning"
        ]
        assert warnings == [
            {"reason": "mass_delete_guard", "deletes": 2, "local": 2, "side": "remote"}
        ]
        # The run aborts in this condition, so no marker is simulated for it.
        assert captured["tombstones"] == {}


class TestUnavailableFolderPreview:
    def test_an_unavailable_folder_fails_before_writing_sentinels(self):
        from hsync_client.state_backend import FolderAvailability

        sentinel = MagicMock()
        with (
            patch(
                "hsync_client.preview.bucket_availability",
                return_value=FolderAvailability.marker_missing,
            ),
            patch("hsync_client.preview.ensure_hsynckeep_files", sentinel),
        ):
            available = _run_preview(MagicMock())

        assert available is False
        sentinel.assert_not_called()
