# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Download failure classification: the per-cycle skip-set and the deferral windows.

A download that fails permanently (e.g. the declared size exceeds the configured
cap) must not be retried on every resync cycle within the same sync run; one
that is only *deferred* (the remote copy is not the version the listing
described) must not be re-attempted on every ``modified`` event either, and must
not be reported as a failure until its retry budget is spent.
"""

from unittest.mock import MagicMock, patch

import pytest
from hsync_common.models.file import File

from hsync_client.runtime.errors import PermanentDownloadError
from hsync_client.sync.failures import (
    _download_deferred,
    _is_permanently_failed,
    _permanent_skip_key,
    _reset_download_deferrals,
    _reset_permanent_failures,
)
from hsync_client.sync.update import update_file
from hsync_client.telemetry.events import UiEventName
from tests.sync_owner import patch_sync


@pytest.fixture(autouse=True)
def _clean_skip_set():
    """Ensure a clean skip-set and deferral map before and after each test."""
    _reset_permanent_failures()
    _reset_download_deferrals()
    yield
    _reset_permanent_failures()
    _reset_download_deferrals()


class TestPermanentSkipSet:
    """Unit tests for the per-cycle skip-set helpers."""

    def test_skip_key_is_path_plus_hash(self):
        f = File(filepath="dir/file.txt", sha256sum="abc123", size=10)
        assert _permanent_skip_key(f) == "dir/file.txt|abc123"

    def test_is_permanently_failed_false_by_default(self):
        f = File(filepath="x.txt", sha256sum="h", size=1)
        assert not _is_permanently_failed(f)

    def test_reset_clears_failures(self):
        from hsync_client.sync.failures import _permanent_download_failures

        f = File(filepath="x.txt", sha256sum="h", size=1)
        _permanent_download_failures.add(_permanent_skip_key(f))
        assert _is_permanently_failed(f)
        _reset_permanent_failures()
        assert not _is_permanently_failed(f)


class TestRemoteVersionChangedIsDeferred:
    """A remote copy that is not the listed version is scheduled, never skipped.

    The body the attempt received is a different version than the listing
    described (the remote copy is still being written, or the listing predates
    the last change). The path never enters the per-cycle skip-set, so it is not
    hidden until the next resync — but the retry is *scheduled*: a ``modified``
    event per append would otherwise fail again on every write. Each deferral
    parks the path for a doubling window, publishes ``transfer_deferred`` (a
    deferral is not a failure) and coalesces the ``modified`` burst inside it.
    Only a streak that spends the whole retry budget escalates. Every other
    permanent failure keeps the skip-set behaviour.
    """

    DATA = {
        "filepath": "big.dat",
        "name": "big.dat",
        "path": "",
        "mtime": 1000,
        "ctime": 1000,
        "size": 100,
        "sha256sum": "deadbeef",
        "permissions": "644",
    }

    def test_a_remote_version_change_is_not_added_to_the_skip_set(self, tmp_path):
        from hsync_client.runtime.errors import RemoteVersionChangedError
        from hsync_client.sync.failures import (
            _permanent_download_failures,
            _record_download_deferral,
        )

        f = File(filepath="grew.bin", sha256sum="deadbeef", size=1)
        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch("hsync_client.sync.failures.emit_event") as emit,
            patch("hsync_client.sync.failures.emit_deferred_transfer") as deferred,
        ):
            escalated = _record_download_deferral(
                f, RemoteVersionChangedError("received more bytes than declared")
            )

        assert escalated is False
        assert _permanent_download_failures == set()
        assert not _is_permanently_failed(f)
        # Parked instead of skipped: the next attempts collapse into one.
        assert _download_deferred(f)
        # The row is closed as a deferral, never as a failure.
        emit.assert_not_called()
        deferred.assert_called_once()
        assert deferred.call_args.kwargs == {
            "attempts": 1,
            "retry_in": 1.0,
            "transfer_id": None,
        }

    def test_a_streak_that_spends_the_retry_budget_escalates(self):
        """The window stops growing once the whole ladder is spent: escalate."""
        from hsync_client.runtime.errors import RemoteVersionChangedError
        from hsync_client.sync.failures import _record_download_deferral

        clock = [1000.0]
        f = File(filepath="stuck.bin", sha256sum="deadbeef", size=1)
        escalated = False
        with (
            patch("hsync_client.sync.failures.monotonic", lambda: clock[0]),
            patch("hsync_client.sync.failures.emit_event") as emit,
            patch("hsync_client.sync.failures.emit_deferred_transfer") as deferred,
        ):
            for _ in range(20):
                escalated = _record_download_deferral(
                    f, RemoteVersionChangedError("received more bytes than declared")
                )
                if escalated:
                    break

        assert escalated is True
        assert _is_permanently_failed(f)
        assert deferred.call_count == 6
        assert [call.args[0] for call in emit.call_args_list] == [UiEventName.transfer_failed]
        message = emit.call_args.kwargs["message"]
        assert "still not settling after 7 attempts" in message

    def test_an_absolute_cap_failure_still_lands_in_the_skip_set(self, tmp_path):
        from hsync_client.sync.failures import (
            _permanent_download_failures,
            _record_permanent_download_failure,
        )

        f = File(filepath="big.bin", sha256sum="deadbeef", size=1)
        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            _record_permanent_download_failure(f, PermanentDownloadError("over the cap"))

        assert _permanent_skip_key(f) in _permanent_download_failures
        assert not _download_deferred(f)

    def test_a_second_event_inside_the_window_is_coalesced(self, tmp_path):
        """The ``modified`` burst an appending writer emits costs one attempt."""
        from hsync_client.runtime.errors import RemoteVersionChangedError

        def _boom(_file, **kwargs):
            raise RemoteVersionChangedError("received more bytes than declared")

        mock_download = MagicMock(side_effect=_boom)
        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch("hsync_client.transfer.download.download_file", mock_download),
        ):
            update_file(dict(self.DATA))
            update_file(dict(self.DATA))

        assert mock_download.call_count == 1

    def test_the_download_retries_once_the_window_expires(self, tmp_path):
        from hsync_client.runtime.errors import RemoteVersionChangedError

        clock = [1000.0]

        def _boom(_file, **kwargs):
            raise RemoteVersionChangedError("received more bytes than declared")

        mock_download = MagicMock(side_effect=_boom)
        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch("hsync_client.sync.failures.monotonic", lambda: clock[0]),
            patch("hsync_client.transfer.download.download_file", mock_download),
        ):
            update_file(dict(self.DATA))
            assert mock_download.call_count == 1
            # A new hash on every append must not defeat the window.
            clock[0] += 0.5
            update_file({**self.DATA, "sha256sum": "cafebabe"})
            assert mock_download.call_count == 1
            clock[0] += 1.0
            update_file({**self.DATA, "sha256sum": "cafebabe"})
            assert mock_download.call_count == 2

    def test_consecutive_deferrals_double_the_window_up_to_the_cap(self):
        from hsync_client.sync.failures import _DEFER_MAX_S, _deferred_downloads

        clock = [1000.0]
        f = File(filepath="grew.bin", sha256sum="deadbeef", size=1)
        from hsync_client.sync.failures import _defer_download

        with patch("hsync_client.sync.failures.monotonic", lambda: clock[0]):
            for expected in (1.0, 2.0, 4.0, 8.0):
                _defer_download(f)
                deadline, _ = _deferred_downloads[f.filepath]
                assert deadline - clock[0] == expected
            for _ in range(20):
                _defer_download(f)
            deadline, _ = _deferred_downloads[f.filepath]
            assert deadline - clock[0] == _DEFER_MAX_S

    def test_a_lapsed_window_restarts_the_delay(self):
        """A path that stops failing must not resume from a doubled window."""
        from hsync_client.sync.failures import _defer_download, _deferred_downloads

        clock = [1000.0]
        f = File(filepath="grew.bin", sha256sum="deadbeef", size=1)

        with patch("hsync_client.sync.failures.monotonic", lambda: clock[0]):
            _defer_download(f)
            _defer_download(f)
            deadline, _ = _deferred_downloads[f.filepath]
            assert deadline - clock[0] == 2.0

            # Nobody failed during the window: it lapses.
            clock[0] += 10.0
            _defer_download(f)
            deadline, _ = _deferred_downloads[f.filepath]
            assert deadline - clock[0] == 1.0

    def test_a_successful_download_clears_the_window(self, tmp_path):
        """A path that converges starts over instead of keeping its backoff."""
        from hsync_client.runtime.errors import RemoteVersionChangedError

        clock = [1000.0]
        attempts = {"count": 0}

        def _download(_file, **kwargs):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RemoteVersionChangedError("received more bytes than declared")
            return None

        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch("hsync_client.sync.failures.monotonic", lambda: clock[0]),
            patch("hsync_client.transfer.download.download_file", side_effect=_download),
        ):
            update_file(dict(self.DATA))
            clock[0] += 2.0
            update_file(dict(self.DATA))

        assert attempts["count"] == 2
        f = File(filepath=self.DATA["filepath"], sha256sum=self.DATA["sha256sum"], size=1)
        assert not _download_deferred(f)


class TestUpdateFilePermanentFailure:
    """Regression: update_file must not re-download a permanently-failed file
    and must record it in the skip-set + emit transfer_failed."""

    def test_new_file_permanent_failure_is_skipped_and_recorded(self, tmp_path):
        """A permanent download failure on a new file records the skip key."""
        data = {
            "filepath": "big.dat",
            "name": "big.dat",
            "path": "",
            "mtime": 1000,
            "ctime": 1000,
            "size": 100,
            "sha256sum": "deadbeef",
            "permissions": "644",
        }

        def _boom(_file, **kwargs):
            raise PermanentDownloadError("exceeds max download size")

        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch("hsync_client.transfer.download.download_file", side_effect=_boom),
        ):
            update_file(data)

        # The file must now be in the skip-set for this cycle. Reconstruct
        # the File exactly as update_file does in the "new file" branch:
        # File.from_dict(data, bucket, strip_dir_prefix=True) -> relpath.
        f = File.from_dict(data, str(tmp_path))
        assert _is_permanently_failed(f)

    def test_the_failure_event_carries_direction_and_message(self, tmp_path):
        """The desktop builds its error row from op + message (reason is sync_paused only)."""
        data = {
            "filepath": "big.dat",
            "name": "big.dat",
            "path": "",
            "mtime": 1000,
            "ctime": 1000,
            "size": 100,
            "sha256sum": "deadbeef",
            "permissions": "644",
        }

        def _boom(_file, **kwargs):
            raise PermanentDownloadError("exceeds max download size")

        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch("hsync_client.transfer.download.download_file", side_effect=_boom),
            patch_sync("emit_event") as emit,
        ):
            update_file(data)

        failures = [
            call
            for call in emit.call_args_list
            if call.args and call.args[0] == UiEventName.transfer_failed
        ]
        assert failures
        payload = failures[-1].kwargs
        assert payload["op"] == "download"
        assert payload["message"] == "exceeds max download size"
        assert "reason" not in payload

    def test_already_failed_file_is_not_redownloaded(self, tmp_path):
        """A second update_file for the same path+hash does not call download."""
        data = {
            "filepath": "big.dat",
            "name": "big.dat",
            "path": "",
            "mtime": 1000,
            "ctime": 1000,
            "size": 100,
            "sha256sum": "deadbeef",
            "permissions": "644",
        }

        mock_download = MagicMock()
        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch("hsync_client.transfer.download.download_file", mock_download),
        ):
            # Pre-seed the skip-set so the download is skipped. The "new file"
            # branch builds the File with strip_dir_prefix=True (relpath), so
            # the skip key must match that construction.
            f = File.from_dict(data, str(tmp_path))
            from hsync_client.sync.failures import _permanent_download_failures

            _permanent_download_failures.add(_permanent_skip_key(f))

            update_file(data)

            mock_download.assert_not_called()
