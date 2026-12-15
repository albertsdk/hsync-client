# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The engine warnings a user must see (the structured ``UiEventName.warning``).

A non-fatal condition the sync keeps running through stayed in the log tail
before: a stalled safety net, a shared folder that is gone, free space below the
reserve, unreadable files, dropped real-time events, a file that never
stabilises. Each one explains a behaviour the user cannot otherwise understand,
so each emits a warning with a stable ``source`` and ``reason`` (and
``transient=True`` when it heals itself).
"""

from unittest.mock import patch

import pytest
from hsync_common.disk import FreeSpaceCheck
from hsync_common.models.file import File

from hsync_client.sync.cycle import periodic_resync as sync_mod_periodic_resync
from hsync_client.sync.cycle_state import (
    _cycle_bookkeeping_lock as sync_mod__cycle_bookkeeping_lock,
)
from hsync_client.sync.cycle_state import _sync_cycle_active as sync_mod__sync_cycle_active
from hsync_client.sync.event_queue import EventQueue
from hsync_client.sync.listings import get_files_local as sync_mod_get_files_local
from hsync_client.sync.maintenance import _count_unreadable_file as sync_mod__count_unreadable_file
from hsync_client.sync.maintenance import _warn_disk_reserve as sync_mod__warn_disk_reserve
from hsync_client.sync.maintenance import _warn_missing_bucket as sync_mod__warn_missing_bucket
from hsync_client.sync.maintenance import _warn_unreadable_files as sync_mod__warn_unreadable_files
from tests.sync_owner import patch_sync, sync_module_for


def _space(ok: bool, free: int = 1024, required: int = 4096) -> FreeSpaceCheck:
    return FreeSpaceCheck(ok=ok, free_bytes=free, required_bytes=required, error=None)


class TestDiskReserveWarning:
    """Free space below the reserve must reach the user before files are skipped."""

    def test_below_the_reserve_emits_a_persistent_warning(self, tmp_path):
        with (
            patch_sync("CONFIG", {"MIN_FREE_DISK_SPACE": 1024}),
            patch_sync("check_free_space", return_value=_space(False)),
            patch_sync("emit_warning") as warn,
        ):
            sync_mod__warn_disk_reserve(str(tmp_path))

        warn.assert_called_once()
        assert warn.call_args.kwargs["source"] == "storage"
        assert warn.call_args.kwargs["reason"] == "disk_reserve"

    def test_enough_space_or_a_disabled_guard_is_silent(self, tmp_path):
        with (
            patch_sync("CONFIG", {"MIN_FREE_DISK_SPACE": 1024}),
            patch_sync("check_free_space", return_value=_space(True)),
            patch_sync("emit_warning") as warn,
        ):
            sync_mod__warn_disk_reserve(str(tmp_path))

        with (
            patch_sync("CONFIG", {"MIN_FREE_DISK_SPACE": 0}),
            patch_sync("check_free_space") as probe,
            patch_sync("emit_warning") as warn_disabled,
        ):
            sync_mod__warn_disk_reserve(str(tmp_path))

        warn.assert_not_called()
        warn_disabled.assert_not_called()
        probe.assert_not_called()

    def test_the_warning_is_retracted_once_the_reserve_is_met_again(self, tmp_path):
        with (
            patch_sync("CONFIG", {"MIN_FREE_DISK_SPACE": 1024}),
            patch_sync("check_free_space", return_value=_space(True)),
            patch_sync("emit_warning_cleared") as cleared,
        ):
            sync_mod__warn_disk_reserve(str(tmp_path))

        cleared.assert_called_once_with("storage")

    def test_a_failed_measurement_retracts_nothing(self, tmp_path):
        """A probe that failed says nothing about the condition either way."""
        from hsync_common.disk import FreeSpaceCheck

        failed = FreeSpaceCheck(ok=True, free_bytes=0, required_bytes=0, error="boom")
        with (
            patch_sync("CONFIG", {"MIN_FREE_DISK_SPACE": 1024}),
            patch_sync("check_free_space", return_value=failed),
            patch_sync("emit_warning_cleared") as cleared,
        ):
            sync_mod__warn_disk_reserve(str(tmp_path))

        cleared.assert_not_called()

    def test_a_disabled_reserve_retracts_the_warning(self, tmp_path):
        with (
            patch_sync("CONFIG", {"MIN_FREE_DISK_SPACE": 0}),
            patch_sync("emit_warning_cleared") as cleared,
        ):
            sync_mod__warn_disk_reserve(str(tmp_path))

        cleared.assert_called_once_with("storage")


class TestMissingBucketWarning:
    def test_a_vanished_shared_folder_is_reported(self, tmp_path):
        with patch_sync("emit_warning") as warn:
            sync_mod__warn_missing_bucket(str(tmp_path))

        warn.assert_called_once()
        assert warn.call_args.kwargs["source"] == "path"
        assert warn.call_args.kwargs["reason"] == "folder_missing"
        assert str(tmp_path) in warn.call_args.args[0]


class TestUnreadableFilesWarning:
    def test_a_batch_with_unreadable_files_reports_once(self):
        with patch_sync("emit_warning") as warn:
            sync_mod__warn_unreadable_files(3)

        warn.assert_called_once()
        assert warn.call_args.kwargs["source"] == "scan"
        assert warn.call_args.kwargs["reason"] == "scan_unreadable"
        assert warn.call_args.kwargs["transient"] is True

    def test_a_clean_batch_is_silent(self):
        with patch_sync("emit_warning") as warn:
            sync_mod__warn_unreadable_files(0)

        warn.assert_not_called()

    def test_the_counter_is_monotonic(self):
        before = sync_module_for("maintenance")._unreadable_total
        sync_mod__count_unreadable_file()

        assert sync_module_for("maintenance")._unreadable_total == before + 1


class TestSafetyNetWarning:
    def test_a_long_but_progressing_cycle_is_only_debug(self):
        """A cycle longer than one interval is normal, not a stalled safety net.

        The banner belongs to the case where a *whole extra period* passed with
        no full check; warning on the first overlap turned every big share into a
        permanent alarm.
        """
        import asyncio as aio
        from contextlib import suppress
        from time import monotonic

        async def _run():
            with (
                patch_sync("CONFIG", {"RESYNC": 0.2}),
                patch_sync("emit_warning") as warn,
            ):
                sync_mod__sync_cycle_active.set()
                with sync_mod__cycle_bookkeeping_lock:
                    # Half an interval already elapsed: at the tick the cycle is
                    # ~1.5 intervals old — over one, under the stall factor.
                    sync_module_for("cycle_state")._sync_cycle_started_at = monotonic() - 0.1
                task = aio.create_task(sync_mod_periodic_resync())
                await aio.sleep(0.3)
                task.cancel()
                with suppress(aio.CancelledError):
                    await task
                return warn

        try:
            warn = aio.run(_run())
        finally:
            sync_mod__sync_cycle_active.clear()
            with sync_mod__cycle_bookkeeping_lock:
                sync_module_for("cycle_state")._sync_cycle_started_at = None

        warn.assert_not_called()

    def test_a_stalled_cycle_is_reported_to_the_ui(self):
        """The only recovery for missed watcher events must not fail silently."""
        import asyncio as aio
        from contextlib import suppress
        from time import monotonic

        async def _run():
            with (
                patch_sync("CONFIG", {"RESYNC": 0.01}),
                patch_sync("emit_warning") as warn,
            ):
                sync_mod__sync_cycle_active.set()
                with sync_mod__cycle_bookkeeping_lock:
                    sync_module_for("cycle_state")._sync_cycle_started_at = monotonic() - 60.0
                task = aio.create_task(sync_mod_periodic_resync())
                await aio.sleep(0.1)
                task.cancel()
                with suppress(aio.CancelledError):
                    await task
                return warn

        try:
            warn = aio.run(_run())
        finally:
            sync_mod__sync_cycle_active.clear()
            with sync_mod__cycle_bookkeeping_lock:
                sync_module_for("cycle_state")._sync_cycle_started_at = None

        warn.assert_called()
        assert warn.call_args.kwargs["source"] == "sync"
        assert warn.call_args.kwargs["reason"] == "safety_net_stalled"

    def test_a_completed_cycle_retracts_the_warning(self):
        """The safety net runs again: the stall is over."""
        import asyncio as aio
        from contextlib import suppress

        async def _noop_sync(**_kwargs) -> None:
            return None

        async def _run():
            with (
                patch_sync("CONFIG", {"RESYNC": 0.01}),
                patch_sync("sync", _noop_sync),
                patch_sync("emit_warning_cleared") as cleared,
            ):
                sync_mod__sync_cycle_active.clear()
                task = aio.create_task(sync_mod_periodic_resync())
                await aio.sleep(0.1)
                task.cancel()
                with suppress(aio.CancelledError):
                    await task
                return cleared

        cleared = aio.run(_run())

        cleared.assert_called_with("sync")


class TestTransferWarnings:
    def test_a_download_skipped_for_space_emits_a_terminal_failure(self, tmp_path):
        from hsync_client.transfer import download as transfer_mod
        from hsync_client.transfer.download import (
            _has_download_space as transfer_mod__has_download_space,
        )

        file = File(filepath="big.bin", size=10, sha256sum="a" * 64)
        with (
            patch.object(transfer_mod, "CONFIG", {"MIN_FREE_DISK_SPACE": 1024}),
            patch.object(transfer_mod, "check_free_space", return_value=_space(False)),
            patch.object(transfer_mod, "emit_event") as emitted,
        ):
            assert transfer_mod__has_download_space(file, str(tmp_path / "big.bin"), 0) is False

        emitted.assert_called_once()
        assert emitted.call_args.args[0] == "transfer_failed"
        assert emitted.call_args.kwargs["op"] == "download"
        assert "disk space" in emitted.call_args.kwargs["message"]

    def test_an_upload_that_never_stabilises_is_a_transient_warning(self):
        from hsync_client.transfer import upload as transfer_mod
        from hsync_client.transfer.upload import (
            _reschedule_upload as transfer_mod__reschedule_upload,
        )

        file = File(filepath="/bucket/live.log", size=10, sha256sum="b" * 64)
        with (
            patch.object(transfer_mod, "CONFIG", {"UPLOAD_MAX_RESCHEDULES": 0}),
            patch.object(transfer_mod, "emit_warning") as warn,
        ):
            transfer_mod__reschedule_upload(file, reschedules_left=0)

        warn.assert_called_once()
        assert warn.call_args.kwargs["source"] == "upload"
        assert warn.call_args.kwargs["reason"] == "upload_changing"
        assert warn.call_args.kwargs["transient"] is True


class TestEventQueueWarning:
    @pytest.mark.asyncio
    async def test_a_dropped_event_is_a_transient_warning(self):
        queue = EventQueue(websocket=None)
        with patch_sync("emit_warning") as warn:
            queue._drop_event({"name": "modified"})

        assert queue.dropped == 1
        warn.assert_called_once()
        assert warn.call_args.kwargs["source"] == "events"
        assert warn.call_args.kwargs["reason"] == "events_dropped"
        assert warn.call_args.kwargs["transient"] is True


class TestInvalidNameWarning:
    """A name no supported device can store never enters the sync."""

    def test_a_non_portable_name_is_skipped_and_reported(self, tmp_path):
        (tmp_path / "ok.txt").write_text("ok", encoding="utf-8")
        (tmp_path / "a:b.txt").write_text("colon", encoding="utf-8")
        (tmp_path / "CON.txt").write_text("reserved", encoding="utf-8")

        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch_sync("emit_warning") as warn,
            patch_sync("emit_warning_cleared") as cleared,
        ):
            files = sync_mod_get_files_local()

        assert {entry["filepath"] for entry in files} == {str(tmp_path / "ok.txt")}
        warn.assert_called_once()
        assert warn.call_args.kwargs["source"] == "names"
        assert warn.call_args.kwargs["reason"] == "invalid_names"
        assert warn.call_args.kwargs["count"] == 2
        cleared.assert_not_called()

    def test_a_clean_scan_retracts_the_condition(self, tmp_path):
        (tmp_path / "ok.txt").write_text("ok", encoding="utf-8")

        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch_sync("emit_warning") as warn,
            patch_sync("emit_warning_cleared") as cleared,
        ):
            files = sync_mod_get_files_local()

        assert [entry["filepath"] for entry in files] == [str(tmp_path / "ok.txt")]
        warn.assert_not_called()
        cleared.assert_called_once_with("names")
