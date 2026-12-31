"""Tests for the persistent transfer/realtime pools and the compressed
upload spool introduced to speed up transfers (keep-alive session reuse,
bounded realtime parallelism, memory-bounded compression)."""

from types import SimpleNamespace
from unittest.mock import patch

from hsync_client.remote import websocket as remote_websocket
from tests.sync_owner import sync_module_for


class TestTransferExecutor:
    def test_executor_is_reused_for_same_worker_count(self):
        from hsync_client.sync.transfers import _get_transfer_executor

        executor_a = _get_transfer_executor(3)
        executor_b = _get_transfer_executor(3)
        assert executor_a is executor_b

    def test_executor_is_recreated_when_worker_count_changes(self):
        from hsync_client.sync.transfers import _get_transfer_executor

        executor_small = _get_transfer_executor(2)
        executor_large = _get_transfer_executor(4)
        assert executor_small is not executor_large
        assert executor_large._max_workers == 4

    def test_module_state_reset_by_fixture(self):
        """The conftest isolation fixture clears the cached singleton."""
        from hsync_client.sync.transfers import _get_transfer_executor

        assert _get_transfer_executor(2) is not None
        assert sync_module_for("transfers")._transfer_executor is not None


class TestRemoteRealtimePool:
    def test_executor_is_singleton(self):
        from hsync_client.remote.websocket import _get_remote_upload_executor

        assert _get_remote_upload_executor() is _get_remote_upload_executor()

    def test_on_file_ready_schedules_upload_on_pool(self):
        """Realtime uploads run on the bounded pool, never inline.

        The watchdog dispatch thread is single: an inline upload would stall
        the processing of every subsequent filesystem event. The hooks return
        ``None`` (the base-class contract), so the test drives its own pool
        and waits it out instead of relying on a returned Future.
        """
        from concurrent.futures import ThreadPoolExecutor

        handler = remote_websocket.RemoteFileEventHandler(
            websocket=None, loop=None, event_queue=None
        )
        file = SimpleNamespace(filepath="/tmp/whatever", name="whatever")
        executor = ThreadPoolExecutor(max_workers=2)

        with (
            patch.object(remote_websocket, "upload_file") as mock_upload,
            patch.object(remote_websocket, "_get_remote_upload_executor", return_value=executor),
        ):
            handler._on_file_ready(file, "/tmp/whatever")
            executor.shutdown(wait=True)

        mock_upload.assert_called_once()
        assert mock_upload.call_args.args[0] is file
        assert mock_upload.call_args.kwargs == {"permissions_only": False, "from_closed": False}

    def test_on_permissions_changed_schedules_permission_only_upload(self):
        from concurrent.futures import ThreadPoolExecutor

        handler = remote_websocket.RemoteFileEventHandler(
            websocket=None, loop=None, event_queue=None
        )
        file = SimpleNamespace(filepath="/tmp/whatever", name="whatever")
        executor = ThreadPoolExecutor(max_workers=2)

        with (
            patch.object(remote_websocket, "upload_file") as mock_upload,
            patch.object(remote_websocket, "_get_remote_upload_executor", return_value=executor),
        ):
            handler._on_permissions_changed(file, "/tmp/whatever")
            executor.shutdown(wait=True)

        mock_upload.assert_called_once()
        assert mock_upload.call_args.kwargs.get("permissions_only") is True


class TestLogFutureError:
    def test_log_future_error_surfaces_exception(self):
        """A failed Future logs once (with the label); a completed one is silent."""
        from concurrent.futures import Future

        from loguru import logger as log

        from hsync_client.runtime import pools

        messages: list[str] = []
        sink_id = log.add(messages.append, level="ERROR")
        try:
            failed = Future()
            failed.set_exception(RuntimeError("boom"))
            pools.log_future_error(failed, label="op failed")

            ok = Future()
            ok.set_result(None)
            pools.log_future_error(ok, label="op failed")
        finally:
            log.remove(sink_id)

        assert len(messages) == 1
        assert "op failed" in messages[0]
        assert "boom" in messages[0]

    def test_log_future_error_ignores_a_cancelled_future(self):
        """Cancellation is a request, not a failure: nothing is logged."""
        from concurrent.futures import Future

        from loguru import logger as log

        from hsync_client.runtime import pools

        messages: list[str] = []
        sink_id = log.add(messages.append, level="ERROR")
        try:
            cancelled = Future()
            assert cancelled.cancel() is True
            pools.log_future_error(cancelled, label="op failed")
        finally:
            log.remove(sink_id)

        assert messages == []
