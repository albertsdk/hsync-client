# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for the retry behaviour of transfer operations.

The existing upload/download tests in ``test_transfer_upload_base.py`` set
``TRANSFER_RETRY_ATTEMPTS=1``, which disables the retry mechanism entirely.
This module verifies that transient errors are retried with exponential
backoff and that permanent errors are never retried.
"""

from unittest.mock import MagicMock, patch

import pytest
from hsync_common.models.file import File
from requests import RequestException

from hsync_client.transfer.download import download_file
from hsync_client.transfer.upload import upload_file

# Config with retry enabled (3 attempts) so the backoff path is exercised.
_RETRY_CONFIG = {
    "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
    "REMOTE_BUCKET": "test",
    "REQUEST_HEADERS": {"X-API-Key": "test"},
    "CID": "test-client",
    "LOCAL_BUCKET": "/tmp/test-bucket",
    "TRANSFER_RETRY_ATTEMPTS": 3,
    "TRANSFER_RETRY_MIN_WAIT": 0.01,
    "TRANSFER_RETRY_MAX_WAIT": 0.05,
    "MIN_FREE_DISK_SPACE": 0,
    "MAX_INBOUND_SIZE": 0,
    "HTTP_TIMEOUT": 30,
}


def _mock_200_response() -> MagicMock:
    resp = MagicMock()
    resp.status_code = 200
    resp.headers = {"X-Checksum-SHA256": "abc123"}
    resp.iter_content.return_value = [b"ok"]
    resp.raw = MagicMock()
    return resp


def _mock_500_response() -> MagicMock:
    resp = MagicMock()
    resp.status_code = 500
    resp.headers = {}
    return resp


def _mock_400_response() -> MagicMock:
    resp = MagicMock()
    resp.status_code = 400
    resp.headers = {}
    return resp


def _mock_429_response(retry_after: str = "0") -> MagicMock:
    resp = MagicMock()
    resp.status_code = 429
    resp.headers = {"Retry-After": retry_after}
    return resp


class TestUploadRetryBehavior:
    """Tests that verify the actual retry mechanism for uploads."""

    def test_retries_on_transient_connection_error(self, tmp_path):
        """Upload is retried on connection-level errors, succeeding eventually."""
        local = tmp_path / "local"
        local.mkdir()
        test_file = local / "f.txt"
        test_file.write_bytes(b"hello upload retry")

        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=len(b"hello upload retry"),
        )

        call_count = 0

        def _transient_then_success(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise RequestException("connection reset")
            return _mock_200_response()

        with (
            patch("hsync_client.transfer.upload.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.upload.post", side_effect=_transient_then_success),
            patch("hsync_client.transfer.upload.compute_sha256", return_value="abc123"),
            patch("hsync_client.transfer.upload._wait_for_stable_file", return_value=True),
            patch("hsync_client.transfer.upload._record_synced_base"),
            patch("hsync_client.transfer.upload.prepare_delta_upload", return_value=None),
        ):
            upload_file(file, check_size=False)

        assert call_count == 3  # 2 failures + 1 success

    def test_stops_retry_on_permanent_4xx(self, tmp_path):
        """Upload is NOT retried on 4xx (permanent) errors."""
        local = tmp_path / "local"
        local.mkdir()
        test_file = local / "f.txt"
        test_file.write_bytes(b"no retry on 4xx")

        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=len(b"no retry on 4xx"),
        )

        call_count = 0

        def _always_400(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            resp = _mock_400_response()
            resp.status_code = 400
            return resp

        with (
            patch("hsync_client.transfer.upload.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.upload.post", side_effect=_always_400),
            patch("hsync_client.transfer.upload.compute_sha256", return_value="abc123"),
            patch("hsync_client.transfer.upload._wait_for_stable_file", return_value=True),
            patch("hsync_client.transfer.upload._record_synced_base"),
            patch("hsync_client.transfer.upload.prepare_delta_upload", return_value=None),
            patch("hsync_client.transfer.upload._emit_transfer_failed"),
        ):
            upload_file(file, check_size=False)

        # 4xx should not be retried — one attempt only
        assert call_count == 1

    def test_retries_on_server_5xx(self, tmp_path):
        """Upload is retried on server-side 5xx errors."""
        local = tmp_path / "local"
        local.mkdir()
        test_file = local / "f.txt"
        test_file.write_bytes(b"retry on 5xx")

        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=len(b"retry on 5xx"),
        )

        call_count = 0

        def _five_hundred_then_success(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count < 2:
                resp = _mock_500_response()
                resp.status_code = 503
                return resp
            return _mock_200_response()

        with (
            patch("hsync_client.transfer.upload.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.upload.post", side_effect=_five_hundred_then_success),
            patch("hsync_client.transfer.upload.compute_sha256", return_value="abc123"),
            patch("hsync_client.transfer.upload._wait_for_stable_file", return_value=True),
            patch("hsync_client.transfer.upload._record_synced_base"),
            patch("hsync_client.transfer.upload.prepare_delta_upload", return_value=None),
        ):
            upload_file(file, check_size=False)

        assert call_count == 2  # 1 failure + 1 success

    def test_retries_on_rate_limit_429(self, tmp_path):
        """Upload is retried on 429 (rate limit), which is transient not permanent."""
        local = tmp_path / "local"
        local.mkdir()
        test_file = local / "f.txt"
        test_file.write_bytes(b"retry on rate limit")

        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=len(b"retry on rate limit"),
        )

        call_count = 0

        def _rate_limited_then_success(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count < 2:
                return _mock_429_response()
            return _mock_200_response()

        with (
            patch("hsync_client.transfer.upload.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.upload.post", side_effect=_rate_limited_then_success),
            patch("hsync_client.transfer.upload.compute_sha256", return_value="abc123"),
            patch("hsync_client.transfer.upload._wait_for_stable_file", return_value=True),
            patch("hsync_client.transfer.upload._record_synced_base"),
            patch("hsync_client.transfer.upload.prepare_delta_upload", return_value=None),
        ):
            upload_file(file, check_size=False)

        assert call_count == 2  # 1 rate-limited + 1 success

    def test_emits_transfer_failed_after_all_retries_exhausted(self, tmp_path):
        """After max retries, the failure is surfaced via transfer_failed event."""
        local = tmp_path / "local"
        local.mkdir()
        test_file = local / "f.txt"
        test_file.write_bytes(b"exhausted")

        file = File(
            filepath=str(test_file),
            sha256sum="abc123",
            size=len(b"exhausted"),
        )

        call_count = 0

        def _always_transient(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            raise RequestException("always fails")

        with (
            patch("hsync_client.transfer.upload.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.upload.post", side_effect=_always_transient),
            patch("hsync_client.transfer.upload.compute_sha256", return_value="abc123"),
            patch("hsync_client.transfer.upload._wait_for_stable_file", return_value=True),
            patch("hsync_client.transfer.upload._record_synced_base"),
            patch("hsync_client.transfer.upload.prepare_delta_upload", return_value=None),
            patch("hsync_client.transfer.upload._emit_transfer_failed") as mock_emit,
        ):
            upload_file(file, check_size=False)

        assert call_count == 3  # all 3 attempts exhausted
        mock_emit.assert_called_once()
        assert mock_emit.call_args[0][0] == "upload"


class TestDownloadRetryBehavior:
    """Tests that verify the actual retry mechanism for downloads."""

    def test_retries_on_transient_connection_error(self, tmp_path):
        """Download is retried on connection-level errors, succeeding eventually."""
        local = tmp_path / "local"
        local.mkdir()

        file = File(filepath="remote/f.txt", sha256sum="abc123", size=12)

        call_count = 0

        def _transient_then_success(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count < 2:
                raise RequestException("connection reset")
            return _mock_200_response()

        with (
            patch("hsync_client.transfer.download.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.download.get", side_effect=_transient_then_success),
            patch("hsync_client.transfer.download.compute_sha256", return_value="abc123"),
            patch("hsync_client.transfer.download.is_sha256_hex", return_value=True),
            patch("hsync_client.transfer.download.replace_with_retry"),
            patch("hsync_client.transfer.download._record_synced_base"),
            patch("hsync_client.transfer.download.prepare_delta_download", return_value=None),
        ):
            download_file(file)

        assert call_count == 2  # 1 failure + 1 success

    def test_stops_retry_on_permanent_4xx(self, tmp_path):
        """Download is NOT retried on 4xx (permanent) errors."""
        local = tmp_path / "local"
        local.mkdir()

        file = File(filepath="remote/f.txt", sha256sum="abc123", size=12)

        call_count = 0

        def _always_404(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            resp = MagicMock()
            resp.status_code = 404
            resp.headers = {}
            return resp

        with (
            patch("hsync_client.transfer.download.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.download.get", side_effect=_always_404),
            patch("hsync_client.transfer.download._emit_transfer_failed"),
            patch("hsync_client.transfer.download.prepare_delta_download", return_value=None),
        ):
            download_file(file)

        # 404 should not be retried — one attempt only
        assert call_count == 1

    def test_retries_on_rate_limit_429(self, tmp_path):
        """Download is retried on 429 (rate limit), not skipped as permanent."""
        local = tmp_path / "local"
        local.mkdir()

        file = File(filepath="remote/f.txt", sha256sum="abc123", size=12)

        call_count = 0

        def _rate_limited_then_success(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count < 2:
                return _mock_429_response()
            return _mock_200_response()

        with (
            patch("hsync_client.transfer.download.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.download.get", side_effect=_rate_limited_then_success),
            patch("hsync_client.transfer.download.compute_sha256", return_value="abc123"),
            patch("hsync_client.transfer.download.is_sha256_hex", return_value=True),
            patch("hsync_client.transfer.download.replace_with_retry"),
            patch("hsync_client.transfer.download._record_synced_base"),
            patch("hsync_client.transfer.download.prepare_delta_download", return_value=None),
        ):
            download_file(file)

        assert call_count == 2  # 1 rate-limited + 1 success


class TestRetryAfterWait:
    """The retry wait honours a server ``Retry-After`` within the policy bound."""

    @staticmethod
    def _state(exc: BaseException | None) -> MagicMock:
        outcome = MagicMock()
        outcome.exception.return_value = exc
        state = MagicMock(outcome=outcome)
        state.attempt_number = 1
        return state

    def test_honours_retry_after(self):
        from hsync_client.runtime.errors import RateLimitedError
        from hsync_client.runtime.retry import _RetryAfterWait

        wait = _RetryAfterWait(min_wait=1.0, max_wait=10.0)
        delay = wait(self._state(RateLimitedError("429", retry_after_s=7.0)))

        assert delay == 7.0

    def test_caps_retry_after_at_max_wait(self):
        from hsync_client.runtime.errors import RateLimitedError
        from hsync_client.runtime.retry import _RetryAfterWait

        wait = _RetryAfterWait(min_wait=1.0, max_wait=10.0)
        delay = wait(self._state(RateLimitedError("429", retry_after_s=60.0)))

        assert delay == 10.0

    def test_falls_back_to_exponential_without_retry_after(self):
        from hsync_client.runtime.retry import _RetryAfterWait

        wait = _RetryAfterWait(min_wait=1.0, max_wait=10.0)
        delay = wait(self._state(RequestException("blip")))

        assert 1.0 <= delay <= 10.0

    def test_falls_back_to_exponential_on_non_finite_retry_after(self):
        """A non-finite Retry-After must not become a sleep(nan) ValueError."""
        from hsync_client.runtime.errors import RateLimitedError
        from hsync_client.runtime.retry import _RetryAfterWait

        wait = _RetryAfterWait(min_wait=1.0, max_wait=10.0)
        delay = wait(self._state(RateLimitedError("429", retry_after_s=float("nan"))))

        assert 1.0 <= delay <= 10.0


class TestBusyDeferral:
    """A refusal naming a ``Retry-After`` is a deferral, not a failed attempt."""

    @staticmethod
    def _flaky(errors: list[BaseException]):
        calls = []

        def fn():
            calls.append(None)
            if errors:
                raise errors.pop(0)
            return "ok"

        return fn, calls

    def test_deferrals_do_not_spend_the_attempt_budget(self):
        """Regression: a burst of shed 503s exhausted a 3-attempt budget."""
        from hsync_client.runtime.errors import ServerBusyError
        from hsync_client.runtime.retry import retry_on_transient_transfer_error

        fn, calls = self._flaky([ServerBusyError("503", retry_after_s=0.0) for _ in range(6)])
        with patch("time.sleep"):
            assert retry_on_transient_transfer_error(3, 0.0, 0.0)(fn)() == "ok"
        assert len(calls) == 7

    def test_failures_still_stop_at_the_budget_between_deferrals(self):
        from hsync_client.runtime.errors import ServerBusyError, ServerError
        from hsync_client.runtime.retry import retry_on_transient_transfer_error

        busy = ServerBusyError("503", retry_after_s=0.0)
        errors = [ServerError("500"), busy, ServerError("500"), busy, ServerError("500")]
        fn, calls = self._flaky(list(errors) + [ServerError("never reached")])
        with patch("time.sleep"), pytest.raises(ServerError, match=r"^500$"):
            retry_on_transient_transfer_error(3, 0.0, 0.0)(fn)()
        assert len(calls) == 5

    def test_deferrals_are_bounded_in_time(self):
        """A server that never stops shedding cannot hold a worker forever."""
        from hsync_client.runtime.errors import ServerBusyError
        from hsync_client.runtime.retry import retry_on_transient_transfer_error

        clock = [1000.0]

        def fake_sleep(seconds: float) -> None:
            clock[0] += seconds

        fn, calls = self._flaky([ServerBusyError("503", retry_after_s=1.0) for _ in range(9)])
        with (
            patch("hsync_client.runtime.retry.TRANSFER_BUSY_BUDGET_S", 2.5),
            patch("time.monotonic", lambda: clock[0]),
            patch("time.sleep", fake_sleep),
            pytest.raises(ServerBusyError),
        ):
            retry_on_transient_transfer_error(3, 1.0, 10.0)(fn)()
        # Deferrals at t=0 and t=1 fit; the one that would end at t=3 does not.
        assert len(calls) == 3

    def test_a_single_attempt_disables_deferrals_too(self):
        """``TRANSFER_RETRY_ATTEMPTS=1`` means no retry, whatever the refusal."""
        from hsync_client.runtime.errors import ServerBusyError
        from hsync_client.runtime.retry import retry_on_transient_transfer_error

        fn, calls = self._flaky([ServerBusyError("503", retry_after_s=0.0)])
        with patch("time.sleep"), pytest.raises(ServerBusyError):
            retry_on_transient_transfer_error(1, 0.0, 0.0)(fn)()
        assert len(calls) == 1

    def test_a_zero_retry_after_is_floored_at_min_wait(self):
        """Deferrals spend no attempt: ``Retry-After: 0`` must not hot-loop."""
        from hsync_client.runtime.errors import ServerBusyError
        from hsync_client.runtime.retry import _RetryAfterWait

        wait = _RetryAfterWait(min_wait=1.0, max_wait=10.0)
        assert wait(TestRetryAfterWait._state(ServerBusyError("503", retry_after_s=0.0))) == 1.0

    def test_upload_outlasts_a_shedding_master(self, tmp_path):
        """Regression: the master's in-flight cap refused more times than the
        attempt budget and the file waited for the next cycle."""
        test_file = tmp_path / "f.txt"
        test_file.write_bytes(b"shed")
        file = File(filepath=str(test_file), sha256sum="abc123", size=4)
        calls = 0

        def _shed_then_accept(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls <= 5:
                resp = _mock_500_response()
                resp.status_code = 503
                resp.headers = {"Retry-After": "1"}
                return resp
            return _mock_200_response()

        with (
            patch("hsync_client.transfer.upload.CONFIG", _RETRY_CONFIG),
            patch("hsync_client.transfer.upload.post", side_effect=_shed_then_accept),
            patch("hsync_client.transfer.upload.compute_sha256", return_value="abc123"),
            patch("hsync_client.transfer.upload._wait_for_stable_file", return_value=True),
            patch("hsync_client.transfer.upload._record_synced_base"),
            patch("hsync_client.transfer.upload.prepare_delta_upload", return_value=None),
            patch("hsync_client.transfer.upload._emit_transfer_failed") as failed,
            patch("time.sleep"),
        ):
            upload_file(file, check_size=False)

        assert calls == 6
        failed.assert_not_called()

    def test_a_5xx_without_retry_after_is_a_counted_failure(self):
        from hsync_client.runtime.errors import ServerBusyError, ServerError
        from hsync_client.transfer.download import server_error

        assert type(server_error("500", None)) is ServerError
        assert type(server_error("500", "soon")) is ServerError
        busy = server_error("503", "2")
        assert isinstance(busy, ServerBusyError) and busy.retry_after_s == 2.0
