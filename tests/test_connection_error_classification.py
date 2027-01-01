"""Stable transport-failure codes for the desktop connectivity badge."""

from __future__ import annotations

from requests.exceptions import (
    ConnectionError as RequestsConnectionError,
)
from requests.exceptions import (
    ProxyError,
    SSLError,
    Timeout,
)

from hsync_client.runtime.errors import NetworkError, ServerError
from hsync_client.sync import paths as sync_mod
from hsync_client.sync.cycle import _report_sync_failure as sync_mod__report_sync_failure
from hsync_client.utils.http import classify_connection_error
from tests.sync_owner import sync_module_for


class TestClassifyConnectionError:
    def test_tls(self):
        assert classify_connection_error(SSLError("CERTIFICATE_VERIFY_FAILED")) == "tls"

    def test_proxy(self):
        assert classify_connection_error(ProxyError("proxy boom")) == "proxy"

    def test_timeout(self):
        assert classify_connection_error(Timeout("timed out")) == "timeout"

    def test_dns(self):
        error = RequestsConnectionError("Name or service not known")
        assert classify_connection_error(error) == "dns"

    def test_refused(self):
        error = RequestsConnectionError("Connection refused")
        assert classify_connection_error(error) == "refused"

    def test_unreachable(self):
        error = RequestsConnectionError("No route to host")
        assert classify_connection_error(error) == "unreachable"

    def test_unknown(self):
        assert classify_connection_error(ValueError("nope")) == "unknown"

    def test_a_wrapped_network_error_uses_the_chained_cause(self):
        cause = SSLError("hostname mismatch")
        try:
            raise NetworkError(message="Sync failed") from cause
        except NetworkError as exc:
            assert classify_connection_error(exc) == "tls"

    def test_a_wrapped_network_error_falls_back_to_its_message(self):
        # Most sync paths wrap the requests error without chaining it; the
        # message still carries the original text.
        error = NetworkError(message="Error downloading files list: Connection refused")
        assert classify_connection_error(error) == "refused"


class TestReportSyncFailure:
    def _capture(self, monkeypatch) -> list[tuple[str, dict]]:
        events: list[tuple[str, dict]] = []
        monkeypatch.setattr(
            sync_module_for("cycle"),
            "emit_event",
            lambda event, **payload: events.append((str(event), payload)),
        )
        return events

    @staticmethod
    def _record_log(monkeypatch) -> list[tuple[str, str]]:
        """Capture the client's own log calls (loguru logger, not ``caplog``)."""
        lines: list[tuple[str, str]] = []

        class _Recorder:
            def warning(self, message: str, *a, **k) -> None:
                lines.append(("warning", message))

            def error(self, message: str, *a, **k) -> None:
                lines.append(("error", message))

        monkeypatch.setattr(sync_module_for("cycle"), "log", _Recorder())
        return lines

    def test_a_network_error_carries_reason_and_code(self, monkeypatch):
        events = self._capture(monkeypatch)
        monkeypatch.setitem(sync_mod.CONFIG, "P2P_MODE", False)

        sync_mod__report_sync_failure(
            NetworkError(message="Error downloading files list: Connection refused")
        )

        # The failed attempt is stated first, then explained.
        assert [name for name, _payload in events] == ["sync_failed", "error"]
        event, payload = events[1]
        assert event == "error"
        assert payload["reason"] == "connection"
        assert payload["code"] == "refused"

    def test_a_gone_primary_in_p2p_mode_is_a_warning_not_an_error(self, monkeypatch):
        """The other device closing is routine: it must not read as a failure.

        The front-end already owns the user-facing signal (link loss, then the
        ``no_master`` event), so the cycle reports a warning carrying the label
        the log catalogue maps to "warning" — and emits no error event.
        """
        events = self._capture(monkeypatch)
        lines = self._record_log(monkeypatch)
        monkeypatch.setitem(sync_mod.CONFIG, "P2P_MODE", True)

        sync_mod__report_sync_failure(
            NetworkError(
                message=(
                    "Error downloading files list: HTTPSConnectionPool(host='192.168.1.102', "
                    "port=36449): Max retries exceeded (Caused by NewConnectionError("
                    "'Failed to establish a new connection: [Errno 111] Connection refused'))"
                ),
                details={"url": "https://192.168.1.102:36449/api/v1/buckets/hsync-code/files"},
            )
        )

        assert events == []
        assert [level for level, _message in lines] == ["warning"]
        message = lines[0][1]
        assert "[MASTER UNREACHABLE]" in message
        assert "192.168.1.102:36449" in message
        # The raw transport text (retry wording included) never comes back.
        assert "Max retries exceeded" not in message

    def test_a_timeout_in_p2p_mode_is_still_an_error(self, monkeypatch):
        """A timeout may be a network or configuration problem: the user sees it."""
        events = self._capture(monkeypatch)
        monkeypatch.setitem(sync_mod.CONFIG, "P2P_MODE", True)

        sync_mod__report_sync_failure(
            NetworkError(message="Error downloading files list: Read timed out")
        )

        assert [name for name, _payload in events] == ["sync_failed", "error"]

    def test_a_truncated_body_is_not_a_gone_primary(self, monkeypatch):
        """A partial stream is a real defect, whatever the mode."""
        events = self._capture(monkeypatch)
        monkeypatch.setitem(sync_mod.CONFIG, "P2P_MODE", True)

        sync_mod__report_sync_failure(
            NetworkError(message="Invalid files list response: Expecting value")
        )

        assert [name for name, _payload in events] == ["sync_failed", "error"]

    def test_a_server_error_is_not_a_connection_reason(self, monkeypatch):
        events = self._capture(monkeypatch)

        sync_mod__report_sync_failure(ServerError(message="500 Internal Server Error"))

        event, payload = events[1]
        assert event == "error"
        assert payload["reason"] == ""
        assert "code" not in payload

    def test_a_missing_bucket_carries_the_share_missing_reason(self, monkeypatch):
        """The GUI localizes this reason and offers to create the share."""
        from hsync_client.runtime.errors import BucketMissingError

        events = self._capture(monkeypatch)

        sync_mod__report_sync_failure(BucketMissingError(message="Bucket 'barbara' does not exist"))

        event, payload = events[1]
        assert event == "error"
        assert payload["reason"] == "share_missing"
