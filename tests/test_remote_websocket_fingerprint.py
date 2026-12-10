"""The live WSS certificate pin is the trust anchor for the event stream."""

from types import SimpleNamespace
from unittest.mock import patch

from hsync_common.protocol.events import UiEventName

from hsync_client.remote_websocket import _verify_server_wss_fingerprint


def _ssl_object(der: bytes | None) -> SimpleNamespace:
    return SimpleNamespace(getpeercert=lambda binary_form=True: der)


def test_matching_pin_is_accepted_without_a_warning():
    with (
        patch("hsync_client.ssl_utils.websocket_ssl_object", return_value=_ssl_object(b"der")),
        patch("hsync_client.ssl_utils.verify_peer_cert_fingerprint", return_value=True) as verify,
        patch("hsync_client.remote_websocket.emit_event") as emit,
    ):
        assert _verify_server_wss_fingerprint(object(), "aa" * 32) is True
    verify.assert_called_once()
    emit.assert_not_called()


def test_mismatch_refuses_the_connection_and_reports_the_observed_pin():
    with (
        patch("hsync_client.ssl_utils.websocket_ssl_object", return_value=_ssl_object(b"der")),
        patch("hsync_client.ssl_utils.verify_peer_cert_fingerprint", return_value=False),
        patch("hsync_common.ssl_utils.fingerprint_from_der", return_value="observed-pin"),
        patch("hsync_client.remote_websocket.emit_event") as emit,
    ):
        assert _verify_server_wss_fingerprint(object(), "bb" * 32) is False

    event = emit.call_args
    assert event.args[0] is UiEventName.fingerprint_changed
    assert event.kwargs == {
        "scope": "server",
        "fingerprint": "observed-pin",
        "message": "Server WSS certificate fingerprint changed",
    }


def test_mismatch_without_a_peer_certificate_reports_an_empty_pin():
    with (
        patch("hsync_client.ssl_utils.websocket_ssl_object", return_value=None),
        patch("hsync_client.ssl_utils.verify_peer_cert_fingerprint", return_value=False),
        patch("hsync_client.remote_websocket.emit_event") as emit,
    ):
        assert _verify_server_wss_fingerprint(object(), "cc" * 32) is False

    assert emit.call_args.kwargs["fingerprint"] == ""
