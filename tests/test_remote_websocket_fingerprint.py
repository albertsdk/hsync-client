"""The live WSS certificate pin is the trust anchor for the event stream."""

from types import SimpleNamespace
from unittest.mock import patch

from hsync_common.protocol.events import UiEventName

from hsync_client.remote.websocket import _verify_server_wss_fingerprint


def _ssl_object(der: bytes | None) -> SimpleNamespace:
    return SimpleNamespace(getpeercert=lambda binary_form=True: der)


def test_matching_pin_is_accepted_without_a_warning():
    with (
        patch("hsync_client.net.tls.websocket_ssl_object", return_value=_ssl_object(b"der")),
        patch("hsync_client.net.tls.verify_peer_cert_fingerprint", return_value=True) as verify,
        patch("hsync_client.remote.websocket.emit_event") as emit,
    ):
        assert _verify_server_wss_fingerprint(object(), "aa" * 32) is True
    verify.assert_called_once()
    emit.assert_not_called()


def test_mismatch_refuses_the_connection_and_reports_the_observed_pin():
    with (
        patch("hsync_client.net.tls.websocket_ssl_object", return_value=_ssl_object(b"der")),
        patch("hsync_client.net.tls.verify_peer_cert_fingerprint", return_value=False),
        patch("hsync_common.ssl_utils.fingerprint_from_der", return_value="observed-pin"),
        patch("hsync_client.remote.websocket.emit_event") as emit,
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
        patch("hsync_client.net.tls.websocket_ssl_object", return_value=None),
        patch("hsync_client.net.tls.verify_peer_cert_fingerprint", return_value=False),
        patch("hsync_client.remote.websocket.emit_event") as emit,
    ):
        assert _verify_server_wss_fingerprint(object(), "cc" * 32) is False

    assert emit.call_args.kwargs["fingerprint"] == ""


def _write_ca(path) -> str:
    from cryptography import x509
    from cryptography.x509.oid import NameOID
    from hsync_common.ssl_utils import (
        build_self_signed_certificate,
        generate_ecdsa_private_key,
        serialize_cert_pem,
    )

    cert = build_self_signed_certificate(
        generate_ecdsa_private_key(),
        [x509.NameAttribute(NameOID.COMMON_NAME, "hsync-test-ca")],
        [x509.DNSName("localhost")],
        1,
        basic_constraints_ca=True,
    )
    path.write_bytes(serialize_cert_pem(cert))
    return str(path)


class TestServerWssSslContext:
    """The event channel trusts the server exactly as the REST requests do."""

    def _context(self, config, api_base="wss://server.example/api/v1/ws", pin=None):
        from hsync_client.remote.websocket import _server_wss_ssl_context

        with patch("hsync_client.remote.websocket.CONFIG", config):
            return _server_wss_ssl_context(api_base, pin)

    def test_plain_ws_has_no_tls_context(self):
        assert self._context({}, api_base="ws://server.example/api/v1/ws") is None

    def test_insecure_disables_verification(self):
        import ssl

        ctx = self._context({"NO_VERIFY_SSL": True})
        assert ctx.verify_mode == ssl.CERT_NONE
        assert ctx.check_hostname is False

    def test_a_ca_cert_is_the_only_anchor(self, tmp_path):
        import ssl

        ca = _write_ca(tmp_path / "ca.pem")
        ctx = self._context({"NO_VERIFY_SSL": False, "CA_CERT": ca})
        assert ctx.verify_mode == ssl.CERT_REQUIRED
        assert ctx.check_hostname is True
        assert [c["subject"] for c in ctx.get_ca_certs()] == [((("commonName", "hsync-test-ca"),),)]

    def test_a_pin_wins_over_the_chain_policy(self):
        import ssl

        ctx = self._context({"NO_VERIFY_SSL": False, "CA_CERT": None}, pin="aa" * 32)
        assert ctx.verify_mode == ssl.CERT_NONE
