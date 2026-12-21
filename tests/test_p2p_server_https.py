"""
Tests for P2P embedded HTTP server HTTPS functionality.
"""

import contextlib
import ssl

import pytest
from cryptography import x509
from cryptography.x509.oid import NameOID
from hsync_common.ssl_utils import create_service_identity

from hsync_client.p2p.server import P2PServer, p2p_server_ssl_context


class TestLANServerHTTPS:
    """Tests for P2PServer HTTPS functionality."""

    def test_server_https_requires_cert(self):
        """Test that HTTPS mode requires certificate files."""
        with pytest.raises(ValueError, match="cert_file and key_file are required"):
            P2PServer(port=9999, use_https=True)

    def test_server_https_property(self):
        """Test use_https property."""
        server = P2PServer(port=9999, use_https=False)
        assert server.use_https is False


def _handshake(server_ctx: ssl.SSLContext, client_ctx: ssl.SSLContext) -> str:
    """Run a TLS handshake over memory BIOs; return the negotiated version."""
    c_in, c_out, s_in, s_out = (ssl.MemoryBIO() for _ in range(4))
    client = client_ctx.wrap_bio(c_in, c_out, server_hostname="peer")
    server = server_ctx.wrap_bio(s_in, s_out, server_side=True)
    done = {"client": False, "server": False}
    for _ in range(10):
        for name, end, out, peer_in in (
            ("client", client, c_out, s_in),
            ("server", server, s_out, c_in),
        ):
            if not done[name]:
                with contextlib.suppress(ssl.SSLWantReadError):
                    end.do_handshake()
                    done[name] = True
            peer_in.write(out.read())
        if all(done.values()):
            return str(client.version())
    raise AssertionError("handshake did not complete")


class TestMasterTlsFloor:
    """The P2P master speaks TLS 1.3 only."""

    @pytest.fixture
    def server_ctx(self, tmp_path):
        identity = create_service_identity(
            tmp_path / "cert.pem",
            tmp_path / "key.pem",
            subject_attrs=[x509.NameAttribute(NameOID.COMMON_NAME, "peer")],
            san_list=[x509.DNSName("peer")],
        )
        ctx = p2p_server_ssl_context()
        ctx.load_cert_chain(identity.cert_file, identity.key_file)
        return ctx

    @staticmethod
    def _client(max_version: ssl.TLSVersion) -> ssl.SSLContext:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        ctx.maximum_version = max_version
        return ctx

    def test_a_tls_1_3_peer_connects(self, server_ctx):
        assert _handshake(server_ctx, self._client(ssl.TLSVersion.TLSv1_3)) == "TLSv1.3"

    def test_a_tls_1_2_peer_is_refused(self, server_ctx):
        with pytest.raises(ssl.SSLError):
            _handshake(server_ctx, self._client(ssl.TLSVersion.TLSv1_2))
