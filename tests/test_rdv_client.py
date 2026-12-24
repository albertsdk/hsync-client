# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Unit tests for the ``rdv/1`` QUIC client and the STUN-echo extraction.

These tests never open a socket: they cover the frame builders (the strict
``hsync-common`` models), the fail-fast refusal of an invalid frame before any
connection, the QUIC configuration (ALPN, verification mode) and the
server-reflexive address extraction from a validated ``ack``.
"""

from __future__ import annotations

import asyncio
import json
import ssl
from unittest.mock import patch

import pytest
from cryptography import x509
from cryptography.x509.oid import NameOID
from hsync_common import ssl_utils
from hsync_common.protocol.rdv_tokens import derive_bucket_token
from hsync_common.protocol.rendezvous import (
    CAPACITY_MAX,
    RDV_ALPN,
    RDV_IDLE_TIMEOUT,
    RDV_REPLY_ADAPTER,
    RdvAck,
)
from hsync_common.protocol.tls_trust import TrustPolicy
from hsync_common.stun import MappedAddress
from pydantic import ValidationError

from hsync_client.config.constants import RDV_REPLY_TIMEOUT_S
from hsync_client.net.stun import observed_address
from hsync_client.p2p.rendezvous.rdv_client import (
    RendezvousClient,
    RendezvousFingerprintMismatch,
    RendezvousNotTrusted,
    RendezvousProtocolError,
    RendezvousRefused,
    RendezvousUnreachable,
    frame_line,
    parse_reply,
)
from hsync_client.p2p.rendezvous.rdv_frames import (
    build_leave_frame,
    build_query_frame,
    build_refresh_frame,
    build_register_frame,
)

CID = "A1b2C3d4E5f6G7h8I9j0K"
TOKEN = "a" * 64
ACK = {
    "protocol_version": "rdv/1",
    "type": "ack",
    "observed_endpoint": {"proto": "udp", "ip": "198.51.100.7", "port": 54321},
    "ttl": 60,
    "server_time": "2026-01-01T00:00:00Z",
}


class TestFrameBuilders:
    def test_register_frame_validates(self):
        frame = build_register_frame(
            cid=CID,
            bucket="shared",
            cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
            version="1.0.0",
            group="home",
            bucket_token=TOKEN,
            capacity=5,
            endpoints=[{"proto": "tcp", "host": "198.51.100.7", "port": 8443}],
            connected=3,
        )
        assert frame.capacity == 5
        # The election advertisement is always part of the frame (defaults).
        assert frame.server_ready is False
        assert frame.prefer_master is False
        assert frame.never_master is False
        assert frame.sync_direction == "bidirectional"

    def test_register_frame_carries_the_election_advertisement(self):
        frame = build_register_frame(
            cid=CID,
            bucket="shared",
            cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
            version="1.0.0",
            server_ready=True,
            never_master=True,
            sync_direction="upload-only",
        )
        assert frame.server_ready is True
        assert frame.never_master is True
        assert frame.sync_direction == "upload-only"

    def test_refresh_frame_validates(self):
        frame = build_refresh_frame(cid=CID, bucket="shared", group="home", connected=2)
        assert "endpoints" not in type(frame).model_fields  # refresh is TTL + connected only

    def test_leave_frame_carries_the_token(self):
        frame = build_leave_frame(cid=CID, bucket="shared", bucket_token=TOKEN)
        assert frame.bucket_token == TOKEN

    def test_query_frame_validates(self):
        frame = build_query_frame(bucket="shared", group="home", limit=10)
        assert frame.limit == 10

    def test_absent_optional_fields_are_omitted_on_the_wire(self):
        frame = build_register_frame(
            cid=CID,
            bucket="shared",
            cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
            version="1.0.0",
        )
        wire = json.loads(frame_line(frame))
        assert {"group", "bucket_token", "connected", "adv_mac"}.isdisjoint(wire)
        assert wire["capacity"] == 0
        assert wire["endpoints"] == []


class TestFailFast:
    def test_invalid_register_cannot_be_built(self):
        """An out-of-range capacity never becomes a frame, so it never reaches the network."""
        with pytest.raises(ValidationError):
            build_register_frame(
                cid=CID,
                bucket="shared",
                cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
                version="1.0.0",
                capacity=CAPACITY_MAX + 1,
            )

    def test_a_reply_outside_the_contract_is_a_protocol_error(self):
        with pytest.raises(RendezvousProtocolError):
            parse_reply(b'{"protocol_version": "rdv/1", "type": "bogus"}')
        with pytest.raises(RendezvousProtocolError):
            parse_reply(b"not-json")


class TestUnreachableError:
    def test_textless_connection_error_yields_a_non_empty_message(self, monkeypatch):
        """aioquic raises ``ConnectionError`` with no text; the message must still say what happened."""
        client = RendezvousClient("rdv.example.net", 443)

        async def boom(self, payload, *, expect):
            raise ConnectionError()

        monkeypatch.setattr(RendezvousClient, "_exchange_async", boom)
        with pytest.raises(RendezvousUnreachable) as excinfo:
            client.query(build_query_frame(bucket="shared"))
        message = str(excinfo.value)
        assert message == ("rendezvous rdv.example.net:443: connection closed before any reply")
        assert excinfo.value.detail == "connection closed before any reply"


class TestReplyBudget:
    """The reply budget must outlast the transport's own loss recovery."""

    def test_the_budget_covers_quic_recovery_and_stays_under_the_reaper(self):
        """A lost ack is retransmitted by QUIC's PTO ladder (~1+2+4+8 s).

        A shorter budget abandoned rounds that would have succeeded — observed as
        ``timed out waiting for the ack reply`` on every upload that saturated
        the uplink. Staying under the node's idle reaper keeps a silent peer
        detectable inside one connection lifetime.
        """
        assert RDV_REPLY_TIMEOUT_S > 10.0
        assert RDV_REPLY_TIMEOUT_S < RDV_IDLE_TIMEOUT
        assert RendezvousClient("rdv.example.net", 443).timeout == RDV_REPLY_TIMEOUT_S

    @staticmethod
    def _serve(monkeypatch, reply_after: float):
        """Fake QUIC session whose ack arrives *reply_after* seconds late."""

        class _Reader:
            async def readline(self):
                await asyncio.sleep(reply_after)
                return (json.dumps(ACK) + "\n").encode("utf-8")

        class _Writer:
            def write(self, _data):
                return None

            async def drain(self):
                return None

            def close(self):
                return None

        class _Manager:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return False

            async def create_stream(self):
                return _Reader(), _Writer()

        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv_client.connect", lambda *_a, **_k: _Manager()
        )

    def test_a_slow_ack_inside_the_budget_is_a_success(self, monkeypatch):
        """A busy link delays the ack: that is a slow round, not a dead node."""
        self._serve(monkeypatch, reply_after=0.05)
        client = RendezvousClient(
            "127.0.0.1", 4433, policy=TrustPolicy.none, timeout=1.0, transport="quic"
        )
        ack = client.register(
            build_register_frame(
                cid=CID,
                bucket="shared",
                cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
                version="1.0.0",
            )
        )
        assert ack is not None
        assert ack.ttl == 60

    def test_a_reply_past_the_budget_names_the_missing_reply(self, monkeypatch):
        """The timeout message names the frame and carries an unprefixed detail."""
        self._serve(monkeypatch, reply_after=0.5)
        client = RendezvousClient(
            "127.0.0.1", 4433, policy=TrustPolicy.none, timeout=0.1, transport="quic"
        )
        with pytest.raises(RendezvousUnreachable) as excinfo:
            client.register(
                build_register_frame(
                    cid=CID,
                    bucket="shared",
                    cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
                    version="1.0.0",
                )
            )
        assert str(excinfo.value) == "rendezvous 127.0.0.1:4433: timed out waiting for an ack"
        assert excinfo.value.detail == "timed out waiting for an ack"


class TestLeave:
    def test_leave_does_not_wait_for_a_reply(self, monkeypatch):
        """``leave`` has no response frame: never block on a read."""
        calls: dict[str, bool] = {}

        class _Reader:
            async def readline(self):
                calls["read"] = True
                await asyncio.sleep(60)

        class _Writer:
            def __init__(self):
                self.closed = False
                self.written = b""

            def write(self, data):
                self.written = data

            async def drain(self):
                return None

            def close(self):
                self.closed = True

        writer = _Writer()

        class _Manager:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return False

            async def create_stream(self):
                return _Reader(), writer

        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv_client.connect", lambda *_a, **_k: _Manager()
        )
        # ``insecure`` (policy ``none``) skips the trust check so this test stays
        # focused on the reply contract; trust is covered by its own tests.
        client = RendezvousClient(
            "127.0.0.1", 4433, policy=TrustPolicy.none, timeout=5.0, transport="quic"
        )
        client.leave(build_leave_frame(cid=CID, bucket="shared"))
        assert writer.closed is True
        assert b'"type":"leave"' in writer.written
        assert "read" not in calls


class TestFreshLoopGuard:
    """A synchronous exchange must never crash a shutdown or leak a coroutine.

    The p2p teardown calls ``leave`` from ``stop()``, which can run while the
    client's own event loop is still active (a stop signal interrupts it). There
    ``asyncio.run`` raises before awaiting, which used to leak the coroutine and
    replace a clean stop with an ``unhandled exception`` traceback.
    """

    def test_an_exchange_inside_a_running_loop_raises_a_typed_error(self):
        import warnings

        from hsync_client.p2p.rendezvous.rdv_client import RendezvousError

        client = RendezvousClient("127.0.0.1", 4433, policy=TrustPolicy.none, transport="quic")

        async def scenario() -> None:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                with pytest.raises(RendezvousError):
                    client.leave(build_leave_frame(cid=CID, bucket="shared"))
            # The coroutine was closed, never left to the garbage collector.
            assert not [item for item in caught if "never awaited" in str(item.message)], [
                str(item.message) for item in caught
            ]

        asyncio.run(scenario())

    def test_the_shared_helper_closes_the_coroutine(self):
        import warnings

        from hsync_client.runtime.asyncio_utils import run_on_fresh_loop

        async def answer() -> int:
            return 1

        async def scenario() -> None:
            coro = answer()
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                with pytest.raises(RuntimeError):
                    run_on_fresh_loop(coro)
            assert not [i for i in caught if "never awaited" in str(i.message)]

        asyncio.run(scenario())

    def test_a_real_loop_error_is_not_mistaken_for_a_teardown(self):
        from hsync_client.runtime.asyncio_utils import is_event_loop_teardown_error

        assert is_event_loop_teardown_error(RuntimeError("This event loop is already running"))
        assert is_event_loop_teardown_error(RuntimeError("Cannot close a running event loop"))
        assert not is_event_loop_teardown_error(RuntimeError("something else"))
        assert not is_event_loop_teardown_error(ValueError("This event loop is already running"))


class TestMultiPort:
    def test_candidate_ports_primary_first_deduped(self):
        client = RendezvousClient("127.0.0.1", 443, ports=(53, 443, 80), policy=TrustPolicy.none)
        assert client._candidate_ports() == (443, 53, 80)
        assert RendezvousClient("127.0.0.1", 443, policy=TrustPolicy.none)._candidate_ports() == (
            443,
        )

    def test_dial_falls_back_to_the_next_port(self, monkeypatch):
        """A blocked UDP port (client egress firewall) falls back to the next one."""
        attempts: list[int] = []

        class _Writer:
            def write(self, _data):
                return None

            async def drain(self):
                return None

            def close(self):
                return None

        class _Manager:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return False

            async def create_stream(self):
                return object(), _Writer()

        def _connect(_host, port, **_kwargs):
            attempts.append(port)
            if port == 443:
                raise OSError("blocked by the egress firewall")
            return _Manager()

        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv_client.connect", _connect)
        client = RendezvousClient(
            "127.0.0.1", 443, ports=(53,), policy=TrustPolicy.none, timeout=5.0, transport="quic"
        )
        client.leave(build_leave_frame(cid=CID, bucket="shared"))
        assert attempts == [443, 53]

    def test_working_port_is_remembered(self, monkeypatch):
        """After a fallback succeeds, the next exchange tries that port first
        (no re-dial of the blocked primary on every exchange)."""
        attempts: list[int] = []

        class _Writer:
            def write(self, _data):
                return None

            async def drain(self):
                return None

            def close(self):
                return None

        class _Manager:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return False

            async def create_stream(self):
                return object(), _Writer()

        def _connect(_host, port, **_kwargs):
            attempts.append(port)
            if port == 443:
                raise OSError("blocked by the egress firewall")
            return _Manager()

        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv_client.connect", _connect)
        client = RendezvousClient(
            "127.0.0.1", 443, ports=(53,), policy=TrustPolicy.none, timeout=5.0, transport="quic"
        )
        client.leave(build_leave_frame(cid=CID, bucket="shared"))
        client.leave(build_leave_frame(cid=CID, bucket="shared"))
        # first exchange: 443 blocked then 53; second: 53 first (remembered)
        assert attempts == [443, 53, 53]

    def test_reply_timeout_does_not_fall_back(self, monkeypatch):
        """A successful handshake pins the port: a reply timeout is a real
        exchange failure, not a blocked-port signal. No other port is dialled
        and no duplicate frame is sent to an already-reachable node."""
        attempts: list[int] = []

        class _Writer:
            def write(self, _data):
                return None

            async def drain(self):
                return None

            def close(self):
                return None

        class _BlockingReader:
            async def readline(self):
                await asyncio.sleep(3600)
                return b""

        class _Manager:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return False

            async def create_stream(self):
                return _BlockingReader(), _Writer()

        def _connect(_host, port, **_kwargs):
            attempts.append(port)
            return _Manager()

        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv_client.connect", _connect)
        client = RendezvousClient(
            "127.0.0.1",
            443,
            ports=(53,),
            policy=TrustPolicy.none,
            timeout=0.05,
            transport="quic",
        )
        with pytest.raises(RendezvousUnreachable) as exc:
            client.query(build_query_frame(bucket="shared"))
        assert attempts == [443]  # handshake succeeded: no fallback re-dial
        assert "timed out waiting for a response" in str(exc.value)

    def test_handshake_timeout_reports_the_failed_port(self, monkeypatch):
        """When every candidate times out in the handshake, the error names the
        port that actually failed (not a stale/last candidate)."""

        def _connect(_host, port, **_kwargs):
            raise TimeoutError("handshake timed out")

        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv_client.connect", _connect)
        client = RendezvousClient(
            "127.0.0.1", 443, ports=(53,), policy=TrustPolicy.none, transport="quic"
        )
        with pytest.raises(RendezvousUnreachable) as exc:
            client.query(build_query_frame(bucket="shared"))
        assert ":53:" in str(exc.value)

    def test_handshake_timeout_is_not_reported_as_a_missing_reply(self, monkeypatch):
        """A dial timeout names the connection, not the reply it never awaited.

        "waiting for an ack" means the transport was up and the node stayed
        silent; a handshake timeout means no frame was ever sent. Conflating the
        two sends an operator looking for a frame/admission problem when the
        traffic never arrives (firewall, NAT, wrong address).
        """

        def _connect(_host, _port, **_kwargs):
            raise TimeoutError("handshake timed out")

        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv_client.connect", _connect)
        client = RendezvousClient("127.0.0.1", 443, policy=TrustPolicy.none, transport="quic")
        with pytest.raises(RendezvousUnreachable) as exc:
            client.register(
                build_register_frame(cid=CID, bucket="shared", cert_fp="aa" * 32, version="1.0.0")
            )
        assert str(exc.value) == "rendezvous 127.0.0.1:443: timed out connecting"
        assert exc.value.detail == "timed out connecting"
        assert "waiting for" not in str(exc.value)

    def test_a_silent_node_is_still_reported_as_a_missing_reply(self, monkeypatch):
        """The reply-timeout wording is preserved once the handshake succeeds.

        Together with the dial case this pins the two distinct diagnoses: a live
        connection with no answer vs a connection that never came up.
        """

        def _connect(_host, _port, **_kwargs):
            raise OSError("connection refused")

        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv_client.connect", _connect)
        client = RendezvousClient("127.0.0.1", 443, policy=TrustPolicy.none, transport="quic")
        with pytest.raises(RendezvousUnreachable) as exc:
            client.query(build_query_frame(bucket="shared"))
        assert "connection refused" in str(exc.value)
        assert "waiting for" not in str(exc.value)


class TestQuicConfiguration:
    def test_alpn_and_no_verification_mode(self):
        # The rendezvous is self-signed by contract: the handshake never verifies
        # WebPKI, trust comes from the fingerprint policy.
        config = RendezvousClient(
            "rdv.example.net", 443, policy=TrustPolicy.none
        )._quic_configuration()
        assert config.alpn_protocols == [RDV_ALPN]
        assert config.verify_mode == ssl.CERT_NONE

    def test_default_policy_is_ask(self):
        client = RendezvousClient("rdv.example.net", 443)
        assert client.policy is TrustPolicy.ask
        assert client._quic_configuration().verify_mode == ssl.CERT_NONE


def _fake_cert():
    key = ssl_utils.generate_ecdsa_private_key()
    cert = ssl_utils.build_self_signed_certificate(
        key,
        subject_attrs=[x509.NameAttribute(NameOID.COMMON_NAME, "boot.local")],
        san_list=[x509.DNSName("boot.local")],
        validity_days=1,
    )
    return cert, ssl_utils.compute_cert_fingerprint(cert)


class _FakeTls:
    def __init__(self, cert):
        self._peer_certificate = cert


class _FakePeer:
    def __init__(self, cert):
        self._quic = type("_Quic", (), {"tls": _FakeTls(cert)})()


class TestPinVerify:
    def test_explicit_pin_match(self):
        cert, fp = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net", 443, fingerprints=(fp,), policy=TrustPolicy.strict
        )
        client.verify_peer(_FakePeer(cert))  # no raise

    def test_explicit_pin_mismatch_raises(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, _ = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net", 443, fingerprints=("f" * 64,), policy=TrustPolicy.strict
        )
        with pytest.raises(RendezvousFingerprintMismatch):
            client.verify_peer(_FakePeer(cert))

    def test_rotation_accepts_second_pin(self):
        cert, fp = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net", 443, fingerprints=("0" * 64, fp), policy=TrustPolicy.strict
        )
        client.verify_peer(_FakePeer(cert))  # second pin matches

    def test_the_store_records_the_explicit_pin_that_matched(self, tmp_path, monkeypatch):
        """During a rotation the store follows the certificate the node presents."""
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV, RendezvousTrustStore

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        store = RendezvousTrustStore(tmp_path / "trust.json")
        store.set("rdv.example.net", 443, "0" * 64, source="cli")
        cert, fp = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net", 443, fingerprints=("0" * 64, fp), policy=TrustPolicy.strict
        )

        client.verify_peer(_FakePeer(cert))

        entry = store.entries()[0]
        assert (entry["fingerprint"], entry["source"]) == (fp, "flag")
        # A reconnection to the same node leaves the record alone.
        with patch.object(RendezvousTrustStore, "set") as rewrite:
            client.verify_peer(_FakePeer(cert))
        rewrite.assert_not_called()

    def test_an_unusable_store_does_not_refuse_an_explicit_pin(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        (tmp_path / "trust.json").write_text("not json")
        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, fp = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net", 443, fingerprints=(fp,), policy=TrustPolicy.strict
        )

        client.verify_peer(_FakePeer(cert))  # no raise

    def test_tofu_first_use_records(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV, RendezvousTrustStore

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, fp = _fake_cert()
        client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.accept_new)
        client.verify_peer(_FakePeer(cert))  # first use: trusted
        assert RendezvousTrustStore(tmp_path / "trust.json").get("rdv.example.net", 443) == fp

    def test_tofu_changed_raises(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV, RendezvousTrustStore

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        store = RendezvousTrustStore(tmp_path / "trust.json")
        store.set("rdv.example.net", 443, "0" * 64, source="cli")
        cert, _ = _fake_cert()
        client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.accept_new)
        with pytest.raises(RendezvousFingerprintMismatch):
            client.verify_peer(_FakePeer(cert))

    def test_ask_unknown_prompts_and_pins(self, tmp_path, monkeypatch):
        """Policy ``ask`` prompts on an unknown node and records the source."""
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV, RendezvousTrustStore

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, fp = _fake_cert()
        prompts: list[tuple[str, int, str]] = []

        def prompt(host, port, observed):
            prompts.append((host, port, observed))
            return True

        client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.ask, prompt=prompt)
        client.verify_peer(_FakePeer(cert))  # accepted
        assert prompts == [("rdv.example.net", 443, fp)]
        entry = RendezvousTrustStore(tmp_path / "trust.json").entries()[0]
        assert entry["fingerprint"] == fp
        assert entry["source"] == "prompt"

    def test_ask_unknown_without_a_terminal_fails_closed(self, tmp_path, monkeypatch):
        """Non-interactive ``ask`` never auto-accepts (SSH ``BatchMode``)."""
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, _ = _fake_cert()
        client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.ask)
        with pytest.raises(RendezvousNotTrusted) as excinfo:
            client.verify_peer(_FakePeer(cert))
        assert excinfo.value.non_interactive is True

    def test_ask_declined_prompt_refuses(self, tmp_path, monkeypatch):
        """A declined prompt is fatal and does not pin the fingerprint."""
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV, RendezvousTrustStore

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, _ = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net", 443, policy=TrustPolicy.ask, prompt=lambda *_a: False
        )
        with pytest.raises(RendezvousNotTrusted) as excinfo:
            client.verify_peer(_FakePeer(cert))
        assert excinfo.value.non_interactive is False
        assert RendezvousTrustStore(tmp_path / "trust.json").entries() == []

    def test_ask_matched_stored_proceeds_without_prompting(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV, RendezvousTrustStore

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, fp = _fake_cert()
        RendezvousTrustStore(tmp_path / "trust.json").set("rdv.example.net", 443, fp, source="cli")

        def _never(*_a):
            raise AssertionError("must not prompt when the pin matches")

        client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.ask, prompt=_never)
        client.verify_peer(_FakePeer(cert))  # no raise

    def test_missing_peer_certificate_fails_closed(self):
        client = RendezvousClient(
            "rdv.example.net", 443, fingerprints=("a" * 64,), policy=TrustPolicy.strict
        )
        peer = type(
            "_NoCert", (), {"_quic": type("_Quic", (), {"tls": type("_Tls", (), {})()})()}
        )()
        with pytest.raises(RendezvousFingerprintMismatch):
            client.verify_peer(peer)

    def test_verify_runs_before_the_first_write(self, monkeypatch, tmp_path):
        """A fingerprint mismatch must close before any frame is written."""
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, fp = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net",
            443,
            fingerprints=("f" * 64,),
            policy=TrustPolicy.strict,
            transport="quic",
        )
        writes: list[bytes] = []

        class _Writer:
            def write(self, data):
                writes.append(data)

            async def drain(self):
                return None

            def is_closing(self):
                return False

            def close(self):
                return None

        class _Manager:
            def __init__(self):
                self._quic = type("_Quic", (), {"tls": _FakeTls(cert)})()

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_args):
                return False

            async def create_stream(self):
                return object(), _Writer()

        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv_client.connect", lambda *_a, **_k: _Manager()
        )
        with pytest.raises(RendezvousFingerprintMismatch):
            client.register(
                build_register_frame(
                    cid=CID,
                    bucket="shared",
                    cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
                    version="1.0.0",
                )
            )
        # The trust check runs on the winner before the first write: the
        # bucket_token in the register frame must never leave the host.
        assert writes == []


class TestTrustFailureGuidance:
    """A refused fingerprint tells the operator how to unblock (SSH-style).

    ``str`` is the concise case-specific reason used by the fatal propagation
    line; ``guidance`` is the recovery block the lease loop logs once, with the
    presented fingerprint, the known-hosts file and the exact recovery commands.
    """

    def test_changed_pin_names_store_and_recovery_commands(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV, RendezvousTrustStore

        trust_file = tmp_path / "trust.json"
        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(trust_file))
        RendezvousTrustStore(trust_file).set("rdv.example.net", 443, "f" * 64, source="cli")
        cert, fp = _fake_cert()
        client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.accept_new)
        with pytest.raises(RendezvousFingerprintMismatch) as excinfo:
            client.verify_peer(_FakePeer(cert))
        message = str(excinfo.value)
        guidance = excinfo.value.guidance
        assert "does not match the pinned fingerprint (possible man-in-the-middle)" in message
        assert guidance is not None
        assert guidance.startswith(
            "Discovery server 'rdv.example.net:443' trust failed: the certificate fingerprint "
            "does not match the accepted pin (possible man-in-the-middle)."
        )
        assert f"sha256:{fp}" in guidance
        assert str(trust_file) in guidance
        assert f"hsync trust rendezvous-server add rdv.example.net:443 sha256:{fp}" in guidance
        assert "hsync trust rendezvous-server remove rdv.example.net:443" in guidance
        assert "ssh-keygen -R" in guidance

    def test_strict_unknown_node_offers_pinning_and_tofu(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, fp = _fake_cert()
        client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.strict)
        with pytest.raises(RendezvousFingerprintMismatch) as excinfo:
            client.verify_peer(_FakePeer(cert))
        assert "is not pinned and the trust policy is 'strict'" in str(excinfo.value)
        guidance = excinfo.value.guidance or ""
        assert f"hsync trust rendezvous-server add rdv.example.net:443 sha256:{fp}" in guidance
        assert "--rendezvous-server-tofu" in guidance

    def test_guidance_and_refusals_carry_no_loguru_markup(self, tmp_path, monkeypatch):
        """A ``<...>`` in a logged message would crash loguru's colorizer.

        Regression: ``--rendezvous-server-fingerprint <fp>`` made the colorizer
        raise, which dropped the ERROR record and disabled the source silently.
        """
        from hsync_client.trust.messages import mismatch_guidance
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, _ = _fake_cert()
        client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.ask)
        with pytest.raises(RendezvousNotTrusted) as excinfo:
            client.verify_peer(_FakePeer(cert))
        refused = str(excinfo.value)
        assert "<fp>" not in refused
        assert "FINGERPRINT" in refused
        guidance = mismatch_guidance(
            "rdv.example.net",
            443,
            "0" * 64,
            stored=None,
            store_path=tmp_path,
            explicit_pins=False,
        )
        assert "<fp>" not in guidance
        assert "FINGERPRINT" in guidance

    def test_explicit_pin_mismatch_points_at_the_flag(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, _ = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net", 443, fingerprints=("0" * 64,), policy=TrustPolicy.strict
        )
        with pytest.raises(RendezvousFingerprintMismatch) as excinfo:
            client.verify_peer(_FakePeer(cert))
        assert "--rendezvous-server-fingerprint" in str(excinfo.value)
        guidance = excinfo.value.guidance or ""
        assert "hsync trust rendezvous-server fingerprint rdv.example.net:443" in guidance
        assert "--rendezvous-server-fingerprint" in guidance

    def test_prompt_accept_reports_where_the_pin_was_saved(self, tmp_path, monkeypatch):
        from loguru import logger as log

        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV, RendezvousTrustStore

        trust_file = tmp_path / "trust.json"
        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(trust_file))
        cert, fp = _fake_cert()
        messages: list[str] = []
        sink_id = log.add(messages.append, level="INFO", format="{message}")
        try:
            client = RendezvousClient(
                "rdv.example.net", 443, policy=TrustPolicy.ask, prompt=lambda *_a: True
            )
            client.verify_peer(_FakePeer(cert))
        finally:
            log.remove(sink_id)
        assert RendezvousTrustStore(trust_file).get("rdv.example.net", 443) == fp
        assert any(
            "Permanently added 'rdv.example.net:443' (SHA256) to the list of known "
            f"hosts ({trust_file})." in message
            for message in messages
        )

    def test_tofu_reports_where_the_pin_was_saved(self, tmp_path, monkeypatch):
        from loguru import logger as log

        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        trust_file = tmp_path / "trust.json"
        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(trust_file))
        cert, _ = _fake_cert()
        messages: list[str] = []
        sink_id = log.add(messages.append, level="INFO", format="{message}")
        try:
            client = RendezvousClient("rdv.example.net", 443, policy=TrustPolicy.accept_new)
            client.verify_peer(_FakePeer(cert))
        finally:
            log.remove(sink_id)
        assert any(
            "Permanently added 'rdv.example.net:443' (SHA256) to the list of known "
            f"hosts ({trust_file})." in message
            for message in messages
        )

    def test_declined_prompt_says_nothing_was_saved(self, tmp_path, monkeypatch):
        from hsync_client.trust.rendezvous import RENDEZVOUS_TRUST_FILE_ENV

        monkeypatch.setenv(RENDEZVOUS_TRUST_FILE_ENV, str(tmp_path / "trust.json"))
        cert, _ = _fake_cert()
        client = RendezvousClient(
            "rdv.example.net", 443, policy=TrustPolicy.ask, prompt=lambda *_a: False
        )
        with pytest.raises(RendezvousNotTrusted) as excinfo:
            client.verify_peer(_FakePeer(cert))
        message = str(excinfo.value)
        assert "nothing was saved" in message
        assert "--rendezvous-server-tofu" in message
        assert "--rendezvous-server-fingerprint" in message


class TestRefusals:
    """A uniform refusal is a valid rdv/1 answer, not a contract violation.

    The node replies to a rate-limited (or token-refused) ``register``/
    ``refresh`` with the same ``response`` frame it uses for ``query`` refusals;
    the client must surface it as :class:`RendezvousRefused` so the lease loop can
    keep its state instead of resetting to a full register.
    """

    @staticmethod
    def _refusal_frame(error: str, retry_after: int | None = None) -> dict:
        frame = {
            "protocol_version": "rdv/1",
            "type": "response",
            "peers": [],
            "count": 0,
            "ttl": 60,
            "error": error,
        }
        if retry_after is not None:
            frame["retry_after"] = retry_after
        return frame

    def _client_returning(self, monkeypatch, reply: dict) -> RendezvousClient:
        async def fake_exchange(self, frame, *, expect):
            return parse_reply(json.dumps(reply).encode())

        # ``RendezvousClient`` is a frozen dataclass: patch the class, not the
        # instance (the network layer is what is being stubbed out).
        monkeypatch.setattr(RendezvousClient, "_exchange_async", fake_exchange)
        return RendezvousClient("127.0.0.1", 1)

    def test_register_rate_limit_is_a_refusal(self, monkeypatch):
        client = self._client_returning(monkeypatch, self._refusal_frame("rate_limited", 42))
        with pytest.raises(RendezvousRefused) as excinfo:
            client.register(
                build_register_frame(
                    cid=CID,
                    bucket="shared",
                    cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
                    version="1.0.0",
                )
            )
        assert excinfo.value.error == "rate_limited"
        assert excinfo.value.retry_after == 42

    def test_refresh_token_refusal_is_a_refusal(self, monkeypatch):
        client = self._client_returning(monkeypatch, self._refusal_frame("token_required"))
        with pytest.raises(RendezvousRefused) as excinfo:
            client.refresh(build_refresh_frame(cid=CID, bucket="shared"))
        assert excinfo.value.error == "token_required"
        assert excinfo.value.retry_after is None

    def test_register_capacity_refusal_is_a_refusal(self, monkeypatch):
        """``overloaded`` (node capacity) is a refusal, not a contract error."""
        client = self._client_returning(monkeypatch, self._refusal_frame("overloaded", 60))
        with pytest.raises(RendezvousRefused) as excinfo:
            client.register(
                build_register_frame(
                    cid=CID,
                    bucket="shared",
                    cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
                    version="1.0.0",
                )
            )
        assert excinfo.value.error == "overloaded"
        assert excinfo.value.retry_after == 60

    def test_response_without_an_error_is_still_a_protocol_error(self, monkeypatch):
        """A ``response`` to ``register`` without ``error`` violates rdv/1."""
        malformed = {
            "protocol_version": "rdv/1",
            "type": "response",
            "peers": [],
            "count": 0,
            "ttl": 60,
        }
        client = self._client_returning(monkeypatch, malformed)
        with pytest.raises(RendezvousProtocolError):
            client.register(
                build_register_frame(
                    cid=CID,
                    bucket="shared",
                    cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
                    version="1.0.0",
                )
            )

    def test_another_frame_type_is_still_a_protocol_error(self, monkeypatch):
        client = self._client_returning(monkeypatch, {"type": "leave"})
        with pytest.raises(RendezvousProtocolError):
            client.refresh(build_refresh_frame(cid=CID, bucket="shared"))


class _GatingNode:
    """A node seen through ``_with_connection``: it presents ``cert_der`` and,
    when ``gated``, refuses every frame that lacks the token bound to it."""

    def __init__(self, cert_der: bytes, *, gated: bool, key: bytes = b"k" * 32) -> None:
        self.cert_der = cert_der
        self.gated = gated
        self.key = key
        self.frames: list[dict] = []

    def expected_token(self, bucket: str) -> str:
        fingerprint = ssl_utils.fingerprint_from_der(self.cert_der)
        return derive_bucket_token(self.key, bucket, fingerprint)

    def install(self, monkeypatch) -> None:
        node = self

        async def with_connection(client, action, *, what="reply"):
            reply: list[bytes] = []

            class _Writer:
                def write(self, data: bytes) -> None:
                    frame = json.loads(data)
                    node.frames.append(frame)
                    reply.append(json.dumps(node.answer(frame)).encode() + b"\n")

                async def drain(self) -> None:
                    return None

            class _Reader:
                async def readline(self) -> bytes:
                    return reply.pop(0)

            client.verify_peer_der(node.cert_der)
            dial = type(
                "_Dial",
                (),
                {"reader": _Reader(), "writer": _Writer(), "peer_cert_der": node.cert_der},
            )()
            return await action(dial)

        monkeypatch.setattr(RendezvousClient, "_with_connection", with_connection)

    def answer(self, frame: dict) -> dict:
        if self.gated and frame.get("bucket_token") != self.expected_token(frame["bucket"]):
            return TestRefusals._refusal_frame("token_required")
        if frame["type"] == "query":
            return {
                "protocol_version": "rdv/1",
                "type": "response",
                "peers": [],
                "count": 0,
                "ttl": 60,
            }
        return dict(ACK)


def _self_signed_der(common_name: str) -> bytes:
    from cryptography.hazmat.primitives import serialization

    certificate = ssl_utils.build_self_signed_certificate(
        ssl_utils.generate_ecdsa_private_key(),
        subject_attrs=[x509.NameAttribute(NameOID.COMMON_NAME, common_name)],
        san_list=[x509.DNSName(common_name)],
        validity_days=1,
    )
    return certificate.public_bytes(serialization.Encoding.DER)


def _register(client: RendezvousClient) -> RdvAck | None:
    return client.register(
        build_register_frame(
            cid=CID,
            bucket="shared",
            cert_fp="aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899",
            version="1.0.0",
        )
    )


class TestBucketTokenOnDemand:
    """The token is sent only to a node that asks for it, bound to that node."""

    def test_a_node_that_does_not_gate_the_bucket_never_receives_a_token(self, monkeypatch):
        """Regression: every node received the group's token, gated or not."""
        node = _GatingNode(_self_signed_der("open.example"), gated=False)
        node.install(monkeypatch)
        client = RendezvousClient("127.0.0.1", 1, policy=TrustPolicy.none, group_key=node.key)
        assert _register(client) is not None
        client.query(build_query_frame(bucket="shared"))
        assert all("bucket_token" not in frame for frame in node.frames)

    def test_a_gating_node_gets_the_token_bound_to_its_certificate(self, monkeypatch):
        node = _GatingNode(_self_signed_der("gated.example"), gated=True)
        node.install(monkeypatch)
        client = RendezvousClient("127.0.0.1", 1, policy=TrustPolicy.none, group_key=node.key)
        assert isinstance(_register(client), RdvAck)
        assert "bucket_token" not in node.frames[0]
        assert node.frames[1]["bucket_token"] == node.expected_token("shared")
        # Once asked, the node gets the token up front: no second refusal.
        response = client.query(build_query_frame(bucket="shared"))
        assert response is not None and response.error is None
        assert len(node.frames) == 3
        assert node.frames[2]["bucket_token"] == node.expected_token("shared")

    def test_two_nodes_receive_tokens_that_differ(self, monkeypatch):
        """Regression: one token, valid on every node that shares the key."""
        tokens = []
        for name in ("one.example", "two.example"):
            node = _GatingNode(_self_signed_der(name), gated=True)
            node.install(monkeypatch)
            client = RendezvousClient("127.0.0.1", 1, policy=TrustPolicy.none, group_key=node.key)
            _register(client)
            tokens.append(node.frames[-1]["bucket_token"])
        assert tokens[0] != tokens[1]

    def test_a_keyless_client_surfaces_the_refusal_after_one_attempt(self, monkeypatch):
        node = _GatingNode(_self_signed_der("gated.example"), gated=True)
        node.install(monkeypatch)
        client = RendezvousClient("127.0.0.1", 1, policy=TrustPolicy.none)
        with pytest.raises(RendezvousRefused) as excinfo:
            _register(client)
        assert excinfo.value.error == "token_required"
        assert len(node.frames) == 1

    def test_a_connection_without_a_certificate_forgets_the_last_node(self):
        """Regression: a token stayed bound to a certificate seen earlier."""
        client = RendezvousClient("127.0.0.1", 1, policy=TrustPolicy.none, group_key=b"k" * 32)
        client.verify_peer_der(_self_signed_der("gated.example"))
        assert client.note_token_required()
        assert client.bucket_token("shared") is not None
        client.verify_peer_der(None)
        assert client.bucket_token("shared") is None

    def test_a_wrong_key_is_refused_after_one_retry(self, monkeypatch):
        node = _GatingNode(_self_signed_der("gated.example"), gated=True)
        node.install(monkeypatch)
        client = RendezvousClient("127.0.0.1", 1, policy=TrustPolicy.none, group_key=b"w" * 32)
        with pytest.raises(RendezvousRefused):
            _register(client)
        assert len(node.frames) == 2


class TestStunEcho:
    def test_observed_address(self):
        ack = RDV_REPLY_ADAPTER.validate_json(json.dumps(ACK))
        assert isinstance(ack, RdvAck)
        assert observed_address(ack) == MappedAddress(host="198.51.100.7", port=54321)

    def test_malformed_ack_is_rejected(self):
        bad = {**ACK, "observed_endpoint": {"proto": "udp", "ip": "198.51.100.7"}}
        with pytest.raises(RendezvousProtocolError):
            parse_reply(json.dumps(bad).encode())


class TestTcpConnectTimeout:
    """A stalled TLS/TCP connect must fail fast, never stall the lease loop.

    ``asyncio.open_connection`` has no timeout of its own: a node that answers
    on QUIC/UDP but drops the TCP connect (a firewall) would otherwise block the
    lease loop for the kernel's multi-minute connect timeout with zero logs.
    """

    def test_dial_times_out_when_the_host_never_answers(self, monkeypatch):
        import hsync_client.p2p.rendezvous.rdv_client as rdv_module

        monkeypatch.setattr(rdv_module, "RDV_TCP_CONNECT_TIMEOUT_S", 0.05)

        async def _hang(*_args, **_kwargs):
            await asyncio.sleep(60)

        monkeypatch.setattr(rdv_module.asyncio, "open_connection", _hang)
        client = RendezvousClient("127.0.0.1", 19443, transport="tcp")
        with pytest.raises(asyncio.TimeoutError):
            asyncio.run(
                client._open_rdv_tls_stream("127.0.0.1", 19443, rdv_module.unverified_ssl_context())
            )
