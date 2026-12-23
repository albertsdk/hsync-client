# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Unit tests for the rdv rendezvous plan (no network).

A fake client records the frames the plan sends and returns canned ``ack``/
``response`` frames, so the lease semantics (first register without endpoint,
second register with endpoint + capacity, refresh TTL-only, peer feed filtering,
leave/unmap on stop) are verified deterministically.
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest
from hsync_common.protocol.rdv_tokens import advertisement_mac, verify_advertisement_mac
from hsync_common.protocol.rendezvous import (
    RDV_FRAME_ADAPTER,
    RDV_REPLY_ADAPTER,
    RdvPeer,
    RdvReply,
)
from hsync_common.stun import MappedAddress
from pydantic import ValidationError

from hsync_client.config.constants import (
    RDV_FAILURE_BACKOFF_BASE_S,
    RDV_FAILURE_BACKOFF_MAX_S,
    RDV_FAILURE_WARN_AFTER,
    RENDEZVOUS_QUERY_ACTIVE_INTERVAL,
    RENDEZVOUS_QUERY_BURST_COUNT,
    RENDEZVOUS_QUERY_BURST_INTERVAL,
    RENDEZVOUS_QUERY_BURST_JITTER_S,
    RENDEZVOUS_UNPUBLISHED_SAMPLE_RETRIES,
    UPNP_VERIFY_INTERVAL_S,
)
from hsync_client.net.nat import CandidateEndpoint
from hsync_client.net.upnp import UpnpFailure
from hsync_client.net.utils import LocalAddresses
from hsync_client.p2p.peers import Peer, PeerManager
from hsync_client.p2p.rendezvous.rdv import (
    _TEST_ADVERTISED_ENDPOINTS_ENV,
    _TEST_ADVERTISED_ENDPOINTS_FILE_ENV,
    RdvRendezvous,
)
from hsync_client.p2p.rendezvous.rdv_client import (
    RendezvousFingerprintMismatch,
    RendezvousNotTrusted,
    RendezvousRefused,
    RendezvousUnreachable,
    frame_line,
)

CID = "A1b2C3d4E5f6G7h8I9j0K"
OTHER = "B2c3D4e5F6g7H8i9J0k1L"
# The relayed peer that advertises only a udp candidate: the direct tier's target.
UDP_ONLY = "C3d4E5f6G7h8I9j0K1l2M"
FP = "aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899"
# The group key every plan built by ``make_plan`` holds.
P2P_KEY = "0123456789abcdef0123456789abcdef"
ACK = {
    "protocol_version": "rdv/1",
    "type": "ack",
    "observed_endpoint": {"proto": "udp", "ip": "203.0.113.9", "port": 51000},
    "ttl": 60,
    "server_time": "2026-01-01T00:00:00Z",
}


def relayed_peer(
    cid,
    *,
    ip,
    port,
    proto="tcp",
    capacity=0,
    reachable=True,
    endpoints=None,
    signed=True,
    **advert,
):
    """A relayed ``peers[]`` entry: every field the rendezvous always echoes.

    The election advertisement keys are required on the wire (the node always
    relays them); ``advert`` overrides the defaults for a test. ``endpoints``
    replaces the default single-element candidate list. ``signed`` adds the
    ``adv_mac`` a group member holding :data:`P2P_KEY` publishes.
    """
    if endpoints is None:
        endpoints = [{"proto": proto, "host": ip, "port": port}]
    peer = {
        "cid": cid,
        "endpoints": endpoints,
        "cert_fp": FP,
        "bucket": "shared",
        "group": "home",
        "version": "1.0.0",
        "capacity": capacity,
        "connected": 0,
        "reachable": reachable,
        "server_ready": False,
        "epoch": 0,
        "prefer_master": False,
        "never_master": False,
        "inbound": False,
        "sync_direction": "bidirectional",
    }
    peer.update(advert)
    if signed:
        peer["adv_mac"] = advertisement_mac(
            P2P_KEY.encode("utf-8"),
            **{
                key: peer.get(key)
                for key in (
                    "cid",
                    "bucket",
                    "group",
                    "cert_fp",
                    "server_ready",
                    "prefer_master",
                    "never_master",
                    "inbound",
                    "epoch",
                    "sync_direction",
                )
            },
        )
    return peer


RESPONSE = {
    "protocol_version": "rdv/1",
    "type": "response",
    "peers": [
        # A serving, prefer-master peer: every election input is relayed.
        relayed_peer(
            OTHER,
            ip="203.0.113.10",
            port=8443,
            capacity=4,
            server_ready=True,
            epoch=5,
            prefer_master=True,
            inbound=True,
            sync_direction="download-only",
        ),
        # Not dialable over the p2p data plane (UDP): skipped.
        relayed_peer(UDP_ONLY, ip="203.0.113.11", port=60000, proto="udp"),
        # No published endpoint yet (rendezvous-only register): skipped.
        relayed_peer("D4e5F6g7H8i9J0k1L2m3N", ip="203.0.113.12", port=8443, reachable=False),
    ],
    "count": 3,
    "ttl": 60,
}


def node_reply(doc: dict[str, Any]) -> RdvReply:
    """Parse a canned node reply exactly as the client does (strict, from JSON)."""
    return RDV_REPLY_ADAPTER.validate_json(json.dumps(doc))


def is_valid_request(frame: dict[str, Any]) -> bool:
    """Whether a recorded wire frame is a valid ``rdv/1`` request."""
    return RDV_FRAME_ADAPTER.validate_json(json.dumps(frame)) is not None


def endpoint_wire(plan: RdvRendezvous) -> list[dict[str, Any]]:
    """The register ``endpoints[]`` a plan publishes, as wire objects."""
    return [endpoint.model_dump() for endpoint in plan._endpoint_wire(["192.0.2.10"])]


def peer_from_wire(plan: RdvRendezvous, doc: dict[str, Any]) -> Peer | None:
    """Map a relayed ``peers[]`` entry, parsed as the client parses it."""
    return plan._peer_from_wire(RdvPeer.model_validate_json(json.dumps(doc)))


def wire(frame) -> dict[str, Any]:
    """The JSON object a request model puts on the wire."""
    return json.loads(frame_line(frame))


class FakeClient:
    """Records each request as the JSON object the real client would send."""

    def __init__(self, *args, group_key=None, **kwargs):
        self.calls: list[tuple[str, dict]] = []
        self.group_key = group_key

    def register(self, frame):
        self.calls.append(("register", wire(frame)))
        return node_reply(ACK)

    def refresh(self, frame):
        self.calls.append(("refresh", wire(frame)))
        return node_reply(ACK)

    def leave(self, frame):
        self.calls.append(("leave", wire(frame)))
        return None

    def query(self, frame):
        self.calls.append(("query", wire(frame)))
        return node_reply(RESPONSE)


class FakeUpnp:
    """Router stand-in for the UPnP lifecycle.

    ``reachable=False`` makes the mapping fail; ``failure`` says why (a network
    without any gateway, or a gateway that refuses), mirroring
    ``UpnpMapper.failure``. ``verify`` reports whether the router still holds a
    mapping created earlier.
    """

    def __init__(
        self,
        *,
        reachable: bool = True,
        verify: bool = True,
        failure: UpnpFailure = UpnpFailure.refused,
    ) -> None:
        self.mapped: list[int] = []
        self.unmapped = False
        self.verifies = 0
        self.reachable = reachable
        self.verify_result = verify
        self.failure: UpnpFailure | None = None
        self._refusal = failure
        # Mirrors ``UpnpMapper.external_port``: the live port, ``None`` when the
        # router holds no mapping.
        self.external_port: int | None = None

    def map_port(self, port):
        self.mapped.append(port)
        self.external_port = port if self.reachable else None
        self.failure = None if self.reachable else self._refusal
        return self.external_port

    def verify(self) -> bool:
        self.verifies += 1
        if not self.verify_result:
            self.external_port = None
            self.failure = self._refusal
        return self.verify_result

    def unmap(self):
        self.unmapped = True
        self.external_port = None
        self.failure = None


class LogSpy:
    """Records the module's log calls, whatever the level."""

    def __init__(self) -> None:
        self.lines: list[tuple[str, str]] = []

    def __getattr__(self, level: str) -> Callable[..., None]:
        def record(message: str, *_args: object, **_kwargs: object) -> None:
            self.lines.append((level, message))

        return record


@pytest.fixture(autouse=True)
def _clean_clock():
    """Every test starts and ends with no measured offset (the lease touches it)."""
    from hsync_common.clock import offset_store

    offset_store.clear()
    yield
    offset_store.clear()


class FakeUdpSocket:
    """Direct data plane stand-in: a bound port and a canned STUN answer.

    ``external=None`` models a node that does not answer the probe (STUN
    disabled, or a firewall in the way): the udp candidate is then unpublished
    while the tcp/LAN ones still carry the run.
    """

    def __init__(self, *, port: int | None = 51820, external=None) -> None:
        self._port = port
        self._external = external
        self.observations = 0
        self.resets = 0
        self.closed = False

    @property
    def port(self) -> int | None:
        return self._port

    @property
    def external(self):
        return self._external

    def ensure_open(self) -> bool:
        return self._port is not None

    def observe(self, host, port):
        self.observations += 1
        return self._external

    def reset_observation(self) -> None:
        self.resets += 1
        self._external = None

    def close(self) -> None:
        self.closed = True


def make_plan(**overrides):
    fake_upnp = overrides.pop("fake_upnp", None)
    if fake_upnp is None:
        fake_upnp = FakeUpnp()
    fake_udp = overrides.pop("fake_udp", None)
    if fake_udp is None:
        fake_udp = FakeUdpSocket()
    kwargs = {
        "cid": CID,
        "bucket": "shared",
        "rendezvous_host": "rdv.example.net",
        "rendezvous_port": 443,
        "port": 8443,
        "group": "home",
        "cert_fingerprint": FP,
        "p2p_key": P2P_KEY,
        "serve_blocks": True,
        "capacity": 7,
        "client_factory": FakeClient,
        "upnp_factory": lambda: fake_upnp,
        "udp_socket": fake_udp,
    }
    kwargs.update(overrides)
    plan = RdvRendezvous(**kwargs)
    return plan, fake_upnp


class TestLease:
    def test_first_register_has_no_endpoint_and_zero_capacity(self):
        plan, _ = make_plan()
        plan._register(publish_endpoint=False)
        kind, frame = plan._client.calls[-1]
        assert kind == "register"
        assert frame["endpoints"] == []
        assert frame["capacity"] == 0
        assert is_valid_request(frame)
        assert plan._observed == MappedAddress(host="203.0.113.9", port=51000)

    def test_withdrawn_master_candidacy_is_advertised(self):
        plan, _ = make_plan(prefer_master=True)

        plan.set_master_eligibility(False)
        plan._register(publish_endpoint=False)
        _kind, frame = plan._client.calls[-1]

        assert frame["prefer_master"] is False
        assert frame["never_master"] is True

    def test_publish_endpoint_maps_upnp_and_sends_candidates(self):
        plan, fake_upnp = make_plan(upnp_enabled=True)
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()
        assert fake_upnp.mapped == [8443]
        kind, frame = plan._client.calls[-1]
        assert kind == "register"
        assert frame["capacity"] == 7
        assert frame["endpoints"], "the second register must publish endpoints"
        assert frame["inbound"] is True
        assert plan._inbound is True
        assert is_valid_request(frame)

    def test_publish_endpoint_without_mapping_leaves_inbound_false(self):
        """No confirmed external port means relay-only: do not claim inbound."""
        plan, _ = make_plan()  # no UPnP mapping
        plan._publish_endpoint()
        _kind, frame = plan._client.calls[-1]
        assert frame["inbound"] is False
        assert plan._inbound is False

    def test_capacity_is_zero_without_peer_download(self):
        plan, _ = make_plan(serve_blocks=False)
        plan._publish_endpoint()
        assert plan._client.calls[-1][1]["capacity"] == 0

    def test_refresh_carries_connected_only(self):
        plan, _ = make_plan()
        plan.update_server_ready()
        plan.set_connected_clients(3)
        plan._refresh()
        kind, frame = plan._client.calls[-1]
        assert kind == "refresh"
        assert "endpoints" not in frame
        assert frame["connected"] == 3

    def test_the_group_key_goes_to_the_client_never_a_precomputed_token(self):
        """The token is node-bound, so only the connection layer can derive it."""
        plan, _ = make_plan()
        plan._register(publish_endpoint=False)
        assert "bucket_token" not in plan._client.calls[-1][1]
        assert plan._client.group_key == P2P_KEY.encode("utf-8")

    def test_no_group_key_without_a_key(self):
        plan, _ = make_plan(p2p_key=None)
        plan._register(publish_endpoint=False)
        assert "bucket_token" not in plan._client.calls[-1][1]
        assert plan._client.group_key is None


class TestEndpointPublication:
    def test_endpoint_published_flag(self):
        plan, _ = make_plan()
        assert plan.endpoint_published() is False
        plan._register(publish_endpoint=False)
        assert plan.endpoint_published() is False
        plan._publish_endpoint()
        assert plan.endpoint_published() is True

    def test_mdns_plan_is_always_published(self):
        """The mDNS plan keeps today's readiness timing (no publication step)."""
        from hsync_client.p2p.rendezvous.mdns import MdnsRendezvous

        assert MdnsRendezvous(cid=CID, bucket="shared").endpoint_published() is True

    def test_withdrawing_the_endpoint_retracts_it_from_the_record(self):
        """The record follows the data plane: no candidates once it stops.

        ``register`` replaces the whole record, so the retraction is a frame
        without ``endpoints[]``/``capacity`` — the node's relayed ``reachable``
        flag turns false immediately instead of at the record TTL.
        """
        plan, fake_upnp = make_plan(upnp_enabled=True)
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()
        assert fake_upnp.mapped == [8443]
        assert plan._published_endpoints is True
        assert plan._inbound is True

        plan.update_endpoint_ready(False)
        plan._retract_endpoint()

        kind, frame = plan._client.calls[-1]
        assert kind == "register"
        assert frame["endpoints"] == []
        assert frame["capacity"] == 0
        assert frame["inbound"] is False
        assert is_valid_request(frame)
        assert plan._published_endpoints is False
        assert plan.endpoint_published() is False
        assert fake_upnp.unmapped is True, "the mapping pointed at a port nothing serves"

    def test_a_yielded_master_retracts_its_endpoints(self):
        """A master that stops serving must not stay dial-able on the node."""
        plan, _ = make_plan()
        plan.update_server_ready()
        plan._publish_endpoint()
        assert plan._published_endpoints is True

        plan.update_server_not_ready()
        plan._republish_advert()

        _kind, frame = plan._client.calls[-1]
        assert frame["server_ready"] is False
        assert frame["endpoints"] == []
        assert frame["inbound"] is False
        assert plan._published_endpoints is False

    def test_the_lease_loop_retracts_a_withdrawn_endpoint(self):
        """A withdrawn endpoint is retracted by the next lease round.

        The lease keeps running after the seeder stops, and a role change must
        not re-publish candidates either: the round after the withdrawal drops
        them (see ``_retract_endpoint``).
        """
        plan, _ = make_plan(refresh_interval=0.01)
        plan._running = True
        plan.update_endpoint_ready(True)
        thread = threading.Thread(target=plan._lease_loop, name="test-lease", daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not any(
                kind == "register" and frame["endpoints"] for kind, frame in plan._client.calls
            ):
                time.sleep(0.02)
            assert plan._published_endpoints is True, "the loop never published the endpoint"

            plan.update_endpoint_ready(False)
            plan._advert_generation += 1  # a role change must not re-publish it
            seen = len(plan._client.calls)
            retracted = False
            while time.monotonic() < deadline:
                for kind, frame in plan._client.calls[seen:]:
                    if kind == "register" and frame["endpoints"] == []:
                        retracted = True
                if retracted and plan._published_endpoints is False:
                    break
                time.sleep(0.02)
        finally:
            plan._stop.set()
            plan._wake.set()
            thread.join(timeout=5.0)
        assert not thread.is_alive()
        assert retracted, "the lease loop never retracted the withdrawn endpoint"
        assert plan._published_endpoints is False


class TestPeerFeed:
    def test_a_udp_only_peer_is_kept_for_the_direct_tier(self):
        """A peer that advertises only a udp candidate is reachable over the punch.

        The data plane no longer requires a tcp candidate: a udp one is the direct
        tier's punch target, so the peer enters the shared state with its udp
        endpoint as the primary (there is no tcp address to show) while a peer the
        node reports as unreachable is still skipped.
        """
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._query_peers()
        peers = manager.get_alive_peers()
        assert [p.cid for p in peers] == [OTHER, UDP_ONLY]
        udp_only = peer_from_wire(
            plan, relayed_peer(UDP_ONLY, ip="203.0.113.11", port=60000, proto="udp")
        )
        assert udp_only is not None
        assert udp_only.endpoints == (CandidateEndpoint("udp", "203.0.113.11", 60000),)
        assert peers[0].address == "203.0.113.10"
        assert peers[0].port == 8443
        # The election advertisement is relayed verbatim: the peer enters the
        # shared election with its real values, instead of the old fabricated
        # "reachable ⇒ serving master" mapping that let a read-only seeder
        # outrank a prefer-master node and made a never-master peer electable.
        assert peers[0].server_ready is True
        assert peers[0].epoch == 5
        assert peers[0].prefer_master is True
        assert peers[0].never_master is False
        assert peers[0].inbound is True
        assert peers[0].sync_direction == "download-only"

    def test_local_cid_is_never_added(self):
        plan, _ = make_plan(cid=OTHER)
        manager = PeerManager(local_cid=OTHER, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._query_peers()
        assert [p.cid for p in manager.get_alive_peers()] == [UDP_ONLY]

    def test_same_subnet_candidate_is_promoted(self, monkeypatch):
        """A LAN candidate must become the primary dial address.

        Regression for the NAT-hairpin failure: two peers behind one NAT cannot
        reach each other's public endpoint (no NAT loopback), so the rendezvous
        relays the full candidate list and the requester must dial the
        same-subnet candidate instead of the publicly advertised one.
        """
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.get_local_ip",
            lambda: "192.168.1.50",
        )
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.base.get_local_addresses",
            lambda: LocalAddresses(ipv4=("192.168.1.50",), ipv6=()),
        )
        plan, _ = make_plan()
        public_first = relayed_peer(
            OTHER,
            ip="203.0.113.10",
            port=8443,
            endpoints=[
                {"proto": "tcp", "host": "203.0.113.10", "port": 8443},
                {"proto": "tcp", "host": "192.168.1.42", "port": 8443},
            ],
        )
        peer = peer_from_wire(plan, public_first)
        assert peer is not None
        assert (peer.address, peer.port) == ("192.168.1.42", 8443)
        assert peer.endpoints == (
            CandidateEndpoint("tcp", "203.0.113.10", 8443),
            CandidateEndpoint("tcp", "192.168.1.42", 8443),
        )

    def test_remote_candidate_keeps_the_advertised_order(self, monkeypatch):
        """With no same-subnet candidate the first advertised endpoint stays primary."""
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.get_local_ip",
            lambda: "10.0.0.5",
        )
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.base.get_local_addresses",
            lambda: LocalAddresses(ipv4=("10.0.0.5",), ipv6=()),
        )
        plan, _ = make_plan()
        remote = relayed_peer(
            OTHER,
            ip="203.0.113.10",
            port=8443,
            endpoints=[
                {"proto": "tcp", "host": "203.0.113.10", "port": 8443},
                {"proto": "tcp", "host": "192.168.1.42", "port": 8443},
            ],
        )
        peer = peer_from_wire(plan, remote)
        assert peer is not None
        assert (peer.address, peer.port) == ("203.0.113.10", 8443)

    def test_relayed_connected_count_is_mapped(self):
        """The relayed connected count feeds the slave's presence display."""
        plan, _ = make_plan()
        peer = peer_from_wire(plan, relayed_peer(OTHER, ip="203.0.113.10", port=8443, connected=2))
        assert peer is not None
        assert peer.connected == 2

    def test_a_relayed_peer_without_its_connected_count_is_malformed(self):
        doc = relayed_peer(OTHER, ip="203.0.113.10", port=8443)
        del doc["connected"]
        with pytest.raises(ValidationError):
            RdvPeer.model_validate_json(json.dumps(doc))


class TestAdvertisement:
    """The local election advertisement is published on ``register``."""

    def test_register_carries_the_local_advertisement(self):
        plan, _ = make_plan(
            prefer_master=True,
            sync_direction="upload-only",
        )
        plan._register(publish_endpoint=False)
        kind, frame = plan._client.calls[-1]
        assert kind == "register"
        assert frame["server_ready"] is False
        assert frame["prefer_master"] is True
        assert frame["never_master"] is False
        assert frame["sync_direction"] == "upload-only"
        assert is_valid_request(frame)

    def test_update_server_ready_marks_the_local_incumbency(self):
        """A serving master must win its own election (regression).

        The mDNS plan publishes the incumbent flag into the shared
        ``PeerManager`` (``_refresh_service``); the rendezvous plan used to update
        only its own lease state, so the next relayed ``server_ready`` peer
        demoted the local master and the roles ping-ponged until the data plane
        looped on the other node's read-only seeder endpoint.
        """
        plan, _ = make_plan(prefer_master=True)
        manager = PeerManager(
            local_cid=CID,
            bucket="shared",
            group="home",
            prefer_master=True,
        )
        plan._peer_manager = manager
        manager.add_peer(
            Peer(
                cid=OTHER,
                bucket="shared",
                group="home",
                address="203.0.113.10",
                port=8443,
                use_https=True,
                cert_fingerprint=FP,
                server_ready=True,  # the peer is already serving
            )
        )
        # Not serving yet: the incumbent peer outranks the local prefer_master.
        assert manager.is_master() is False

        plan.update_server_ready()
        assert manager.is_master() is True

        plan.update_server_not_ready()
        assert manager.is_master() is False

    def test_role_change_republishes_the_advertisement(self):
        """A promotion/yield re-registers until the node acknowledged the value."""
        plan, _ = make_plan()
        plan._register(publish_endpoint=False)
        assert plan._sent_advert_generation == plan._advert_generation

        plan.update_server_ready()
        assert plan._sent_advert_generation != plan._advert_generation
        plan._republish_advert()
        kind, frame = plan._client.calls[-1]
        assert kind == "register"
        assert frame["server_ready"] is True
        assert frame["endpoints"], "a serving node republishes its endpoint"
        assert plan._sent_advert_generation == plan._advert_generation

        plan.update_server_not_ready()
        plan._republish_advert()
        assert plan._client.calls[-1][1]["server_ready"] is False

    def test_a_refused_register_does_not_strand_a_stale_advertisement(self):
        """A refusal leaves the generation unsent so the next wake retries."""
        plan, _ = make_plan()

        def refuse(frame):
            raise RendezvousRefused("rate_limited", 30)

        plan._client.register = refuse
        plan.update_server_ready()
        with pytest.raises(RendezvousRefused):
            plan._republish_advert()
        assert plan._sent_advert_generation != plan._advert_generation

    def test_lease_loop_survives_a_uniform_refusal(self):
        """A refusal is not a transport failure: the loop keeps its lease state.

        Regression: the client used to raise ``RendezvousProtocolError`` ("expected
        a 'ack' frame, got 'response'"), which the lease loop treated as an
        unreachable node — resetting to a full first register on every wake and
        deepening the node's rate limit instead of backing off.
        """
        plan, _ = make_plan(refresh_interval=1.0)
        registrations = []

        def refuse(frame):
            registrations.append(frame)
            raise RendezvousRefused("rate_limited", 30)

        plan._client.register = refuse
        plan._client.query = lambda frame: None
        plan._running = True
        thread = threading.Thread(target=plan._lease_loop, name="test-lease", daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 5.0
            while not registrations and time.monotonic() < deadline:
                time.sleep(0.05)
            assert registrations, "the lease loop never attempted a register"
        finally:
            plan._stop.set()
            plan._wake.set()
            thread.join(timeout=5.0)
        # The loop kept running (no crash) and did not immediately re-register:
        # the refusal is retried at the normal cadence, not as a fresh register.
        assert not thread.is_alive()
        assert len(registrations) == 1

    def test_a_token_required_refusal_reaches_the_front_end(self, monkeypatch):
        """A protected-bucket refusal is the one the user can act on.

        ``_log_refusal`` keeps ``rate_limited``/``overloaded`` log-only, but a
        ``token_required`` answer means the group key (shared password) is
        missing or wrong: emit a structured warning so the desktop shows it as
        a toast, not just as a log line.
        """
        plan, _ = make_plan()
        emitted: list[tuple[str, str, str]] = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning",
            lambda message, **kwargs: emitted.append((message, kwargs["source"], kwargs["reason"])),
        )

        plan._log_refusal(RendezvousRefused("token_required"))

        assert len(emitted) == 1
        message, source, reason = emitted[0]
        assert source == "rendezvous"
        assert reason == "rendezvous_token_required"
        assert "token_required" in message
        # Actionable, not just the raw code: name the gated bucket and the fix
        # (the node's key line must hold the DERIVED group key, not the password).
        assert "shared" in message
        assert "derive-group-key" in message

    def test_a_transient_refusal_stays_log_only(self, monkeypatch):
        """``rate_limited``/``overloaded`` heal themselves: no structured event."""
        plan, _ = make_plan()
        emitted: list = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning",
            lambda *a, **k: emitted.append((a, k)),
        )

        plan._log_refusal(RendezvousRefused("rate_limited", 30))

        assert emitted == []

    def test_a_repeated_token_refusal_is_surfaced_once(self, monkeypatch):
        """The per-error dedup keeps the front-end from being re-notified."""
        plan, _ = make_plan()
        emitted: list = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning",
            lambda *a, **k: emitted.append((a, k)),
        )

        plan._log_refusal(RendezvousRefused("token_required"))
        plan._log_refusal(RendezvousRefused("token_required"))

        assert len(emitted) == 1

    def test_query_refusal_keeps_the_peers_already_known(self):
        """A refused query yields an empty sample by contract, not an exception."""
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._query_peers()
        known = [p.cid for p in manager.get_alive_peers()]
        assert known == [OTHER, UDP_ONLY]

        refused = {
            "protocol_version": "rdv/1",
            "type": "response",
            "peers": [],
            "count": 0,
            "ttl": 60,
            "error": "rate_limited",
            "retry_after": 42,
        }
        queries: list[dict] = []

        def refused_query(frame):
            queries.append(frame)
            return node_reply(dict(refused))

        plan._client.query = refused_query
        plan._next_query_at = 0.0  # bypass the cadence gate; exercise the refusal
        plan._query_peers()  # must not raise
        assert [p.cid for p in manager.get_alive_peers()] == known
        assert plan._next_query_at > time.monotonic(), "retry_after must arm a backoff"
        # A query inside the backoff window is skipped entirely (no network call).
        plan._query_peers()
        assert len(queries) == 1

    def test_query_overloaded_refusal_keeps_the_peers_already_known(self):
        """``overloaded`` (node capacity) is handled like a rate-limit refusal."""
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._query_peers()
        known = [p.cid for p in manager.get_alive_peers()]
        assert known == [OTHER, UDP_ONLY]

        refused = {
            "protocol_version": "rdv/1",
            "type": "response",
            "peers": [],
            "count": 0,
            "ttl": 60,
            "error": "overloaded",
            "retry_after": 60,
        }

        def refused_query(frame):
            return node_reply(dict(refused))

        plan._client.query = refused_query
        plan._next_query_at = 0.0  # bypass the cadence gate; exercise the refusal
        plan._query_peers()  # must not raise
        assert [p.cid for p in manager.get_alive_peers()] == known
        assert plan._next_query_at > time.monotonic(), "retry_after must arm a backoff"


class TestQueryBudget:
    def test_group_incomplete_keeps_the_sustainable_cadence(self):
        """A known master is not proof the group is complete.

        The serving peer relays how many clients it holds, so the group has at
        least ``1 + connected`` members: seeing fewer peers than that means the
        node's random sample missed someone, and only another query finds them —
        the refresh cadence would keep that peer invisible for up to 30 s.
        """
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._burst_left = 0
        master = peer_from_wire(
            plan, relayed_peer(OTHER, ip="203.0.113.10", port=8443, server_ready=True, connected=2)
        )
        assert master is not None
        manager.add_peer(master)
        assert manager.get_master_cid() == OTHER
        assert plan._query_interval() == RENDEZVOUS_QUERY_ACTIVE_INTERVAL

    def test_complete_group_uses_the_refresh_cadence(self):
        """A two-node group is complete, so the extra query traffic stops."""
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._burst_left = 0
        master = peer_from_wire(
            plan, relayed_peer(OTHER, ip="203.0.113.10", port=8443, server_ready=True, connected=1)
        )
        assert master is not None
        manager.add_peer(master)
        assert plan._query_interval() == plan._refresh_interval

    def test_request_sample_reopens_the_query_gate(self):
        """A WebSocket admission must not wait for the cadence to be listed."""
        plan, _ = make_plan()
        plan._peer_manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._next_query_at = time.monotonic() + 30.0
        # A start-up jitter must not delay an explicitly requested sample either.
        plan._burst_gate = time.monotonic() + 2.0
        plan.request_sample()
        assert plan._next_query_at == 0.0
        assert plan._burst_gate == 0.0
        assert plan._wake.is_set()
        plan._query_peers()
        assert [call for call in plan._client.calls if call[0] == "query"]

    def test_a_drawn_peer_without_endpoints_is_re_sampled_soon(self):
        """A peer that exists but is not dialable yet must not wait a cadence.

        Its first ``register`` carries no ``endpoints[]`` (the STUN echo comes
        first and the publication is the next lease tick), which is exactly the
        state a master draws right after admitting the peer's WebSocket.
        """
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._burst_left = 0
        plan._client.query = lambda frame: node_reply(
            {
                "protocol_version": "rdv/1",
                "type": "response",
                "peers": [
                    relayed_peer(OTHER, ip="203.0.113.10", port=8443, reachable=False),
                ],
                "count": 1,
                "ttl": 60,
            }
        )
        plan._query_peers()
        assert manager.get_alive_peers() == []
        assert plan._unpublished_peer is True
        assert plan._next_query_at - time.monotonic() <= RENDEZVOUS_QUERY_BURST_INTERVAL
        # Bounded: a peer that never publishes stops earning retries and leaves
        # the plan on the sustainable cadence instead of the refresh one.
        for _ in range(RENDEZVOUS_UNPUBLISHED_SAMPLE_RETRIES + 2):
            plan._next_query_at = 0.0
            plan._query_peers()
        assert plan._unpublished_retries == RENDEZVOUS_UNPUBLISHED_SAMPLE_RETRIES
        assert plan._query_interval() == RENDEZVOUS_QUERY_ACTIVE_INTERVAL
        # The retries stop as soon as a sample draws no unpublished peer.
        plan._client.query = lambda frame: node_reply(
            {
                "protocol_version": "rdv/1",
                "type": "response",
                "peers": [relayed_peer(OTHER, ip="203.0.113.10", port=8443)],
                "count": 1,
                "ttl": 60,
            }
        )
        plan._next_query_at = 0.0
        plan._query_peers()
        assert plan._unpublished_retries == 0

    def test_the_start_burst_is_jittered_per_process(self, monkeypatch):
        """Clients behind one address must not burst in lockstep.

        They share the node's per-IP budgets and are usually started together (a
        reboot, a rollout, a router coming back), so the burst is armed behind a
        random offset: without it a whole household would spend its tokens at the
        same instants and pay a ``retry_after`` before the first sample.
        """
        from hsync_client.p2p.rendezvous import rdv as plan_mod

        plan, _ = make_plan()
        plan._peer_manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        monkeypatch.setattr(plan_mod.random, "uniform", lambda low, high: high / 2)
        before = time.monotonic()
        plan._arm_burst()
        assert plan._burst_left == RENDEZVOUS_QUERY_BURST_COUNT
        assert before < plan._burst_gate <= before + RENDEZVOUS_QUERY_BURST_JITTER_S
        # Inside the jitter window no query is sent and no token is spent.
        plan._query_peers()
        assert not [call for call in plan._client.calls if call[0] == "query"]
        plan._burst_gate = 0.0
        plan._query_peers()
        assert [call for call in plan._client.calls if call[0] == "query"]

    def test_the_lease_loop_wakes_when_a_sample_is_due(self):
        """An early scheduled sample must not wait the whole cadence.

        The loop re-checks the gate itself, so it has to sleep until the gate
        opens: a node-supplied ``retry_after`` and an unpublished-peer re-sample
        both schedule a sample sooner than the lease cadence.
        """
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._burst_left = 0
        plan._next_query_at = time.monotonic() + 1.0
        assert plan._next_wake_delay() <= 1.05
        # A backoff is a floor, never a ceiling.
        assert plan._next_wake_delay(backoff=5.0) >= 5.0
        # The cadence applies once the gate is already open.
        plan._next_query_at = 0.0
        assert plan._next_wake_delay() == plan._query_interval()

    def test_queries_respect_the_cadence(self):
        """Steady-state queries are spaced by the refresh interval, not per tick."""
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        plan._query_peers()
        first = len([c for c in plan._client.calls if c[0] == "query"])
        assert first == 1
        plan._query_peers()  # still inside the window: skipped
        assert len([c for c in plan._client.calls if c[0] == "query"]) == first
        plan._next_query_at = 0.0  # window elapsed
        plan._query_peers()
        assert len([c for c in plan._client.calls if c[0] == "query"]) == first + 1

    def test_a_sample_logs_how_many_other_peers_it_drew(self):
        """The drawn count tells a config mismatch apart from a timeout."""
        from loguru import logger as log

        plan, _ = make_plan()
        plan._peer_manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        messages: list[str] = []
        sink_id = log.add(messages.append, level="DEBUG", format="{message}")
        try:
            plan._query_peers()
        finally:
            log.remove(sink_id)

        assert any("sample:" in m and "other peer(s)" in m for m in messages), messages


class TestLeaseFailurePolicy:
    """A slow round is not a dead node, and a retry must not hammer one."""

    @staticmethod
    def _failure() -> RendezvousUnreachable:
        return RendezvousUnreachable(
            "rendezvous rdv.example.net:443: timed out waiting for an ack",
            detail="timed out waiting for an ack",
        )

    def test_one_failure_does_not_warn_and_cancels_the_burst(self, monkeypatch):
        """A busy uplink looks exactly like this: INFO, no banner, no burst."""
        import hsync_client.p2p.rendezvous.rdv as rdv_module

        warned: list[str] = []
        monkeypatch.setattr(
            rdv_module, "emit_warning", lambda message, **_kw: warned.append(message)
        )
        plan, _ = make_plan()
        plan._burst_left = RENDEZVOUS_QUERY_BURST_COUNT

        delay = plan._record_lease_failure(self._failure())

        assert warned == []
        assert plan._burst_left == 0
        assert plan._consecutive_failures == 1
        # Each attempt already costs the whole reply budget: the next one waits.
        assert RDV_FAILURE_BACKOFF_BASE_S * 0.5 <= delay <= RDV_FAILURE_BACKOFF_BASE_S

    def test_a_run_of_failures_warns_once_without_a_duplicated_authority(self, monkeypatch):
        import hsync_client.p2p.rendezvous.rdv as rdv_module

        warned: list[str] = []
        monkeypatch.setattr(
            rdv_module, "emit_warning", lambda message, **_kw: warned.append(message)
        )
        plan, _ = make_plan()

        for _ in range(RDV_FAILURE_WARN_AFTER - 1):
            plan._record_lease_failure(self._failure())
        assert warned == []
        plan._record_lease_failure(self._failure())

        assert warned == [
            "Rendezvous rdv.example.net:443 unreachable: timed out waiting for an ack"
        ]

    def test_the_ack_timeout_hint_names_a_stale_or_skewed_node(self, monkeypatch):
        """A handshake answered but a frame dropped is the skew/stale-node signature."""
        from loguru import logger as log

        import hsync_client.p2p.rendezvous.rdv as rdv_module

        monkeypatch.setattr(rdv_module, "emit_warning", lambda *_a, **_k: None)
        plan, _ = make_plan()
        messages: list[str] = []
        sink_id = log.add(messages.append, level="WARNING", format="{message}")
        try:
            for _ in range(RDV_FAILURE_WARN_AFTER):
                plan._record_lease_failure(self._failure())
        finally:
            log.remove(sink_id)

        assert any("lockstep" in message for message in messages), messages

    def test_the_backoff_doubles_and_is_capped(self, monkeypatch):
        """Un-jittered retries would synchronize the peers behind one NAT."""
        import hsync_client.p2p.rendezvous.rdv as rdv_module

        monkeypatch.setattr(rdv_module, "emit_warning", lambda *_a, **_kw: None)
        plan, _ = make_plan()

        bounds = []
        for _ in range(6):
            delay = plan._record_lease_failure(self._failure())
            exponent = min(plan._consecutive_failures - 1, 3)
            nominal = min(RDV_FAILURE_BACKOFF_BASE_S * 2**exponent, RDV_FAILURE_BACKOFF_MAX_S)
            assert nominal * 0.5 <= delay <= nominal
            bounds.append(nominal)

        assert bounds[:4] == [5.0, 10.0, 20.0, 30.0]
        assert bounds[4:] == [RDV_FAILURE_BACKOFF_MAX_S] * 2

    def test_success_resets_the_streak_and_retracts_the_warning(self, monkeypatch):
        import hsync_client.p2p.rendezvous.rdv as rdv_module

        cleared: list[str] = []
        monkeypatch.setattr(rdv_module, "emit_warning_cleared", cleared.append)
        monkeypatch.setattr(rdv_module, "emit_warning", lambda *_a, **_kw: None)
        plan, _ = make_plan()
        plan._record_lease_failure(self._failure())

        plan._clear_lease_failure()

        assert plan._consecutive_failures == 0
        assert cleared == ["rendezvous"]


class TestWaitForRendezvous:
    def test_wait_never_queries_the_rendezvous(self):
        """Regression: the wait must not poll ``query`` (1 s poll → refusal storm).

        The rendezvous rate-limits ``query`` to 5/min per (IP, bucket); a rendezvous
        wait that queries itself exhausts the budget and is refused for the rest
        of the window. The lease loop owns the network cadence.
        """
        plan, _ = make_plan()
        plan._peer_manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan.wait_for_rendezvous(timeout=0.05)
        assert [c for c in plan._client.calls if c[0] == "query"] == []

    def test_wait_returns_as_soon_as_a_peer_is_known(self):
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        manager.add_peer(peer_from_wire(plan, RESPONSE["peers"][0]))
        start = time.monotonic()
        plan.wait_for_rendezvous(timeout=5.0)
        assert time.monotonic() - start < 1.0, "must wake on the peer-change event"
        assert [c for c in plan._client.calls if c[0] == "query"] == []


class TestRendezvousClockEcho:
    """A degraded host takes its time reference from the lease ack (ADR-0055)."""

    def test_register_records_the_ack_clock_when_untrusted(self, monkeypatch):
        from datetime import UTC, datetime

        from hsync_common.clock import offset_store

        plan, _ = make_plan()
        now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        monkeypatch.setattr(
            plan._client, "register", lambda frame: node_reply(dict(ACK, server_time=now))
        )
        assert plan._register(publish_endpoint=False) is True
        assert offset_store.is_trusted() is True
        assert abs(offset_store.get()) < 5.0

    def test_a_better_measurement_survives_a_plausible_echo(self, monkeypatch):
        from datetime import UTC, datetime

        from hsync_common.clock import ClockSource, offset_store

        offset_store.record_measured(0.5, rtt=0.02, source=ClockSource.NTP)
        plan, _ = make_plan()
        now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        monkeypatch.setattr(
            plan._client, "register", lambda frame: node_reply(dict(ACK, server_time=now))
        )
        assert plan._register(publish_endpoint=False) is True
        assert offset_store.get() == 0.5

    def test_unreachable_rendezvous_does_not_abort_the_wait(self):
        """The wait never touches the network, so a dead rendezvous cannot break it."""
        plan, _ = make_plan()
        plan._peer_manager = PeerManager(local_cid=CID, bucket="shared", group="home")

        def boom(frame):
            raise RendezvousUnreachable("rendezvous rdv.example.net:443: ConnectionError")

        plan._client.query = boom
        assert plan.wait_for_rendezvous(timeout=0.05) is None

    def test_lease_loop_reports_an_unreachable_node_as_a_warning(self, monkeypatch):
        """A dead node is retried and reported after a run of failures, never disabled.

        The first failed rounds only log: one slow round is what a saturated
        uplink looks like (``_record_lease_failure``), so the warning — and the UI
        banner — describe a run of them. The backoff is compressed here so the
        escalation is reachable inside the test's window.
        """
        warnings: list[dict] = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning",
            lambda message, **kwargs: warnings.append({"message": message, **kwargs}),
        )
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.RDV_FAILURE_WARN_AFTER", 2)
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.RDV_FAILURE_BACKOFF_BASE_S", 0.01)
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.RDV_FAILURE_BACKOFF_MAX_S", 0.01)
        plan, _ = make_plan(refresh_interval=0.01)

        def unreachable(_frame):
            raise RendezvousUnreachable("ConnectionError")

        plan._client.register = unreachable
        plan._running = True
        thread = threading.Thread(target=plan._lease_loop, name="test-lease-dead", daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10.0
            while not warnings and time.monotonic() < deadline:
                time.sleep(0.05)
        finally:
            plan._stop.set()
            plan._wake.set()
            thread.join(timeout=5.0)
        assert not thread.is_alive()
        assert warnings, "a run of failures must reach the warning"
        assert {(w["source"], w["reason"]) for w in warnings} == {
            ("rendezvous", "rendezvous_unreachable")
        }
        assert plan._consecutive_failures >= 2
        # A source that may come back is retried, not disabled.
        assert plan.source_disabled() is False

    def test_a_disabled_source_does_not_break_the_wait(self):
        """An untrusted node disables its source; the wait still returns.

        Regression: the wait used to re-raise the trust failure, which ended the
        whole p2p run even when the local network had peers to sync with.
        """
        plan, _ = make_plan()
        plan._peer_manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._disable_source("pin mismatch")

        plan.wait_for_rendezvous(timeout=0.05)

        assert plan.source_disabled() is True

    def test_disable_source_logs_guidance_with_angle_brackets_literally(self):
        """A ``<...>`` in the recovery prose must reach the log, not crash it.

        Regression: ``--rendezvous-server-fingerprint <fp>`` made loguru's
        colorizer raise on the record, which dropped the ERROR and hid that the
        source stopped. The record must be emitted verbatim.
        """
        import io

        import loguru

        from hsync_client.telemetry.logger import _format_record_colored

        buffer = io.StringIO()
        # The client's console formatter with ``colorize=True`` parses markup in
        # the message, reproducing the runtime sink: pre-fix the ``<fp>`` made it
        # raise and the ERROR record was dropped.
        sink = loguru.logger.add(
            buffer, format=_format_record_colored, colorize=True, enqueue=False
        )
        try:
            plan, _ = make_plan()
            plan._peer_manager = PeerManager(local_cid=CID, bucket="shared", group="home")
            plan._disable_source(
                "untrusted", guidance="pass --rendezvous-server-fingerprint <fp> to trust it"
            )
        finally:
            loguru.logger.remove(sink)

        assert plan.source_disabled() is True
        assert "pass --rendezvous-server-fingerprint <fp> to trust it" in buffer.getvalue()


class TestUntrustedNodeDisablesTheSource:
    def test_lease_loop_disables_the_source_on_a_pin_mismatch(self):
        """A ``RendezvousFingerprintMismatch`` stops this source, not the run."""
        plan, _ = make_plan(refresh_interval=1.0)

        def mismatch(frame):
            raise RendezvousFingerprintMismatch("pin mismatch")

        plan._client.register = mismatch
        plan._running = True
        thread = threading.Thread(target=plan._lease_loop, name="test-lease", daemon=True)
        thread.start()
        thread.join(timeout=5.0)
        assert not thread.is_alive(), "the lease loop must stop on a pin mismatch"
        assert plan.source_disabled() is True
        # The remaining sources are untouched: the shared peer state still
        # delivers whatever the local network found.
        plan._peer_manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan.wait_for_rendezvous(timeout=0.05)

    def test_lease_loop_disables_the_source_on_a_refused_prompt(self):
        """A declined/unpromptable trust disables the source: never re-prompt."""
        plan, _ = make_plan(refresh_interval=1.0)

        def refuse(frame):
            raise RendezvousNotTrusted("fingerprint not accepted")

        plan._client.register = refuse
        plan._running = True
        thread = threading.Thread(target=plan._lease_loop, name="test-lease", daemon=True)
        thread.start()
        thread.join(timeout=5.0)
        assert not thread.is_alive(), "the lease loop must stop when trust is refused"
        assert plan.source_disabled() is True

    def test_lease_loop_logs_the_recovery_guidance_once(self):
        """The recovery block is logged where trust failed, in one line."""
        from loguru import logger as log

        plan, _ = make_plan(refresh_interval=1.0)
        reason = "rendezvous rdv.example.net:443: certificate fingerprint does not match"

        def mismatch(_frame):
            raise RendezvousFingerprintMismatch(
                reason,
                guidance="Rendezvous 'rdv.example.net:443' trust failed: GUIDANCE",
            )

        plan._client.register = mismatch
        messages: list[str] = []
        sink_id = log.add(messages.append, level="ERROR", format="{message}")
        plan._running = True
        thread = threading.Thread(target=plan._lease_loop, name="test-lease-guidance", daemon=True)
        try:
            thread.start()
            thread.join(timeout=5.0)
        finally:
            log.remove(sink_id)
        assert not thread.is_alive()
        assert any("GUIDANCE" in message for message in messages)

    def test_the_disable_is_published_as_a_structured_warning(self, monkeypatch):
        """The front-end learns the source degraded (one line, not the guidance)."""
        warnings: list[dict] = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning",
            lambda message, **kwargs: warnings.append({"message": message, **kwargs}),
        )
        plan, _ = make_plan()

        plan._disable_source(
            "rendezvous rdv.example.net:443: certificate fingerprint does not match",
            guidance="Rendezvous 'rdv.example.net:443' trust failed: GUIDANCE",
        )

        assert warnings == [
            {
                "message": "rendezvous rdv.example.net:443: certificate fingerprint does not "
                "match — rdv rendezvous stopped, local network discovery continues",
                "source": "rendezvous",
                "reason": "rendezvous_untrusted",
                "url": "rdv.example.net:443",
            }
        ]


class TestUpnpLifecycle:
    """A router that refuses or loses the mapping must be visible and recoverable."""

    def test_a_network_without_an_igd_is_reported_as_a_path_fact(self, monkeypatch):
        """No IGD is not a refusal: the LAN candidates still publish and the
        operator hears which network fact kept the port closed."""
        warnings: list[dict] = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning",
            lambda message, **kwargs: warnings.append({"message": message, **kwargs}),
        )
        plan, _ = make_plan(
            upnp_enabled=True,
            fake_upnp=FakeUpnp(reachable=False, failure=UpnpFailure.no_gateway),
        )
        plan.update_endpoint_ready(True)

        plan._publish_endpoint()

        assert warnings == [
            {
                "message": "UPnP: no internet gateway device found on this network, so the "
                "p2p port could not be opened automatically; the endpoint stays "
                "reachable on the local network only",
                "source": "upnp",
                "reason": "upnp_no_gateway",
                "transient": True,
            }
        ]
        kind, frame = plan._client.calls[-1]
        assert kind == "register"
        assert frame["inbound"] is False
        assert plan._inbound is False
        assert frame["endpoints"], "the LAN candidates must still be advertised"

    def test_a_refused_mapping_names_the_port_to_forward(self, monkeypatch):
        """A gateway that refuses is actionable: the warning carries the port."""
        warnings: list[dict] = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning",
            lambda message, **kwargs: warnings.append({"message": message, **kwargs}),
        )
        plan, _ = make_plan(upnp_enabled=True, fake_upnp=FakeUpnp(reachable=False))
        plan.update_endpoint_ready(True)

        plan._publish_endpoint()

        assert warnings[0]["reason"] == "upnp_refused"
        assert "TCP 8443" in warnings[0]["message"]
        assert plan._shared_upnp.failure is UpnpFailure.refused

    def test_a_refused_mapping_is_logged_for_a_run_without_a_front_end(self, monkeypatch):
        """The event channel needs a reader: a CLI-only run reads the log.

        The refusal is actionable, and the sentence carries the port to forward,
        so it must reach the log at default verbosity.
        """
        spy = LogSpy()
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.log", spy)
        plan, _ = make_plan(upnp_enabled=True, fake_upnp=FakeUpnp(reachable=False))
        plan.update_endpoint_ready(True)

        plan._publish_endpoint()

        refusals = [line for level, line in spy.lines if level == "warning"]
        assert len(refusals) == 1
        assert refusals[0].startswith("UPnP port mapping unavailable:")
        assert "TCP 8443" in refusals[0]

    def test_a_confirmed_mapping_clears_the_warning(self, monkeypatch):
        cleared: list[str] = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning_cleared",
            cleared.append,
        )
        plan, _ = make_plan(upnp_enabled=True)
        plan.update_endpoint_ready(True)

        plan._publish_endpoint()

        assert cleared == ["upnp"]
        assert plan._inbound is True

    def test_the_recheck_is_armed_one_interval_ahead(self):
        plan, _ = make_plan(upnp_enabled=True)
        plan.update_endpoint_ready(True)
        before = time.monotonic()

        plan._publish_endpoint()

        assert (
            before + UPNP_VERIFY_INTERVAL_S
            <= plan._next_upnp_verify_at
            <= (time.monotonic() + UPNP_VERIFY_INTERVAL_S)
        )

    def test_the_recheck_never_runs_on_every_lease_tick(self):
        """The blocking SSDP probe is one per interval, not one per lease cycle."""
        plan, fake_upnp = make_plan(upnp_enabled=True)
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()

        action, _first = plan._lease_action(False)

        assert action == "refresh"
        assert fake_upnp.verifies == 0
        assert plan._upnp_recheck_due() is False

    def test_a_failed_recheck_rearms_the_interval(self, monkeypatch):
        """A lost mapping is not re-probed until the next interval elapses."""
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.emit_warning", lambda *_a, **_k: None)
        plan, fake_upnp = make_plan(upnp_enabled=True)
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()
        fake_upnp.verify_result = False

        plan._verify_upnp_mapping()

        assert fake_upnp.verifies == 1
        assert plan._upnp_recheck_due() is False

    def test_a_mapping_that_survives_the_recheck_keeps_the_endpoint(self, monkeypatch):
        cleared: list[str] = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning_cleared",
            cleared.append,
        )
        plan, fake_upnp = make_plan(upnp_enabled=True)
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()

        plan._verify_upnp_mapping()

        assert fake_upnp.verifies == 1
        assert "upnp" in cleared
        assert plan._published_endpoints is True
        assert plan._inbound is True
        assert plan._next_upnp_verify_at > time.monotonic()

    def test_the_shared_mapping_returns_the_recovered_port(self):
        """A mapper that healed through rediscovery updates the shared cache."""
        plan, fake_upnp = make_plan(upnp_enabled=True)
        assert plan._shared_upnp.external_port(8443) == 8443
        fake_upnp.external_port = 9443  # the router came back behind another port

        assert plan._shared_upnp.verify() == 9443

    def test_a_lost_mapping_withdraws_the_external_candidate_and_warns(self, monkeypatch):
        """A router reboot drops the mapping: only the external candidate must go."""
        warnings: list[dict] = []
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning",
            lambda message, **kwargs: warnings.append({"message": message, **kwargs}),
        )
        plan, fake_upnp = make_plan(upnp_enabled=True)
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()
        assert plan._inbound is True
        fake_upnp.verify_result = False

        plan._verify_upnp_mapping()

        assert fake_upnp.verifies == 1
        assert warnings and warnings[-1]["source"] == "upnp"
        assert warnings[-1]["reason"] == "upnp_refused"
        assert plan._external_port is None
        assert plan._inbound is False
        _kind, frame = plan._client.calls[-1]
        assert frame["inbound"] is False
        assert frame["endpoints"], "the LAN candidates must still be advertised"
        # The record stays published, so the periodic re-check stays armed and
        # the next interval re-maps from scratch: a reboot heals by itself.
        assert plan._published_endpoints is True
        plan._next_upnp_verify_at = 0.0
        assert plan._upnp_recheck_due() is True

        fake_upnp.reachable = True
        plan._verify_upnp_mapping()

        assert fake_upnp.mapped == [8443, 8443]
        assert plan._inbound is True

    def test_a_failed_publication_is_retried_after_the_interval(self, monkeypatch):
        """A router that comes back is picked up by the next re-check, not a tick."""
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.emit_warning", lambda *_a, **_k: None)
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.rdv.emit_warning_cleared", lambda *_a, **_k: None
        )
        plan, fake_upnp = make_plan(upnp_enabled=True, fake_upnp=FakeUpnp(reachable=False))
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()
        assert plan._external_port is None
        fake_upnp.reachable = True

        plan._verify_upnp_mapping()

        assert plan._external_port == 8443
        assert plan._inbound is True
        assert fake_upnp.mapped == [8443, 8443]


class TestUdpCandidatePublication:
    """The direct tier's udp candidate is published from the socket's STUN view."""

    def test_the_public_udp_candidate_is_published_first(self):
        fake_udp = FakeUdpSocket(port=51820, external=MappedAddress("203.0.113.9", 51820))
        plan, _ = make_plan(fake_udp=fake_udp)
        plan.update_endpoint_ready(True)

        plan._publish_endpoint()

        assert fake_udp.observations == 1
        _kind, frame = plan._client.calls[-1]
        assert frame["endpoints"][0] == {"proto": "udp", "host": "203.0.113.9", "port": 51820}
        assert is_valid_request(frame)

    def test_an_unanswered_probe_publishes_only_the_lan_udp_candidate(self):
        """A node without STUN (or a firewall) degrades to the LAN candidates."""
        fake_udp = FakeUdpSocket(port=51820, external=None)
        plan, _ = make_plan(fake_udp=fake_udp)
        plan.update_endpoint_ready(True)

        plan._publish_endpoint()

        _kind, frame = plan._client.calls[-1]
        udp = [endpoint for endpoint in frame["endpoints"] if endpoint["proto"] == "udp"]
        assert len(udp) == 1
        assert udp[0]["port"] == 51820
        assert udp[0]["host"] != "203.0.113.9", "no public endpoint was learned"
        assert is_valid_request(frame)

    def test_no_socket_means_no_udp_candidate(self):
        plan, _ = make_plan(fake_udp=FakeUdpSocket(port=None, external=None))
        plan.update_endpoint_ready(True)

        plan._publish_endpoint()

        _kind, frame = plan._client.calls[-1]
        assert all(endpoint["proto"] == "tcp" for endpoint in frame["endpoints"])
        assert is_valid_request(frame)

    def test_the_kill_switch_publishes_no_udp_candidate(self):
        """``--no-p2p-quic``: no probe, no udp candidate, the other tiers intact."""
        fake_udp = FakeUdpSocket(port=51820, external=MappedAddress("203.0.113.9", 51820))
        plan, _ = make_plan(fake_udp=fake_udp, udp_enabled=False)
        plan.update_endpoint_ready(True)

        plan._publish_endpoint()

        assert fake_udp.observations == 0, "a disabled tier must not probe"
        _kind, frame = plan._client.calls[-1]
        assert all(endpoint["proto"] == "tcp" for endpoint in frame["endpoints"])
        assert is_valid_request(frame)

    def test_a_network_change_forgets_the_udp_observation(self, monkeypatch):
        fake_udp = FakeUdpSocket(port=51820, external=MappedAddress("203.0.113.9", 51820))
        plan, _ = make_plan(fake_udp=fake_udp)
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.get_local_ip", lambda: "10.0.0.5")
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.base.get_local_addresses",
            lambda: LocalAddresses(ipv4=("10.0.0.5",), ipv6=()),
        )
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()
        assert fake_udp.external is not None

        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.get_local_ip", lambda: "10.1.0.5")
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.base.get_local_addresses",
            lambda: LocalAddresses(ipv4=("10.1.0.5",), ipv6=()),
        )

        assert plan._republish_stale_endpoint() is True
        assert fake_udp.resets == 1
        assert fake_udp.external is None

    def test_stop_leaves_a_shared_socket_open(self):
        """A multi-source run owns the socket above the plans."""
        fake_udp = FakeUdpSocket()
        plan, _ = make_plan(fake_udp=fake_udp)
        plan._running = True
        plan._thread = None

        plan.stop()

        assert plan._owns_udp_socket is False
        assert fake_udp.closed is False

    def test_stop_closes_an_owned_socket(self):
        plan, _ = make_plan(udp_socket=None)
        assert plan._owns_udp_socket is True
        plan._running = True
        plan._thread = None

        plan.stop()

        assert plan._udp.port is None


class TestStop:
    def test_stop_sends_leave_and_unmaps(self):
        plan, fake_upnp = make_plan(upnp_enabled=True)
        plan._shared_upnp.external_port(plan._port)
        plan._running = True
        plan._thread = None
        plan.stop()
        assert any(kind == "leave" for kind, _ in plan._client.calls)
        assert fake_upnp.unmapped is True

    def test_stop_after_an_untrusted_node_skips_leave(self):
        """Never contact a node declared untrusted: no lease to release."""
        plan, fake_upnp = make_plan(upnp_enabled=True)
        plan._disable_source("pin mismatch")
        plan._shared_upnp.external_port(plan._port)
        plan._running = True
        plan._thread = None
        plan.stop()
        assert not any(kind == "leave" for kind, _ in plan._client.calls)
        assert fake_upnp.unmapped is True


def test_rendezvous_default_port_matches_the_shared_ssot() -> None:
    """The client's bare-host default is the shared rdv/1 default (spec §Transport)."""
    from hsync_common.constants import RDV_DEFAULT_PORT

    from hsync_client.config.constants import RENDEZVOUS_DEFAULT_PORT

    assert RENDEZVOUS_DEFAULT_PORT == RDV_DEFAULT_PORT == 443


def test_register_is_skipped_without_a_local_fingerprint() -> None:
    """No pin-comparable cert_fp means no register, never an invalid frame."""
    plan, _ = make_plan(cert_fingerprint=None)
    calls_before = len(plan._client.calls)
    plan._register(publish_endpoint=False)
    assert len(plan._client.calls) == calls_before


class TestNetworkChange:
    """An address change must republish the endpoints the rendezvous relays."""

    def test_a_changed_address_republishes_with_the_new_candidates(self, monkeypatch):
        plan, fake_upnp = make_plan(upnp_enabled=True)
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.get_local_ip", lambda: "203.0.113.10")
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.base.get_local_addresses",
            lambda: LocalAddresses(ipv4=("203.0.113.10",), ipv6=()),
        )
        plan.update_server_ready()
        plan._publish_endpoint()

        _kind, first = plan._client.calls[-1]
        assert "203.0.113.10" in {endpoint["host"] for endpoint in first["endpoints"]}
        assert plan._published_local_ip == "203.0.113.10"

        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.get_local_ip", lambda: "198.51.100.7")
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.base.get_local_addresses",
            lambda: LocalAddresses(ipv4=("198.51.100.7",), ipv6=()),
        )
        assert plan._republish_stale_endpoint() is True
        assert plan._published_endpoints is False
        # The mapping belonged to the previous network: it is dropped and the
        # next publish maps the live port again.
        assert fake_upnp.unmapped is True

        plan._publish_endpoint()
        _kind, republished = plan._client.calls[-1]
        assert "198.51.100.7" in {endpoint["host"] for endpoint in republished["endpoints"]}
        assert "203.0.113.10" not in {endpoint["host"] for endpoint in republished["endpoints"]}
        assert plan._published_local_ip == "198.51.100.7"
        # The new network needs its own mapping: the port is mapped again.
        assert fake_upnp.mapped == [8443, 8443]

    def test_an_unchanged_address_keeps_the_publication(self, monkeypatch):
        plan, _ = make_plan()
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.get_local_ip", lambda: "203.0.113.10")
        monkeypatch.setattr(
            "hsync_client.p2p.rendezvous.base.get_local_addresses",
            lambda: LocalAddresses(ipv4=("203.0.113.10",), ipv6=()),
        )
        plan.update_server_ready()
        plan._publish_endpoint()
        assert plan._republish_stale_endpoint() is False
        assert plan._published_endpoints is True

    def test_nothing_to_republish_before_the_first_publication(self, monkeypatch):
        """A node that never advertised an endpoint has nothing to invalidate."""
        plan, _ = make_plan()
        monkeypatch.setattr("hsync_client.p2p.rendezvous.rdv.get_local_ip", lambda: "198.51.100.7")
        assert plan._republish_stale_endpoint() is False

    def test_a_network_change_wakes_the_lease_loop(self):
        from hsync_client.net.watch import NetworkSignature

        plan, _ = make_plan()
        plan._on_network_change(NetworkSignature(source_ip="198.51.100.7", online=True))
        assert plan._wake.is_set()

    def test_a_lease_loss_republishes_the_serving_master_endpoint(self):
        """A dropped lease must not strand a serving master without candidates."""
        plan, _ = make_plan()
        plan.update_server_ready()
        plan._publish_endpoint()
        plan._client.refresh = lambda frame: None  # the node dropped the lease
        plan._external_port = 8443
        plan._refresh()
        _kind, frame = plan._client.calls[-1]
        assert frame["endpoints"], "the re-register after a lost lease must carry endpoints"
        assert plan._published_endpoints is True


class TestAdvertisedEndpointsOverride:
    """The ``HSYNC_P2P_TEST_ADVERTISED_ENDPOINTS`` seam (relay-e2e enabler)."""

    def test_unset_keeps_the_derived_candidates(self, monkeypatch):
        monkeypatch.delenv(_TEST_ADVERTISED_ENDPOINTS_ENV, raising=False)
        plan, _ = make_plan()
        plan._observed = MappedAddress(host="203.0.113.9", port=51000)
        assert endpoint_wire(plan) == [
            {"proto": "tcp", "host": "203.0.113.9", "port": 8443},
            {"proto": "tcp", "host": "192.0.2.10", "port": 8443},
            {"proto": "udp", "host": "192.0.2.10", "port": 51820},
        ]

    def test_override_replaces_the_derived_candidates(self, monkeypatch):
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "198.51.100.7:8443,198.51.100.8:8443")
        plan, _ = make_plan()
        plan._observed = MappedAddress(host="203.0.113.9", port=51000)
        assert endpoint_wire(plan) == [
            {"proto": "tcp", "host": "198.51.100.7", "port": 8443},
            {"proto": "tcp", "host": "198.51.100.8", "port": 8443},
        ]

    def test_a_udp_prefix_publishes_a_udp_candidate(self, monkeypatch):
        """``udp:HOST:PORT`` is how a black-box test forces the direct tier."""
        monkeypatch.setenv(
            _TEST_ADVERTISED_ENDPOINTS_ENV, "udp:198.51.100.7:51820,tcp:198.51.100.7:8443"
        )
        plan, _ = make_plan()
        plan._register(publish_endpoint=True)
        _kind, frame = plan._client.calls[-1]
        assert frame["endpoints"] == [
            {"proto": "udp", "host": "198.51.100.7", "port": 51820},
            {"proto": "tcp", "host": "198.51.100.7", "port": 8443},
        ]
        assert is_valid_request(frame)

    def test_an_entry_without_a_prefix_is_tcp(self, monkeypatch):
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "198.51.100.9:8443")
        plan, _ = make_plan()
        assert endpoint_wire(plan) == [{"proto": "tcp", "host": "198.51.100.9", "port": 8443}]

    def test_a_malformed_override_is_rejected(self, monkeypatch):
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "udp:198.51.100.7")
        plan, _ = make_plan()
        with pytest.raises(ValueError):
            plan._endpoint_wire(["192.0.2.10"])

    def test_override_is_published_in_the_register_frame(self, monkeypatch):
        """The published frame must carry the override verbatim (two dead candidates)."""
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "198.51.100.7:8443,198.51.100.8:8443")
        plan, _ = make_plan()
        plan._register(publish_endpoint=True)
        _kind, frame = plan._client.calls[-1]
        assert frame["endpoints"] == [
            {"proto": "tcp", "host": "198.51.100.7", "port": 8443},
            {"proto": "tcp", "host": "198.51.100.8", "port": 8443},
        ]
        assert is_valid_request(frame)

    def test_non_routable_override_candidates_are_dropped(self, monkeypatch):
        """A loopback/link-local candidate must not invalidate the whole register."""
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "127.0.0.1:8443,198.51.100.7:8443")
        plan, _ = make_plan()
        assert endpoint_wire(plan) == [
            {"proto": "tcp", "host": "198.51.100.7", "port": 8443},
        ]

    def test_all_non_routable_candidates_yield_an_endpointless_register(self, monkeypatch):
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "127.0.0.1:8443")
        plan, _ = make_plan()
        assert endpoint_wire(plan) == []

    def test_malformed_override_fails_fast(self, monkeypatch):
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "not-an-endpoint")
        plan, _ = make_plan()
        with pytest.raises(ValueError):
            plan._endpoint_wire(["192.0.2.10"])

    def test_file_seam_replaces_the_derived_candidates(self, monkeypatch, tmp_path):
        """The file seam feeds the register frame, re-read on every call."""
        seam = tmp_path / "endpoints"
        seam.write_text("198.51.100.7:8443,198.51.100.8:8443\n", encoding="utf-8")
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_FILE_ENV, str(seam))
        monkeypatch.delenv(_TEST_ADVERTISED_ENDPOINTS_ENV, raising=False)
        plan, _ = make_plan()
        assert endpoint_wire(plan) == [
            {"proto": "tcp", "host": "198.51.100.7", "port": 8443},
            {"proto": "tcp", "host": "198.51.100.8", "port": 8443},
        ]

    def test_a_changed_file_seam_triggers_a_republish(self, monkeypatch, tmp_path):
        """Rewriting the seam file republishes the new candidates (runtime seam)."""
        seam = tmp_path / "endpoints"
        seam.write_text("192.0.2.20:8443\n", encoding="utf-8")
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_FILE_ENV, str(seam))
        monkeypatch.delenv(_TEST_ADVERTISED_ENDPOINTS_ENV, raising=False)
        plan, _ = make_plan()
        plan.update_server_ready()
        plan._publish_endpoint()
        assert plan._republish_stale_endpoint() is False

        seam.write_text("198.51.100.7:8443\n", encoding="utf-8")
        assert plan._republish_stale_endpoint() is True
        plan._publish_endpoint()
        _kind, frame = plan._client.calls[-1]
        assert frame["endpoints"] == [{"proto": "tcp", "host": "198.51.100.7", "port": 8443}]


class TestMasterClaimGate:
    """E2: no incumbency claim before the rendezvous has been seen once."""

    def test_not_settled_before_the_first_answered_query(self):
        plan, _ = make_plan()
        plan._started_at = time.monotonic()
        assert plan.discovery_settled() is False

        plan._observed_sample = True
        assert plan.discovery_settled() is True

    def test_unreachable_rendezvous_settles_after_the_grace(self):
        from hsync_client.config.constants import MASTER_CLAIM_SETTLE_S

        plan, _ = make_plan()
        plan._started_at = time.monotonic() - (MASTER_CLAIM_SETTLE_S + 1.0)
        assert plan.discovery_settled() is True


class TestPublishedSignatureMatchesTheFrame:
    """The published candidate signature describes the frame the node received.

    Regression: the signature was re-derived after the acknowledgement, so a
    candidate list that changed during the register round trip was recorded as
    already published and never sent (the direct-tier black-box test waited
    for a republish that could not come).
    """

    def test_a_change_during_the_round_trip_is_republished(self, monkeypatch):
        monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "tcp:198.51.100.7:8443")

        class ChangingClient(FakeClient):
            def register(self, frame):
                monkeypatch.setenv(_TEST_ADVERTISED_ENDPOINTS_ENV, "udp:192.0.2.10:51820")
                return super().register(frame)

        plan, _ = make_plan(client_factory=ChangingClient)
        plan.update_endpoint_ready(True)
        plan._publish_endpoint()

        _kind, frame = plan._client.calls[-1]
        assert frame["endpoints"] == [{"proto": "tcp", "host": "198.51.100.7", "port": 8443}]
        assert plan._republish_stale_endpoint() is True


class TestAdvertisementMac:
    """``adv_mac``: a key holder trusts only election claims made with its key."""

    _FORGED = {"server_ready": True, "prefer_master": True, "inbound": True, "epoch": 2**53}

    def test_register_carries_a_mac_over_the_sent_advertisement(self):
        plan, _ = make_plan(prefer_master=True, sync_direction="upload-only")
        plan._register(publish_endpoint=False)
        _, frame = plan._client.calls[-1]
        assert is_valid_request(frame)
        fields = {
            key: frame.get(key)
            for key in (
                "cid",
                "bucket",
                "group",
                "cert_fp",
                "server_ready",
                "prefer_master",
                "never_master",
                "inbound",
                "epoch",
                "sync_direction",
            )
        }
        assert verify_advertisement_mac(P2P_KEY.encode("utf-8"), frame["adv_mac"], **fields)

    def test_a_keyless_register_carries_no_mac(self):
        plan, _ = make_plan(p2p_key=None)
        plan._register(publish_endpoint=False)
        _, frame = plan._client.calls[-1]
        assert "adv_mac" not in frame

    @pytest.mark.parametrize("mac", [None, "0" * 64])
    def test_an_unverified_claim_is_never_an_election_candidate(self, mac):
        plan, _ = make_plan()
        wire = relayed_peer(OTHER, ip="203.0.113.10", port=8443, signed=False, **self._FORGED)
        if mac is not None:
            wire["adv_mac"] = mac
        peer = peer_from_wire(plan, wire)
        assert peer is not None  # still a visible peer (presence, seeding)
        assert (peer.server_ready, peer.prefer_master, peer.inbound) == (False, False, False)
        assert peer.never_master is True
        assert peer.epoch == 0

    def test_an_unverified_peer_offers_no_udp_punch_target(self):
        """Regression: a stranger's udp candidates became the master's punch targets."""
        plan, _ = make_plan()
        endpoints = [
            {"proto": "tcp", "host": "203.0.113.10", "port": 8443},
            {"proto": "udp", "host": "192.0.2.50", "port": 53},
        ]
        wire = relayed_peer(OTHER, ip="203.0.113.10", port=8443, endpoints=endpoints, signed=False)
        peer = peer_from_wire(plan, wire)
        assert [c.proto for c in peer.endpoints] == ["tcp"]
        signed = peer_from_wire(
            plan, relayed_peer(OTHER, ip="203.0.113.10", port=8443, endpoints=endpoints)
        )
        assert [c.proto for c in signed.endpoints] == ["tcp", "udp"]

    def test_a_claim_edited_after_signing_is_refused(self):
        plan, _ = make_plan()
        wire = relayed_peer(OTHER, ip="203.0.113.10", port=8443, epoch=4)
        wire["epoch"] = 2**53  # replayed MAC, inflated term
        assert peer_from_wire(plan, wire).epoch == 0

    def test_a_signed_claim_is_kept(self):
        plan, _ = make_plan()
        peer = peer_from_wire(
            plan, relayed_peer(OTHER, ip="203.0.113.10", port=8443, **self._FORGED)
        )
        assert (peer.server_ready, peer.epoch, peer.never_master) == (True, 2**53, False)

    def test_without_a_key_the_relayed_claim_is_taken_as_is(self):
        plan, _ = make_plan(p2p_key=None)
        wire = relayed_peer(OTHER, ip="203.0.113.10", port=8443, signed=False, **self._FORGED)
        peer = peer_from_wire(plan, wire)
        assert (peer.server_ready, peer.epoch) == (True, 2**53)

    def test_a_forged_register_cannot_unseat_the_serving_master(self):
        """Regression: one unsigned register won every node's election."""
        plan, _ = make_plan()
        manager = PeerManager(local_cid=CID, bucket="shared", group="home")
        plan._peer_manager = manager
        manager.set_local_server_ready(True)
        assert manager.is_master() is True
        forged = peer_from_wire(
            plan, relayed_peer(OTHER, ip="203.0.113.10", port=8443, signed=False, **self._FORGED)
        )
        manager.add_peer(forged)
        assert manager.is_master() is True
        assert manager.get_master_cid() == CID
