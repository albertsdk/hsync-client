# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for Peer data class in P2P module."""

from hsync_client.nat_traversal import TCP_PROTO, CandidateEndpoint
from hsync_client.p2p_peer_models import LivenessSource, _endpoints_union
from hsync_client.p2p_peers import Peer, dial_candidates


class TestPeer:
    """Tests for Peer data class."""

    def test_peer_creation(self):
        """Test creating a peer with required fields."""
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
        )
        assert peer.cid == "abc123"
        assert peer.bucket == "photos"
        assert peer.address == "192.168.1.100"
        assert peer.port == 9753
        assert peer.version == "0.0.0"  # Default version

    def test_peer_creation_with_version(self):
        """Test creating a peer with explicit version."""
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
            version="1.0.0",
        )
        assert peer.version == "1.0.0"

    def test_peer_records_evidence_per_source(self):
        """``Peer`` stores stamps per source; the manager decides what they mean.

        A peer can be observed by several sources at once (an mDNS announce and a
        rendezvous sample), each in its own unit, so the record keeps them apart
        instead of collapsing them into one clock.
        """
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
        )
        assert peer.evidence == {}

        peer.note_evidence("heartbeat", 123.0)
        peer.note_evidence("rdv:rdv.example.net:443", 7.0)
        assert peer.evidence == {"heartbeat": 123.0, "rdv:rdv.example.net:443": 7.0}

        peer.note_evidence("heartbeat", 456.0)
        assert peer.evidence["heartbeat"] == 456.0
        assert peer.evidence["rdv:rdv.example.net:443"] == 7.0

    def test_peer_get_server_url(self):
        """Test getting the server URL for a peer."""
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
        )
        assert peer.get_server_url() == "http://192.168.1.100:9753"

    def test_peer_get_server_url_https(self):
        """Test getting the HTTPS server URL for a peer."""
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
            use_https=True,
            cert_fingerprint="abc123def456",
        )
        assert peer.get_server_url() == "https://192.168.1.100:9753"

    def test_peer_https_fields(self):
        """Test HTTPS-related fields on Peer."""
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
            use_https=True,
            cert_fingerprint="abc123def456789",
        )
        assert peer.use_https is True
        assert peer.cert_fingerprint == "abc123def456789"

    def test_peer_defaults_to_http(self):
        """Test that peer defaults to HTTP."""
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
        )
        assert peer.use_https is False
        assert peer.cert_fingerprint is None

    def test_peer_sync_direction_default(self):
        """Test that peer sync_direction defaults to bidirectional."""
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
        )
        assert peer.sync_direction == "bidirectional"

    def test_peer_sync_direction_custom(self):
        """Test creating a peer with custom sync_direction."""
        peer = Peer(
            cid="abc123",
            bucket="photos",
            address="192.168.1.100",
            port=9753,
            sync_direction="upload-only",
        )
        assert peer.sync_direction == "upload-only"


class TestDialCandidates:
    """The dial-time endpoint ordering (NAT-hairpin avoidance, ADR rdv/1)."""

    def test_same_subnet_candidate_is_tried_first(self):
        """A LAN candidate must outrank the public one for a same-NAT peer."""
        candidates = dial_candidates(
            (
                CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443),
                CandidateEndpoint(TCP_PROTO, "192.168.1.42", 8443),
            ),
            address="203.0.113.10",
            port=8443,
            local_ips=["192.168.1.50"],
        )
        assert candidates == (
            CandidateEndpoint(TCP_PROTO, "192.168.1.42", 8443),
            CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443),
        )

    def test_remote_candidates_keep_the_advertised_order(self):
        """With no same-subnet candidate the order is the peer's preference."""
        candidates = dial_candidates(
            (
                CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443),
                CandidateEndpoint(TCP_PROTO, "192.168.1.42", 8443),
            ),
            address="203.0.113.10",
            port=8443,
            local_ips=["10.0.0.5"],
        )
        assert candidates == (
            CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443),
            CandidateEndpoint(TCP_PROTO, "192.168.1.42", 8443),
        )

    def test_any_local_interface_makes_a_candidate_local(self):
        """A multi-homed dialer must recognize the peer's subnet on any interface."""
        candidates = dial_candidates(
            (
                CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443),
                CandidateEndpoint(TCP_PROTO, "192.168.1.42", 8443),
            ),
            address="203.0.113.10",
            port=8443,
            local_ips=["10.145.201.139", "192.168.1.50"],
        )
        assert candidates == (
            CandidateEndpoint(TCP_PROTO, "192.168.1.42", 8443),
            CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443),
        )

    def test_loopback_candidate_is_treated_as_local(self):
        candidates = dial_candidates(
            (
                CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443),
                CandidateEndpoint(TCP_PROTO, "127.0.0.1", 8443),
            ),
            address="203.0.113.10",
            port=8443,
            local_ips=["10.0.0.5"],
        )
        assert candidates == (
            CandidateEndpoint(TCP_PROTO, "127.0.0.1", 8443),
            CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443),
        )

    def test_missing_candidate_list_degrades_to_the_primary(self):
        """The mDNS plan has no candidate list: the primary endpoint is used."""
        assert dial_candidates((), address="192.168.1.100", port=9753, local_ips=["10.0.0.5"]) == (
            CandidateEndpoint(TCP_PROTO, "192.168.1.100", 9753),
        )
        assert dial_candidates(None, address="192.168.1.100", port=9753) == (
            CandidateEndpoint(TCP_PROTO, "192.168.1.100", 9753),
        )


class TestEndpointUnion:
    """The per-source candidate merge keeps each dial path exactly once."""

    def test_the_same_candidate_from_two_sources_is_merged(self):
        lan = CandidateEndpoint(TCP_PROTO, "192.168.1.42", 8443)
        public = CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443)
        assert _endpoints_union({"mdns": (lan,), "rendezvous": (public, lan)}) == (
            lan,
            public,
        )

    def test_one_address_on_two_protocols_is_two_candidates(self):
        """The same host:port over TCP and UDP are distinct dial paths."""
        tcp = CandidateEndpoint(TCP_PROTO, "203.0.113.10", 8443)
        udp = CandidateEndpoint("udp", "203.0.113.10", 8443)
        assert _endpoints_union({"rendezvous": (tcp, udp)}) == (tcp, udp)


def test_peer_models_avoid_a_per_instance_dict():
    """The registry keeps one instance per discovered peer, so both models are
    slotted: a ``__dict__`` per peer is pure overhead (~136 B for ``Peer``)."""
    assert "__slots__" in vars(Peer)
    assert "__slots__" in vars(LivenessSource)
