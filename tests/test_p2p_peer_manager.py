# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for PeerManager class in P2P module."""

import time
from unittest.mock import patch

import pytest

from hsync_client.config.constants import (
    DEPARTED_PEER_QUARANTINE_S,
    PEER_TIMEOUT,
    RENDEZVOUS_SOURCE_LEASE_S,
)
from hsync_client.net.nat import TCP_PROTO, CandidateEndpoint
from hsync_client.p2p.peers import (
    HEARTBEAT_SOURCE,
    Peer,
    PeerManager,
    dial_candidates,
)
from hsync_client.p2p.rendezvous.mdns_listener import HsyncServiceListener


def _age_heartbeat(peer: Peer, seconds: float) -> None:
    """Age *peer*'s heartbeat evidence by *seconds*.

    The heartbeat window is a clock, so aging its stamp is how a test stands in
    for a peer that stopped announcing (a hard-crashed peer sends no further
    record, and only the periodic sweep can observe the expiry).
    """
    peer.note_evidence(HEARTBEAT_SOURCE, time.monotonic() - seconds)


class TestPeerManager:
    """Tests for PeerManager class."""

    def test_peer_manager_creation(self):
        """Test creating a peer manager."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        assert pm.local_cid == "local123"
        assert pm.bucket == "photos"

    def test_peer_manager_group_property(self):
        """Test the group property of PeerManager."""
        pm = PeerManager(local_cid="local123", bucket="photos", group="mygroup")
        assert pm.group == "mygroup"
        pm_no_group = PeerManager(local_cid="local123", bucket="photos")
        assert pm_no_group.group is None

    def test_election_reason_names_the_deciding_component(self):
        """The reason reports the sort key that decided, not the top flag."""
        from hsync_common.protocol.p2p import ElectionCandidate

        pm = PeerManager(local_cid="local123", bucket="photos")
        # Two serving incumbents tie on server_ready: the cid decides.
        winner = ElectionCandidate(cid="aaa", server_ready=True)
        runner = ElectionCandidate(cid="bbb", server_ready=True)
        assert pm._election_reason([winner, runner]) == "lowest cid"

        # Same server_ready, preference and startup: the cid breaks the tie.
        w2 = ElectionCandidate(cid="aaa", server_ready=True)
        r2 = ElectionCandidate(cid="aab", server_ready=True)
        assert pm._election_reason([w2, r2]) == "lowest cid"

        # A lone bidirectional candidate names the direction preference.
        lone = ElectionCandidate(cid="aaa")
        assert pm._election_reason([lone]) == "bidirectional preference"

        # A lone non-preferred, non-bidirectional candidate leaves the cid.
        lone_upload = ElectionCandidate(cid="aaa", sync_direction="upload-only")
        assert pm._election_reason([lone_upload]) == "lowest cid"

    def test_inbound_peer_outranks_a_relay_only_peer(self):
        """A confirmed dialable node wins over a relay-only one on equal rank.

        Without it the relay-only node (which forces every peer onto the relay)
        could win on policy and split the bucket.
        """
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.set_master_candidacy(False)  # isolate the remote candidates
        pm.add_peer(Peer(cid="relay", bucket="photos", address="1.1.1.1", port=1))
        assert pm.get_master_cid() == "relay"

        pm.add_peer(
            Peer(
                cid="reachable",
                bucket="photos",
                address="1.1.1.2",
                port=1,
                inbound=True,
            )
        )
        assert pm.get_master_cid() == "reachable"

    def test_set_local_inbound_re_elects(self):
        pm = PeerManager(local_cid="mmm333", bucket="photos")
        pm.add_peer(Peer(cid="aaa999", bucket="photos", address="1.1.1.1", port=1))
        assert pm.get_master_cid() == "aaa999"

        pm.set_local_inbound(True)

        assert pm.get_master_cid() == "mmm333"

    def test_inbound_is_or_merged_across_sources(self):
        """mDNS never knows inbound, so it must not clear the rendezvous claim."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.set_master_candidacy(False)
        pm.add_peer(
            Peer(cid="peer", bucket="photos", address="1.1.1.1", port=1, inbound=True),
            source="rdv:test",
        )
        pm.add_peer(
            Peer(cid="peer", bucket="photos", address="1.1.1.1", port=1, inbound=False),
            source=HEARTBEAT_SOURCE,
        )

        assert pm._peers["peer"].inbound is True

    def test_master_election_local_wins(self):
        """Test that local client is elected master when it started earliest."""
        pm = PeerManager(local_cid="aaa111", bucket="photos")
        pm.add_peer(
            Peer(
                cid="zzz999",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert pm.is_master() is True
        assert pm.get_master_cid() == "aaa111"

    def test_master_election_remote_wins(self):
        """Test that remote peer is elected master when it started earliest."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert pm.is_master() is False
        assert pm.get_master_cid() == "aaa111"
        master = pm.get_master()
        assert master is not None
        assert master.cid == "aaa111"

    def test_local_alone_is_master(self):
        """Test that local client is master when alone."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        # Trigger election by adding and removing a peer
        pm.add_peer(Peer(cid="temp", bucket="photos", address="192.168.1.100", port=9753))
        pm.remove_peer("temp")
        assert pm.is_master() is True

    def test_master_candidacy_can_be_dropped_and_restored(self):
        """A dry-run node (parked waiting for commands) is not a candidate."""
        pm = PeerManager(
            local_cid="zzz999",
            bucket="photos",
            prefer_master=True,
        )
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert pm.is_master() is True

        pm.set_master_candidacy(False)

        assert pm.is_master() is False
        assert pm.get_master_cid() == "aaa111"

        pm.set_master_candidacy(True)

        assert pm.is_master() is True

    def test_wait_for_change_returns_immediately_when_signalled(self):
        """A peer added before the wait makes wait_for_change return at once."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))

        start = time.monotonic()
        pm.wait_for_change(timeout=5.0)
        elapsed = time.monotonic() - start

        assert elapsed < 1.0, "wait_for_change must not sleep when a change is pending"

    def test_wait_for_change_wakes_on_peer_added_during_wait(self):
        """A peer discovered while waiting wakes the loop before the timeout."""
        import threading

        pm = PeerManager(local_cid="local123", bucket="photos")
        timer = threading.Timer(
            0.1,
            lambda: pm.add_peer(
                Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753)
            ),
        )
        timer.start()
        try:
            start = time.monotonic()
            pm.wait_for_change(timeout=5.0)
            elapsed = time.monotonic() - start
        finally:
            timer.cancel()

        assert elapsed < 2.0, "a peer discovered mid-wait must wake the loop early"

    def test_wait_for_change_blocks_until_timeout_when_alone(self):
        """With no rendezvous change the wait still blocks for the full window."""
        pm = PeerManager(local_cid="local123", bucket="photos")

        start = time.monotonic()
        pm.wait_for_change(timeout=0.2)
        elapsed = time.monotonic() - start

        assert elapsed >= 0.2, "wait_for_change must wait the full window when alone"

    def test_wait_for_change_clears_after_wake(self):
        """After a wake the generation is consumed so the next wait blocks again."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        pm.wait_for_change(timeout=0.0)

        start = time.monotonic()
        pm.wait_for_change(timeout=0.2)
        elapsed = time.monotonic() - start

        assert elapsed >= 0.2, "the generation must be consumed so a later wait blocks"

    def test_wait_for_change_wakes_on_connected_update(self):
        """A master's updated connected count wakes the rendezvous loop."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(
            Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753, connected=0)
        )
        pm.wait_for_change(timeout=0.0)
        pm.add_peer(
            Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753, connected=2)
        )

        start = time.monotonic()
        pm.wait_for_change(timeout=5.0)
        elapsed = time.monotonic() - start

        assert elapsed < 1.0, "a connected-count update must wake the loop"

    def test_wait_for_change_ignores_heartbeat_only_refresh(self):
        """A heartbeat-only evidence bump must not wake the rendezvous loop."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        pm.wait_for_change(timeout=0.0)
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))

        start = time.monotonic()
        pm.wait_for_change(timeout=0.15)
        elapsed = time.monotonic() - start

        assert elapsed >= 0.15, "heartbeat-only refreshes must not signal waiters"

    def test_bidirectional_preferred_over_upload_only(self):
        """Test that a bidirectional peer wins over an upload-only one."""
        # Local is upload-only, remote is bidirectional — remote should win
        pm = PeerManager(
            local_cid="aaa111",
            bucket="photos",
            sync_direction="upload-only",
        )
        pm.add_peer(
            Peer(
                cid="zzz999",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                sync_direction="bidirectional",
            )
        )
        assert pm.is_master() is False
        assert pm.get_master_cid() == "zzz999"

    def test_bidirectional_preferred_over_download_only(self):
        """Test that a bidirectional peer wins over a download-only one."""
        pm = PeerManager(
            local_cid="aaa111",
            bucket="photos",
            sync_direction="download-only",
        )
        pm.add_peer(
            Peer(
                cid="zzz999",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                sync_direction="bidirectional",
            )
        )
        assert pm.is_master() is False
        assert pm.get_master_cid() == "zzz999"

    def test_prefer_master_overrides_sync_direction(self):
        """Test that prefer_master takes priority over sync_direction preference."""
        # Local is upload-only but has prefer_master — should still win
        pm = PeerManager(
            local_cid="zzz999",
            bucket="photos",
            prefer_master=True,
            sync_direction="upload-only",
        )
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                sync_direction="bidirectional",
            )
        )
        assert pm.is_master() is True
        assert pm.get_master_cid() == "zzz999"

    def test_both_non_bidirectional_falls_back_to_the_cid(self):
        """Two non-bidirectional peers are separated by their id."""
        pm = PeerManager(
            local_cid="zzz999",
            bucket="photos",
            sync_direction="upload-only",
        )
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                sync_direction="download-only",
            )
        )
        # A full policy tie is broken by the id: the peer sorts first.
        assert pm.is_master() is False
        assert pm.get_master_cid() == "aaa111"

    def test_non_bidirectional_master_logs_warning(self):
        """Test that a warning is logged when non-bidirectional master is elected."""
        pm = PeerManager(
            local_cid="aaa111",
            bucket="photos",
            sync_direction="upload-only",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="zzz999",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                    sync_direction="download-only",
                )
            )
            # Local is master (earlier startup, both non-bidirectional)
            assert pm.is_master() is True
            # Should have logged a warning about non-bidirectional master
            warning_calls = [
                call for call in mock_log.warning.call_args_list if "sync_direction=" in str(call)
            ]
            assert len(warning_calls) > 0

    def test_bidirectional_local_wins_over_earlier_non_bidirectional(self):
        """Test that bidirectional local wins even if remote started earlier."""
        pm = PeerManager(
            local_cid="zzz999",
            bucket="photos",
            sync_direction="bidirectional",
        )
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                sync_direction="upload-only",
            )
        )
        # Local is bidirectional and should win despite later startup
        assert pm.is_master() is True
        assert pm.get_master_cid() == "zzz999"

    def test_get_alive_peers(self):
        """Test getting only alive peers."""
        from hsync_client.p2p.peers import PeerManager

        pm = PeerManager(local_cid="local123", bucket="photos")
        # Add alive peer
        pm.add_peer(
            Peer(
                cid="alive1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        # Add dead peer: its heartbeat source stopped reporting it.
        pm.add_peer(
            Peer(
                cid="dead1",
                bucket="photos",
                address="192.168.1.101",
                port=9753,
            )
        )
        _age_heartbeat(pm._peers["dead1"], PEER_TIMEOUT + 10)

        alive = pm.get_alive_peers()
        assert len(alive) == 1
        assert alive[0].cid == "alive1"

    def test_prefer_master_conflict_detection(self):
        """Test detection of prefer_master conflicts."""
        from hsync_client.p2p.peers import PeerManager

        pm = PeerManager(
            local_cid="zzz999",
            bucket="photos",
            prefer_master=True,
        )
        # Add another prefer_master peer that started later
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="aaa111",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                    prefer_master=True,
                )
            )
            # The peer sorts first, so local becomes client
            assert pm.get_master_cid() == "aaa111"
            # Should have logged a conflict warning
            warning_calls = [
                call for call in mock_log.warning.call_args_list if "MASTER CONFLICT" in str(call)
            ]
            assert len(warning_calls) > 0

    def test_prefer_master_takeover_detection(self):
        """Test detection of prefer_master takeover."""
        from hsync_client.p2p.peers import PeerManager

        pm = PeerManager(
            local_cid="local",
            bucket="photos",
            prefer_master=False,
        )
        # First become master
        pm.add_peer(
            Peer(
                cid="old_master",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                prefer_master=False,
            )
        )
        assert pm.get_master_cid() == "local"

        # Now a prefer_master peer joins
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="new_force",
                    bucket="photos",
                    address="192.168.1.101",
                    port=9753,
                    prefer_master=True,
                )
            )
            # New prefer_master should take over
            assert pm.get_master_cid() == "new_force"
            # Should have logged takeover warning
            warning_calls = [
                call for call in mock_log.warning.call_args_list if "MASTER TAKEOVER" in str(call)
            ]
            assert len(warning_calls) > 0

    def test_server_ready_incumbent_wins_over_prefer_master(self):
        """An already-serving (server_ready) peer wins over a prefer_master newcomer."""
        from hsync_client.p2p.peers import PeerManager

        pm = PeerManager(
            local_cid="local",
            bucket="photos",
            prefer_master=True,
        )
        # A remote peer is already serving (incumbent master)
        pm.add_peer(
            Peer(
                cid="incumbent",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                server_ready=True,
            )
        )
        # Despite local prefer_master and earlier startup, the incumbent wins
        assert pm.get_master_cid() == "incumbent"

    def test_local_incumbent_not_taken_over(self):
        """A local incumbent master is not displaced by a prefer_master newcomer."""
        from hsync_client.p2p.peers import PeerManager

        pm = PeerManager(
            local_cid="local",
            bucket="photos",
        )
        # Local becomes master and starts serving
        pm.set_local_server_ready(True)
        assert pm.get_master_cid() == "local"

        # A prefer_master peer joins later
        pm.add_peer(
            Peer(
                cid="new_force",
                bucket="photos",
                address="192.168.1.101",
                port=9753,
                prefer_master=True,
            )
        )
        # Local incumbent keeps the master role (no takeover, no split-brain)
        assert pm.get_master_cid() == "local"

    def test_local_is_master_logs_reason_prefer_master(self):
        """Test that local becoming master logs correct reason for prefer_master."""
        from hsync_client.p2p.peers import PeerManager

        pm = PeerManager(
            local_cid="local",
            bucket="photos",
            prefer_master=True,
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="peer1",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                )
            )
            # Local should win due to prefer_master
            assert pm.is_master() is True
            # Should log the reason
            info_calls = [
                call
                for call in mock_log.info.call_args_list
                if "MASTER" in str(call) and "prefer_master" in str(call)
            ]
            assert len(info_calls) > 0

    def test_remote_is_master_logs_reason(self):
        """Test that remote becoming master logs correct reason."""
        from hsync_client.p2p.peers import PeerManager

        pm = PeerManager(
            local_cid="zzz999",
            bucket="photos",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="aaa111",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                )
            )
            # Remote should win
            assert pm.is_master() is False
            # Should log master change
            info_calls = [
                call for call in mock_log.info.call_args_list if "Master changed" in str(call)
            ]
            assert len(info_calls) > 0


class TestNeverMaster:
    """Tests for the never_master exclusion in master election."""

    def test_local_never_master_not_elected_when_alone(self):
        """A lone never-master client elects no master (stays client)."""
        pm = PeerManager(local_cid="local123", bucket="photos", never_master=True)
        pm.add_peer(Peer(cid="temp", bucket="photos", address="192.168.1.100", port=9753))
        pm.remove_peer("temp")
        assert pm.is_master() is False
        assert pm.get_master_cid() is None

    def test_local_never_master_yields_to_peer(self):
        """A never-master local with an eligible peer makes that peer master."""
        pm = PeerManager(
            local_cid="aaa111",
            bucket="photos",
            never_master=True,
        )
        pm.add_peer(
            Peer(
                cid="zzz999",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert pm.is_master() is False
        assert pm.get_master_cid() == "zzz999"

    def test_peer_never_master_ignored_in_election(self):
        """A never-master peer is never elected even if it started first."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                never_master=True,
            )
        )
        # Despite ranking first on policy, the never-master peer loses;
        # the local client becomes master.
        assert pm.is_master() is True
        assert pm.get_master_cid() == "zzz999"

    def test_all_never_master_no_master_elected(self):
        """When every node is never-master, no master is elected."""
        pm = PeerManager(local_cid="local123", bucket="photos", never_master=True)
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                never_master=True,
            )
        )
        assert pm.is_master() is False
        assert pm.get_master_cid() is None


class TestPeerManagerProperties:
    """Tests for the simple property accessors."""

    def test_flag_properties(self):
        """prefer_master/never_master are exposed as properties."""
        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            prefer_master=True,
            never_master=True,
        )
        assert pm.prefer_master is True
        assert pm.never_master is True

    def test_peer_with_different_bucket_is_ignored(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="peer1", bucket="videos", address="192.168.1.100", port=9753))
        assert pm.get_alive_peers() == []

    def test_peer_with_different_group_is_ignored(self):
        pm = PeerManager(local_cid="local123", bucket="photos", group="team-a")
        pm.add_peer(
            Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753, group="team-b")
        )
        assert pm.get_alive_peers() == []

    def test_peer_without_group_does_not_match_grouped_local(self):
        """None is a distinct partition: a group-less peer is not compatible."""
        pm = PeerManager(local_cid="local123", bucket="photos", group="team-a")
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        assert pm.get_alive_peers() == []

    def test_self_is_ignored(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="local123", bucket="photos", address="192.168.1.100", port=9753))
        assert pm.get_alive_peers() == []


class TestAddPeerUpdate:
    """Tests for the update branch of add_peer (already-known CID)."""

    def test_existing_peer_fields_are_updated(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.200",
                port=8888,
                version="1.2.3",
                group=None,
                use_https=True,
                cert_fingerprint="fp",
                compression_enabled=True,
                delta_enabled=True,
                server_ready=True,
                prefer_master=True,
                never_master=False,
                sync_direction="upload-only",
            )
        )
        peers = pm.get_alive_peers()
        assert len(peers) == 1
        peer = peers[0]
        assert peer.address == "192.168.1.200"
        assert peer.port == 8888
        assert peer.version == "1.2.3"
        assert peer.use_https is True
        assert peer.cert_fingerprint == "fp"
        assert peer.compression_enabled is True
        assert peer.delta_enabled is True
        assert peer.server_ready is True
        assert peer.prefer_master is True
        assert peer.sync_direction == "upload-only"

    def test_capability_upgrade_carries_readonly_permissions(self):
        """A peer first seen without capabilities adopts the lossy flag on update."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        assert pm._peers["peer1"].readonly_permissions is False

        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                readonly_permissions=True,
                capabilities_known=True,
            )
        )

        assert pm._peers["peer1"].readonly_permissions is True

    def test_update_refreshes_the_heartbeat_evidence(self):
        """A new announce re-stamps the peer, so a stale record comes back."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        _age_heartbeat(pm._peers["peer1"], PEER_TIMEOUT + 1)
        assert pm.get_alive_peers() == []
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        assert len(pm.get_alive_peers()) == 1

    def test_endpoint_lists_union_across_sources(self):
        """mDNS and rendezvous candidates are unioned: each source adds fallbacks."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                endpoints=(("192.168.1.100", 9753),),
            ),
            source="mdns",
        )
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                endpoints=(("203.0.113.10", 9753), ("192.168.1.100", 9753)),
            ),
            source="rdv",
        )
        assert pm._peers["peer1"].endpoints == (
            ("192.168.1.100", 9753),
            ("203.0.113.10", 9753),
        )

    def test_a_source_replaces_its_own_list(self):
        """A source that moves drops its old address instead of accumulating."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                endpoints=(("192.168.1.100", 9753), ("203.0.113.10", 9753)),
            ),
            source="rdv",
        )
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                endpoints=(("192.168.1.100", 9753),),
            ),
            source="rdv",
        )
        assert pm._peers["peer1"].endpoints == (("192.168.1.100", 9753),)

    def test_an_empty_endpoint_list_does_not_clear_a_known_one(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                endpoints=(("203.0.113.10", 9753),),
            ),
            source="rdv",
        )
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        assert pm._peers["peer1"].endpoints == (("203.0.113.10", 9753),)

    def test_the_mdns_snapshot_retracts_candidates_after_a_hotspot_move(self):
        """A one-address mDNS record means the primary is the only candidate.

        The LAN record carries IPv4+IPv6 candidates; the phone hotspot hands out
        one IPv4 address. Keeping the old union would make ``dial_candidates``
        ignore the new primary, so the slave would keep probing the dead LAN
        addresses until the unreachable-master demotion removed the peer.
        """
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.50",
                port=9753,
                endpoints=(
                    CandidateEndpoint(TCP_PROTO, "192.168.1.50", 9753),
                    CandidateEndpoint(TCP_PROTO, "fd00::50", 9753),
                ),
            ),
            source=HEARTBEAT_SOURCE,
        )
        pm.add_peer(
            Peer(cid="peer1", bucket="photos", address="192.168.43.22", port=9753),
            source=HEARTBEAT_SOURCE,
        )

        peer = pm._peers["peer1"]
        assert peer.endpoints == ()
        assert dial_candidates(peer.endpoints, peer.address, peer.port, ["192.168.43.10"]) == (
            CandidateEndpoint(TCP_PROTO, "192.168.43.22", 9753),
        )

    def test_an_endpoint_update_is_not_reported_as_a_change_when_unchanged(self):
        """A repeated heartbeat with the same candidates must not churn."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        endpoints = (("203.0.113.10", 9753), ("192.168.1.100", 9753))
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                endpoints=endpoints,
            )
        )
        with patch.object(pm, "_signal_change") as signal:
            pm.add_peer(
                Peer(
                    cid="peer1",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                    endpoints=endpoints,
                )
            )
        signal.assert_not_called()

    def test_server_ready_transition_is_logged(self):
        """The 'server is now ready' info line fires on the False→True edge."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(
            Peer(
                cid="peer1", bucket="photos", address="192.168.1.100", port=9753, server_ready=False
            )
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="peer1",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                    server_ready=True,
                )
            )
        ready_calls = [c for c in mock_log.info.call_args_list if "now ready" in str(c)]
        assert len(ready_calls) == 1


class TestSetLocalServerReady:
    """Tests for the set_local_server_ready early-return guard."""

    def test_same_value_is_a_noop(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        with patch.object(pm, "_elect_master") as mock_elect:
            pm.set_local_server_ready(False)  # already False: no re-election
            mock_elect.assert_not_called()

    def test_change_triggers_election(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        with patch.object(pm, "_elect_master") as mock_elect:
            pm.set_local_server_ready(True)
            mock_elect.assert_called_once()


class TestLeadershipTerm:
    """The leadership term (``epoch``) opens on serving, monotonic (ADR-0055)."""

    def test_a_node_that_never_served_advertises_zero(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        assert pm.epoch == 0

    def test_serving_opens_a_term_above_zero(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.set_local_server_ready(True)
        assert pm.epoch == 1

    def test_the_term_is_one_above_the_highest_seen(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="remote1", bucket="photos", address="192.168.1.5", port=9753, epoch=7))
        pm.set_local_server_ready(True)
        assert pm.epoch == 8

    def test_note_serving_returns_the_opened_term(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        term = pm.note_serving()
        assert term == 1
        assert pm.epoch == term

    def test_stopping_service_does_not_reset_the_term(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.set_local_server_ready(True)
        term = pm.epoch
        pm.set_local_server_ready(False)
        assert pm.epoch == term


class TestMasterChangeCallback:
    """Tests for the _on_master_change notification."""

    def test_callback_receives_remote_master_peer(self):
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        callback_calls: list = []
        pm._on_master_change = lambda peer: callback_calls.append(peer)
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert len(callback_calls) == 1
        assert callback_calls[0].cid == "aaa111"

    def test_callback_receives_none_when_local_is_master(self):
        pm = PeerManager(local_cid="aaa111", bucket="photos")
        callback_calls: list = []
        pm._on_master_change = lambda peer: callback_calls.append(peer)
        pm.add_peer(
            Peer(
                cid="zzz999",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert callback_calls == [None]

    def test_callback_receives_none_when_master_becomes_none(self):
        """When the master leaves the eligible set, the callback gets None."""
        pm = PeerManager(local_cid="local123", bucket="photos", never_master=True)
        callback_calls: list = []
        pm._on_master_change = lambda peer: callback_calls.append(peer)
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert callback_calls[0].cid == "peer1"
        # The master re-announces itself as never_master: no eligible node
        # remains, so the master becomes None and the callback fires again.
        pm.add_peer(
            Peer(
                cid="peer1",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
                never_master=True,
            )
        )
        assert pm.get_master_cid() is None
        assert callback_calls[-1] is None


class TestPreferMasterConflictWon:
    """Cover the 'we won the prefer_master conflict' branch."""

    def test_conflict_won_logs_and_emits(self):
        pm = PeerManager(
            local_cid="local",
            bucket="photos",
            prefer_master=True,
        )
        with (
            patch("hsync_client.p2p.peers.log") as mock_log,
            patch("hsync_client.p2p.peers.emit_event") as mock_emit,
        ):
            pm.add_peer(
                Peer(
                    cid="remote",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                    prefer_master=True,
                )
            )
            assert pm.get_master_cid() == "local"
            warning_calls = [
                c for c in mock_log.warning.call_args_list if "MASTER CONFLICT" in str(c)
            ]
            assert len(warning_calls) > 0
            conflict_events = [
                c
                for c in mock_emit.call_args_list
                if c.kwargs.get("conflict_type") == "conflict_won"
            ]
            assert len(conflict_events) == 1
            assert conflict_events[0].kwargs["peer_cid"] == "remote"

    @pytest.mark.parametrize(
        ("server_ready", "reason"), [(False, "lowest cid"), (True, "server_ready")]
    )
    def test_the_conflict_names_what_decided_it(self, server_ready, reason):
        pm = PeerManager(local_cid="zzz999", bucket="photos", prefer_master=True)
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="aaa111",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                    prefer_master=True,
                    server_ready=server_ready,
                )
            )

        assert pm.get_master_cid() == "aaa111"
        conflicts = [
            call.args[0]
            for call in mock_log.warning.call_args_list
            if "MASTER CONFLICT" in call.args[0]
        ]
        assert conflicts and f"({reason})" in conflicts[-1]


class TestRemoteMasterLogging:
    """Cover remote-master log branches (warnings and unknown peer)."""

    def test_remote_non_bidirectional_master_logs_warning(self):
        # Both nodes are non-bidirectional, so the earlier startup wins and
        # the remote master triggers the "may limit synchronization" warning.
        pm = PeerManager(
            local_cid="zzz999",
            bucket="photos",
            sync_direction="download-only",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="aaa111",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                    sync_direction="upload-only",
                )
            )
            assert pm.get_master_cid() == "aaa111"
            warning_calls = [
                c for c in mock_log.warning.call_args_list if "sync_direction=" in str(c)
            ]
            assert len(warning_calls) > 0

    def test_remote_prefer_master_logs_reason(self):
        """A remote prefer_master master is logged with the prefer_master reason."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="aaa111",
                    bucket="photos",
                    address="192.168.1.100",
                    port=9753,
                    prefer_master=True,
                )
            )
            assert pm.get_master_cid() == "aaa111"
            info_calls = [
                c
                for c in mock_log.info.call_args_list
                if "Master changed" in str(c) and "prefer_master" in str(c)
            ]
            assert len(info_calls) > 0

    def test_master_change_with_peer_missing_from_registry_logs_unknown(self):
        """If the elected master is not found in _peers, log falls back to 'unknown'."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert pm.get_master_cid() == "aaa111"

        class _NullGetDict(dict):
            """Registry that still lists candidates but fails .get() lookups."""

            def get(self, key, default=None):
                return default

        pm._peers = _NullGetDict(pm._peers)
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="a00000",
                    bucket="photos",
                    address="192.168.1.101",
                    port=9753,
                )
            )
            assert pm.get_master_cid() == "a00000"
            info_calls = [
                c
                for c in mock_log.info.call_args_list
                if "Master changed" in str(c) and "unknown" in str(c)
            ]
            assert len(info_calls) > 0


class TestGetMasterEdgeCases:
    def test_get_master_returns_none_when_no_master(self):
        pm = PeerManager(local_cid="local123", bucket="photos", never_master=True)
        pm.add_peer(
            Peer(
                cid="peer1", bucket="photos", address="192.168.1.100", port=9753, never_master=True
            )
        )
        assert pm.get_master_cid() is None
        assert pm.get_master() is None


class TestDuplicateIdentityDetection:
    """A peer presenting our own CID must be told apart from a self-rendezvous."""

    def test_self_rendezvous_ignored_when_same_address_and_fingerprint(self):
        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            local_address="192.168.1.1",
            local_cert_fingerprint="fp-local",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="local123",
                    bucket="photos",
                    address="192.168.1.1",
                    port=9753,
                    cert_fingerprint="fp-local",
                )
            )
        assert pm._peers == {}
        error_calls = [c for c in mock_log.error.call_args_list if "Duplicate" in str(c)]
        assert error_calls == []

    def test_foreign_duplicate_detected_by_different_address(self):
        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            local_address="192.168.1.1",
            local_cert_fingerprint="fp-local",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="local123",
                    bucket="photos",
                    address="192.168.1.50",
                    port=9753,
                    cert_fingerprint="fp-local",
                )
            )
        # Not admitted (never sync with a clone) and reported loudly.
        assert pm._peers == {}
        error_calls = [c for c in mock_log.error.call_args_list if "Duplicate" in str(c)]
        assert len(error_calls) == 1

    def test_foreign_duplicate_detected_by_different_fingerprint(self):
        # No address hint: a differing fingerprint for the same CID is still
        # conclusive evidence of a partial clone (device_id copied, keypair
        # regenerated).
        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            local_cert_fingerprint="fp-local",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="local123",
                    bucket="photos",
                    address="192.168.1.50",
                    port=9753,
                    cert_fingerprint="fp-other",
                )
            )
        assert pm._peers == {}
        error_calls = [c for c in mock_log.error.call_args_list if "Duplicate" in str(c)]
        assert len(error_calls) == 1

    def test_duplicate_identity_warning_reported_once(self):
        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            local_address="192.168.1.1",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            for _ in range(3):
                pm.add_peer(
                    Peer(
                        cid="local123",
                        bucket="photos",
                        address="192.168.1.50",
                        port=9753,
                    )
                )
        error_calls = [c for c in mock_log.error.call_args_list if "Duplicate" in str(c)]
        assert len(error_calls) == 1

    def test_duplicate_identity_memo_is_bounded(self):
        """A clone fight must not grow the dedup memo without bound.

        Each distinct ``address:cert_fp`` signature is remembered only to log
        once, and a hostile LAN peer can mint signatures forever; the memo keeps
        the most recent ones instead of growing with the attack.
        """
        from hsync_client.p2p.peers import _DUPLICATE_IDENTITY_MAX_SIGNATURES

        pm = PeerManager(local_cid="local123", bucket="photos", local_address="192.168.1.1")
        with patch("hsync_client.p2p.peers.log"):
            for i in range(_DUPLICATE_IDENTITY_MAX_SIGNATURES + 50):
                pm.add_peer(
                    Peer(
                        cid="local123",
                        bucket="photos",
                        address=f"10.0.{i // 250}.{i % 250}",
                        port=9753,
                    )
                )

        assert len(pm._duplicate_identity_seen) == _DUPLICATE_IDENTITY_MAX_SIGNATURES
        assert pm._peers == {}

    def test_duplicate_identity_emits_ui_event(self):
        """Rendezvous detection emits the duplicate_identity UI event once."""
        from hsync_client.telemetry.events import UiEventName

        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            local_address="192.168.1.1",
        )
        with patch("hsync_client.p2p.peers.emit_event") as mock_emit:
            pm.add_peer(Peer(cid="local123", bucket="photos", address="192.168.1.50", port=9753))
        assert mock_emit.call_count == 1
        assert mock_emit.call_args.kwargs["peer_cid"] == "local123"
        assert mock_emit.call_args.kwargs["peer_address"] == "192.168.1.50"
        assert mock_emit.call_args.args[0] is UiEventName.duplicate_identity

    def test_no_address_no_fingerprint_treated_as_self(self):
        # Backward-compatible fallback: without an address/fingerprint hint we
        # cannot distinguish self from a clone, so the historical silent-ignore
        # behaviour is preserved (no false-positive error).
        pm = PeerManager(local_cid="local123", bucket="photos")
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(Peer(cid="local123", bucket="photos", address="192.168.1.50", port=9753))
        assert pm._peers == {}
        assert mock_log.error.call_count == 0

    def test_set_local_address_follows_a_network_change(self):
        """Our own record on the new address is self-rendezvous, not a clone.

        A DHCP reassignment makes the node announce (and see looped back) the
        new address: keeping the old one would report a duplicated identity.
        """
        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            local_address="192.168.1.1",
            local_cert_fingerprint="fp-local",
        )
        pm.set_local_addresses(["192.168.1.99"])
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="local123",
                    bucket="photos",
                    address="192.168.1.99",
                    port=9753,
                    cert_fingerprint="fp-local",
                )
            )
        assert pm._peers == {}
        assert [c for c in mock_log.error.call_args_list if "Duplicate" in str(c)] == []

    def test_our_own_record_on_any_announced_interface_is_self(self):
        """A multi-homed record lists every interface: any of them is 'self'.

        The receiver gets the A records in an arbitrary order, so comparing only
        the primary address reported our own record as a cloned identity.
        """
        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            local_addresses=["192.168.1.1", "10.0.0.9"],
            local_cert_fingerprint="fp-local",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="local123",
                    bucket="photos",
                    address="10.0.0.9",  # a secondary interface, listed first
                    port=9753,
                    cert_fingerprint="fp-local",
                )
            )
        assert pm._peers == {}
        assert [c for c in mock_log.error.call_args_list if "Duplicate" in str(c)] == []

    def test_a_foreign_address_with_our_cid_is_flagged(self):
        """Only an address we do not announce is a cloned identity."""
        pm = PeerManager(
            local_cid="local123",
            bucket="photos",
            local_addresses=["192.168.1.1"],
            local_cert_fingerprint="fp-local",
        )
        with patch("hsync_client.p2p.peers.log") as mock_log:
            pm.add_peer(
                Peer(
                    cid="local123",
                    bucket="photos",
                    address="203.0.113.5",
                    port=9753,
                    cert_fingerprint="fp-local",
                )
            )
        assert [c for c in mock_log.error.call_args_list if "Duplicate" in str(c)] != []


class TestReconcileStalePeers:
    """Tests for the periodic staleness sweep (fast master failover)."""

    def test_no_op_when_all_peers_alive(self):
        """Nothing is expired and the master is unchanged when no peer is stale."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        before = pm.get_master_cid()
        assert pm.reconcile_stale_peers() is False
        assert pm.get_master_cid() == before
        assert "peer1" in pm._peers

    def test_expires_stale_master_and_reelects(self):
        """A master whose heartbeat stopped is demoted and a successor elected."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert pm.get_master_cid() == "aaa111"
        # Age the master past the timeout without going through add_peer (a
        # hard-crashed peer sends no further announce, so only the periodic
        # sweep can observe the expiry).
        _age_heartbeat(pm._peers["aaa111"], PEER_TIMEOUT + 1)
        assert pm.reconcile_stale_peers() is True
        assert pm.get_master_cid() == "zzz999"

    def test_leaves_fresh_peer_untouched(self):
        """A peer still within the (custom) timeout is not expired."""
        pm = PeerManager(local_cid="local123", bucket="photos", peer_timeout=10.0)
        pm.add_peer(Peer(cid="peer1", bucket="photos", address="192.168.1.100", port=9753))
        _age_heartbeat(pm._peers["peer1"], 5.0)  # under the 10s threshold
        assert pm.reconcile_stale_peers() is False
        assert "peer1" in pm._peers


class TestWebSocketLiveness:
    """A live WebSocket link overrides mDNS staleness (master<->slave liveness)."""

    def test_connected_peer_is_not_expired_when_mdns_stale(self):
        """A peer whose mDNS record is quiescent but whose WSS is up stays alive.

        Regression: zeroconf only fires an update callback when a TXT record
        *changes*, so an idle-but-healthy peer goes stale after PEER_TIMEOUT and
        was falsely demoted, producing split-brain elections on every join.
        """
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert pm.get_master_cid() == "aaa111"
        # The master's mDNS heartbeat stopped, but its WebSocket link is live.
        _age_heartbeat(pm._peers["aaa111"], PEER_TIMEOUT + 1)
        pm.mark_peer_connected("aaa111")
        assert pm.reconcile_stale_peers() is False
        assert pm.get_master_cid() == "aaa111"
        assert "aaa111" in pm._peers

    def test_disconnected_peer_is_expired_once_stale(self):
        """Clearing the WSS liveness mark restores mDNS-based staleness."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        _age_heartbeat(pm._peers["aaa111"], PEER_TIMEOUT + 1)
        pm.mark_peer_connected("aaa111")
        pm.mark_peer_disconnected("aaa111")
        assert pm.reconcile_stale_peers() is True
        assert pm.get_master_cid() == "zzz999"

    def test_connected_peer_counts_as_alive_candidate(self):
        """A WSS-connected peer participates in the election despite stale mDNS."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        _age_heartbeat(pm._peers["aaa111"], PEER_TIMEOUT + 1)
        pm.mark_peer_connected("aaa111")
        assert pm.get_alive_peers() == [pm._peers["aaa111"]]


class TestPeerTimeoutOverride:
    """The configured peer timeout (HSYNC_PEER_TIMEOUT) governs liveness."""

    def test_custom_peer_timeout_is_applied(self):
        pm = PeerManager(
            local_cid="zzz999",
            bucket="photos",
            peer_timeout=5.0,
        )
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        assert pm.get_master_cid() == "aaa111"
        # 10s old is within the default 15s window but past the custom 5s one:
        # the override must take effect and demote the stale master.
        _age_heartbeat(pm._peers["aaa111"], 10.0)
        assert pm.reconcile_stale_peers() is True
        assert pm.get_master_cid() == "zzz999"


class TestMasterReelection:
    """Election determinism when the current master disappears."""

    def test_next_ranked_becomes_master_after_master_removed(self):
        pm = PeerManager(local_cid="ccc333", bucket="photos")
        pm.add_peer(
            Peer(
                cid="aaa111",
                bucket="photos",
                address="192.168.1.100",
                port=9753,
            )
        )
        pm.add_peer(
            Peer(
                cid="bbb222",
                bucket="photos",
                address="192.168.1.101",
                port=9753,
            )
        )
        assert pm.get_master_cid() == "aaa111"
        # Removing the master re-runs the deterministic election: the
        # next-ranked candidate takes over without a pre-computed successor.
        pm.remove_peer("aaa111")
        assert pm.get_master_cid() == "bbb222"

    def test_sole_remaining_candidate_becomes_master(self):
        pm = PeerManager(local_cid="local123", bucket="photos")
        pm.add_peer(Peer(cid="temp", bucket="photos", address="192.168.1.100", port=9753))
        pm.remove_peer("temp")
        assert pm.get_master_cid() == "local123"


class TestRemoveServiceGoodbyeGrace:
    """A goodbye must not immediately drop a peer that is about to re-announce.

    Android re-announces its liveness heartbeat as an unregister+register
    cycle (no in-place TXT update in NSD), so every heartbeat broadcasts a
    goodbye — including for slave<->slave peers with no WSS link. The
    listener delays the removal so a following add/update can cancel it.
    A live WSS link is still an immediate ignore.
    """

    SERVICE_NAME = "hsync-photos-peerabc.local."

    @staticmethod
    def _peer() -> Peer:
        return Peer(cid="peerabc", bucket="photos", address="192.168.1.100", port=9753)

    def _listener(self, grace: float) -> tuple[PeerManager, HsyncServiceListener]:
        """A listener that has already seen the peer's announce."""
        pm = PeerManager(local_cid="local123", bucket="photos")
        listener = HsyncServiceListener(pm, goodbye_grace_s=grace)
        listener._admit_record(self.SERVICE_NAME, self._peer())
        return pm, listener

    def test_goodbye_for_wss_connected_peer_is_ignored(self):
        pm, listener = self._listener(0)
        pm.mark_peer_connected("peerabc")

        listener.remove_service(None, "_hsync._tcp.local.", self.SERVICE_NAME)

        assert [p.cid for p in pm.get_alive_peers()] == ["peerabc"]

    def test_goodbye_without_wss_link_is_not_immediate(self):
        pm, listener = self._listener(30.0)

        listener.remove_service(None, "_hsync._tcp.local.", self.SERVICE_NAME)

        assert [p.cid for p in pm.get_alive_peers()] == ["peerabc"]
        listener._pending_goodbyes["peerabc"].cancel()

    def test_goodbye_without_wss_link_removes_after_zero_grace(self):
        pm, listener = self._listener(0)

        listener.remove_service(None, "_hsync._tcp.local.", self.SERVICE_NAME)

        assert pm.get_alive_peers() == []

    def test_fresh_announce_cancels_pending_goodbye(self):
        pm, listener = self._listener(30.0)
        listener.remove_service(None, "_hsync._tcp.local.", self.SERVICE_NAME)
        # The re-announce that follows an Android heartbeat.
        listener._admit_record(self.SERVICE_NAME, self._peer())
        assert listener._pending_goodbyes == {}
        assert [p.cid for p in pm.get_alive_peers()] == ["peerabc"]

    def test_goodbye_after_wss_drop_removes_peer(self):
        pm, listener = self._listener(0)
        pm.mark_peer_connected("peerabc")

        pm.mark_peer_disconnected("peerabc")
        listener.remove_service(None, "_hsync._tcp.local.", self.SERVICE_NAME)

        assert pm.get_alive_peers() == []


class TestInitialElection:
    """Rendezvous elects once at start so a node resolves its role without peers.

    Regression: the election only ran on peer events, so a lone
    ``--prefer-master`` node never became master and never served, and a joining
    slave waited forever for a master that never started its server.
    """

    def test_lone_prefer_master_serves_without_peers(self):
        pm = PeerManager(local_cid="aaa111", bucket="photos", prefer_master=True)
        assert pm.is_master() is False  # not evaluated before the initial election
        pm.elect()
        assert pm.is_master() is True
        assert pm.get_master_cid() == "aaa111"

    def test_lone_never_master_stays_slave(self):
        pm = PeerManager(local_cid="aaa111", bucket="photos", never_master=True)
        pm.elect()
        assert pm.is_master() is False
        assert pm.get_master_cid() is None

    def test_lone_plain_node_becomes_master(self):
        # The local node is the only candidate, so it serves; a joining slave
        # then finds a master instead of waiting for one that never starts.
        pm = PeerManager(local_cid="aaa111", bucket="photos")
        pm.elect()
        assert pm.is_master() is True


class TestLivenessSources:
    """Liveness is the union of independent sources, each in its own unit.

    A discovery server answers a *random sample* of the group at the lease
    cadence while mDNS announces every few seconds: judging both with one clock
    is what made a live master expire between two samples, so each source
    carries its own unit and only positive evidence can expire a peer.
    """

    SOURCE = "rdv:rdv.example.net:443"

    @staticmethod
    def _manager(**kwargs) -> PeerManager:
        pm = PeerManager(local_cid="zzz999", bucket="photos", **kwargs)
        pm.register_source(
            TestLivenessSources.SOURCE,
            unit="samples",
            window=2.0,
            lease=RENDEZVOUS_SOURCE_LEASE_S,
        )
        return pm

    @staticmethod
    def _peer(cid: str = "aaa111") -> Peer:
        return Peer(
            cid=cid,
            bucket="photos",
            address="192.168.1.100",
            port=9753,
        )

    def test_a_rendezvous_peer_is_not_judged_by_the_heartbeat_window(self):
        """Its evidence is a sample counter, so the mDNS clock has nothing to say."""
        pm = self._manager()
        pm.add_peer(self._peer(), source=self.SOURCE)

        assert pm._peers["aaa111"].evidence == {self.SOURCE: 0.0}
        assert [peer.cid for peer in pm.get_alive_peers()] == ["aaa111"]

    def test_an_unanswered_sample_never_expires_a_peer(self):
        """A query with no answer carries no information: it must not count."""
        pm = self._manager()
        pm.add_peer(self._peer(), source=self.SOURCE)

        for _ in range(10):  # ten cadences with no sample at all
            assert pm.reconcile_stale_peers() is False

        assert pm.get_master_cid() == "aaa111"

    def test_two_answered_samples_without_the_peer_expire_it(self):
        """Real evidence still fails the group over when the master is gone."""
        pm = self._manager()
        pm.add_peer(self._peer(), source=self.SOURCE)

        pm.advance_source(self.SOURCE)  # one answered sample without it
        assert pm.reconcile_stale_peers() is False

        pm.advance_source(self.SOURCE)  # the window is two answered samples
        assert pm.reconcile_stale_peers() is True
        assert pm.get_master_cid() == "zzz999"

    def test_a_live_relay_tunnel_holds_a_peer(self):
        """A paired tunnel is data-plane evidence, like the WebSocket link."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(self._peer())
        _age_heartbeat(pm._peers["aaa111"], PEER_TIMEOUT + 1)

        pm.mark_relay_tunnel("aaa111", True)
        assert pm.reconcile_stale_peers() is False
        assert pm.get_master_cid() == "aaa111"

        pm.mark_relay_tunnel("aaa111", False)
        assert pm.reconcile_stale_peers() is True
        assert pm.get_master_cid() == "zzz999"

    def test_a_live_direct_tunnel_holds_a_peer(self):
        """A punched QUIC session is data-plane evidence, like the relay's."""
        pm = PeerManager(local_cid="zzz999", bucket="photos")
        pm.add_peer(self._peer())
        _age_heartbeat(pm._peers["aaa111"], PEER_TIMEOUT + 1)

        pm.mark_direct_tunnel("aaa111", True)
        assert pm.reconcile_stale_peers() is False
        assert pm.get_master_cid() == "aaa111"

        pm.mark_direct_tunnel("aaa111", False)
        assert pm.reconcile_stale_peers() is True
        assert pm.get_master_cid() == "zzz999"

    def test_a_heartbeat_peer_is_not_judged_by_the_sample_window(self):
        """The mirror case: an mDNS peer is held by its own clock, not by samples."""
        pm = self._manager()
        pm.add_peer(self._peer())

        for _ in range(10):  # samples that never mention it
            pm.advance_source(self.SOURCE)

        assert pm.reconcile_stale_peers() is False
        assert "aaa111" in pm._peers

    def test_a_source_that_stops_answering_releases_its_peers(self):
        """A node that went away must not hold a dead master forever.

        The sample window counts answers, so a source that never answers again
        would hold its peers indefinitely. Its own lease bounds that, and the
        group can fail over once it lapses.
        """
        pm = self._manager()
        pm.add_peer(self._peer(), source=self.SOURCE)
        assert pm.reconcile_stale_peers() is False

        pm._sources[self.SOURCE].last_answer = time.monotonic() - RENDEZVOUS_SOURCE_LEASE_S - 1

        assert pm.reconcile_stale_peers() is True
        assert pm.get_master_cid() == "zzz999"

    def test_forgetting_a_source_drops_the_peers_it_introduced(self):
        """An untrusted node is never contacted again: its peers go with it."""
        pm = self._manager()
        pm.add_peer(self._peer(), source=self.SOURCE)
        assert [peer.cid for peer in pm.get_alive_peers()] == ["aaa111"]

        pm.forget_source(self.SOURCE)

        assert pm.get_alive_peers() == []
        assert "aaa111" not in pm._peers
        assert pm.get_master_cid() == "zzz999"


class TestTemporaryEligibility:
    """Temporary sharing restricts the election to the creator without hiding peers."""

    def test_the_only_eligible_cid_wins(self):
        pm = PeerManager(
            local_cid="host0000000000000001",
            bucket="photos",
            eligible_master_cid="host0000000000000001",
        )
        pm.add_peer(Peer(cid="peer0000000000000002", bucket="photos", address="1.1.1.1", port=1))
        pm.elect()
        assert pm.get_master_cid() == "host0000000000000001"

    def test_a_joiner_waits_for_the_creator(self):
        pm = PeerManager(
            local_cid="join0000000000000003",
            bucket="photos",
            never_master=True,
            eligible_master_cid="host0000000000000001",
        )
        pm.add_peer(Peer(cid="peer0000000000000002", bucket="photos", address="1.1.1.1", port=1))
        pm.elect()
        assert pm.get_master_cid() is None

        pm.add_peer(Peer(cid="host0000000000000001", bucket="photos", address="1.1.1.2", port=1))
        pm.elect()
        assert pm.get_master_cid() == "host0000000000000001"

    def test_other_peers_stay_in_presence(self):
        pm = PeerManager(
            local_cid="join0000000000000003",
            bucket="photos",
            never_master=True,
            eligible_master_cid="host0000000000000001",
        )
        other = Peer(cid="peer0000000000000002", bucket="photos", address="1.1.1.1", port=1)
        pm.add_peer(other)
        pm.elect()
        assert pm.get_master_cid() is None
        assert "peer0000000000000002" in {peer.cid for peer in pm.get_alive_peers()}


class TestPeerDeparture:
    """A master that announced its shutdown is dropped at once (P2P_WS_CLOSE_GOING_AWAY)."""

    @staticmethod
    def _mesh() -> PeerManager:
        pm = PeerManager(local_cid="zzz-local", bucket="photos", never_master=True)
        pm.add_peer(Peer(cid="aaa", bucket="photos", address="10.0.0.1", port=1, server_ready=True))
        pm.add_peer(Peer(cid="bbb", bucket="photos", address="10.0.0.2", port=2))
        pm.mark_peer_connected("aaa")
        return pm

    def test_departure_elects_the_successor_without_waiting_for_the_heartbeat(self):
        pm = self._mesh()
        assert pm.get_master_cid() == "aaa"

        pm.depart_peer("aaa")

        assert pm.get_master_cid() == "bbb"
        assert not pm.is_wss_connected("aaa")

    def test_a_late_update_from_the_departed_master_is_ignored(self):
        # Its shutdown still publishes mDNS updates; re-adding it would re-elect it.
        pm = self._mesh()
        pm.depart_peer("aaa")

        late = Peer(cid="aaa", bucket="photos", address="10.0.0.1", port=1, server_ready=True)
        assert pm.add_peer(late) is False
        assert pm.get_master_cid() == "bbb"

    def test_the_departed_peer_is_accepted_again_after_the_quarantine(self):
        pm = self._mesh()
        pm.depart_peer("aaa")
        later = time.monotonic() + DEPARTED_PEER_QUARANTINE_S + 1
        with patch("hsync_client.p2p.peers.time.monotonic", return_value=later):
            back = Peer(cid="aaa", bucket="photos", address="10.0.0.1", port=1)
            assert pm.add_peer(back) is True
        assert "aaa" in pm._peers
